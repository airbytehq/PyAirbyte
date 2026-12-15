# Copyright (c) 2023 Airbyte, Inc., all rights reserved.
"""These internal functions are used to interact with the Airbyte API (module named `airbyte`).

In order to insulate users from breaking changes and to avoid general confusion around naming
and design inconsistencies, we do not expose these functions or other Airbyte API classes within
PyAirbyte. Classes and functions from the Airbyte API external library should always be wrapped in
PyAirbyte classes - unless there's a very compelling reason to surface these models intentionally.

Similarly, modules outside of this file should try to avoid interfacing with `airbyte_api` library
directly. This will ensure a single source of truth when mapping between the `airbyte` and
`airbyte_api` libraries.
"""

from __future__ import annotations

import base64
import copy
import json
import logging
import time
import uuid
from dataclasses import replace
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, Literal, TypeVar

import airbyte_api
import requests
from airbyte_api import api, models
from airbyte_api.errors import SDKError

from airbyte._util.cloud_errors import CloudErrorInfo, parse_cloud_error
from airbyte._util.meta import (
    AIRBYTE_CLOUD_ANALYTIC_SOURCE_HEADER,
    get_cloud_api_analytic_source,
    is_mcp_mode,
)
from airbyte._util.resource_ids import validate_resource_id
from airbyte.constants import CLOUD_API_ROOT, CLOUD_CONFIG_API_ROOT, CLOUD_CONFIG_API_ROOT_ENV_VAR
from airbyte.exceptions import (
    AirbyteCloudApiError,
    AirbyteCloudError,
    AirbyteConnectionSyncActiveError,
    AirbyteConnectionSyncError,
    AirbyteConnectorCheckTimeoutError,
    AirbyteConnectorNotReadyError,
    AirbyteDeferredSetupError,
    AirbyteDeletionGuardError,
    AirbyteLibInputError,
    AirbyteMissingResourceError,
    AirbyteMultipleResourcesError,
    AirbyteWorkspaceNotEmptyError,
)
from airbyte.registry import ConnectorType
from airbyte.secrets.base import SecretString
from airbyte.secrets.util import try_get_secret


if TYPE_CHECKING:
    from collections.abc import Callable
    from enum import Enum

    from airbyte_api.models import (
        DestinationConfiguration,
    )


JOB_WAIT_INTERVAL_SECS = 2.0
JOB_WAIT_TIMEOUT_SECS_DEFAULT = 60 * 60  # 1 hour
PAGE_SIZE = 100
JWT_PART_COUNT = 3
FORBIDDEN_RESOURCE_GUIDANCE = (
    "The resource may be missing or inaccessible in this workspace. "
    "Check the resource ID, workspace, and access permissions."
)
ACTOR_NOT_READY_MCP_GUIDANCE = (
    "This is expected right after creating a connector with `defer_credentials=True`. "
    "Don't retry yet. Ask the user to open the connector's settings page, complete "
    "authentication and any missing settings, then test and save. After they confirm, call "
    "`check_connector`; once it succeeds, retry this call."
)
ACTOR_NOT_READY_PYTHON_GUIDANCE = (
    "This is expected right after creating a connector as a draft. Don't retry yet. "
    "Ask the user to open the connector's settings page, complete authentication and any "
    "missing settings, then test and save. After they confirm, run `connector.check()`; "
    "once it succeeds, retry this call."
)

# Job ordering constants for list_jobs API
JOB_ORDER_BY_CREATED_AT_DESC = "createdAt|DESC"
JOB_ORDER_BY_CREATED_AT_ASC = "createdAt|ASC"

DEFERRED_CREATE_TIMEOUT_SECS: tuple[float, float] = (5.0, 120.0)
"""Connect and read timeouts for a deferred-credential create on the Config API."""
PUBLIC_API_FALLBACK_TIMEOUT_SECS: tuple[float, float] = (5.0, 60.0)
"""Connect and read timeouts for the raw Public API fallback GET."""

logger = logging.getLogger(__name__)
_T = TypeVar("_T")


DEV_NULL_DESTINATION_DEFINITION_ID = "a7bcc9d8-13b3-4e49-b80d-d020b90045e3"
"""Definition ID of the `destination-dev-null` (no-op) connector on Airbyte Cloud."""


def _register_queued_job_status() -> None:
    """Register the `queued` job status on the `airbyte-api` SDK enum.

    The Airbyte API returns `queued` for jobs waiting to start, but `airbyte-api<1.0` doesn't
    define it, so decoding any job response with that status raises a `ValueError`.
    """
    sdk_enum: Any = models.JobStatusEnum
    if "queued" in sdk_enum._value2member_map_:
        return

    member: Any = str.__new__(sdk_enum, "queued")
    member._name_ = "QUEUED"
    member._value_ = "queued"
    sdk_enum.QUEUED = member
    sdk_enum._member_names_.append("QUEUED")
    sdk_enum._member_map_["QUEUED"] = member
    sdk_enum._value2member_map_["queued"] = member


_register_queued_job_status()


def status_ok(status_code: int) -> bool:
    """Check if a status code is OK."""
    return status_code >= 200 and status_code < 300  # noqa: PLR2004  # allow inline magic numbers


def _validate_pagination_params(
    *,
    limit: int | None,
) -> None:
    """Validate common pagination parameters."""
    if limit is not None and limit <= 0:
        raise AirbyteLibInputError(message="`limit` must be greater than 0.")


def _get_page_limit(remaining: int | None) -> int:
    """Get the next API page limit from the remaining item count."""
    if remaining is None:
        return PAGE_SIZE
    return min(remaining, PAGE_SIZE)


def _get_sdk_error_context(error: SDKError) -> dict[str, Any]:
    """Extract context information from an SDKError for debugging.

    This helper extracts the actual request URL and other useful debugging
    information from the Speakeasy SDK's SDKError exception. The SDK stores
    the raw response object which contains the request details.
    """
    context: dict[str, Any] = {
        "status_code": error.status_code,
        "error_message": error.message,
    }

    if error.raw_response is not None:
        request = error.raw_response.request
        if request is not None:
            context["request_url"] = str(request.url)
            context["request_method"] = request.method
        context["response_content_type"] = error.raw_response.headers.get("content-type")

    return context


def decode_cloud_error_body(response: requests.Response) -> str | None:
    """Decode Cloud error bytes as UTF-8 without charset guessing or replacement."""
    try:
        return (response.content or b"").decode("utf-8")
    except UnicodeDecodeError:
        return None


def error_response_body(error: BaseException) -> str | None:
    """Return the raw response body an Airbyte API error carries, if any."""
    if isinstance(error, SDKError):
        if isinstance(getattr(error.raw_response, "content", None), bytes):
            return decode_cloud_error_body(error.raw_response)
        return error.body
    if isinstance(error, AirbyteCloudApiError):
        if (error.context or {}).get("response_body_is_utf8") is False:
            return None
        body = (error.context or {}).get("response_text")
        return body if isinstance(body, str) else None
    return None


def sdk_error_response(error: BaseException) -> tuple[int | None, str | None] | None:
    """Return the status code and body carried by an SDKError."""
    if isinstance(error, SDKError):
        return error.status_code, error_response_body(error)
    return None


def _is_actor_not_ready_error(error: SDKError) -> bool:
    """Check whether an SDKError contains Airbyte Cloud's actor-not-ready problem."""
    return parse_cloud_error(error.status_code, error_response_body(error)).is_actor_not_ready


def sdk_error_message(error: SDKError) -> str:
    """Return the selected Cloud problem message or transport status fallback."""
    return parse_cloud_error(error.status_code, error_response_body(error)).message


def cloud_error_guidance(problem: CloudErrorInfo, *, for_mcp: bool) -> str | None:
    """Add only connector setup instructions or general resource/access guidance."""
    if problem.is_actor_not_ready:
        return ACTOR_NOT_READY_MCP_GUIDANCE if for_mcp else ACTOR_NOT_READY_PYTHON_GUIDANCE
    if problem.status_code == HTTPStatus.FORBIDDEN:
        return FORBIDDEN_RESOURCE_GUIDANCE
    return None


def _wrap_sdk_error(
    error: SDKError, base_context: dict[str, Any] | None = None
) -> AirbyteCloudError:
    """Wrap an SDKError with additional context for debugging.

    This function converts a Speakeasy SDK error into an AirbyteCloudError with
    full URL context, making it easier to debug API issues like 403 and 404 errors.
    """
    sdk_context = _get_sdk_error_context(error)
    problem = parse_cloud_error(error.status_code, error_response_body(error))
    merged_context = {
        **(base_context or {}),
        **sdk_context,
        "problem_type": problem.slug,
    }
    if problem.is_actor_not_ready:
        error_type = AirbyteConnectorNotReadyError
    elif error.status_code in {HTTPStatus.FORBIDDEN, HTTPStatus.NOT_FOUND}:
        error_type = AirbyteMissingResourceError
    else:
        error_type = AirbyteCloudError
    return error_type(
        message=problem.message,
        guidance=cloud_error_guidance(problem, for_mcp=is_mcp_mode()),
        context=merged_context,
    )


def _infer_config_api_root(api_root: str) -> str | None:
    """Infer the configuration API root from a public API root."""
    normalized_api_root = api_root.rstrip("/")
    public_api_suffix = "/api/public/v1"
    if normalized_api_root.endswith(public_api_suffix):
        return normalized_api_root[: -len(public_api_suffix)] + "/api/v1"

    return None


def get_config_api_root(
    api_root: str,
    *,
    config_api_root: str | None = None,
) -> str:
    """Get the configuration API root from the public API root.

    Resolution order:
    1. If `config_api_root` is provided, use that value.
    2. If `AIRBYTE_CLOUD_CONFIG_API_URL` environment variable is set, use that value.
    3. If `api_root` matches the default Cloud API root, return the default Config API root.
    4. If `api_root` looks like a self-managed public API root, infer the Config API root.
    5. Otherwise, raise NotImplementedError (cannot derive Config API from custom API root).

    Args:
        api_root: The public API root URL being used.
        config_api_root: Optional explicit Config API root URL.

    Returns:
        The configuration API root URL.

    Raises:
        NotImplementedError: If the Config API root cannot be determined.
    """
    if config_api_root:
        return config_api_root.rstrip("/")

    # Next, check if the Config API URL is explicitly set via environment variable
    config_api_override = try_get_secret(CLOUD_CONFIG_API_ROOT_ENV_VAR, default=None)
    if config_api_override:
        return str(config_api_override).rstrip("/")

    # Fall back to deriving from the main API root
    # Normalize URLs by stripping trailing slashes to handle common variants
    if api_root.rstrip("/") == CLOUD_API_ROOT.rstrip("/"):
        return CLOUD_CONFIG_API_ROOT.rstrip("/")

    inferred_config_api_root = _infer_config_api_root(api_root)
    if inferred_config_api_root:
        return inferred_config_api_root

    raise NotImplementedError(
        f"Configuration API root not implemented for api_root='{api_root}'. "
        "Provide the 'config_api_root' argument or set the "
        f"'{CLOUD_CONFIG_API_ROOT_ENV_VAR}' environment variable to specify the Config API URL."
    )


def get_web_url_root(api_root: str) -> str:
    """Get the web URL root from the main API root.

    Self-managed public API roots (`<airbyteUrl>/api/public/v1`) resolve to `<airbyteUrl>`.
    Other custom API roots are returned unchanged.
    """
    normalized_api_root = api_root.rstrip("/")
    if normalized_api_root == CLOUD_API_ROOT.rstrip("/"):
        return "https://cloud.airbyte.com"

    public_api_suffix = "/api/public/v1"
    if normalized_api_root.endswith(public_api_suffix):
        return normalized_api_root[: -len(public_api_suffix)]

    return api_root


def get_airbyte_server_instance(
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> airbyte_api.AirbyteAPI:
    """Get an Airbyte API instance.

    Supports two authentication methods (mutually exclusive):
    1. OAuth2 client credentials (client_id + client_secret)
    2. Bearer token authentication

    Args:
        api_root: The API root URL.
        client_id: OAuth2 client ID (required if not using bearer_token).
        client_secret: OAuth2 client secret (required if not using bearer_token).
        bearer_token: Pre-generated bearer token (alternative to client credentials).

    Returns:
        An authenticated AirbyteAPI instance.

    Raises:
        AirbyteLibInputError: If authentication parameters are invalid.
    """
    # Guard: must provide either bearer token OR both client credentials
    if bearer_token is None and (client_id is None or client_secret is None):
        raise AirbyteLibInputError(
            message="No authentication credentials provided.",
            guidance="Provide either client_id and client_secret, or bearer_token.",
        )

    # Guard: cannot provide both auth methods
    if bearer_token is not None and (client_id is not None or client_secret is not None):
        raise AirbyteLibInputError(
            message="Cannot use both client credentials and bearer token authentication.",
            guidance="Provide either client_id and client_secret, or bearer_token, but not both.",
        )

    client = requests.Session()
    client.headers[AIRBYTE_CLOUD_ANALYTIC_SOURCE_HEADER] = get_cloud_api_analytic_source()

    # Option 1: Bearer token authentication
    if bearer_token is not None:
        return airbyte_api.AirbyteAPI(
            security=models.Security(
                bearer_auth=bearer_token,
            ),
            server_url=api_root,
            client=client,
        )

    # Option 2: Client credentials flow (guaranteed non-None by first guard)

    return airbyte_api.AirbyteAPI(
        security=models.Security(
            client_credentials=models.SchemeClientCredentials(
                client_id=client_id,
                client_secret=client_secret,
                token_url=api_root + "/applications/token",
                # e.g. https://api.airbyte.com/v1/applications/token
            ),
        ),
        server_url=api_root,
        client=client,
    )


# Get workspace


def get_workspace(
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.WorkspaceResponse:
    """Get a workspace object."""
    validate_resource_id(workspace_id, parameter="workspace_id")
    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    base_context = {"workspace_id": workspace_id, "api_root": api_root}
    try:
        response = airbyte_instance.workspaces.get_workspace(
            api.GetWorkspaceRequest(
                workspace_id=workspace_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e

    if status_ok(response.status_code) and response.workspace_response:
        return response.workspace_response

    raise AirbyteMissingResourceError(
        resource_type="workspace",
        context={
            "workspace_id": workspace_id,
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


def create_workspace(
    *,
    name: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    organization_id: str | None = None,
    region_id: str | None = None,
) -> models.WorkspaceResponse:
    """Create a workspace."""
    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    base_context = {
        "name": name,
        "organization_id": organization_id,
        "region_id": region_id,
        "api_root": api_root,
    }
    try:
        response = airbyte_instance.workspaces.create_workspace(
            request=models.WorkspaceCreateRequest(
                name=name,
                organization_id=organization_id,
                region_id=region_id,
            )
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e

    if status_ok(response.status_code) and response.workspace_response:
        return response.workspace_response

    raise AirbyteCloudError(
        message="Could not create workspace.",
        context={
            **base_context,
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
        response=response,
    )


def rename_workspace(
    workspace_id: str,
    *,
    name: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.WorkspaceResponse:
    """Rename a workspace."""
    validate_resource_id(workspace_id, parameter="workspace_id")
    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    base_context = {
        "workspace_id": workspace_id,
        "name": name,
        "api_root": api_root,
    }
    try:
        response = airbyte_instance.workspaces.update_workspace(
            api.UpdateWorkspaceRequest(
                workspace_id=workspace_id,
                workspace_update_request=models.WorkspaceUpdateRequest(name=name),
            )
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e

    if status_ok(response.status_code) and response.workspace_response:
        return response.workspace_response

    raise AirbyteCloudError(
        message="Could not rename workspace.",
        context={
            **base_context,
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
        response=response,
    )


def permanently_delete_workspace(
    workspace_id: str,
    *,
    workspace_name: str | None = None,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    delete_guard: bool = True,
) -> None:
    """Delete an empty workspace.

    Args:
        workspace_id: The workspace ID to delete.
        workspace_name: Optional workspace name. If not provided and the delete guard is enabled,
            the workspace name is fetched from the API for deletion checks.
        api_root: The API root URL.
        client_id: OAuth client ID.
        client_secret: OAuth client secret.
        bearer_token: Bearer token for authentication.
        delete_guard: If True, the workspace name must contain `delete-me` or `deleteme`
            (case insensitive). Defaults to True.

    Raises:
        AirbyteDeletionGuardError: If delete_guard is True and the workspace name does not meet
            the safety requirements.
        AirbyteWorkspaceNotEmptyError: If the workspace contains connections.
    """
    validate_resource_id(workspace_id, parameter="workspace_id")
    if delete_guard:
        if workspace_name is None:
            workspace_info = get_workspace(
                workspace_id=workspace_id,
                api_root=api_root,
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            )
            workspace_name = workspace_info.name

        if not _is_safe_name_to_delete(workspace_name):
            web_root = get_web_url_root(api_root)
            raise AirbyteDeletionGuardError(
                resource_type="workspace",
                resource_name=workspace_name,
                resource_url=f"{web_root}/workspaces/{workspace_id}",
                context={
                    "workspace_id": workspace_id,
                },
            )

    connections = list_connections(
        workspace_id=workspace_id,
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        limit=1,
    )
    if connections:
        raise AirbyteWorkspaceNotEmptyError(
            workspace_id=workspace_id,
            connection_ids=[connection.connection_id for connection in connections],
        )

    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    base_context = {
        "workspace_id": workspace_id,
        "api_root": api_root,
    }
    try:
        response = airbyte_instance.workspaces.delete_workspace(
            api.DeleteWorkspaceRequest(workspace_id=workspace_id),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e

    if not status_ok(response.status_code):
        raise AirbyteCloudError(
            context={
                **base_context,
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
            response=response,
        )


# List resources


def list_connections(
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    name: str | None = None,
    name_filter: Callable[[str], bool] | None = None,
    limit: int | None = None,
) -> list[models.ConnectionResponse]:
    """List connections."""
    if name is not None and name_filter:
        raise AirbyteLibInputError(message="You can provide name or name_filter, but not both.")
    _validate_pagination_params(limit=limit)
    name_filter = (lambda n: n == name) if name is not None else name_filter or (lambda _: True)

    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    result: list[models.ConnectionResponse] = []
    current_offset = 0
    remaining = limit
    base_context = {"workspace_id": workspace_id, "api_root": api_root}
    while remaining is None or remaining > 0:
        try:
            response = airbyte_instance.connections.list_connections(
                api.ListConnectionsRequest(
                    workspace_ids=[workspace_id],
                    offset=current_offset,
                    limit=PAGE_SIZE,
                ),
            )
        except SDKError as e:
            raise _wrap_sdk_error(e, base_context) from e
        except ValueError as e:
            logger.warning(
                "Could not decode connections for workspace %s at offset %s: %s. "
                "Retrying with lenient decoding.",
                workspace_id,
                current_offset,
                e,
            )
            raw_response = _get_public_api_json(
                api_root=api_root,
                path="/connections",
                params={
                    "workspaceIds": workspace_id,
                    "offset": current_offset,
                    "limit": PAGE_SIZE,
                },
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            )
            page_data = [
                _lenient_decode_connection(connection) for connection in raw_response["data"]
            ]
            next_page = raw_response.get("next")
        else:
            if not status_ok(response.status_code):
                raise AirbyteCloudError(
                    context={
                        "workspace_id": workspace_id,
                        "request_url": response.raw_response.url,
                        "status_code": response.status_code,
                    },
                )
            assert response.connections_response is not None
            page_data = response.connections_response.data
            next_page = response.connections_response.next

        if not page_data:
            break

        matching_connections = [
            connection for connection in page_data if name_filter(connection.name)
        ]
        page_results = (
            matching_connections if remaining is None else matching_connections[:remaining]
        )
        result += page_results
        if remaining is not None:
            remaining -= len(page_results)

        if not next_page:
            break

        current_offset += len(page_data)
    return result


def list_workspaces(
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    name: str | None = None,
    name_filter: Callable[[str], bool] | None = None,
    limit: int | None = None,
) -> list[models.WorkspaceResponse]:
    """List workspaces.

    Args:
        workspace_id: Workspace context for the request.
        api_root: The API root URL.
        client_id: OAuth client ID.
        client_secret: OAuth client secret.
        bearer_token: Bearer token for authentication.
        name: Optional exact workspace name to match.
        name_filter: Optional predicate to match workspace names.
        limit: Optional maximum number of matching workspaces to return.
    """
    if name is not None and name_filter:
        raise AirbyteLibInputError(message="You can provide name or name_filter, but not both.")
    _validate_pagination_params(limit=limit)
    has_name_filter = name is not None or name_filter is not None
    name_filter = (lambda n: n == name) if name is not None else name_filter or (lambda _: True)

    airbyte_instance: airbyte_api.AirbyteAPI = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    result: list[models.WorkspaceResponse] = []
    current_offset = 0
    remaining = limit
    base_context = {"workspace_id": workspace_id, "api_root": api_root}
    while remaining is None or remaining > 0:
        page_limit = PAGE_SIZE if has_name_filter else _get_page_limit(remaining)
        try:
            response: api.ListWorkspacesResponse = airbyte_instance.workspaces.list_workspaces(
                api.ListWorkspacesRequest(
                    offset=current_offset,
                    limit=page_limit,
                ),
            )
        except SDKError as e:
            raise _wrap_sdk_error(e, base_context) from e

        if not status_ok(response.status_code):
            raise AirbyteCloudError(
                context={
                    "workspace_id": workspace_id,
                    "request_url": response.raw_response.url,
                    "status_code": response.status_code,
                },
            )

        assert response.workspaces_response is not None
        page_data = response.workspaces_response.data
        if not page_data:
            break

        matching_workspaces = [workspace for workspace in page_data if name_filter(workspace.name)]
        page_results = matching_workspaces if remaining is None else matching_workspaces[:remaining]
        result += page_results
        if remaining is not None:
            remaining -= len(page_results)

        if not response.workspaces_response.next:
            break

        current_offset += len(page_data)

    return result


def list_sources(
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    name: str | None = None,
    name_filter: Callable[[str], bool] | None = None,
    limit: int | None = None,
) -> list[models.SourceResponse]:
    """List sources."""
    if name is not None and name_filter:
        raise AirbyteLibInputError(message="You can provide name or name_filter, but not both.")
    _validate_pagination_params(limit=limit)
    name_filter = (lambda n: n == name) if name is not None else name_filter or (lambda _: True)

    _ = workspace_id  # Not used (yet)
    airbyte_instance: airbyte_api.AirbyteAPI = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    result: list[models.SourceResponse] = []
    current_offset = 0
    remaining = limit
    base_context = {"workspace_id": workspace_id, "api_root": api_root}
    while remaining is None or remaining > 0:
        try:
            response: api.ListSourcesResponse = airbyte_instance.sources.list_sources(
                api.ListSourcesRequest(
                    workspace_ids=[workspace_id],
                    offset=current_offset,
                    limit=PAGE_SIZE,
                ),
            )
        except SDKError as e:
            raise _wrap_sdk_error(e, base_context) from e

        if not status_ok(response.status_code):
            raise AirbyteCloudError(
                context={
                    "workspace_id": workspace_id,
                    "request_url": response.raw_response.url,
                    "status_code": response.status_code,
                },
            )
        assert response.sources_response is not None
        page_data = response.sources_response.data
        if not page_data:
            break

        matching_sources = [source for source in page_data if name_filter(source.name)]
        page_results = matching_sources if remaining is None else matching_sources[:remaining]
        result += page_results
        if remaining is not None:
            remaining -= len(page_results)

        if not response.sources_response.next:
            break

        current_offset += len(page_data)

    return result


def list_destinations(
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    name: str | None = None,
    name_filter: Callable[[str], bool] | None = None,
    limit: int | None = None,
) -> list[models.DestinationResponse]:
    """List destinations."""
    if name is not None and name_filter:
        raise AirbyteLibInputError(message="You can provide name or name_filter, but not both.")
    _validate_pagination_params(limit=limit)
    name_filter = (lambda n: n == name) if name is not None else name_filter or (lambda _: True)

    _ = workspace_id  # Not used (yet)
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    result: list[models.DestinationResponse] = []
    current_offset = 0
    remaining = limit
    base_context = {"workspace_id": workspace_id, "api_root": api_root}
    while remaining is None or remaining > 0:
        try:
            response = airbyte_instance.destinations.list_destinations(
                api.ListDestinationsRequest(
                    workspace_ids=[workspace_id],
                    offset=current_offset,
                    limit=PAGE_SIZE,
                ),
            )
        except SDKError as e:
            raise _wrap_sdk_error(e, base_context) from e

        if not status_ok(response.status_code):
            raise AirbyteCloudError(
                context={
                    "workspace_id": workspace_id,
                    "request_url": response.raw_response.url,
                    "status_code": response.status_code,
                },
            )
        assert response.destinations_response is not None
        page_data = response.destinations_response.data
        if not page_data:
            break

        matching_destinations = [
            destination for destination in page_data if name_filter(destination.name)
        ]
        page_results = (
            matching_destinations if remaining is None else matching_destinations[:remaining]
        )
        result += page_results
        if remaining is not None:
            remaining -= len(page_results)

        if not response.destinations_response.next:
            break

        current_offset += len(page_data)

    return result


# Get and run connections


def get_source_stream_properties(
    source_id: str,
    *,
    destination_id: str | None = None,
    ignore_cache: bool = False,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> list[models.StreamProperties]:
    """Return stream properties, optionally narrowed to a destination's supported modes."""
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.streams.get_stream_properties(
            api.GetStreamPropertiesRequest(
                source_id=source_id,
                destination_id=destination_id,
                ignore_cache=ignore_cache,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, {"source_id": source_id, "api_root": api_root}) from e
    return response.stream_properties_response or []


def get_source_stream_names(
    source_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> list[str]:
    """Discover a source's streams (bypassing the cached catalog) and return their names."""
    properties = get_source_stream_properties(
        source_id,
        ignore_cache=True,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    return [stream.stream_name for stream in properties if stream.stream_name]


def get_connection(
    connection_id: str,
    *,
    workspace_id: str | None = None,
    allow_mapper_loss: bool = True,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.ConnectionResponse:
    """Get a connection, optionally refusing fallback decoding that drops stream mappers."""
    validate_resource_id(connection_id, parameter="connection_id")
    _ = workspace_id  # Not used (yet)
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    base_context = {
        "workspace_id": workspace_id,
        "connection_id": connection_id,
        "api_root": api_root,
    }
    try:
        response = airbyte_instance.connections.get_connection(
            api.GetConnectionRequest(
                connection_id=connection_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e
    except ValueError as e:
        logger.warning(
            "Could not decode connection %s: %s. Retrying with lenient decoding.",
            connection_id,
            e,
        )
        return _lenient_decode_connection(
            _get_public_api_json(
                api_root=api_root,
                path=f"/connections/{connection_id}",
                params=None,
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            ),
            allow_mapper_loss=allow_mapper_loss,
        )

    if status_ok(response.status_code) and response.connection_response:
        return response.connection_response

    raise AirbyteMissingResourceError(
        resource_name_or_id=connection_id,
        resource_type="connection",
        log_text=response.raw_response.text,
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


def run_connection(
    workspace_id: str,
    connection_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.JobResponse:
    """Get a connection.

    If block is True, this will block until the connection is finished running.

    If raise_on_failure is True, this will raise an exception if the connection fails.
    """
    _ = workspace_id  # Not used (yet)
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.jobs.create_job(
            models.JobCreateRequest(
                connection_id=connection_id,
                job_type=models.JobTypeEnum.SYNC,
            ),
        )
    except SDKError as e:
        raise AirbyteConnectionSyncError(
            connection_id=connection_id,
            message=f"API error occurred: {e.message}",
            context={"workspace_id": workspace_id, **_get_sdk_error_context(e)},
        ) from e

    if status_ok(response.status_code) and response.job_response:
        return response.job_response

    raise AirbyteConnectionSyncError(
        connection_id=connection_id,
        context={
            "workspace_id": workspace_id,
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
        response=response,
    )


# Get job info (logs)


def get_job_logs(  # noqa: PLR0913  # Too many arguments - needed for auth flexibility
    workspace_id: str,
    connection_id: str,
    limit: int | None = 100,
    offset: int | None = None,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    order_by: str | None = None,
    job_type: str | models.JobTypeEnum | None = None,
) -> list[models.JobResponse]:
    """Get a list of jobs for a connection.

    Automatically paginates through multiple API pages when the requested
    `limit` exceeds the per-page size.

    Args:
        workspace_id: The workspace ID.
        connection_id: The connection ID.
        limit: Maximum number of jobs to return. Defaults to 100.
        offset: Number of jobs to skip from the beginning. Defaults to None (0).
        api_root: The API root URL.
        client_id: The client ID for authentication.
        client_secret: The client secret for authentication.
        bearer_token: Bearer token for authentication (alternative to client credentials).
        order_by: Field and direction to order by (e.g., "createdAt|DESC"). Defaults to None.
        job_type: Filter by job type (e.g., `sync`, `refresh`).
            If not specified, defaults to sync and reset jobs only (API default behavior).

    Returns:
        A list of JobResponse objects.
    """
    _validate_pagination_params(limit=limit)
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    result: list[models.JobResponse] = []
    current_offset = offset or 0
    remaining = limit
    base_context = {
        "workspace_id": workspace_id,
        "connection_id": connection_id,
        "api_root": api_root,
    }
    if isinstance(job_type, str):
        try:
            job_type_value = models.JobTypeEnum(job_type)
        except ValueError:
            valid_job_types = ", ".join(job_type_enum.value for job_type_enum in models.JobTypeEnum)
            raise AirbyteLibInputError(
                message=f"`job_type` must be one of: {valid_job_types}.",
                input_value=job_type,
            ) from None
    else:
        job_type_value = job_type

    while remaining is None or remaining > 0:
        page_limit = _get_page_limit(remaining)
        try:
            response: api.ListJobsResponse = airbyte_instance.jobs.list_jobs(
                api.ListJobsRequest(
                    workspace_ids=[workspace_id],
                    connection_id=connection_id,
                    limit=page_limit,
                    offset=current_offset,
                    order_by=order_by,
                    job_type=job_type_value,
                ),
            )
        except SDKError as e:
            raise _wrap_sdk_error(e, base_context) from e
        except ValueError as e:
            logger.warning(
                "Could not decode jobs for connection %s at offset %s: %s. "
                "Retrying with lenient decoding.",
                connection_id,
                current_offset,
                e,
            )
            params: dict[str, Any] = {
                "workspaceIds": workspace_id,
                "connectionId": connection_id,
                "limit": page_limit,
                "offset": current_offset,
            }
            if order_by is not None:
                params["orderBy"] = order_by
            if job_type_value is not None:
                params["jobType"] = job_type_value.value
            raw_response = _get_public_api_json(
                api_root=api_root,
                path="/jobs",
                params=params,
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            )
            page_data = [_lenient_decode_job(job) for job in raw_response["data"]]
            next_page = raw_response.get("next")
        else:
            if not status_ok(response.status_code):
                if response.status_code == HTTPStatus.NOT_FOUND:
                    raise AirbyteMissingResourceError(
                        response=response,
                        resource_type="job",
                        context={
                            **base_context,
                            "request_url": response.raw_response.url,
                            "status_code": response.status_code,
                        },
                    )
                raise AirbyteCloudError(
                    message="Failed to list jobs.",
                    response=response,
                    context={
                        **base_context,
                        "request_url": response.raw_response.url,
                        "status_code": response.status_code,
                    },
                )
            if not response.jobs_response:
                raise AirbyteCloudError(
                    message="Jobs response payload was empty.",
                    response=response,
                    context={
                        **base_context,
                        "request_url": response.raw_response.url,
                        "status_code": response.status_code,
                    },
                )

            page_data = list(response.jobs_response.data)
            next_page = response.jobs_response.next

        if not page_data:
            break

        result += page_data
        if remaining is not None:
            remaining -= len(page_data)
        current_offset += len(page_data)

        if not next_page or len(page_data) < page_limit:
            break

    return result if limit is None else result[:limit]


def get_job_info(
    job_id: int,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.JobResponse:
    """Get a job."""
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.jobs.get_job(
            api.GetJobRequest(
                job_id=job_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, {"job_id": job_id}) from e
    except ValueError as e:
        logger.warning(
            "Could not decode job %s: %s. Retrying with lenient decoding.",
            job_id,
            e,
        )
        return _lenient_decode_job(
            _get_public_api_json(
                api_root=api_root,
                path=f"/jobs/{job_id}",
                params=None,
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            )
        )

    if status_ok(response.status_code) and response.job_response:
        return response.job_response

    raise AirbyteMissingResourceError(
        resource_name_or_id=str(job_id),
        resource_type="job",
        log_text=response.raw_response.text,
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


def cancel_job(
    job_id: int,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.JobResponse:
    """Cancel a running job."""
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.jobs.cancel_job(
            api.CancelJobRequest(
                job_id=job_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if status_ok(response.status_code):
        if response.job_response:
            return response.job_response
        raise AirbyteCloudError(
            message="Job cancellation response payload was empty.",
            response=response,
            context={
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )

    if response.status_code == HTTPStatus.NOT_FOUND:
        raise AirbyteMissingResourceError(
            resource_name_or_id=str(job_id),
            resource_type="job",
            response=response,
            log_text=response.raw_response.text,
            context={
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )

    raise AirbyteCloudError(
        message="Could not cancel job.",
        response=response,
        log_text=response.raw_response.text,
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


# Create, get, and delete sources


def create_source(
    name: str,
    *,
    workspace_id: str,
    config: models.SourceConfiguration | dict[str, Any],
    definition_id: str | None = None,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.SourceResponse:
    """Create a source connector instance.

    Either `definition_id` or `config[sourceType]` must be provided.
    """
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response: api.CreateSourceResponse = airbyte_instance.sources.create_source(
            models.SourceCreateRequest(
                name=name,
                workspace_id=workspace_id,
                configuration=config,  # Speakeasy API wants a dataclass, not a dict
                definition_id=definition_id or None,  # Only used for custom sources
                secret_id=None,  # For OAuth, not yet supported
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if status_ok(response.status_code) and response.source_response:
        return response.source_response

    raise AirbyteCloudError(
        message="Could not create source.",
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
        response=response,
    )


def get_source(
    source_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.SourceResponse:
    """Get a source with its raw configuration.

    Secrets in the returned configuration are redacted by the API.
    """
    validate_resource_id(source_id, parameter="source_id")
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    base_context = {"source_id": source_id, "api_root": api_root}
    try:
        response = airbyte_instance.sources.get_source(
            api.GetSourceRequest(
                source_id=source_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e

    if status_ok(response.status_code) and response.source_response:
        raw_response: dict[str, Any] = json.loads(response.raw_response.text)
        source = response.source_response
        config = raw_response.get("configuration") or {}
        source.configuration = config  # pyrefly: ignore[bad-assignment]  # Raw config.
        return source

    raise AirbyteMissingResourceError(
        resource_name_or_id=source_id,
        resource_type="source",
        log_text=response.raw_response.text,
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


def delete_source(
    source_id: str,
    *,
    source_name: str | None = None,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    workspace_id: str | None = None,
    delete_guard: bool = True,
) -> None:
    """Delete a source.

    Args:
        source_id: The source ID to delete
        source_name: Optional source name. If not provided and the delete guard is enabled,
            the source name will be fetched from the API to perform deletion checks.
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        workspace_id: The workspace ID used in the resource URL in deletion-guard errors.
        delete_guard: If True, requires the source name to contain "delete-me" or "deleteme"
            (case insensitive) to prevent accidental deletion. Defaults to True.

    Raises:
        AirbyteDeletionGuardError: If delete_guard is True and the source name does not meet
            the safety requirements.
    """
    validate_resource_id(source_id, parameter="source_id")
    resource_workspace_id = workspace_id

    if delete_guard:
        if source_name is None:
            source_info = get_source(
                source_id=source_id,
                api_root=api_root,
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            )
            source_name = source_info.name
            if resource_workspace_id is None:
                resource_workspace_id = source_info.workspace_id

        if not _is_safe_name_to_delete(source_name):
            web_root = get_web_url_root(api_root)
            resource_url = (
                f"{web_root}/workspaces/{resource_workspace_id}/source/{source_id}"
                if resource_workspace_id is not None
                else None
            )
            raise AirbyteDeletionGuardError(
                resource_type="source",
                resource_name=source_name,
                resource_url=resource_url,
                context={
                    "source_id": source_id,
                },
            )

    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.sources.delete_source(
            api.DeleteSourceRequest(
                source_id=source_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if not status_ok(response.status_code):
        raise AirbyteCloudError(
            context={
                "source_id": source_id,
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )


def patch_source(
    source_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    name: str | None = None,
    config: models.SourceConfiguration | dict[str, Any] | None = None,
) -> models.SourceResponse:
    """Update/patch a source configuration.

    This is a destructive operation that can break existing connections if the
    configuration is changed incorrectly.

    Args:
        source_id: The ID of the source to update
        api_root: The API root URL
        client_id: Client ID for authentication
        client_secret: Client secret for authentication
        bearer_token: Bearer token for authentication (alternative to client credentials).
        name: Optional new name for the source
        config: Optional new configuration for the source

    Returns:
        Updated SourceResponse object
    """
    validate_resource_id(source_id, parameter="source_id")
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.sources.patch_source(
            api.PatchSourceRequest(
                source_id=source_id,
                source_patch_request=models.SourcePatchRequest(
                    name=name,
                    configuration=config,
                ),
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if status_ok(response.status_code) and response.source_response:
        return response.source_response

    raise AirbyteCloudError(
        message="Could not update source.",
        context={
            "source_id": source_id,
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
        response=response,
    )


# Utility function


def _get_destination_type_str(
    destination: DestinationConfiguration | dict[str, Any],
) -> str:
    if isinstance(destination, dict):
        destination_type = destination.get("destinationType")
    else:
        destination_type = getattr(destination, "DESTINATION_TYPE", None)

    if not destination_type or not isinstance(destination_type, str):
        raise AirbyteLibInputError(
            message="Could not determine destination type from configuration.",
            context={
                "destination": destination,
            },
        )

    return destination_type


# Create, get, and delete destinations


def create_destination(
    name: str,
    *,
    workspace_id: str,
    config: DestinationConfiguration | dict[str, Any],
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.DestinationResponse:
    """Get a connection."""
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    definition_id_override: str | None = None
    if _get_destination_type_str(config) == "dev-null":
        definition_id_override = DEV_NULL_DESTINATION_DEFINITION_ID
    try:
        response: api.CreateDestinationResponse = airbyte_instance.destinations.create_destination(
            models.DestinationCreateRequest(
                definition_id=definition_id_override,
                name=name,
                workspace_id=workspace_id,
                configuration=config,  # Speakeasy API wants a dataclass, not a dict
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if status_ok(response.status_code) and response.destination_response:
        return response.destination_response

    raise AirbyteCloudError(
        message="Could not create destination.",
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
        response=response,
    )


def get_destination(
    destination_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.DestinationResponse:
    """Get a destination with its configuration as the raw API dictionary.

    Secrets in the returned configuration are redacted by the API.
    """
    validate_resource_id(destination_id, parameter="destination_id")
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    base_context = {"destination_id": destination_id, "api_root": api_root}
    try:
        response = airbyte_instance.destinations.get_destination(
            api.GetDestinationRequest(
                destination_id=destination_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e

    if status_ok(response.status_code) and response.destination_response:
        raw_response: dict[str, Any] = json.loads(response.raw_response.text)
        response.destination_response.configuration = (
            raw_response.get("configuration") or {}  # pyrefly: ignore[bad-assignment]
        )
        return response.destination_response

    raise AirbyteMissingResourceError(
        resource_name_or_id=destination_id,
        resource_type="destination",
        log_text=response.raw_response.text,
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


def get_connector(
    connector_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> tuple[ConnectorType, models.SourceResponse | models.DestinationResponse]:
    """Get a connector of unknown kind, returning its kind with the API response.

    Tries the source endpoint first, then the destination endpoint. The source lookup
    falls through on a 404 or a 403, because the API hides a destination's existence
    from the source endpoint behind a 403. Raises `AirbyteMissingResourceError` when
    both lookups 404; otherwise re-raises the source lookup's error when the
    destination lookup also 403s or 404s. Other failures (401, 5xx) raise as-is.
    """
    validate_resource_id(connector_id, parameter="connector_id")
    try:
        return ConnectorType.SOURCE, get_source(
            source_id=connector_id,
            api_root=api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )
    except AirbyteCloudError as error:
        if not _is_not_found_or_forbidden(error):
            raise
        source_error = error

    try:
        return ConnectorType.DESTINATION, get_destination(
            destination_id=connector_id,
            api_root=api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )
    except AirbyteCloudError as error:
        if not _is_not_found_or_forbidden(error):
            raise
        if _status_code(source_error) == _status_code(error) == HTTPStatus.NOT_FOUND:
            raise AirbyteMissingResourceError(
                resource_name_or_id=connector_id,
                resource_type="connector",
            ) from error
        raise source_error from error


def _status_code(error: AirbyteCloudError) -> object:
    """Return the HTTP status code recorded in `error`'s context.

    An `AirbyteMissingResourceError` without a recorded status counts as a 404.
    """
    status_code = (error.context or {}).get("status_code")
    if status_code is None and isinstance(error, AirbyteMissingResourceError):
        return HTTPStatus.NOT_FOUND
    return status_code


def _is_not_found_or_forbidden(error: AirbyteCloudError) -> bool:
    """Return whether `error` is a 404 or 403, which may just mean the other connector kind.

    Checked by status code: `get_source`/`get_destination` raise
    `AirbyteMissingResourceError` for any non-success response, including 5xx.
    """
    return _status_code(error) in {HTTPStatus.NOT_FOUND, HTTPStatus.FORBIDDEN}


def get_source_definition(
    definition_id: str,
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.DefinitionResponse:
    """Get a source connector definition, including its `docker_repository` name."""
    validate_resource_id(workspace_id, parameter="workspace_id")
    validate_resource_id(definition_id, parameter="definition_id")
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    base_context = {
        "workspace_id": workspace_id,
        "definition_id": definition_id,
        "api_root": api_root,
    }
    try:
        response = airbyte_instance.source_definitions.get_source_definition(
            api.GetSourceDefinitionRequest(
                definition_id=definition_id,
                workspace_id=workspace_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e
    if status_ok(response.status_code) and response.definition_response:
        return response.definition_response

    raise AirbyteMissingResourceError(
        resource_name_or_id=definition_id,
        resource_type="source definition",
        log_text=response.raw_response.text,
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


def get_destination_definition(
    definition_id: str,
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.DefinitionResponse:
    """Get a destination connector definition, including its `docker_repository` name."""
    validate_resource_id(workspace_id, parameter="workspace_id")
    validate_resource_id(definition_id, parameter="definition_id")
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    base_context = {
        "workspace_id": workspace_id,
        "definition_id": definition_id,
        "api_root": api_root,
    }
    try:
        response = airbyte_instance.destination_definitions.get_destination_definition(
            api.GetDestinationDefinitionRequest(
                definition_id=definition_id,
                workspace_id=workspace_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, base_context) from e
    if status_ok(response.status_code) and response.definition_response:
        return response.definition_response

    raise AirbyteMissingResourceError(
        resource_name_or_id=definition_id,
        resource_type="destination definition",
        log_text=response.raw_response.text,
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


def delete_destination(
    destination_id: str,
    *,
    destination_name: str | None = None,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    workspace_id: str | None = None,
    delete_guard: bool = True,
) -> None:
    """Delete a destination.

    Args:
        destination_id: The destination ID to delete
        destination_name: Optional destination name. If not provided and the delete guard is
            enabled, the destination name will be fetched from the API to perform deletion checks.
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        workspace_id: The workspace ID used in the resource URL in deletion-guard errors.
        delete_guard: If True, requires the destination name to contain "delete-me" or "deleteme"
            (case insensitive) to prevent accidental deletion. Defaults to True.

    Raises:
        AirbyteDeletionGuardError: If delete_guard is True and the destination name does not meet
            the safety requirements.
    """
    validate_resource_id(destination_id, parameter="destination_id")
    resource_workspace_id = workspace_id

    if delete_guard:
        if destination_name is None:
            destination_info = get_destination(
                destination_id=destination_id,
                api_root=api_root,
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            )
            destination_name = destination_info.name
            if resource_workspace_id is None:
                resource_workspace_id = destination_info.workspace_id

        if not _is_safe_name_to_delete(destination_name):
            web_root = get_web_url_root(api_root)
            resource_url = (
                f"{web_root}/workspaces/{resource_workspace_id}/destination/{destination_id}"
                if resource_workspace_id is not None
                else None
            )
            raise AirbyteDeletionGuardError(
                resource_type="destination",
                resource_name=destination_name,
                resource_url=resource_url,
                context={
                    "destination_id": destination_id,
                },
            )

    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.destinations.delete_destination(
            api.DeleteDestinationRequest(
                destination_id=destination_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if not status_ok(response.status_code):
        raise AirbyteCloudError(
            context={
                "destination_id": destination_id,
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )


def patch_destination(
    destination_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    name: str | None = None,
    config: DestinationConfiguration | dict[str, Any] | None = None,
) -> models.DestinationResponse:
    """Update/patch a destination configuration.

    This is a destructive operation that can break existing connections if the
    configuration is changed incorrectly.

    Args:
        destination_id: The ID of the destination to update
        api_root: The API root URL
        client_id: Client ID for authentication
        client_secret: Client secret for authentication
        bearer_token: Bearer token for authentication (alternative to client credentials).
        name: Optional new name for the destination
        config: Optional new configuration for the destination

    Returns:
        Updated DestinationResponse object
    """
    validate_resource_id(destination_id, parameter="destination_id")
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.destinations.patch_destination(
            api.PatchDestinationRequest(
                destination_id=destination_id,
                destination_patch_request=models.DestinationPatchRequest(
                    name=name,
                    configuration=config,
                ),
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if status_ok(response.status_code) and response.destination_response:
        return response.destination_response

    raise AirbyteCloudError(
        message="Could not update destination.",
        context={
            "destination_id": destination_id,
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
        response=response,
    )


# Create and delete connections


def _default_stream_configuration(
    properties: models.StreamProperties,
) -> models.StreamConfiguration:
    """Choose the best supported mode whose cursor and key requirements are satisfied."""
    modes = properties.sync_modes or []
    has_cursor = bool(properties.source_defined_cursor_field or properties.default_cursor_field)
    has_primary_key = bool(properties.source_defined_primary_key)
    mode = models.ConnectionSyncModeEnum.FULL_REFRESH_OVERWRITE
    for candidate, valid in (
        (models.ConnectionSyncModeEnum.INCREMENTAL_DEDUPED_HISTORY, has_cursor and has_primary_key),
        (models.ConnectionSyncModeEnum.INCREMENTAL_APPEND, has_cursor),
        (models.ConnectionSyncModeEnum.FULL_REFRESH_OVERWRITE_DEDUPED, has_primary_key),
    ):
        if valid and candidate in modes:
            mode = candidate
            break
    else:
        if modes and mode not in modes:
            if models.ConnectionSyncModeEnum.FULL_REFRESH_APPEND in modes:
                return models.StreamConfiguration(
                    name=properties.stream_name or "",
                    namespace=properties.streamnamespace,
                    sync_mode=models.ConnectionSyncModeEnum.FULL_REFRESH_APPEND,
                )
            logger.warning(
                "No supported default sync mode qualifies for stream %s; using API defaults.",
                properties.stream_name,
            )
            return models.StreamConfiguration(
                name=properties.stream_name or "",
                namespace=properties.streamnamespace,
            )
    return models.StreamConfiguration(
        name=properties.stream_name or "",
        namespace=properties.streamnamespace,
        sync_mode=mode,
        cursor_field=(
            properties.default_cursor_field
            if mode
            in {
                models.ConnectionSyncModeEnum.INCREMENTAL_DEDUPED_HISTORY,
                models.ConnectionSyncModeEnum.INCREMENTAL_APPEND,
            }
            else None
        ),
        primary_key=(
            properties.source_defined_primary_key
            if mode
            in {
                models.ConnectionSyncModeEnum.INCREMENTAL_DEDUPED_HISTORY,
                models.ConnectionSyncModeEnum.FULL_REFRESH_OVERWRITE_DEDUPED,
            }
            else None
        ),
    )


def build_stream_configurations(
    stream_names: list[str],
    *,
    source_id: str,
    destination_id: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    existing_streams: list[models.StreamConfiguration] | None = None,
) -> models.StreamConfigurations:
    """Build a StreamConfigurations object from a list of stream names.

    This helper creates the proper API model structure for stream configurations.
    Used by both connection creation and updates.

    Args:
        stream_names: List of stream names to include in the configuration
        existing_streams: Current stream settings to preserve for selected names.
        source_id: Source whose cached stream properties supply new-stream defaults.
        destination_id: Destination used to narrow the supported sync modes.
        api_root: Public API root URL.
        client_id: Client ID for authentication.
        client_secret: Client secret for authentication.
        bearer_token: Bearer token for authentication.

    Returns:
        StreamConfigurations object ready for API submission
    """
    existing_streams = existing_streams or []
    properties: list[models.StreamProperties] = []
    if any(not any(stream.name == name for stream in existing_streams) for name in stream_names):
        try:
            properties = get_source_stream_properties(
                source_id,
                destination_id=destination_id,
                ignore_cache=False,
                api_root=api_root,
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            )
        except Exception:
            logger.warning(
                "Could not load stream properties; new streams will use API defaults. "
                "Review their sync modes after saving the connection."
            )
    stream_configurations: list[models.StreamConfiguration] = []
    for stream_name in stream_names:
        matching_streams = [
            copy.deepcopy(stream) for stream in existing_streams if stream.name == stream_name
        ]
        for stream in matching_streams:
            if stream.selected_fields == []:
                stream.selected_fields = None
        stream_configurations.extend(
            matching_streams
            or [
                _default_stream_configuration(stream)
                for stream in properties
                if stream.stream_name == stream_name
            ]
            or [models.StreamConfiguration(name=stream_name)]
        )
    return models.StreamConfigurations(streams=stream_configurations)


def build_connection_schedule(
    schedule_type: str,
    cron_expression: str | None = None,
) -> models.AirbyteAPIConnectionSchedule:
    """Build a connection schedule object."""
    return models.AirbyteAPIConnectionSchedule(
        schedule_type=models.ScheduleTypeEnum(schedule_type),
        cron_expression=cron_expression,
    )


def validate_namespace_settings(
    namespace_provider: Literal["source", "destination", "custom"] | None,
    custom_namespace_pattern: str | None,
) -> None:
    """Validate destination namespace settings before any API writes."""
    if namespace_provider not in {None, "source", "destination", "custom"}:
        raise AirbyteLibInputError(
            message="`namespace_provider` must be source, destination, or custom.",
        )
    if custom_namespace_pattern is not None and namespace_provider != "custom":
        raise AirbyteLibInputError(
            message="`custom_namespace_pattern` requires `namespace_provider='custom'`.",
            guidance="Pass both arguments together to set a custom destination namespace.",
        )
    if custom_namespace_pattern is not None and not custom_namespace_pattern.strip():
        raise AirbyteLibInputError(
            message="`custom_namespace_pattern` must not be empty.",
            guidance="Provide a template such as `${SOURCE_NAMESPACE}` or a fixed schema name.",
        )


def create_connection(  # noqa: PLR0913  # Too many arguments
    name: str,
    *,
    source_id: str,
    destination_id: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    workspace_id: str | None = None,
    prefix: str,
    selected_stream_names: list[str],
    namespace_provider: Literal["source", "destination", "custom"] | None = None,
    custom_namespace_pattern: str | None = None,
) -> models.ConnectionResponse:
    """Create a connection with optional destination namespace settings.

    Namespaces generally name destination schemas: datasets in BigQuery, databases in
    MySQL/ClickHouse, or path prefixes in S3. Available interpolation variables include
    `${SOURCE_NAMESPACE}` (the namespace the source reports for each stream, if any).
    Combine it with literal text, e.g. `${SOURCE_NAMESPACE}_raw`, or use a fixed schema
    name. This is independent of table prefixes and source-side stream selectors.
    A pattern requires explicit `namespace_provider='custom'`; omit both for defaults.
    """
    validate_namespace_settings(namespace_provider, custom_namespace_pattern)
    _ = workspace_id  # Not used (yet)
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    stream_configurations_obj = build_stream_configurations(
        selected_stream_names,
        source_id=source_id,
        destination_id=destination_id,
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    try:
        response = airbyte_instance.connections.create_connection(
            models.ConnectionCreateRequest(
                name=name,
                source_id=source_id,
                destination_id=destination_id,
                configurations=stream_configurations_obj,
                prefix=prefix,
                namespace_definition=(
                    models.NamespaceDefinitionEnum(
                        "custom_format" if namespace_provider == "custom" else namespace_provider
                    )
                    if namespace_provider is not None
                    else None
                ),
                namespace_format=custom_namespace_pattern,
            ),
        )
    except SDKError as e:
        base_context = {
            "source_id": source_id,
            "destination_id": destination_id,
            "selected_stream_names": selected_stream_names,
        }
        if e.status_code == HTTPStatus.BAD_REQUEST:
            raise AirbyteLibInputError(
                message=sdk_error_message(e),
                context={**base_context, **_get_sdk_error_context(e)},
            ) from e
        raise _wrap_sdk_error(e, base_context) from e
    if not status_ok(response.status_code) or response.connection_response is None:
        raise AirbyteCloudError(
            context={
                "source_id": source_id,
                "destination_id": destination_id,
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )

    return response.connection_response


def get_connection_by_name(
    workspace_id: str,
    connection_name: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.ConnectionResponse:
    """Get a connection."""
    connections = list_connections(
        workspace_id=workspace_id,
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    found: list[models.ConnectionResponse] = [
        connection for connection in connections if connection.name == connection_name
    ]
    if len(found) == 0:
        raise AirbyteMissingResourceError(
            connection_name, "connection", f"Workspace: {workspace_id}"
        )

    if len(found) > 1:
        raise AirbyteMultipleResourcesError(
            resource_type="connection",
            resource_name_or_id=connection_name,
            context={
                "workspace_id": workspace_id,
                "multiples": found,
            },
        )

    return found[0]


def _is_safe_name_to_delete(name: str) -> bool:
    """Check if a name is safe to delete.

    Requires the name to contain either "delete-me" or "deleteme" (case insensitive).
    """
    name_lower = name.lower()
    return any(
        {
            "delete-me" in name_lower,
            "deleteme" in name_lower,
        }
    )


def delete_connection(
    connection_id: str,
    connection_name: str | None = None,
    *,
    api_root: str,
    workspace_id: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    delete_guard: bool = True,
) -> None:
    """Delete a connection.

    Args:
        connection_id: The connection ID to delete
        connection_name: Optional connection name. If not provided and the delete guard is enabled,
            the connection name will be fetched from the API to perform safety checks.
        api_root: The API root URL
        workspace_id: The workspace ID
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        delete_guard: If True, requires the connection name to contain "delete-me" or "deleteme"
            (case insensitive) to prevent accidental deletion. Defaults to True.

    Raises:
        AirbyteDeletionGuardError: If delete_guard is True and the connection name does not meet
            the safety requirements.
    """
    validate_resource_id(connection_id, parameter="connection_id")
    if delete_guard:
        if connection_name is None:
            connection_info = get_connection(
                workspace_id=workspace_id,
                connection_id=connection_id,
                api_root=api_root,
                client_id=client_id,
                client_secret=client_secret,
                bearer_token=bearer_token,
            )
            connection_name = connection_info.name

        if not _is_safe_name_to_delete(connection_name):
            web_root = get_web_url_root(api_root)
            raise AirbyteDeletionGuardError(
                resource_type="connection",
                resource_name=connection_name,
                resource_url=f"{web_root}/workspaces/{workspace_id}/connections/{connection_id}",
                context={
                    "connection_id": connection_id,
                },
            )

    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    try:
        response = airbyte_instance.connections.delete_connection(
            api.DeleteConnectionRequest(
                connection_id=connection_id,
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if not status_ok(response.status_code):
        raise AirbyteCloudError(
            context={
                "connection_id": connection_id,
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )


def patch_connection(  # noqa: PLR0913  # Too many arguments
    connection_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    name: str | None = None,
    configurations: models.StreamConfigurationsInput | None = None,
    schedule: models.AirbyteAPIConnectionSchedule | None = None,
    prefix: str | None = None,
    status: str | models.ConnectionStatusEnum | None = None,
    namespace_provider: Literal["source", "destination", "custom"] | None = None,
    custom_namespace_pattern: str | None = None,
) -> models.ConnectionResponse:
    """Update/patch a connection configuration.

    This is a destructive operation that can break existing connections if the
    configuration is changed incorrectly.

    Namespaces generally name destination schemas: datasets in BigQuery, databases in
    MySQL/ClickHouse, or path prefixes in S3. Available interpolation variables include
    `${SOURCE_NAMESPACE}` (the namespace the source reports for each stream, if any).
    Combine it with literal text, e.g. `${SOURCE_NAMESPACE}_raw`, or use a fixed schema
    name. This is independent of table prefixes and source-side stream selectors.

    Args:
        connection_id: The ID of the connection to update
        api_root: The API root URL
        client_id: Client ID for authentication
        client_secret: Client secret for authentication
        bearer_token: Bearer token for authentication (alternative to client credentials).
        name: Optional new name for the connection
        configurations: Optional new stream configurations
        schedule: Optional new sync schedule
        prefix: Optional new table prefix
        namespace_provider: Destination namespace strategy; omitted preserves settings.
        custom_namespace_pattern: Custom destination template; requires explicit `custom`.
        status: Optional new connection status

    Returns:
        Updated ConnectionResponse object
    """
    validate_resource_id(connection_id, parameter="connection_id")
    validate_namespace_settings(namespace_provider, custom_namespace_pattern)
    airbyte_instance = get_airbyte_server_instance(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        api_root=api_root,
    )
    if isinstance(status, str):
        try:
            status_value = models.ConnectionStatusEnum(status)
        except ValueError:
            valid_statuses = ", ".join(
                connection_status.value for connection_status in models.ConnectionStatusEnum
            )
            raise AirbyteLibInputError(
                message=f"`status` must be one of: {valid_statuses}.",
                input_value=status,
            ) from None
    else:
        status_value = status

    try:
        response = airbyte_instance.connections.patch_connection(
            api.PatchConnectionRequest(
                connection_id=connection_id,
                connection_patch_request=models.ConnectionPatchRequest(
                    name=name,
                    configurations=configurations,
                    schedule=schedule,
                    prefix=prefix,
                    status=status_value,
                    namespace_definition=(
                        models.NamespaceDefinitionEnumNoDefault(
                            "custom_format"
                            if namespace_provider == "custom"
                            else namespace_provider
                        )
                        if namespace_provider is not None
                        else None
                    ),
                    namespace_format=custom_namespace_pattern,
                ),
            ),
        )
    except SDKError as e:
        raise _wrap_sdk_error(e, {"connection_id": connection_id}) from e

    if status_ok(response.status_code) and response.connection_response:
        return response.connection_response

    raise AirbyteCloudError(
        message="Could not update connection.",
        context={
            "connection_id": connection_id,
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
        response=response,
    )


# Functions for leveraging the Airbyte Config API (may not be supported or stable)


def validate_interval_hours(interval_hours: int) -> None:
    """Require a positive whole number of hours, without coercing other types."""
    if (
        isinstance(interval_hours, bool)
        or not isinstance(interval_hours, int)
        or interval_hours <= 0
    ):
        raise AirbyteLibInputError(
            message="`interval_hours` must be a positive whole number of hours.",
            input_value=str(interval_hours),
        )


def set_connection_interval_schedule(
    connection_id: str,
    *,
    interval_hours: int,
    api_root: str,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> dict[str, Any]:
    """Set a basic interval schedule without changing other connection settings.

    Uses the Config API because the public API only accepts manual and cron schedules.
    Resets are disabled, as for catalog updates through the same endpoint.
    """
    validate_interval_hours(interval_hours)
    return _make_config_api_request(
        path="/web_backend/connections/update",
        json={
            "connectionId": connection_id,
            "scheduleType": models.ScheduleTypeWithBasicEnum.BASIC,
            "scheduleData": {
                "basicSchedule": {"timeUnit": "hours", "units": interval_hours},
            },
            "skipReset": True,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def get_bearer_token(
    *,
    client_id: SecretString,
    client_secret: SecretString,
    api_root: str = CLOUD_API_ROOT,
    timeout: tuple[float, float] | None = None,
) -> SecretString:
    """Get a bearer token.

    https://reference.airbyte.com/reference/createaccesstoken

    """
    response = requests.post(
        url=api_root + "/applications/token",
        timeout=timeout,
        headers={
            "content-type": "application/json",
            "accept": "application/json",
            AIRBYTE_CLOUD_ANALYTIC_SOURCE_HEADER: get_cloud_api_analytic_source(),
        },
        json={
            "client_id": client_id,
            "client_secret": client_secret,
        },
    )
    if not status_ok(response.status_code):
        response.raise_for_status()

    return SecretString(response.json()["access_token"])


def _make_config_api_request(
    *,
    api_root: str,
    path: str,
    json: dict[str, Any],
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
    timeout: tuple[float, float] | None = None,
) -> dict[str, Any]:
    config_api_root = get_config_api_root(api_root, config_api_root=config_api_root)
    headers = _config_api_headers(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        timeout=timeout,
    )
    full_url = config_api_root + path
    response = requests.request(
        method="POST",
        url=full_url,
        headers=headers,
        json=json,
        timeout=timeout,
    )
    if not status_ok(response.status_code):
        try:
            response.raise_for_status()
        except requests.HTTPError as ex:
            problem = parse_cloud_error(response.status_code, decode_cloud_error_body(response))
            message = problem.message
            guidance = cloud_error_guidance(problem, for_mcp=is_mcp_mode())
            error_context = {
                "full_url": full_url,
                "config_api_root": config_api_root,
                "path": path,
                "status_code": response.status_code,
                "url": response.request.url,
                "problem_type": problem.slug,
            }
            if response.status_code == HTTPStatus.FORBIDDEN:
                raise AirbyteMissingResourceError(
                    message=message,
                    guidance=guidance,
                    context=error_context,
                ) from ex
            raise AirbyteCloudError(
                message=message,
                guidance=guidance,
                context=error_context,
            ) from ex

    if response.status_code == HTTPStatus.NO_CONTENT or not response.content:
        return {}

    return response.json()


def _config_api_headers(
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    timeout: tuple[float, float] | None = None,
) -> dict[str, str]:
    """Build Config API headers, minting a bearer token from client credentials if needed."""
    if bearer_token is None:
        if client_id is None or client_secret is None:
            raise AirbyteLibInputError(
                message="No authentication credentials provided.",
                guidance="Provide either client_id and client_secret, or bearer_token.",
            )
        bearer_token = get_bearer_token(
            client_id=client_id,
            client_secret=client_secret,
            api_root=api_root,
            timeout=timeout,
        )
    return {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {bearer_token}",
        "User-Agent": "PyAirbyte Client",
        AIRBYTE_CLOUD_ANALYTIC_SOURCE_HEADER: get_cloud_api_analytic_source(),
    }


def _get_public_api_json(
    *,
    api_root: str,
    path: str,
    params: dict[str, Any] | None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> dict[str, Any]:
    """Get raw JSON from the Public API."""
    full_url = api_root.rstrip("/") + path
    response = requests.get(
        full_url,
        headers=_config_api_headers(
            api_root=api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
            timeout=PUBLIC_API_FALLBACK_TIMEOUT_SECS,
        ),
        params=params,
        timeout=PUBLIC_API_FALLBACK_TIMEOUT_SECS,
    )
    if not status_ok(response.status_code):
        try:
            response.raise_for_status()
        except requests.HTTPError as ex:
            problem = parse_cloud_error(response.status_code, decode_cloud_error_body(response))
            message = problem.message
            guidance = cloud_error_guidance(problem, for_mcp=is_mcp_mode())
            error_context = {
                "full_url": full_url,
                "path": path,
                "status_code": response.status_code,
                "url": response.request.url,
                "problem_type": problem.slug,
            }
            if response.status_code == HTTPStatus.NOT_FOUND:
                raise AirbyteMissingResourceError(
                    message=message,
                    guidance=guidance,
                    context=error_context,
                ) from ex
            if response.status_code == HTTPStatus.FORBIDDEN:
                raise AirbyteMissingResourceError(
                    message=message,
                    guidance=guidance,
                    context=error_context,
                ) from ex
            raise AirbyteCloudError(
                message=message,
                guidance=guidance,
                context=error_context,
            ) from ex

    return response.json()


def _decode_with_unknown_status(
    raw: dict[str, Any],
    model_cls: type[_T],
    *,
    status_enum: type[Enum],
    placeholder: Enum,
) -> _T:
    """Decode an SDK model, preserving a `status` value the SDK enum doesn't define."""
    raw_status = raw.get("status")
    if isinstance(raw_status, str) and raw_status not in {status.value for status in status_enum}:
        cleaned = {**raw, "status": placeholder.value}
        decoded = airbyte_api.utils.unmarshal_json(
            json.dumps(cleaned),
            model_cls,
        )
        return replace(decoded, status=raw_status)

    return airbyte_api.utils.unmarshal_json(
        json.dumps(raw),
        model_cls,
    )


def _lenient_decode_connection(
    raw: dict[str, Any],
    *,
    allow_mapper_loss: bool = True,
) -> models.ConnectionResponse:
    """Decode a connection after dropping stream mappers and tolerating unknown status values."""
    cleaned = copy.deepcopy(raw)
    configurations = cleaned.get("configurations")
    if configurations is not None:
        for stream in configurations.get("streams") or []:
            if isinstance(stream, dict):
                if not allow_mapper_loss and stream.get("mappers"):
                    raise AirbyteCloudError(
                        message="Stream mappers could not be read safely. Nothing was changed.",
                        guidance="Change stream selection in the Airbyte Cloud UI instead.",
                    )
                stream.pop("mappers", None)

    return _decode_with_unknown_status(
        cleaned,
        models.ConnectionResponse,
        status_enum=models.ConnectionStatusEnum,
        placeholder=models.ConnectionStatusEnum.INACTIVE,
    )


def _lenient_decode_job(raw: dict[str, Any]) -> models.JobResponse:
    """Decode a job while tolerating status values unknown to the SDK."""
    return _decode_with_unknown_status(
        raw,
        models.JobResponse,
        status_enum=models.JobStatusEnum,
        placeholder=models.JobStatusEnum.RUNNING,
    )


def create_connector_deferred(  # noqa: PLR0913  # Mirrors the API surface.
    *,
    connector_type: Literal["source", "destination"],
    name: str,
    workspace_id: str,
    definition_id: str,
    config: dict[str, Any],
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> str:
    """Create a draft connector on the Config API and return its ID.

    Missing configuration stays absent until a person completes it in Airbyte Cloud.
    The response must acknowledge `isDraft: true`; a successful connection check
    promotes the saved draft so it can be used in connections.

    Redirects are not followed, since `requests` would replay the POST and could create the
    connector twice, and both the create and any token request use bounded timeouts.
    """
    config_api_root = get_config_api_root(api_root, config_api_root=config_api_root)
    path = f"/{connector_type}s/create"
    full_url = config_api_root + path
    response = requests.post(
        full_url,
        headers=_config_api_headers(
            api_root=api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
            timeout=DEFERRED_CREATE_TIMEOUT_SECS,
        ),
        json={
            "name": name,
            "workspaceId": workspace_id,
            f"{connector_type}DefinitionId": definition_id,
            "connectionConfiguration": config,
            "createAsDraft": True,
        },
        timeout=DEFERRED_CREATE_TIMEOUT_SECS,
        allow_redirects=False,
    )
    if not status_ok(response.status_code):
        raise AirbyteCloudError(
            message=f"API request failed with status {response.status_code}",
            context={
                "full_url": full_url,
                "path": path,
                "status_code": response.status_code,
            },
        )

    try:
        body = response.json()
    except requests.exceptions.JSONDecodeError:
        raise AirbyteCloudError(
            message="Cloud returned an invalid draft-create response."
        ) from None
    actor_id = body.get(f"{connector_type}Id") if isinstance(body, dict) else None
    if not isinstance(actor_id, str) or not actor_id:
        raise AirbyteCloudError(
            message="Cloud did not return the created connector ID.",
            context={"full_url": full_url, "path": path},
        )
    if body.get("isDraft") is not True:
        raise AirbyteDeferredSetupError(
            message="Cloud created the connector without acknowledging draft mode.",
            guidance=(
                "Inspect the created connector before retrying. The platform must support drafts."
            ),
            actor_id=actor_id,
        )
    return actor_id


def check_connector(  # noqa: PLR0913  # Explicit auth and timeout arguments.
    *,
    actor_id: str,
    connector_type: ConnectorType,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    workspace_id: str | None = None,
    api_root: str = CLOUD_API_ROOT,
    config_api_root: str | None = None,
    wait_timeout: int = 300,
) -> tuple[bool, str | None]:
    """Check a connector using the platform command API.

    Uses `runCheckCommand`, `getCommandStatus`, `getCheckCommandOutput`, and `cancelCommand`
    from the [Config API](https://github.com/airbytehq/airbyte-platform-internal/blob/master/oss/airbyte-api/server-api/src/main/openapi/config.yaml).
    """
    try:
        command_id = run_check_command(
            actor_id=actor_id,
            workspace_id=workspace_id,
            api_root=api_root,
            config_api_root=config_api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )
    except AirbyteCloudError as ex:
        if (ex.context or {}).get("status_code") == HTTPStatus.UNPROCESSABLE_ENTITY:
            return (
                False,
                "Connector configuration is incomplete or invalid; finish setup in Airbyte Cloud.",
            )
        raise
    start_time = time.monotonic()
    while True:
        status = get_command_status(
            command_id=command_id,
            api_root=api_root,
            config_api_root=config_api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )
        status = status["status"]
        if status not in {"pending", "running"}:
            break
        if time.monotonic() - start_time > wait_timeout:
            raise AirbyteConnectorCheckTimeoutError(
                connector_id=actor_id,
                command_id=command_id,
                timeout=wait_timeout,
            )
        time.sleep(JOB_WAIT_INTERVAL_SECS)

    if status == "cancelled":
        return False, "Check command was cancelled."

    output = get_check_command_output(
        command_id=command_id,
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    if output.get("status") == "succeeded":
        return True, None
    if output.get("status") == "failed":
        failure_reason = output.get("failureReason") or {}
        return False, failure_reason.get("externalMessage") or output.get("message")

    raise AirbyteCloudError(
        message="Check command returned an unexpected output status.",
        context={
            "actor_id": actor_id,
            "connector_type": str(connector_type),
            "command_id": command_id,
            "response": output,
        },
    )


def run_check_command(
    *,
    actor_id: str,
    workspace_id: str | None,
    command_id: str | None = None,
    api_root: str = CLOUD_API_ROOT,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> str:
    """Start an asynchronous connector check command."""
    if command_id is None:
        command_id = str(uuid.uuid4())
    request_json: dict[str, Any] = {"id": command_id, "actor_id": actor_id}
    if workspace_id is not None:
        request_json["workspace_id"] = workspace_id
    response = _make_config_api_request(
        path="/commands/run/check",
        json=request_json,
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    response_id = response.get("id")
    if not response_id:
        raise AirbyteCloudError(
            message="Check command response is missing an ID.",
            context={"actor_id": actor_id, "response": response},
        )
    return response_id


def get_check_command_output(
    *,
    command_id: str,
    with_logs: bool = False,
    api_root: str = CLOUD_API_ROOT,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> dict[str, Any]:
    """Get the output of an asynchronous connector check command."""
    return _make_config_api_request(
        path="/commands/output/check",
        json={"id": command_id, "with_logs": with_logs},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def cancel_command(
    *,
    command_id: str,
    api_root: str = CLOUD_API_ROOT,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> None:
    """Cancel an asynchronous command."""
    _make_config_api_request(
        path="/commands/cancel",
        json={"id": command_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def validate_yaml_manifest(
    manifest: Any,  # noqa: ANN401
    *,
    raise_on_error: bool = True,
) -> tuple[bool, str | None]:
    """Validate a YAML connector manifest structure.

    Performs basic client-side validation before sending to API.

    Args:
        manifest: The manifest to validate (should be a dictionary).
        raise_on_error: Whether to raise an exception on validation failure.

    Returns:
        Tuple of (is_valid, error_message)
    """
    if not isinstance(manifest, dict):
        error = "Manifest must be a dictionary"
        if raise_on_error:
            raise AirbyteLibInputError(message=error, context={"manifest": manifest})
        return False, error

    required_fields = ["version", "type"]
    missing = [f for f in required_fields if f not in manifest]
    if missing:
        error = f"Manifest missing required fields: {', '.join(missing)}"
        if raise_on_error:
            raise AirbyteLibInputError(message=error, context={"manifest": manifest})
        return False, error

    if manifest.get("type") != "DeclarativeSource":
        error = f"Manifest type must be 'DeclarativeSource', got '{manifest.get('type')}'"
        if raise_on_error:
            raise AirbyteLibInputError(message=error, context={"manifest": manifest})
        return False, error

    return True, None


def create_custom_yaml_source_definition(
    name: str,
    *,
    workspace_id: str,
    manifest: dict[str, Any],
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.DeclarativeSourceDefinitionResponse:
    """Create a custom YAML source definition."""
    validate_resource_id(workspace_id, parameter="workspace_id")
    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )

    request_body = models.CreateDeclarativeSourceDefinitionRequest(
        name=name,
        manifest=manifest,
    )
    request = api.CreateDeclarativeSourceDefinitionRequest(
        workspace_id=workspace_id,
        create_declarative_source_definition_request=request_body,
    )
    try:
        response = (
            airbyte_instance.declarative_source_definitions.create_declarative_source_definition(
                request
            )
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if response.declarative_source_definition_response is None:
        raise AirbyteCloudError(
            message="Failed to create custom YAML source definition",
            context={"name": name, "workspace_id": workspace_id},
        )
    return response.declarative_source_definition_response


def list_custom_yaml_source_definitions(
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> list[models.DeclarativeSourceDefinitionResponse]:
    """List all custom YAML source definitions in a workspace."""
    validate_resource_id(workspace_id, parameter="workspace_id")
    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )

    request = api.ListDeclarativeSourceDefinitionsRequest(
        workspace_id=workspace_id,
    )
    try:
        response = (
            airbyte_instance.declarative_source_definitions.list_declarative_source_definitions(
                request
            )
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if (
        not status_ok(response.status_code)
        or response.declarative_source_definitions_response is None
    ):
        raise AirbyteCloudError(
            message="Failed to list custom YAML source definitions",
            context={
                "workspace_id": workspace_id,
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )
    return response.declarative_source_definitions_response.data


def get_custom_yaml_source_definition(
    workspace_id: str,
    definition_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.DeclarativeSourceDefinitionResponse:
    """Get a specific custom YAML source definition."""
    validate_resource_id(workspace_id, parameter="workspace_id")
    validate_resource_id(definition_id, parameter="definition_id")
    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )

    request = api.GetDeclarativeSourceDefinitionRequest(
        workspace_id=workspace_id,
        definition_id=definition_id,
    )
    try:
        response = (
            airbyte_instance.declarative_source_definitions.get_declarative_source_definition(
                request
            )
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if (
        not status_ok(response.status_code)
        or response.declarative_source_definition_response is None
    ):
        raise AirbyteCloudError(
            message="Failed to get custom YAML source definition",
            context={
                "workspace_id": workspace_id,
                "definition_id": definition_id,
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )
    return response.declarative_source_definition_response


def update_custom_yaml_source_definition(
    workspace_id: str,
    definition_id: str,
    *,
    manifest: dict[str, Any],
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> models.DeclarativeSourceDefinitionResponse:
    """Update a custom YAML source definition."""
    validate_resource_id(workspace_id, parameter="workspace_id")
    validate_resource_id(definition_id, parameter="definition_id")
    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )

    request_body = models.UpdateDeclarativeSourceDefinitionRequest(
        manifest=manifest,
    )
    request = api.UpdateDeclarativeSourceDefinitionRequest(
        workspace_id=workspace_id,
        definition_id=definition_id,
        update_declarative_source_definition_request=request_body,
    )
    try:
        response = (
            airbyte_instance.declarative_source_definitions.update_declarative_source_definition(
                request
            )
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if (
        not status_ok(response.status_code)
        or response.declarative_source_definition_response is None
    ):
        raise AirbyteCloudError(
            message="Failed to update custom YAML source definition",
            context={
                "workspace_id": workspace_id,
                "definition_id": definition_id,
                "request_url": response.raw_response.url,
                "status_code": response.status_code,
            },
        )
    return response.declarative_source_definition_response


def delete_custom_yaml_source_definition(
    workspace_id: str,
    definition_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    delete_guard: bool = True,
) -> None:
    """Delete a custom YAML source definition.

    Args:
        workspace_id: The workspace ID
        definition_id: The definition ID to delete
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        delete_guard: If True, requires the connector name to contain "delete-me" or "deleteme"
            (case insensitive) to prevent accidental deletion. Defaults to True.

    Raises:
        AirbyteDeletionGuardError: If delete_guard is True and the connector name does not meet
            the safety requirements.
    """
    validate_resource_id(workspace_id, parameter="workspace_id")
    validate_resource_id(definition_id, parameter="definition_id")
    if delete_guard:
        definition_info = get_custom_yaml_source_definition(
            workspace_id=workspace_id,
            definition_id=definition_id,
            api_root=api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )
        connector_name = definition_info.name

        if not _is_safe_name_to_delete(definition_info.name):
            web_root = get_web_url_root(api_root)
            raise AirbyteDeletionGuardError(
                resource_type="connector",
                resource_name=connector_name,
                resource_url=f"{web_root}/workspaces/{workspace_id}/settings/source",
                context={
                    "definition_id": definition_id,
                },
            )

    # Else proceed with deletion

    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )

    request = api.DeleteDeclarativeSourceDefinitionRequest(
        workspace_id=workspace_id,
        definition_id=definition_id,
    )
    try:
        response = (
            airbyte_instance.declarative_source_definitions.delete_declarative_source_definition(
                request
            )
        )
    except SDKError as e:
        raise _wrap_sdk_error(e) from e
    if not status_ok(response.status_code):
        raise AirbyteCloudError(
            context={
                "workspace_id": workspace_id,
                "definition_id": definition_id,
                "response": response,
            },
        )


def get_connector_builder_project_for_definition_id(
    *,
    workspace_id: str,
    definition_id: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Get the connector builder project info for a declarative source definition.

    Uses the Config API endpoint:
    /v1/connector_builder_projects/get_for_definition_id

    See: https://github.com/airbytehq/airbyte-platform-internal/blob/master/oss/airbyte-api/server-api/src/main/openapi/config.yaml#L1268

    Args:
        workspace_id: The workspace ID
        definition_id: The declarative source definition ID (actorDefinitionId)
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.

    Returns:
        A dict containing 'builderProjectId' and 'workspaceId' (the workspace that
        owns the builder project, which may differ from the caller's workspace).
    """
    return _make_config_api_request(
        path="/connector_builder_projects/get_for_definition_id",
        json={
            "actorDefinitionId": definition_id,
            "workspaceId": workspace_id,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def list_connector_builder_projects(
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> list[dict[str, Any]]:
    """List connector builder projects for a workspace.

    Calls `POST /v1/connector_builder_projects/list`.
    """
    response = _make_config_api_request(
        path="/connector_builder_projects/list",
        json={"workspaceId": workspace_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    return response["projects"]


def get_connector_builder_project(
    *,
    workspace_id: str,
    builder_project_id: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
    version: int | None = None,
) -> dict[str, Any]:
    """Get a connector builder project, including the draft manifest if one exists.

    Uses the Config API endpoint:
    /v1/connector_builder_projects/get_with_manifest

    See: https://github.com/airbytehq/airbyte-platform-internal/blob/master/oss/airbyte-api/server-api/src/main/openapi/config.yaml#L1253

    Args:
        workspace_id: The workspace ID
        builder_project_id: The connector builder project ID
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.
        version: Optional published manifest version. When set, `declarativeManifest`
            holds that published version instead of the draft.

    Returns:
        A dictionary containing the builder project details. Key fields include:
        - builderProject: The project metadata (name, hasDraft, etc.)
        - declarativeManifest: The draft manifest data (if hasDraft is True),
          which contains a 'manifest' field with the actual YAML manifest dict.
    """
    request_body: dict[str, Any] = {
        "workspaceId": workspace_id,
        "builderProjectId": builder_project_id,
    }
    if version is not None:
        request_body["version"] = version
    return _make_config_api_request(
        path="/connector_builder_projects/get_with_manifest",
        json=request_body,
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def list_declarative_manifest_versions(
    *,
    workspace_id: str,
    source_definition_id: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> list[dict[str, Any]]:
    """List the published manifest versions of a declarative custom source definition.

    Calls `POST /v1/declarative_source_definitions/list_manifests`. Each item has `version`,
    `isActive` and `description`, but not the manifest.
    """
    response = _make_config_api_request(
        path="/declarative_source_definitions/list_manifests",
        json={
            "workspaceId": workspace_id,
            "sourceDefinitionId": source_definition_id,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    return response.get("manifestVersions") or []


def update_connector_builder_project(  # noqa: PLR0913
    *,
    workspace_id: str,
    builder_project_id: str,
    name: str,
    draft_manifest: dict[str, Any] | None,
    components_file_content: str | None,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> None:
    """Update a connector builder project name and preserve its optional draft content.

    The Config API replaces the draft manifest and components file with the values in
    `builderProject`, so these fields are included only when not None to avoid wiping
    existing content.
    """
    builder_project: dict[str, Any] = {"name": name}
    if draft_manifest is not None:
        builder_project["draftManifest"] = draft_manifest
    if components_file_content is not None:
        builder_project["componentsFileContent"] = components_file_content

    _make_config_api_request(
        path="/connector_builder_projects/update",
        json={
            "workspaceId": workspace_id,
            "builderProjectId": builder_project_id,
            "builderProject": builder_project,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def update_connector_builder_project_testing_values(  # noqa: PLR0913
    *,
    workspace_id: str,
    builder_project_id: str,
    testing_values: dict[str, Any],
    spec: dict[str, Any],
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Update the testing values for a connector builder project.

    This call replaces the entire testing values object stored for the project.
    Any keys not included in `testing_values` will be removed.

    Uses the Config API endpoint:
    /v1/connector_builder_projects/update_testing_values

    Args:
        workspace_id: The workspace ID
        builder_project_id: The connector builder project ID
        testing_values: The testing values (config blob) to persist. This replaces
            any existing testing values entirely.
        spec: The connection JSON schema, with `airbyte_secret` annotations (not a
            connector-spec object wrapping it in `connectionSpecification`).
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.

    Returns:
        The updated testing values from the API response
    """
    return _make_config_api_request(
        path="/connector_builder_projects/update_testing_values",
        json={
            "workspaceId": workspace_id,
            "builderProjectId": builder_project_id,
            "testingValues": testing_values,
            "spec": spec,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def create_connector_builder_project(
    *,
    workspace_id: str,
    name: str,
    draft_manifest: dict[str, Any] | None,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> str:
    """Create an unpublished connector builder project and return its ID.

    Calls `POST /v1/connector_builder_projects/create`.
    """
    builder_project: dict[str, Any] = {"name": name}
    if draft_manifest is not None:
        builder_project["draftManifest"] = draft_manifest

    response = _make_config_api_request(
        path="/connector_builder_projects/create",
        json={"workspaceId": workspace_id, "builderProject": builder_project},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    builder_project_id = response.get("builderProjectId")
    if not isinstance(builder_project_id, str):
        raise AirbyteCloudError(
            message="Connector builder project API returned an unexpected response.",
            context={"workspace_id": workspace_id},
        )
    return builder_project_id


def read_connector_builder_project_stream(  # noqa: PLR0913
    *,
    workspace_id: str,
    builder_project_id: str,
    manifest: dict[str, Any],
    stream_name: str,
    record_limit: int,
    page_limit: int,
    slice_limit: int,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
    timeout_seconds: float | None = None,
) -> dict[str, Any]:
    """Run a test read of one stream on Airbyte Cloud, using the project's testing values.

    Calls `POST /v1/connector_builder_projects/read_stream`. `timeout_seconds` bounds the HTTP
    request only; it doesn't cancel the read on the Cloud side.
    """
    return _make_config_api_request(
        path="/connector_builder_projects/read_stream",
        json={
            "workspaceId": workspace_id,
            "builderProjectId": builder_project_id,
            "manifest": manifest,
            "streamName": stream_name,
            "recordLimit": record_limit,
            "pageLimit": page_limit,
            "sliceLimit": slice_limit,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        timeout=None if timeout_seconds is None else (timeout_seconds, timeout_seconds),
    )


def full_resolve_connector_builder_project_manifest(  # noqa: PLR0913
    *,
    workspace_id: str,
    builder_project_id: str,
    manifest: dict[str, Any],
    stream_limit: int,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Resolve a manifest, including dynamic streams, using the project's testing values.

    Calls `POST /v1/connector_builder_projects/full_resolve` and returns the resolved manifest.
    """
    response = _make_config_api_request(
        path="/connector_builder_projects/full_resolve",
        json={
            "workspaceId": workspace_id,
            "builderProjectId": builder_project_id,
            "manifest": manifest,
            "streamLimit": stream_limit,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    resolved_manifest = response.get("manifest")
    if not isinstance(resolved_manifest, dict):
        raise AirbyteCloudError(
            message="Connector builder resolve API returned an unexpected response.",
            context={"workspace_id": workspace_id, "builder_project_id": builder_project_id},
        )
    return resolved_manifest


def publish_connector_builder_project(  # noqa: PLR0913
    *,
    workspace_id: str,
    builder_project_id: str,
    name: str,
    manifest: dict[str, Any],
    spec: dict[str, Any],
    description: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> str:
    """Publish a connector builder project as version 1 of a new custom source definition.

    Calls `POST /v1/connector_builder_projects/publish`, which also clears the project's
    draft, and returns the new source definition ID.
    """
    response = _make_config_api_request(
        path="/connector_builder_projects/publish",
        json={
            "workspaceId": workspace_id,
            "builderProjectId": builder_project_id,
            "name": name,
            "initialDeclarativeManifest": {
                "manifest": manifest,
                "spec": spec,
                "version": 1,
                "description": description,
            },
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    source_definition_id = response.get("sourceDefinitionId")
    if not isinstance(source_definition_id, str):
        raise AirbyteCloudError(
            message="Connector builder publish API returned an unexpected response.",
            context={"workspace_id": workspace_id, "builder_project_id": builder_project_id},
        )
    return source_definition_id


def create_declarative_manifest_version(  # noqa: PLR0913
    *,
    workspace_id: str,
    source_definition_id: str,
    manifest: dict[str, Any],
    spec: dict[str, Any],
    version: int,
    description: str,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> None:
    """Publish a manifest as a new active version of a declarative custom source definition.

    Calls `POST /v1/declarative_source_definitions/create_manifest`, which also deletes the
    definition's Connector Builder draft.
    """
    _make_config_api_request(
        path="/declarative_source_definitions/create_manifest",
        json={
            "workspaceId": workspace_id,
            "sourceDefinitionId": source_definition_id,
            "setAsActiveManifest": True,
            "declarativeManifest": {
                "manifest": manifest,
                "spec": spec,
                "version": version,
                "description": description,
            },
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


# Organization and workspace listing


def list_organizations_for_user(
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> list[models.OrganizationResponse]:
    """List all organizations accessible to the current user.

    Uses the public API endpoint: GET /organizations

    Args:
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).

    Returns:
        List of OrganizationResponse objects containing organization_id, organization_name, email
    """
    airbyte_instance = get_airbyte_server_instance(
        api_root=api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    try:
        response = airbyte_instance.organizations.list_organizations_for_user()
    except SDKError as e:
        raise _wrap_sdk_error(e) from e

    if status_ok(response.status_code) and response.organizations_response:
        return response.organizations_response.data

    raise AirbyteCloudError(
        message="Failed to list organizations for user.",
        context={
            "request_url": response.raw_response.url,
            "status_code": response.status_code,
        },
    )


def list_organizations_for_user_id(
    user_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
    name_contains: str | None = None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """List organizations the given user is a member of.

    Uses the Config API endpoint: POST /v1/organizations/list_by_user_id

    Unlike the public `GET /organizations` endpoint, this endpoint supports
    server-side name filtering and pagination.

    Args:
        user_id: The Airbyte user ID to list organizations for
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.
        name_contains: Optional substring filter for organization names (server-side)
        limit: Optional maximum number of organizations to return

    Returns:
        List of organization dictionaries containing organizationId, organizationName, email, etc.
    """
    _validate_pagination_params(limit=limit)
    result: list[dict[str, Any]] = []
    page_size = PAGE_SIZE

    payload: dict[str, Any] = {
        "userId": user_id,
        "pagination": {
            "pageSize": page_size,
            "rowOffset": 0,
        },
    }
    if name_contains is not None:
        payload["nameContains"] = name_contains

    while True:
        json_result = _make_config_api_request(
            path="/organizations/list_by_user_id",
            json={
                **payload,
                "pagination": payload["pagination"].copy(),
            },
            api_root=api_root,
            config_api_root=config_api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )

        if not isinstance(json_result, dict):
            raise AirbyteCloudError(
                message="The organizations API returned an unexpected response.",
                context={"response": json_result},
            )
        organizations = json_result.get("organizations", [])
        if not isinstance(organizations, list):
            raise AirbyteCloudError(
                message="The organizations API returned an unexpected response.",
                context={"response": json_result},
            )

        if not organizations:
            break

        result.extend(organizations)

        if limit is not None and len(result) >= limit:
            return result[:limit]

        if len(organizations) < page_size:
            break

        payload["pagination"]["rowOffset"] += page_size

    return result


def list_workspaces_in_organization(
    organization_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
    name_contains: str | None = None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """List workspaces within a specific organization.

    Uses the Config API endpoint: POST /v1/workspaces/list_by_organization_id

    Args:
        organization_id: The organization ID to list workspaces for
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.
        name_contains: Optional substring filter for workspace names (server-side)
        limit: Optional maximum number of workspaces to return

    Returns:
        List of workspace dictionaries containing workspaceId, organizationId, name, slug, etc.
    """
    _validate_pagination_params(limit=limit)
    result: list[dict[str, Any]] = []
    page_size = 100

    # Build base payload
    payload: dict[str, Any] = {
        "organizationId": organization_id,
        "pagination": {
            "pageSize": page_size,
            "rowOffset": 0,
        },
    }
    if name_contains:
        payload["nameContains"] = name_contains

    # Fetch pages until we have all results or reach the limit
    while True:
        json_result = _make_config_api_request(
            path="/workspaces/list_by_organization_id",
            json=payload,
            api_root=api_root,
            config_api_root=config_api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )

        workspaces = json_result.get("workspaces", [])

        # If no results returned, we've exhausted all pages
        if not workspaces:
            break

        result.extend(workspaces)

        # Check if we've reached the limit
        if limit is not None and len(result) >= limit:
            return result[:limit]

        # If we got fewer results than page_size, this was the last page
        if len(workspaces) < page_size:
            break

        # Bump offset for next iteration
        payload["pagination"]["rowOffset"] += page_size

    return result


def list_workspaces_by_user(  # noqa: PLR0913  # Mirrors list_workspaces_in_organization.
    user_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
    name_contains: str | None = None,
    name_filter: Callable[[str], bool] | None = None,
    limit: int | None = None,
    page_size: int = 100,
) -> list[dict[str, Any]]:
    """List workspaces visible to a user.

    Uses the Config API endpoint: POST /v1/workspaces/list_by_user_id

    Args:
        user_id: The Airbyte user ID to list workspaces for
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.
        name_contains: Optional substring filter for workspace names (server-side)
        name_filter: Optional predicate to filter workspace names (client-side)
        limit: Optional maximum number of workspaces to return
        page_size: Number of workspaces to request per page

    Returns:
        List of workspace dictionaries containing workspaceId, organizationId, name, etc.
    """
    _validate_pagination_params(limit=limit)
    result: list[dict[str, Any]] = []

    payload: dict[str, Any] = {
        "userId": user_id,
        "pagination": {
            "pageSize": page_size,
            "rowOffset": 0,
        },
    }
    if name_contains is not None:
        payload["nameContains"] = name_contains

    while True:
        json_result = _make_config_api_request(
            path="/workspaces/list_by_user_id",
            json={
                **payload,
                "pagination": payload["pagination"].copy(),
            },
            api_root=api_root,
            config_api_root=config_api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )

        workspaces = json_result.get("workspaces", [])

        if not workspaces:
            break

        matches = [
            workspace
            for workspace in workspaces
            if name_filter is None or name_filter(workspace.get("name", ""))
        ]
        result.extend(matches)

        if limit is not None and len(result) >= limit:
            return result[:limit]

        if len(workspaces) < page_size:
            break

        payload["pagination"]["rowOffset"] += page_size

    return result


def get_workspace_organization_info(
    workspace_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
    timeout: tuple[float, float] | None = None,
) -> dict[str, Any]:
    """Get organization info for a workspace.

    Uses the Config API endpoint: POST /v1/workspaces/get_organization_info

    This is an efficient O(1) lookup that directly retrieves the organization
    info for a workspace without needing to iterate through all organizations.

    Args:
        workspace_id: The workspace ID to look up
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.
        timeout: Optional connect and read timeout for the request.

    Returns:
        Dictionary containing organization info:
        - organizationId: The organization ID
        - organizationName: The organization name
        - sso: Whether SSO is enabled
        - billing: Billing information (optional)
    """
    result = _make_config_api_request(
        path="/workspaces/get_organization_info",
        json={"workspaceId": workspace_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        timeout=timeout,
    )
    if isinstance(result, dict):
        return result
    raise AirbyteCloudError(
        message="The workspace API returned an unexpected response.",
        context={"response": result},
    )


def get_connection_state(
    connection_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Get the state for a connection.

    Uses the Config API endpoint: POST /v1/state/get

    Args:
        connection_id: The connection ID to get state for
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.

    Returns:
        Dictionary containing the connection state.
    """
    return _make_config_api_request(
        path="/state/get",
        json={"connectionId": connection_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def replace_connection_state(
    connection_id: str,
    connection_state_dict: dict[str, Any],
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Replace the state for a connection.

    Uses the Config API endpoint: POST /v1/state/create_or_update_safe

    Returns HTTP 423 if a sync is currently running, preventing state
    corruption from concurrent modifications.

    Important: This endpoint replaces the ENTIRE connection state. It does not
    perform per-stream deduplication or merging on the backend. Callers that need
    to update a single stream must first fetch the current state, merge the desired
    stream change into the full state object, and then send the complete state back.
    See `CloudConnection.set_stream_state()` for this fetch-modify-push pattern.

    The provided `connection_id` is injected into both the outer request
    wrapper and the inner `connection_state` payload to ensure consistency.

    Args:
        connection_id: The connection ID to update state for.
        connection_state_dict: The full ConnectionState dict to set. Must include:
            - stateType: "global", "stream", or "legacy"
            - One of: state (legacy), streamState (stream), globalState (global)
            All streams must be included; any stream omitted will have its state dropped.
        api_root: The API root URL.
        client_id: OAuth client ID.
        client_secret: OAuth client secret.
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.

    Returns:
        Dictionary containing the updated ConnectionState object.
    """
    try:
        return _make_config_api_request(
            path="/state/create_or_update_safe",
            json={
                "connectionId": connection_id,
                "connectionState": {
                    **connection_state_dict,
                    "connectionId": connection_id,
                },
            },
            api_root=api_root,
            config_api_root=config_api_root,
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )
    except AirbyteCloudError as ex:
        if ex.context and ex.context.get("status_code") == HTTPStatus.LOCKED:
            raise AirbyteConnectionSyncActiveError(
                message="Cannot update connection state while a sync is running.",
                connection_id=connection_id,
                guidance="Wait for the current sync to complete before updating state.",
            ) from ex
        raise


def get_connection_catalog(
    connection_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Get the configured catalog for a connection.

    Uses the Config API endpoint: POST /v1/web_backend/connections/get

    This returns the full connection info including the syncCatalog field,
    which contains the configured catalog with full stream schemas.

    Args:
        connection_id: The connection ID to get catalog for
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.

    Returns:
        Dictionary containing the connection info with syncCatalog.
    """
    return _make_config_api_request(
        path="/web_backend/connections/get",
        json={"connectionId": connection_id, "withRefreshedCatalog": False},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def run_source_discover_command(
    source_id: str,
    discover_request_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Start a source discover command.

    Uses the Config API endpoint: POST /v1/commands/run/discover.
    """
    return _make_config_api_request(
        path="/commands/run/discover",
        json={"id": discover_request_id, "actor_id": source_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def get_command_status(
    command_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Get the status of a Config API command."""
    return _make_config_api_request(
        path="/commands/status",
        json={"id": command_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def get_discover_command_output(
    command_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Get the output of a completed source discover command."""
    return _make_config_api_request(
        path="/commands/output/discover",
        json={"id": command_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def get_most_recent_source_catalog(
    source_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Get the most recent saved source catalog."""
    return _make_config_api_request(
        path="/sources/most_recent_source_actor_catalog",
        json={"sourceId": source_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def get_catalog_diff(
    current_catalog_id: str,
    new_catalog_id: str,
    *,
    api_root: str,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    connection_id: str | None = None,
    config_api_root: str | None = None,
) -> dict[str, Any]:
    """Compare two source catalogs without persisting changes to a connection."""
    request_body: dict[str, Any] = {
        "current_catalog_id": current_catalog_id,
        "new_catalog_id": new_catalog_id,
        "persist_changes": False,
    }
    if connection_id is not None:
        request_body["connection_id"] = connection_id
    return _make_config_api_request(
        path="/catalogs/diff",
        json=request_body,
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def replace_connection_catalog(  # noqa: PLR0913
    connection_id: str,
    configured_catalog_dict: dict[str, Any],
    *,
    api_root: str,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    skip_reset: bool = True,
    source_catalog_id: str | None = None,
) -> dict[str, Any]:
    """Replace the configured catalog for a connection.

    Uses the Config API endpoint: POST /v1/web_backend/connections/update

    This is a patch-style update that replaces the connection's entire syncCatalog
    with the provided catalog. All other connection settings remain unchanged.

    Args:
        connection_id: The connection ID to update catalog for.
        configured_catalog_dict: The configured catalog dict (`{"streams": [...]}`) to set.
        api_root: The API root URL.
        client_id: OAuth client ID.
        client_secret: OAuth client secret.
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.
        skip_reset: Whether to skip the platform reset of changed streams.
        source_catalog_id: Optional source catalog ID associated with the update.

    Returns:
        Dictionary containing the updated WebBackendConnectionRead response.
    """
    request_body: dict[str, Any] = {
        "connectionId": connection_id,
        "syncCatalog": configured_catalog_dict,
        # Resets are destructive and cause customer-side data outage.
        # If a reset is desired, caller will need to decide & manage.
        "skipReset": skip_reset,
    }
    if source_catalog_id is not None:
        request_body["sourceCatalogId"] = source_catalog_id

    return _make_config_api_request(
        path="/web_backend/connections/update",
        json=request_body,
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )


def get_organization_info(
    organization_id: str,
    *,
    api_root: str,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> dict[str, Any]:
    """Get organization info including billing status.

    Uses the Config API endpoint: POST /v1/organizations/get_organization_info

    Args:
        organization_id: The organization ID to look up
        api_root: The API root URL
        client_id: OAuth client ID
        client_secret: OAuth client secret
        bearer_token: Bearer token for authentication (alternative to client credentials).
        config_api_root: Optional explicit Config API root URL.

    Returns:
        Dictionary containing organization info:
        - organizationId: The organization ID
        - organizationName: The organization name
        - sso: Whether SSO is enabled
        - billing: Billing information (optional, contains paymentStatus, subscriptionStatus, etc.)
    """
    result = _make_config_api_request(
        path="/organizations/get_organization_info",
        json={"organizationId": organization_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    if isinstance(result, dict):
        return result
    raise AirbyteCloudError(
        message="The organization API returned an unexpected response.",
        context={"response": result},
    )


def get_user_id_from_bearer_token(bearer_token: SecretString) -> str:
    """Extract the authentication user ID from a bearer token."""
    token_parts = str(bearer_token).split(".")
    if len(token_parts) != JWT_PART_COUNT:
        raise AirbyteLibInputError(
            message="The bearer token is not a valid JWT.",
            guidance="Provide a valid bearer token.",
        )

    try:
        payload = json.loads(
            base64.urlsafe_b64decode(
                token_parts[1] + "=" * (-len(token_parts[1]) % 4),
            ).decode("utf-8")
        )
    except (UnicodeDecodeError, ValueError) as error:
        raise AirbyteLibInputError(
            message="The bearer token payload could not be decoded.",
            guidance="Provide a valid bearer token.",
        ) from error

    user_id = payload.get("user_id") if isinstance(payload, dict) else None
    if not isinstance(user_id, str) or not user_id:
        user_id = payload.get("sub") if isinstance(payload, dict) else None
    if not isinstance(user_id, str) or not user_id:
        raise AirbyteLibInputError(
            message="The bearer token does not contain a user_id or sub claim.",
            guidance="Provide a bearer token issued for an Airbyte user.",
        )
    return user_id


def get_user_by_auth_id(
    auth_user_id: str,
    *,
    api_root: str,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
    timeout: tuple[float, float] | None = None,
) -> dict[str, Any]:
    """Get an Airbyte user by the authentication provider user ID."""
    result = _make_config_api_request(
        path="/users/get_by_auth_id",
        json={
            "authUserId": auth_user_id,
            "authProvider": "keycloak",
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        timeout=timeout,
    )
    if isinstance(result, dict):
        return result

    raise AirbyteCloudError(
        message="The user API returned an unexpected response.",
        context={"response": result},
    )


def update_user_default_workspace(
    user_id: str,
    workspace_id: str,
    *,
    api_root: str,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> dict[str, Any]:
    """Update an Airbyte user's stored default workspace.

    Uses the Config API endpoint: POST /v1/users/update
    """
    result = _make_config_api_request(
        path="/users/update",
        json={
            "userId": user_id,
            "defaultWorkspaceId": workspace_id,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    if isinstance(result, dict):
        return result

    raise AirbyteCloudError(
        message="The user API returned an unexpected response.",
        context={"response": result},
    )


def get_workspace_config_api(
    workspace_id: str,
    *,
    api_root: str,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> dict[str, Any]:
    """Get a workspace record via the Config API, including tombstoned rows.

    Uses the Config API endpoint: POST /v1/workspaces/get

    Tombstoned rows are requested explicitly so callers can distinguish a
    deleted workspace from one that was never found.
    """
    result = _make_config_api_request(
        path="/workspaces/get",
        json={
            "workspaceId": workspace_id,
            "includeTombstone": True,
        },
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    if isinstance(result, dict):
        return result

    raise AirbyteCloudError(
        message="The workspace API returned an unexpected response.",
        context={"response": result},
    )


def list_permissions_for_user(
    user_id: str,
    *,
    api_root: str,
    config_api_root: str | None = None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> list[dict[str, Any]]:
    """List permissions granted to an Airbyte user."""
    result = _make_config_api_request(
        path="/permissions/list_by_user",
        json={"userId": user_id},
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    if isinstance(result, list):
        return result

    permissions = result.get("permissions") if isinstance(result, dict) else None
    if isinstance(permissions, list):
        return permissions

    raise AirbyteCloudError(
        message="The permissions API returned an unexpected response.",
        context={"response": result},
    )


# Billing status constants (using tuples for safe `in` checks with unhashable types)
LOCKED_PAYMENT_STATUSES: tuple[str, ...] = ("disabled", "locked")
LOCKED_SUBSCRIPTION_STATUSES: tuple[str, ...] = ("unsubscribed",)


def is_account_locked(
    payment_status: str | None,
    subscription_status: str | None,
) -> bool:
    """Determine if an account is locked based on billing status.

    An account is considered locked if either:
    - payment_status is 'disabled' or 'locked'
    - subscription_status is 'unsubscribed'

    Returns False if billing info is unavailable (both statuses are None),
    as we default to assuming the account is not locked unless we have
    affirmative evidence of a locked state.

    Args:
        payment_status: Payment status string (e.g., 'okay', 'disabled', 'locked')
        subscription_status: Subscription status string (e.g., 'subscribed', 'unsubscribed')

    Returns:
        True if the account is locked, False otherwise.
    """
    return (payment_status in LOCKED_PAYMENT_STATUSES) or (
        subscription_status in LOCKED_SUBSCRIPTION_STATUSES
    )
