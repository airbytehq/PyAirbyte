# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
from __future__ import annotations

import os
from collections.abc import Callable
from types import SimpleNamespace
from typing import NoReturn
from unittest.mock import MagicMock

import pytest
import requests
from airbyte_api import models
from fastmcp import Context
from fastmcp.server.auth import AccessToken

from airbyte import constants
from airbyte._util import api_util
from airbyte.cloud import _credentials as cloud_credentials
from airbyte.cloud.client import CloudClient
from airbyte.cloud.connectors import (
    CloudDestination,
    CloudSource,
    ConnectorFeature,
    ConnectorType,
    CustomCloudSourceDefinition,
)
from airbyte._direct_connectors.models import (
    ConnectorEnablement,
    _SQL_PASSTHROUGH_DESTINATION_DEFINITION_IDS,
)
from airbyte.cloud.models import (
    CloudDestinationInfo,
    CloudCustomSourceDefinitionInfo,
    OrganizationFeature,
    CloudSourceInfo,
    CloudWorkspaceInfo,
    WorkspacePrivilegeScope,
)
from airbyte.cloud import organizations as cloud_organizations
from airbyte.cloud.organizations import CloudOrganization
from airbyte.cloud import workspaces as cloud_workspaces
from airbyte.cloud.workspaces import CloudWorkspace
from airbyte.exceptions import (
    AirbyteCloudApiError,
    AirbyteCloudError,
    AirbyteConnectorValidationFailedError,
    AirbyteMissingResourceError,
    AirbyteLibInputError,
)
from airbyte.mcp import cloud as mcp_cloud
from airbyte.mcp import _tool_utils as mcp_tool_utils
from airbyte.mcp.server import app as mcp_app
from airbyte.secrets.base import SecretString


def _raise(error: Exception) -> Callable[..., NoReturn]:
    def _raiser(*_args: object, **_kwargs: object) -> NoReturn:
        raise error

    return _raiser


def _stub_organization_features(
    monkeypatch: pytest.MonkeyPatch, *, enabled: bool = False
) -> None:
    """Answer organization feature flags without touching the Context layer API."""
    monkeypatch.setattr(
        cloud_organizations.deployment, "is_agents_api_available", lambda **_: enabled
    )


def _patch_workspace_discovery(
    monkeypatch: pytest.MonkeyPatch,
    *,
    permissions: list[dict[str, object]] | None = None,
    parent_organization_id: str | None = None,
    org_scoped_result: list[dict[str, object]] | None = None,
) -> dict[str, object]:
    captured: dict[str, object] = {}

    monkeypatch.setattr(
        api_util,
        "get_user_id_from_bearer_token",
        lambda _: "auth-user-id",
    )
    monkeypatch.setattr(
        api_util,
        "get_user_by_auth_id",
        lambda *_, **__: {"userId": "user-id"},
    )
    monkeypatch.setattr(
        api_util,
        "list_permissions_for_user",
        lambda *_, **__: permissions or [],
    )

    def fake_get_workspace_organization_info(**_: object) -> dict[str, object]:
        if parent_organization_id is None:
            pytest.fail("workspace parent lookup should not be called")
        return {"organizationId": parent_organization_id}

    monkeypatch.setattr(
        api_util,
        "get_workspace_organization_info",
        fake_get_workspace_organization_info,
    )
    monkeypatch.setattr(
        api_util,
        "list_workspaces",
        lambda **_: pytest.fail("cross-organization lookup should not be called"),
    )

    def fake_list_workspaces_in_organization(
        **kwargs: object,
    ) -> list[dict[str, object]]:
        captured.update(kwargs)
        return org_scoped_result if org_scoped_result is not None else []

    monkeypatch.setattr(
        api_util,
        "list_workspaces_in_organization",
        fake_list_workspaces_in_organization,
    )
    return captured


def test_airbyte_credentials_from_auth_uses_pyairbyte_secret_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secrets = {
        constants.CLOUD_BEARER_TOKEN_ENV_VAR: SecretString("test-bearer-token"),
        constants.CLOUD_WORKSPACE_ID_ENV_VAR: SecretString("test-workspace-id"),
    }

    def fake_try_get_secret(
        secret_name: str,
        /,
        *,
        default: str | SecretString | None = None,
        **_: object,
    ) -> SecretString | str | None:
        return secrets.get(secret_name, default)

    monkeypatch.setattr(cloud_credentials, "try_get_secret", fake_try_get_secret)

    credentials = cloud_credentials._AirbyteCredentials.from_auth(env_vars=True)

    assert credentials.bearer_token == "test-bearer-token"
    assert credentials.workspace_id == "test-workspace-id"


def test_airbyte_credentials_from_auth_defaults_to_env_var_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secrets = {
        constants.CLOUD_BEARER_TOKEN_ENV_VAR: SecretString("test-bearer-token"),
    }

    def fake_try_get_secret(
        secret_name: str,
        /,
        *,
        default: str | SecretString | None = None,
        **_: object,
    ) -> SecretString | str | None:
        return secrets.get(secret_name, default)

    monkeypatch.setattr(cloud_credentials, "try_get_secret", fake_try_get_secret)

    credentials = cloud_credentials._AirbyteCredentials.from_auth()

    assert credentials.bearer_token == "test-bearer-token"


def test_airbyte_credentials_from_auth_ignores_legacy_api_root_env_vars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    legacy_public_api_root_env_var = "AIRBYTE_API_ROOT"
    legacy_config_api_root_env_var = "AIRBYTE_CONFIG_API_ROOT"
    for env_var in (
        constants.CLOUD_API_ROOT_ENV_VAR,
        constants.CLOUD_CONFIG_API_ROOT_ENV_VAR,
        constants.CLOUD_BEARER_TOKEN_ENV_VAR,
        constants.CLOUD_CLIENT_ID_ENV_VAR,
        constants.CLOUD_CLIENT_SECRET_ENV_VAR,
        cloud_credentials.BEARER_TOKEN_ENV_VAR,
        cloud_credentials.CLIENT_ID_ENV_VAR,
        cloud_credentials.CLIENT_SECRET_ENV_VAR,
    ):
        monkeypatch.delenv(env_var, raising=False)
    monkeypatch.setenv(constants.CLOUD_BEARER_TOKEN_ENV_VAR, "test-bearer-token")
    monkeypatch.setenv(
        legacy_public_api_root_env_var, "http://legacy.example.com/api/public/v1"
    )
    monkeypatch.setenv(
        legacy_config_api_root_env_var, "http://legacy.example.com/api/v1"
    )

    def fake_try_get_secret(
        secret_name: str,
        /,
        *,
        default: str | SecretString | None = None,
        **_: object,
    ) -> SecretString | str | None:
        return os.environ.get(secret_name, default)

    monkeypatch.setattr(cloud_credentials, "try_get_secret", fake_try_get_secret)

    credentials = cloud_credentials._AirbyteCredentials.from_auth(env_vars=True)

    assert credentials.public_api_root == constants.CLOUD_API_ROOT
    assert credentials.config_api_root is None

    monkeypatch.setenv(
        constants.CLOUD_API_ROOT_ENV_VAR,
        "https://example.airbyte.com/api/public/v1",
    )
    monkeypatch.setenv(
        constants.CLOUD_CONFIG_API_ROOT_ENV_VAR,
        "https://example.airbyte.com/api/v1",
    )
    credentials = cloud_credentials._AirbyteCredentials.from_auth(env_vars=True)

    assert credentials.public_api_root == "https://example.airbyte.com/api/public/v1"
    assert credentials.config_api_root == "https://example.airbyte.com/api/v1"


@pytest.mark.parametrize(
    "env_vars, expected_guidance",
    [
        pytest.param(
            False,
            "Provide `bearer_token`, or both `client_id` and `client_secret`.",
            id="explicit_inputs",
        ),
        pytest.param(
            True,
            (
                "Provide `bearer_token`, or both `client_id` and `client_secret`, as "
                "arguments or via the `AIRBYTE_CLOUD_BEARER_TOKEN`, "
                "`AIRBYTE_CLOUD_CLIENT_ID`, and `AIRBYTE_CLOUD_CLIENT_SECRET` "
                "environment variables."
            ),
            id="env_vars",
        ),
    ],
)
def test_airbyte_credentials_missing_credentials_guidance_matches_resolution_mode(
    monkeypatch: pytest.MonkeyPatch,
    env_vars: bool,
    expected_guidance: str,
) -> None:
    monkeypatch.setattr(cloud_credentials, "try_get_secret", lambda *_, **__: None)

    with pytest.raises(AirbyteLibInputError) as exc_info:
        cloud_credentials._AirbyteCredentials.from_auth(env_vars=env_vars)

    assert exc_info.value.guidance == expected_guidance


def test_airbyte_credentials_rejects_mixed_auth_methods() -> None:
    with pytest.raises(AirbyteLibInputError, match="Cannot use both"):
        cloud_credentials._AirbyteCredentials.from_auth(
            bearer_token="token",
            client_id="client-id",
            client_secret="client-secret",
            env_vars=False,
        )


@pytest.mark.parametrize(
    "client_id, client_secret, bearer_token, expected_message",
    [
        pytest.param(
            "client-id",
            None,
            None,
            "Client ID and client secret are both required.",
            id="missing_client_secret",
        ),
        pytest.param(
            "client-id",
            "client-secret",
            "token",
            "Cannot use both client credentials and bearer token authentication.",
            id="mixed_auth_methods",
        ),
    ],
)
def test_cloud_client_init_validates_auth_inputs(
    client_id: str | None,
    client_secret: str | None,
    bearer_token: str | None,
    expected_message: str,
) -> None:
    with pytest.raises(AirbyteLibInputError, match=expected_message):
        CloudClient(
            client_id=client_id,
            client_secret=client_secret,
            bearer_token=bearer_token,
        )


def test_cloud_client_list_workspaces_forwards_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}

    def fake_list_workspaces_by_user(**kwargs: object) -> list[dict[str, object]]:
        captured.update(kwargs)
        return []

    monkeypatch.setattr(
        api_util, "list_workspaces_by_user", fake_list_workspaces_by_user
    )

    client = CloudClient(bearer_token="token")
    monkeypatch.setattr(client, "_is_instance_admin", lambda: True)
    monkeypatch.setattr(client, "_get_authenticated_user_id", lambda: "user-1")
    client.list_workspaces(
        limit=3,
        privilege_scope=WorkspacePrivilegeScope.INSTANCE_ADMIN,
    )

    assert captured["user_id"] == "user-1"
    assert captured["limit"] == 3


@pytest.mark.parametrize(
    ("request_kwargs", "expected_message"),
    [
        pytest.param(
            {"name_contains": "target", "name_filter": lambda _: True},
            "provide name_contains or name_filter, but not both",
            id="name-contains-with-name-filter",
        ),
        pytest.param(
            {"name": "target", "name_contains": "target"},
            "provide name or name_contains, but not both",
            id="name-with-name-contains",
        ),
    ],
)
def test_cloud_client_list_workspaces_rejects_invalid_argument_combinations(
    request_kwargs: dict[str, object],
    expected_message: str,
) -> None:
    with pytest.raises(AirbyteLibInputError, match=expected_message):
        CloudClient(bearer_token="token").list_workspaces(**request_kwargs)


def test_cloud_client_list_workspaces_applies_name_contains_to_instance_admin_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}

    def fake_list_workspaces_by_user(**kwargs: object) -> list[dict[str, object]]:
        captured.update(kwargs)
        workspaces = [
            {"workspaceId": "workspace-target-one", "name": "target-one"},
            {"workspaceId": "workspace-other", "name": "other"},
            {"workspaceId": "workspace-target-two", "name": "target-two"},
        ]
        name_contains = kwargs["name_contains"]
        assert isinstance(name_contains, str)
        matching_workspaces = [
            workspace
            for workspace in workspaces
            if name_contains.casefold() in str(workspace["name"]).casefold()
        ]
        return matching_workspaces[
            : kwargs["limit"] if isinstance(kwargs["limit"], int) else None
        ]

    monkeypatch.setattr(
        api_util, "list_workspaces_by_user", fake_list_workspaces_by_user
    )

    client = CloudClient(bearer_token="token")
    monkeypatch.setattr(client, "_is_instance_admin", lambda: True)
    monkeypatch.setattr(client, "_get_authenticated_user_id", lambda: "user-1")
    result = client.list_workspaces(
        name_contains="TARGET",
        limit=1,
        privilege_scope=WorkspacePrivilegeScope.INSTANCE_ADMIN,
    )

    assert captured["user_id"] == "user-1"
    assert captured["name_contains"] == "TARGET"
    assert captured["limit"] == 1
    assert [workspace.name for workspace in result] == ["target-one"]


def test_cloud_client_list_workspaces_in_organization_applies_name_filter_before_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_limit = None

    def fake_list_workspaces_in_organization(
        *,
        limit: int | None = None,
        **_: object,
    ) -> list[dict[str, object]]:
        nonlocal captured_limit
        captured_limit = limit
        return [
            {"name": "miss", "workspaceId": "workspace-miss"},
            {"name": "target-one", "workspaceId": "workspace-target-one"},
            {"name": "target-two", "workspaceId": "workspace-target-two"},
        ]

    monkeypatch.setattr(
        api_util,
        "list_workspaces_in_organization",
        fake_list_workspaces_in_organization,
    )

    result = CloudClient(
        bearer_token="token",
        organization_id="organization-id",
    ).list_workspaces(
        organization_id="organization-id",
        name_filter=lambda name: name.startswith("target"),
        limit=1,
    )

    assert captured_limit is None
    assert all(isinstance(workspace, CloudWorkspaceInfo) for workspace in result)
    assert [workspace.name for workspace in result] == ["target-one"]
    assert [workspace.workspace_id for workspace in result] == ["workspace-target-one"]


def test_cloud_client_list_workspaces_matches_exact_name_after_server_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}

    def fake_list_workspaces_in_organization(
        **kwargs: object,
    ) -> list[dict[str, object]]:
        captured.update(kwargs)
        return [
            {"name": "Production-old", "workspaceId": "workspace-production-old"},
            {"name": "Prod", "workspaceId": "workspace-prod"},
        ]

    monkeypatch.setattr(
        api_util,
        "list_workspaces_in_organization",
        fake_list_workspaces_in_organization,
    )

    result = CloudClient(
        bearer_token="token",
        organization_id="organization-id",
    ).list_workspaces(
        organization_id="organization-id",
        name="Prod",
        limit=1,
    )

    assert captured["name_contains"] == "Prod"
    assert captured["limit"] is None
    assert [workspace.name for workspace in result] == ["Prod"]


def test_cloud_client_create_workspace_uses_default_organization_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_organization_id = None

    def fake_create_workspace(
        *,
        organization_id: str | None = None,
        **_: object,
    ) -> models.WorkspaceResponse:
        nonlocal captured_organization_id
        captured_organization_id = organization_id
        return models.WorkspaceResponse(
            data_residency="auto",
            name="New workspace",
            notifications=models.NotificationsConfig(),
            workspace_id="workspace-id",
        )

    monkeypatch.setattr(api_util, "create_workspace", fake_create_workspace)

    workspace = CloudClient(
        bearer_token="token",
        organization_id="organization-id",
    ).create_workspace(name="New workspace")

    assert isinstance(workspace, CloudWorkspaceInfo)
    assert workspace.workspace_id == "workspace-id"
    assert captured_organization_id == "organization-id"


def test_cloud_client_list_workspaces_accepts_api_notification_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_list_workspaces_in_organization(
        **_: object,
    ) -> list[dict[str, object]]:
        return [
            {
                "workspaceId": "workspace-id",
                "name": "Workspace",
                "notifications": [{"sendOnSuccess": True}],
            }
        ]

    monkeypatch.setattr(
        api_util,
        "list_workspaces_in_organization",
        fake_list_workspaces_in_organization,
    )

    workspaces = CloudClient(
        bearer_token="token",
        organization_id="organization-id",
    ).list_workspaces(organization_id="organization-id")

    assert len(workspaces) == 1
    assert workspaces[0].notifications == [{"sendOnSuccess": True}]


def test_cloud_workspace_info_accepts_api_notification_mapping() -> None:
    workspace = CloudWorkspaceInfo.model_validate({
        "workspaceId": "workspace-id",
        "name": "Workspace",
        "notifications": {"sendOnSuccess": True},
    })

    assert workspace.notifications == {"sendOnSuccess": True}


def test_cloud_client_rename_workspace_forwards_inputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_kwargs: dict[str, object] = {}

    def fake_rename_workspace(**kwargs: object) -> models.WorkspaceResponse:
        captured_kwargs.update(kwargs)
        return models.WorkspaceResponse(
            data_residency="auto",
            name="Renamed workspace",
            notifications=models.NotificationsConfig(),
            workspace_id="workspace-id",
        )

    monkeypatch.setattr(api_util, "rename_workspace", fake_rename_workspace)

    workspace = CloudClient(bearer_token="token").rename_workspace(
        workspace_id="workspace-id",
        name="Renamed workspace",
    )

    assert isinstance(workspace, CloudWorkspaceInfo)
    assert workspace.name == "Renamed workspace"
    assert captured_kwargs["workspace_id"] == "workspace-id"
    assert captured_kwargs["name"] == "Renamed workspace"


def test_cloud_client_permanently_delete_workspace_forwards_inputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_kwargs: dict[str, object] = {}

    def fake_permanently_delete_workspace(**kwargs: object) -> None:
        captured_kwargs.update(kwargs)

    monkeypatch.setattr(
        api_util,
        "permanently_delete_workspace",
        fake_permanently_delete_workspace,
    )

    CloudClient(bearer_token="token").permanently_delete_workspace(
        workspace_id="workspace-id",
        workspace_name="delete-me workspace",
        delete_guard=True,
    )

    assert captured_kwargs["workspace_id"] == "workspace-id"
    assert captured_kwargs["workspace_name"] == "delete-me workspace"
    assert captured_kwargs["delete_guard"] is True


def test_cloud_workspace_list_custom_source_definitions_scopes_organization_shared(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = CloudWorkspace(
        workspace_id="workspace-id",
        api_root=constants.CLOUD_API_ROOT,
        bearer_token="token",
    )
    definitions = [
        SimpleNamespace(
            id="workspace-owned",
            name="Workspace-owned",
            manifest={},
            version="1.0.0",
        ),
        SimpleNamespace(
            id="organization-shared",
            name="Organization-shared",
            manifest={},
            version="1.0.0",
        ),
    ]
    monkeypatch.setattr(
        api_util,
        "list_custom_yaml_source_definitions",
        lambda **_: definitions,
    )
    project_calls: list[dict[str, object]] = []

    def fake_list_connector_builder_projects(
        **kwargs: object,
    ) -> list[dict[str, object]]:
        project_calls.append(kwargs)
        return [
            {
                "sourceDefinitionId": "workspace-owned",
                "builderProjectId": "builder-project-id",
            }
        ]

    monkeypatch.setattr(
        api_util,
        "list_connector_builder_projects",
        fake_list_connector_builder_projects,
    )
    builder_lookup = MagicMock(side_effect=AssertionError("unexpected Builder lookup"))
    monkeypatch.setattr(
        api_util,
        "get_connector_builder_project_for_definition_id",
        builder_lookup,
    )

    result = workspace.list_custom_source_definitions(
        definition_type="yaml",
    )

    assert [definition.definition_id for definition in result] == ["workspace-owned"]
    assert project_calls == [
        {
            "workspace_id": workspace.workspace_id,
            "api_root": workspace.api_root,
            "client_id": workspace.client_id,
            "client_secret": workspace.client_secret,
            "bearer_token": workspace.bearer_token,
            "config_api_root": workspace.config_api_root,
        }
    ]
    definition = result[0]
    assert definition.connector_builder_project_id == "builder-project-id"
    assert definition.connector_builder_project_url == (
        "https://cloud.airbyte.com/workspaces/workspace-id/"
        "connector-builder/edit/builder-project-id"
    )
    builder_lookup.assert_not_called()


@pytest.mark.parametrize(
    ("project_response", "expected_url"),
    [
        pytest.param(
            {
                "builderProjectId": "builder-project-id",
                "workspaceId": "caller-workspace",
            },
            "https://cloud.airbyte.com/workspaces/caller-workspace/"
            "connector-builder/edit/builder-project-id",
            id="owned-by-caller-workspace",
        ),
        pytest.param(
            {
                "builderProjectId": "builder-project-id",
                "workspaceId": "owner-workspace",
            },
            "https://cloud.airbyte.com/workspaces/owner-workspace/"
            "connector-builder/edit/builder-project-id",
            id="owned-by-another-workspace",
        ),
        pytest.param({}, None, id="no-project"),
    ],
)
def test_custom_cloud_source_definition_builder_url_uses_owner_workspace(
    monkeypatch: pytest.MonkeyPatch,
    project_response: dict[str, object],
    expected_url: str | None,
) -> None:
    workspace = CloudWorkspace(
        workspace_id="caller-workspace",
        api_root=constants.CLOUD_API_ROOT,
        bearer_token="token",
    )
    builder_lookup = MagicMock(return_value=project_response)
    monkeypatch.setattr(
        api_util,
        "get_connector_builder_project_for_definition_id",
        builder_lookup,
    )
    definition = CustomCloudSourceDefinition(
        workspace=workspace,
        definition_id="definition-id",
        definition_type="yaml",
    )

    assert definition.connector_builder_project_url == expected_url
    builder_lookup.assert_called_once_with(
        workspace_id="caller-workspace",
        definition_id="definition-id",
        api_root=workspace.api_root,
        client_id=workspace.client_id,
        client_secret=workspace.client_secret,
        bearer_token=workspace.bearer_token,
        config_api_root=workspace.config_api_root,
    )


@pytest.mark.parametrize(
    ("has_draft", "stored_manifest", "expected_draft_manifest"),
    [
        pytest.param(
            True, {"version": "0.1.0"}, {"version": "0.1.0"}, id="preserves-draft"
        ),
        pytest.param(False, {"version": "0.1.0"}, None, id="no-draft"),
        pytest.param(
            True,
            {
                "manifest": {"version": "0.1.0", "streams": []},
                "spec": {"connection_specification": {}},
                "version": "0.1.0",
            },
            {
                "manifest": {"version": "0.1.0", "streams": []},
                "spec": {"connection_specification": {}},
                "version": "0.1.0",
            },
            id="preserves-envelope-draft",
        ),
    ],
)
def test_custom_cloud_source_definition_rename_preserves_builder_data(
    monkeypatch: pytest.MonkeyPatch,
    has_draft: bool,
    stored_manifest: dict[str, object],
    expected_draft_manifest: dict[str, object] | None,
) -> None:
    workspace = CloudWorkspace(
        workspace_id="caller-workspace",
        api_root=constants.CLOUD_API_ROOT,
        bearer_token="token",
    )
    project_data = {
        "builderProject": {
            "hasDraft": has_draft,
            "componentsFileContent": "components: []",
        },
        "declarativeManifest": {"manifest": stored_manifest},
    }
    builder_lookup = MagicMock(
        return_value={
            "builderProjectId": "builder-project-id",
            "workspaceId": "owner-workspace",
        }
    )
    get_project = MagicMock(return_value=project_data)
    update_project = MagicMock()
    monkeypatch.setattr(
        api_util,
        "get_connector_builder_project_for_definition_id",
        builder_lookup,
    )
    monkeypatch.setattr(api_util, "get_connector_builder_project", get_project)
    monkeypatch.setattr(api_util, "update_connector_builder_project", update_project)
    definition = CustomCloudSourceDefinition(
        workspace=workspace,
        definition_id="definition-id",
        definition_type="yaml",
    )
    definition._definition_info = object()  # type: ignore[assignment]
    definition._builder_project_data = {"cached": True}

    result = definition.rename(name="Renamed definition")

    assert result is definition
    get_project.assert_called_once_with(
        workspace_id="owner-workspace",
        builder_project_id="builder-project-id",
        api_root=workspace.api_root,
        client_id=workspace.client_id,
        client_secret=workspace.client_secret,
        bearer_token=workspace.bearer_token,
        config_api_root=workspace.config_api_root,
    )
    update_project.assert_called_once_with(
        workspace_id="owner-workspace",
        builder_project_id="builder-project-id",
        name="Renamed definition",
        draft_manifest=expected_draft_manifest,
        components_file_content="components: []",
        api_root=workspace.api_root,
        client_id=workspace.client_id,
        client_secret=workspace.client_secret,
        bearer_token=workspace.bearer_token,
        config_api_root=workspace.config_api_root,
    )
    assert definition._definition_info is None
    assert definition._builder_project_data is None


def test_custom_cloud_source_definition_draft_manifest_unwraps_envelope() -> None:
    """A draft stored as a `DeclarativeSourceManifest` envelope reads as the bare manifest."""
    definition = CustomCloudSourceDefinition(
        workspace=CloudWorkspace(workspace_id="workspace-id", bearer_token="token"),
        definition_id="definition-id",
        definition_type="yaml",
    )
    definition._connector_builder_project_id = "builder-project-id"  # noqa: SLF001
    definition._connector_builder_project_id_fetched = True  # noqa: SLF001
    definition._builder_project_data = {  # noqa: SLF001
        "builderProject": {"hasDraft": True},
        "declarativeManifest": {
            "manifest": {
                "manifest": {"version": "0.1.0", "streams": [{"name": "s"}]},
                "spec": {"connectionSpecification": {}},
                "version": 1,
            }
        },
    }

    assert definition.draft_manifest == {"version": "0.1.0", "streams": [{"name": "s"}]}

    definition._builder_project_data = {  # noqa: SLF001
        "builderProject": {"hasDraft": True},
        "declarativeManifest": {"manifest": {"version": "0.1.0"}},
    }

    assert definition.draft_manifest == {"version": "0.1.0"}


def test_custom_cloud_source_definition_docker_rename_is_not_implemented() -> None:
    definition = CustomCloudSourceDefinition(
        workspace=CloudWorkspace(workspace_id="workspace-id", bearer_token="token"),
        definition_id="definition-id",
        definition_type="docker",
    )

    with pytest.raises(NotImplementedError, match="Docker custom source definitions"):
        definition.rename(name="Renamed definition")


def test_custom_cloud_source_definition_validates_config() -> None:
    definition = CustomCloudSourceDefinition(
        workspace=CloudWorkspace(workspace_id="workspace-id", bearer_token="token"),
        definition_id="definition-id",
        definition_type="yaml",
    )
    definition._definition_info = CloudCustomSourceDefinitionInfo(
        definition_id="definition-id",
        name="Custom source",
        version="0.1.0",
        manifest={
            "spec": {
                "connection_specification": {
                    "type": "object",
                    "required": ["greeting"],
                    "properties": {"greeting": {"type": "string"}},
                }
            }
        },
    )

    assert definition.config_spec_jsonschema == {
        "type": "object",
        "required": ["greeting"],
        "properties": {"greeting": {"type": "string"}},
    }
    definition.validate_config({"greeting": "hi"})

    with pytest.raises(
        AirbyteConnectorValidationFailedError,
        match=r"The provided config is not valid at `\$` \(failed the `required` rule\)\.",
    ):
        definition.validate_config({})


def test_custom_cloud_source_definition_validates_hydrated_secret_reference(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SOME_ENV", "resolved-value")
    definition = CustomCloudSourceDefinition(
        workspace=CloudWorkspace(workspace_id="workspace-id", bearer_token="token"),
        definition_id="definition-id",
        definition_type="yaml",
    )
    definition._definition_info = CloudCustomSourceDefinitionInfo(
        definition_id="definition-id",
        name="Custom source",
        version="0.1.0",
        manifest={
            "spec": {
                "connection_specification": {
                    "type": "object",
                    "properties": {
                        "api_key": {"type": "string", "pattern": "^resolved"}
                    },
                }
            }
        },
    )
    config = {"api_key": "secret_reference::SOME_ENV"}

    definition.validate_config(config)

    assert config == {"api_key": "secret_reference::SOME_ENV"}


def test_custom_cloud_source_definition_without_spec_skips_config_validation() -> None:
    definition = CustomCloudSourceDefinition(
        workspace=CloudWorkspace(workspace_id="workspace-id", bearer_token="token"),
        definition_id="definition-id",
        definition_type="yaml",
    )
    definition._definition_info = CloudCustomSourceDefinitionInfo(
        definition_id="definition-id",
        name="Custom source",
        version="0.1.0",
        manifest=None,
    )

    assert definition.config_spec_jsonschema is None
    definition.validate_config({"anything": "goes"})


def test_cloud_workspace_rename_forwards_inputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_kwargs: dict[str, object] = {}

    def fake_rename_workspace(**kwargs: object) -> models.WorkspaceResponse:
        captured_kwargs.update(kwargs)
        return models.WorkspaceResponse(
            data_residency="auto",
            name="Renamed workspace",
            notifications=models.NotificationsConfig(),
            workspace_id="workspace-id",
        )

    monkeypatch.setattr(api_util, "rename_workspace", fake_rename_workspace)

    workspace = CloudWorkspace(
        workspace_id="workspace-id",
        bearer_token="token",
    )

    result = workspace.rename("Renamed workspace")

    assert result is workspace
    assert captured_kwargs["workspace_id"] == "workspace-id"
    assert captured_kwargs["name"] == "Renamed workspace"


def test_cloud_workspace_permanently_delete_forwards_inputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_kwargs: dict[str, object] = {}

    def fake_permanently_delete_workspace(**kwargs: object) -> None:
        captured_kwargs.update(kwargs)

    monkeypatch.setattr(
        api_util,
        "permanently_delete_workspace",
        fake_permanently_delete_workspace,
    )

    CloudWorkspace(
        workspace_id="workspace-id",
        bearer_token="token",
    ).permanently_delete(workspace_name="delete-me workspace")

    assert captured_kwargs["workspace_id"] == "workspace-id"
    assert captured_kwargs["workspace_name"] == "delete-me workspace"
    assert captured_kwargs["delete_guard"] is True


def test_cloud_workspace_explicit_credentials_do_not_resolve_env_vars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secrets = {
        constants.CLOUD_BEARER_TOKEN_ENV_VAR: SecretString("env-bearer-token"),
    }

    def fake_try_get_secret(
        secret_name: str,
        /,
        *,
        default: str | SecretString | None = None,
        **_: object,
    ) -> SecretString | str | None:
        return secrets.get(secret_name, default)

    monkeypatch.setattr(cloud_credentials, "try_get_secret", fake_try_get_secret)

    workspace = CloudWorkspace(
        workspace_id="workspace-id",
        client_id="client-id",
        client_secret="client-secret",
    )

    assert workspace.client_id == "client-id"
    assert workspace.client_secret == "client-secret"
    assert workspace.bearer_token is None


def test_cloud_client_get_organization_adds_missing_lookup_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        api_util,
        "get_organization_info",
        lambda **_: (_ for _ in ()).throw(AirbyteCloudError(message="Unavailable")),
    )
    monkeypatch.setattr(api_util, "list_organizations_for_user", lambda **_: [])

    with pytest.raises(AirbyteMissingResourceError) as exc_info:
        CloudClient(bearer_token="token").get_organization(
            organization_id="missing-org"
        )

    assert exc_info.value.resource_name_or_id == "missing-org"


def test_cloud_client_get_organization_uses_default_organization_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user",
        lambda **_: [
            models.OrganizationResponse(
                organization_id="default-org",
                organization_name="Default Org",
                email="test@example.com",
            )
        ],
    )
    monkeypatch.setattr(
        api_util,
        "get_organization_info",
        lambda **_: {
            "organizationId": "default-org",
            "organizationName": "Default Org",
            "email": "test@example.com",
        },
    )

    organization = CloudClient(
        bearer_token="token",
        organization_id="default-org",
    ).get_organization()

    assert organization.organization_id == "default-org"


@pytest.mark.parametrize(
    ("client_kwargs", "parent_organization_id", "permissions", "expected_id"),
    [
        pytest.param(
            {"organization_id": "configured-org"},
            None,
            None,
            "configured-org",
            id="configured-organization",
        ),
        pytest.param(
            {"workspace_id": "configured-workspace"},
            "workspace-parent-org",
            None,
            "workspace-parent-org",
            id="configured-workspace-parent",
        ),
        pytest.param(
            {},
            None,
            [{"organizationId": "membership-org"}],
            "membership-org",
            id="sole-membership",
        ),
    ],
)
def test_cloud_client_get_organization_resolves_default_context(
    monkeypatch: pytest.MonkeyPatch,
    client_kwargs: dict[str, str],
    parent_organization_id: str | None,
    permissions: list[dict[str, object]] | None,
    expected_id: str,
) -> None:
    monkeypatch.setattr(
        api_util, "get_user_id_from_bearer_token", lambda _: "auth-user-id"
    )
    monkeypatch.setattr(
        api_util, "get_user_by_auth_id", lambda *_, **__: {"userId": "user-id"}
    )
    monkeypatch.setattr(
        api_util,
        "list_permissions_for_user",
        lambda *_, **__: permissions or [],
    )
    monkeypatch.setattr(
        api_util,
        "get_workspace_organization_info",
        lambda **_: {"organizationId": parent_organization_id}
        if parent_organization_id is not None
        else pytest.fail("workspace parent lookup should not be called"),
    )
    monkeypatch.setattr(
        api_util,
        "get_organization_info",
        lambda **kwargs: {
            "organizationId": kwargs["organization_id"],
            "organizationName": "Organization",
        },
    )

    organization = CloudClient(bearer_token="token", **client_kwargs).get_organization()

    assert organization.organization_id == expected_id


def test_cloud_client_get_organization_rejects_ambiguous_default_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    organization_ids = tuple(f"organization-{index}" for index in range(12))
    monkeypatch.setattr(
        CloudClient,
        "_get_membership_organization_ids",
        lambda _: organization_ids,
    )
    monkeypatch.setattr(
        api_util,
        "get_organization_info",
        lambda **kwargs: {
            "organizationName": f"Organization {kwargs['organization_id']}"
        },
    )

    with pytest.raises(AirbyteLibInputError) as exc_info:
        CloudClient(bearer_token="token").get_organization()

    error = exc_info.value
    assert "organization-0 (Organization organization-0)" in str(error)
    assert "organization-10" not in error.message
    assert error.context["organization_ids"] == list(organization_ids)
    assert len(error.context["organization_candidates"]) == 10
    assert error.context["total_candidates"] == 12


@pytest.mark.parametrize(
    ("client_kwargs", "failure", "membership_ids", "expected_id"),
    [
        pytest.param(
            {"workspace_id": "configured-workspace"},
            "workspace-parent",
            ("membership-org",),
            "membership-org",
            id="workspace-parent-failure-falls-back-to-membership",
        ),
        pytest.param(
            {},
            "membership",
            (),
            None,
            id="membership-failure-falls-back-to-no-organization",
        ),
    ],
)
def test_cloud_client_default_organization_handles_resolution_failures(
    monkeypatch: pytest.MonkeyPatch,
    client_kwargs: dict[str, str],
    failure: str,
    membership_ids: tuple[str, ...],
    expected_id: str | None,
) -> None:
    client = CloudClient(bearer_token="token", **client_kwargs)
    if failure == "workspace-parent":
        monkeypatch.setattr(
            client,
            "_get_workspace_parent_organization_id",
            _raise(AirbyteLibInputError(message="workspace lookup failed")),
        )
        monkeypatch.setattr(
            client,
            "_get_membership_organization_ids",
            lambda: membership_ids,
        )
    else:
        monkeypatch.setattr(
            client,
            "_get_membership_organization_ids",
            _raise(AirbyteCloudError(message="membership failed")),
        )

    assert client._resolve_default_organization_id() == expected_id


def test_cloud_client_get_organization_uses_single_config_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, object]] = []

    def fake_get_organization_info(**kwargs: object) -> dict[str, object]:
        calls.append(kwargs)
        return {
            "organizationId": "organization-id",
            "organizationName": "Organization",
            "email": "test@example.com",
        }

    monkeypatch.setattr(api_util, "get_organization_info", fake_get_organization_info)
    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user",
        lambda **_: pytest.fail("full organization listing should not be called"),
    )

    organization = CloudClient(bearer_token="token").get_organization(
        organization_id="organization-id"
    )

    assert organization.organization_id == "organization-id"
    assert [call["organization_id"] for call in calls] == ["organization-id"]


@pytest.mark.parametrize(
    "organizations",
    [
        pytest.param([], id="empty"),
        pytest.param(
            [
                models.OrganizationResponse(
                    organization_id="organization-id",
                    organization_name="Organization",
                    email="test@example.com",
                )
            ],
            id="single",
        ),
        pytest.param(
            [
                models.OrganizationResponse(
                    organization_id="organization-id-1",
                    organization_name="Organization 1",
                    email="one@example.com",
                ),
                models.OrganizationResponse(
                    organization_id="organization-id-2",
                    organization_name="Organization 2",
                    email="two@example.com",
                ),
            ],
            id="multiple",
        ),
    ],
)
def test_cloud_client_list_organizations_returns_typed_resources(
    monkeypatch: pytest.MonkeyPatch,
    organizations: list[models.OrganizationResponse],
) -> None:
    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user",
        lambda **_: organizations,
    )

    result = CloudClient(bearer_token="token").list_organizations()

    assert all(isinstance(organization, CloudOrganization) for organization in result)
    assert [organization.organization_id for organization in result] == [
        organization.organization_id for organization in organizations
    ]


@pytest.mark.parametrize(
    ("name_contains", "expected_ids"),
    [
        pytest.param("DEVELOP", ["organization-id-1"], id="name-filter"),
        pytest.param(None, ["organization-id-1"], id="limit-only"),
    ],
)
def test_cloud_client_list_organizations_uses_config_api_for_filter_or_limit(
    monkeypatch: pytest.MonkeyPatch,
    name_contains: str | None,
    expected_ids: list[str],
) -> None:
    captured: dict[str, object] = {}
    organizations = [
        models.OrganizationResponse(
            organization_id="organization-id-1",
            organization_name="Development",
            email="one@example.com",
        ),
        models.OrganizationResponse(
            organization_id="organization-id-2",
            organization_name="development-copy",
            email="two@example.com",
        ),
        models.OrganizationResponse(
            organization_id="organization-id-3",
            organization_name="Production",
            email="three@example.com",
        ),
    ]

    def fake_list_organizations_for_user_id(
        **kwargs: object,
    ) -> list[dict[str, object]]:
        captured.update(kwargs)
        filtered = organizations
        if kwargs["name_contains"] is not None:
            name_substring = str(kwargs["name_contains"]).casefold()
            filtered = [
                organization
                for organization in filtered
                if name_substring in (organization.organization_name or "").casefold()
            ]
        limit = kwargs["limit"]
        return [
            {
                "organizationId": organization.organization_id,
                "organizationName": organization.organization_name,
                "email": organization.email,
            }
            for organization in filtered[: limit if isinstance(limit, int) else None]
        ]

    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user_id",
        fake_list_organizations_for_user_id,
    )
    monkeypatch.setattr(
        api_util, "get_user_id_from_bearer_token", lambda _: "auth-user-id"
    )
    monkeypatch.setattr(
        api_util, "get_user_by_auth_id", lambda *_, **__: {"userId": "user-id"}
    )

    result = CloudClient(bearer_token="token").list_organizations(
        name_contains=name_contains,
        limit=1,
    )

    assert [organization.organization_id for organization in result] == expected_ids
    assert captured["name_contains"] == name_contains
    assert captured["limit"] == 1


def test_cloud_client_list_organizations_falls_back_to_public_listing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    organizations = [
        models.OrganizationResponse(
            organization_id="organization-id",
            organization_name="Development",
            email="test@example.com",
        )
    ]
    monkeypatch.setattr(
        api_util,
        "get_user_id_from_bearer_token",
        lambda _: "auth-user-id",
    )
    monkeypatch.setattr(
        api_util,
        "get_user_by_auth_id",
        lambda *_, **__: {"userId": "user-id"},
    )
    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user_id",
        lambda **_: (_ for _ in ()).throw(AirbyteCloudError(message="Unavailable")),
    )
    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user",
        lambda **_: organizations,
    )

    result = CloudClient(bearer_token="token").list_organizations(
        name_contains="develop",
        limit=1,
    )

    assert [organization.organization_id for organization in result] == [
        "organization-id"
    ]


def test_cloud_client_config_org_listing_reuses_authenticated_bearer_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    issued_token = SecretString("issued-token")
    token_calls = 0
    captured_bearer_token: object = None

    def fake_get_bearer_token(**_: object) -> SecretString:
        nonlocal token_calls
        token_calls += 1
        return issued_token

    def fake_list_organizations_for_user_id(
        **kwargs: object,
    ) -> list[dict[str, object]]:
        nonlocal captured_bearer_token
        captured_bearer_token = kwargs["bearer_token"]
        return [{"organizationId": "organization-id"}]

    monkeypatch.setattr(api_util, "get_bearer_token", fake_get_bearer_token)
    monkeypatch.setattr(
        api_util,
        "get_user_id_from_bearer_token",
        lambda _: "auth-user-id",
    )
    monkeypatch.setattr(
        api_util,
        "get_user_by_auth_id",
        lambda *_, **__: {"userId": "user-id"},
    )
    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user_id",
        fake_list_organizations_for_user_id,
    )

    result = CloudClient(
        client_id="client-id",
        client_secret="client-secret",
    ).list_organizations(limit=1)

    assert [organization.organization_id for organization in result] == [
        "organization-id"
    ]
    assert captured_bearer_token is issued_token
    assert token_calls == 1


def test_cloud_client_config_lookups_reuse_authenticated_bearer_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    issued_token = SecretString("issued-token")
    token_calls = 0
    captured_bearer_tokens: list[object] = []

    def fake_get_bearer_token(**_: object) -> SecretString:
        nonlocal token_calls
        token_calls += 1
        return issued_token

    def fake_get_organization_info(**kwargs: object) -> dict[str, object]:
        captured_bearer_tokens.append(kwargs["bearer_token"])
        return {
            "organizationId": "organization-id",
            "organizationName": "Organization",
        }

    monkeypatch.setattr(api_util, "get_bearer_token", fake_get_bearer_token)
    monkeypatch.setattr(api_util, "get_organization_info", fake_get_organization_info)

    client = CloudClient(client_id="client-id", client_secret="client-secret")
    client.get_organization(organization_id="organization-id")
    client.get_organization(organization_id="organization-id")

    assert captured_bearer_tokens == [issued_token, issued_token]
    assert token_calls == 1


def test_cloud_client_get_organization_requires_context_without_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(CloudClient, "_get_membership_organization_ids", lambda _: ())

    with pytest.raises(
        AirbyteLibInputError,
        match="Organization ID or organization name is required.",
    ):
        CloudClient(bearer_token="token").get_organization()


def test_cloud_client_list_organizations_has_no_default_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    organizations = [
        models.OrganizationResponse(
            organization_id=f"organization-id-{index}",
            organization_name=f"Organization {index}",
            email=f"test-{index}@example.com",
        )
        for index in range(101)
    ]
    monkeypatch.setattr(
        api_util, "list_organizations_for_user", lambda **_: organizations
    )

    result = CloudClient(bearer_token="token").list_organizations()

    assert len(result) == 101
    assert result[-1].organization_id == "organization-id-100"


def test_cloud_client_list_organizations_reports_ambiguity_candidates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    organizations = [
        CloudOrganization(
            organization_id=f"organization-id-{index}",
            organization_name="Duplicate",
            email=f"test-{index}@example.com",
        )
        for index in range(11)
    ]
    client = CloudClient(bearer_token="token")
    monkeypatch.setattr(
        api_util,
        "get_user_id_from_bearer_token",
        lambda _: "auth-user-id",
    )
    monkeypatch.setattr(
        api_util,
        "get_user_by_auth_id",
        lambda *_, **__: {"userId": "user-id"},
    )
    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user_id",
        lambda **_: (_ for _ in ()).throw(AirbyteCloudError(message="Unavailable")),
    )
    monkeypatch.setattr(client, "_fetch_organizations", lambda: organizations)

    with pytest.raises(AirbyteLibInputError) as exc_info:
        client.get_organization(organization_name="Duplicate")

    error = exc_info.value
    assert "showing 10 of 11" in str(error)
    assert "organization-id-0" in str(error)
    assert "test-0@example.com" in str(error)
    assert "organization-id-10" not in str(error)
    assert error.context == {
        "organization_name": "Duplicate",
        "matching_organizations": [
            {
                "organization_id": f"organization-id-{index}",
                "email": f"test-{index}@example.com",
            }
            for index in range(10)
        ],
        "total_matches": 11,
    }


@pytest.mark.parametrize(
    (
        "client_kwargs",
        "request_kwargs",
        "permissions",
        "parent_organization_id",
        "expected_organization_id",
        "expected_limit",
        "org_scoped_result",
        "expected_result_count",
    ),
    [
        pytest.param(
            {},
            {"limit": 3, "workspace_id": "workspace-id"},
            None,
            "parent-organization-id",
            "parent-organization-id",
            3,
            None,
            0,
            id="explicit_workspace_parent",
        ),
        pytest.param(
            {"organization_id": "configured-organization-id"},
            {"organization_id": "configured-organization-id", "limit": 3},
            None,
            None,
            "configured-organization-id",
            3,
            None,
            0,
            id="configured_organization",
        ),
        pytest.param(
            {"workspace_id": "configured-workspace-id"},
            {"workspace_id": "configured-workspace-id", "limit": 3},
            None,
            "parent-organization-id",
            "parent-organization-id",
            3,
            None,
            0,
            id="configured_workspace_parent",
        ),
        pytest.param(
            {
                "organization_id": "configured-organization-id",
                "workspace_id": "configured-workspace-id",
            },
            {"organization_id": "configured-organization-id", "limit": 3},
            None,
            None,
            "configured-organization-id",
            3,
            None,
            0,
            id="configured_organization_precedes_workspace",
        ),
        pytest.param(
            {},
            {
                "limit": 3,
                "privilege_scope": WorkspacePrivilegeScope.ORGANIZATION_ADMIN,
            },
            [
                {"permissionType": "instance_admin"},
                {
                    "permissionType": "organization_member",
                    "organizationId": "organization-id",
                },
            ],
            None,
            "organization-id",
            3,
            None,
            0,
            id="single_membership_ignores_instance_admin",
        ),
        pytest.param(
            {},
            {
                "name_filter": lambda _: True,
                "privilege_scope": WorkspacePrivilegeScope.ORGANIZATION_ADMIN,
            },
            [
                {
                    "permissionType": "organization_member",
                    "organizationId": "organization-id",
                }
            ],
            None,
            "organization-id",
            None,
            [
                {"workspaceId": f"workspace-{index}", "name": f"Workspace {index}"}
                for index in range(101)
            ],
            101,
            id="explicit_lookup_is_unbounded",
        ),
    ],
)
def test_cloud_client_list_workspaces_resolves_organization_context(
    monkeypatch: pytest.MonkeyPatch,
    client_kwargs: dict[str, str],
    request_kwargs: dict[str, object],
    permissions: list[dict[str, object]] | None,
    parent_organization_id: str | None,
    expected_organization_id: str,
    expected_limit: int | None,
    org_scoped_result: list[dict[str, object]] | None,
    expected_result_count: int,
) -> None:
    captured = _patch_workspace_discovery(
        monkeypatch,
        permissions=permissions,
        parent_organization_id=parent_organization_id,
        org_scoped_result=org_scoped_result,
    )

    result = CloudClient(bearer_token="token", **client_kwargs).list_workspaces(
        **request_kwargs
    )

    assert captured["organization_id"] == expected_organization_id
    assert captured["limit"] == expected_limit
    assert len(result) == expected_result_count


def test_cloud_client_list_workspaces_resolves_single_membership_and_caches_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    permissions: list[dict[str, object]] = [
        {"permissionType": "instance_admin"},
        {
            "permissionType": "organization_member",
            "organizationId": "organization-id",
        },
    ]
    captured = _patch_workspace_discovery(monkeypatch, permissions=permissions)
    calls = {"user": 0, "permissions": 0}

    def fake_get_user_by_auth_id(*_: object, **__: object) -> dict[str, object]:
        calls["user"] += 1
        return {"userId": "user-id"}

    def fake_list_permissions_for_user(
        *_: object, **__: object
    ) -> list[dict[str, object]]:
        calls["permissions"] += 1
        return permissions

    monkeypatch.setattr(api_util, "get_user_by_auth_id", fake_get_user_by_auth_id)
    monkeypatch.setattr(
        api_util, "list_permissions_for_user", fake_list_permissions_for_user
    )
    client = CloudClient(bearer_token="token")
    client.list_workspaces(privilege_scope=WorkspacePrivilegeScope.ORGANIZATION_ADMIN)
    client.list_workspaces(privilege_scope=WorkspacePrivilegeScope.ORGANIZATION_ADMIN)

    assert captured["organization_id"] == "organization-id"
    assert calls == {"user": 1, "permissions": 1}


@pytest.mark.parametrize(
    ("permissions", "privilege_scope"),
    [
        pytest.param(
            [{"permissionType": "instance_admin"}],
            WorkspacePrivilegeScope.INSTANCE_ADMIN,
            id="instance-admin-scope",
        ),
        pytest.param(
            [{"permissionType": "instance_admin"}],
            WorkspacePrivilegeScope.ANY,
            id="any-scope-for-instance-admin",
        ),
    ],
)
def test_cloud_client_list_workspaces_uses_cross_organization_listing(
    monkeypatch: pytest.MonkeyPatch,
    permissions: list[dict[str, object]],
    privilege_scope: WorkspacePrivilegeScope,
) -> None:
    captured: dict[str, object] = {}

    _patch_workspace_discovery(
        monkeypatch,
        permissions=permissions,
    )

    def fake_list_workspaces_by_user(**kwargs: object) -> list[dict[str, object]]:
        captured.update(kwargs)
        return [{"workspaceId": "workspace-id", "name": "Workspace"}]

    monkeypatch.setattr(
        api_util, "list_workspaces_by_user", fake_list_workspaces_by_user
    )

    client = CloudClient(bearer_token="token")
    monkeypatch.setattr(client, "_get_authenticated_user_id", lambda: "user-1")
    result = client.list_workspaces(
        privilege_scope=privilege_scope,
    )

    assert captured["user_id"] == "user-1"
    assert captured["limit"] is None
    assert [workspace.workspace_id for workspace in result] == ["workspace-id"]


def test_mcp_get_cloud_client_uses_configured_workspace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = {
        mcp_cloud.MCP_CONFIG_BEARER_TOKEN: "token",
        mcp_cloud.MCP_CONFIG_WORKSPACE_ID: "workspace-id",
    }
    monkeypatch.setattr(
        mcp_cloud,
        "get_mcp_config",
        lambda _, key: config.get(key),
    )

    client = mcp_cloud._get_cloud_client(None)

    assert client.default_workspace_id == "workspace-id"


@pytest.mark.parametrize("verified_bearer", ["verified-caller-token", "", None])
def test_hosted_mcp_cloud_credentials_require_verified_bearer(
    verified_bearer: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(constants, "_HOSTED_MCP_MODE_ENABLED", True)
    monkeypatch.setenv(constants.CLOUD_BEARER_TOKEN_ENV_VAR, "deployment-token")
    monkeypatch.setenv(constants.CLOUD_CLIENT_ID_ENV_VAR, "deployment-client")
    monkeypatch.setenv(constants.CLOUD_CLIENT_SECRET_ENV_VAR, "deployment-secret")
    monkeypatch.setattr(
        mcp_tool_utils,
        "get_http_headers",
        lambda **_: {"authorization": "Bearer raw-request-token"},
    )
    token = (
        AccessToken(token=verified_bearer, client_id="caller", scopes=[])
        if verified_bearer is not None
        else None
    )
    monkeypatch.setattr(mcp_tool_utils, "get_access_token", lambda: token)
    ctx = Context(mcp_app)

    if not verified_bearer:
        with pytest.raises(
            AirbyteLibInputError, match="require a verified access token"
        ):
            mcp_cloud._get_cloud_client(ctx)
        return

    client = mcp_cloud._get_cloud_client(ctx)

    assert client.bearer_token == verified_bearer
    assert client.client_id is None
    assert client.client_secret is None


@pytest.mark.parametrize(
    "use_bearer", [True, False], ids=["bearer", "client-credentials"]
)
def test_stdio_mcp_cloud_credentials_still_resolve_from_env(
    use_bearer: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(constants, "_HOSTED_MCP_MODE_ENABLED", False)
    monkeypatch.delenv(constants.CLOUD_BEARER_TOKEN_ENV_VAR, raising=False)
    monkeypatch.delenv(constants.CLOUD_CLIENT_ID_ENV_VAR, raising=False)
    monkeypatch.delenv(constants.CLOUD_CLIENT_SECRET_ENV_VAR, raising=False)
    if use_bearer:
        monkeypatch.setenv(constants.CLOUD_BEARER_TOKEN_ENV_VAR, "Bearer local-token")
    else:
        monkeypatch.setenv(constants.CLOUD_CLIENT_ID_ENV_VAR, "local-client")
        monkeypatch.setenv(constants.CLOUD_CLIENT_SECRET_ENV_VAR, "local-secret")

    client = mcp_cloud._get_cloud_client(Context(mcp_app))

    if use_bearer:
        assert client.bearer_token == "local-token"
        assert client.client_id is None
        assert client.client_secret is None
    else:
        assert client.bearer_token is None
        assert client.client_id == "local-client"
        assert client.client_secret == "local-secret"


def test_mcp_describe_cloud_organization_resolves_without_arguments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _stub_organization_features(monkeypatch)

    class DiscoveryClient:
        def get_organization(
            self,
            *,
            organization_id: str | None = None,
            organization_name: str | None = None,
        ) -> CloudOrganization:
            assert organization_id is None
            assert organization_name is None
            return CloudOrganization(
                organization_id="organization-id",
                organization_name="Organization",
                email="test@example.com",
            )

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.describe_organization(
        None,
        organization_id=None,
        organization_name=None,
    )

    assert result.id == "organization-id"
    assert result.name == "Organization"


def test_mcp_describe_cloud_organization_returns_email_and_domain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`describe_organization` reports the contact email and its domain."""
    _stub_organization_features(monkeypatch)

    class DiscoveryClient:
        def get_organization(self, **_: object) -> CloudOrganization:
            return CloudOrganization(
                organization_id="organization-id",
                organization_name="Organization",
                email="Admin@Example.COM",
            )

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.describe_organization(
        None, organization_id="organization-id", organization_name=None
    )

    assert result.email == "Admin@Example.COM"
    assert result.email_domain == "example.com"


def test_mcp_list_cloud_organizations_hides_email_and_reports_domain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`list_organizations` omits contact emails and reports only the domain."""
    _stub_organization_features(monkeypatch)

    class DiscoveryClient:
        def list_organizations(self, **_: object) -> list[CloudOrganization]:
            return [
                CloudOrganization(
                    organization_id="organization-id",
                    organization_name="Organization",
                    email="Admin@Example.COM",
                )
            ]

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.list_organizations(None)

    assert result.organizations[0].email is None
    assert result.organizations[0].email_domain == "example.com"


def test_cloud_organization_email_falls_back_to_org_listing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An org resolved via `get_organization_info` still resolves its email once."""
    monkeypatch.setattr(
        api_util,
        "get_organization_info",
        lambda **_: {"organizationId": "organization-id"},
    )
    list_calls: list[object] = []

    class _OrganizationResponse:
        organization_id = "organization-id"
        email = "listed@example.com"

    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user",
        lambda **_: list_calls.append(_) or [_OrganizationResponse()],
    )
    organization = CloudOrganization("organization-id", bearer_token="token")

    assert organization.email == "listed@example.com"
    assert organization.email == "listed@example.com"
    assert len(list_calls) == 1


def test_cloud_organization_email_domain() -> None:
    """`email_domain` is the lowercased domain of the contact email, or None."""
    assert (
        CloudOrganization(
            organization_id="organization-id",
            email="User@Sub.Example.COM",
        ).email_domain
        == "sub.example.com"
    )
    assert (
        CloudOrganization(
            organization_id="organization-id",
            email="not-an-email",
        ).email_domain
        is None
    )


def test_cloud_client_get_organization_uses_unbounded_organization_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    organizations = [
        CloudOrganization(
            organization_id="organization-id",
            organization_name="Organization",
            email="test@example.com",
        )
    ]
    client = CloudClient(bearer_token="token")
    monkeypatch.setattr(
        api_util,
        "list_organizations_for_user_id",
        lambda **_: (_ for _ in ()).throw(AirbyteCloudError(message="Unavailable")),
    )
    monkeypatch.setattr(
        api_util,
        "get_organization_info",
        lambda **_: (_ for _ in ()).throw(AirbyteCloudError(message="Unavailable")),
    )
    monkeypatch.setattr(client, "_fetch_organizations", lambda: organizations)

    result = client.get_organization(organization_id="organization-id")

    assert result is organizations[0]


@pytest.mark.parametrize(
    ("organizations_or_error", "expected_count", "expected_message"),
    [
        pytest.param([], 0, "No organizations", id="empty-organizations"),
        pytest.param(
            [
                CloudOrganization(
                    organization_id="organization-id-1",
                    organization_name="Organization 1",
                    email="test-1@example.com",
                )
            ],
            1,
            None,
            id="single-organization",
        ),
        pytest.param(
            [
                CloudOrganization(
                    organization_id="organization-id-1",
                    organization_name="Organization 1",
                    email="test-1@example.com",
                ),
                CloudOrganization(
                    organization_id="organization-id-2",
                    organization_name="Organization 2",
                    email="test-2@example.com",
                ),
            ],
            2,
            None,
            id="multiple-organizations",
        ),
        pytest.param(
            AirbyteCloudError(context={"status_code": 401}),
            0,
            "permission",
            id="unauthorized",
        ),
        pytest.param(
            AirbyteCloudError(context={"status_code": 403}),
            0,
            "permission",
            id="forbidden",
        ),
    ],
)
def test_mcp_list_cloud_organizations_discovery(
    monkeypatch: pytest.MonkeyPatch,
    organizations_or_error: list[CloudOrganization] | AirbyteCloudError,
    expected_count: int,
    expected_message: str | None,
) -> None:
    _stub_organization_features(monkeypatch)

    class DiscoveryClient:
        def list_organizations(self, **_: object) -> list[CloudOrganization]:
            if isinstance(organizations_or_error, AirbyteCloudError):
                raise organizations_or_error
            return organizations_or_error

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.list_organizations(None)

    assert len(result.organizations) == expected_count
    if expected_message is not None:
        assert expected_message in (result.message or "")
    else:
        assert result.message is None


def test_mcp_list_cloud_organizations_preserves_missing_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _stub_organization_features(monkeypatch)

    class DiscoveryClient:
        def list_organizations(self, **_: object) -> list[CloudOrganization]:
            return [CloudOrganization(organization_id="organization-id")]

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.list_organizations(None)

    assert result.organizations == [
        mcp_cloud.CloudOrganizationResult(
            id="organization-id",
            name=None,
            email=None,
            enabled_features=[],
        )
    ]


def test_organization_feature_values() -> None:
    """`OrganizationFeature` exposes the org-level feature names."""
    assert OrganizationFeature.DIRECT_ACCESS == "direct_access"
    assert OrganizationFeature.SEARCH_INDEXING == "search_indexing"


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


SOURCE_ID = "33333333-3333-4333-8333-333333333333"
DESTINATION_ID = "44444444-4444-4444-8444-444444444444"

SNOWFLAKE_DEFINITION_ID = next(iter(_SQL_PASSTHROUGH_DESTINATION_DEFINITION_IDS))


def _patch_workspace_connectors(
    monkeypatch: pytest.MonkeyPatch,
    workspace: CloudWorkspace,
    *,
    context_layer: bool = True,
    external_access_source_ids: list[str] | None = None,
    enabled_destination_ids: list[str] | None = None,
    search_indexed_ids: list[str] | None = None,
) -> dict[str, int]:
    """Stub the Cloud listings, Context layer docs, and Fusion enablement for `workspace`.

    Sources in `external_access_source_ids` and destinations in
    `enabled_destination_ids` have agent access enabled (and a docs skill; other
    connectors' docs reads get a 404). Connectors in `search_indexed_ids` have
    indexing enabled. Returns counters of docs (`list`) and enablement
    (`enablement`) calls so tests can assert on lookups.
    """
    calls = {"list": 0, "enablement": 0}
    enabled_ids = set(external_access_source_ids or []) | (
        {"snowflake"}
        if enabled_destination_ids is None
        else set(enabled_destination_ids)
    )

    monkeypatch.setattr(
        workspace,
        "list_sources",
        lambda **_: [
            _seed_source(workspace, "source-1", "GitHub Issues"),
            _seed_source(workspace, "source-2", "Salesforce"),
            _seed_source(workspace, "source-3", "Jira"),
        ],
    )
    monkeypatch.setattr(
        workspace,
        "list_destinations",
        lambda **_: [
            _seed_destination(workspace, "snowflake", SNOWFLAKE_DEFINITION_ID),
            _seed_destination(workspace, "postgres", "not-a-passthrough-definition"),
        ],
    )
    monkeypatch.setattr(
        cloud_workspaces.deployment,
        "is_agents_api_available",
        lambda **_: context_layer,
    )

    def fake_read_cloud_skill_docs(**kwargs: object) -> dict[str, object]:
        calls["list"] += 1
        skill_id = str(kwargs["skill_id"])
        connector_id = skill_id.rsplit(":", 1)[-1]
        if connector_id not in enabled_ids:
            raise AirbyteCloudApiError(status_code=404)
        return {
            "metadata": {
                "id": skill_id,
                "kind": "connector_source",
                "title": connector_id,
                "warnings": [],
            },
            "outline": [],
            "section_id": None,
            "content": [],
        }

    monkeypatch.setattr(
        cloud_workspaces.agents_api_util,
        "read_cloud_skill_docs",
        fake_read_cloud_skill_docs,
    )

    def fake_get_enablement(**kwargs: object) -> ConnectorEnablement:
        calls["enablement"] += 1
        connector_id = str(kwargs["connector_id"])
        return ConnectorEnablement(
            enable_agent_access=connector_id in enabled_ids,
            enable_indexing=connector_id in set(search_indexed_ids or []),
        )

    monkeypatch.setattr(
        cloud_workspaces.agents_api_util,
        "get_cloud_connector_enablement",
        fake_get_enablement,
    )
    return calls


@pytest.mark.parametrize(
    ("connector_type", "feature_filter", "name_contains", "limit", "expected"),
    [
        pytest.param(
            None,
            None,
            None,
            None,
            [
                (
                    "source-1",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
                (
                    "source-2",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
                ("source-3", frozenset()),
                (
                    "snowflake",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_SQL_QUERY},
                ),
                ("postgres", frozenset()),
            ],
            id="all",
        ),
        pytest.param(
            ConnectorType.SOURCE,
            None,
            None,
            None,
            [
                (
                    "source-1",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
                (
                    "source-2",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
                ("source-3", frozenset()),
            ],
            id="sources",
        ),
        pytest.param(
            ConnectorType.DESTINATION,
            None,
            None,
            None,
            [
                (
                    "snowflake",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_SQL_QUERY},
                ),
                ("postgres", frozenset()),
            ],
            id="destinations",
        ),
        pytest.param(
            None,
            ConnectorFeature.DIRECT_ACCESS,
            None,
            None,
            [
                (
                    "source-1",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
                (
                    "source-2",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
                (
                    "snowflake",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_SQL_QUERY},
                ),
            ],
            id="direct_access",
        ),
        pytest.param(
            None,
            ConnectorFeature.DIRECT_API_QUERY,
            None,
            None,
            [
                (
                    "source-1",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
                (
                    "source-2",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
            ],
            id="direct_api_query",
        ),
        pytest.param(
            None,
            ConnectorFeature.DIRECT_SQL_QUERY,
            None,
            None,
            [
                (
                    "snowflake",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_SQL_QUERY},
                )
            ],
            id="direct_sql_query",
        ),
        pytest.param(
            None,
            ConnectorFeature.SEARCH_INDEXING,
            None,
            None,
            [],
            id="search_indexing",
        ),
        pytest.param(
            None,
            ConnectorFeature.DIRECT_ACCESS,
            None,
            2,
            [
                (
                    "source-1",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
                (
                    "source-2",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                ),
            ],
            id="limit_applies_after_feature_filter",
        ),
        pytest.param(
            None,
            None,
            "SALES",
            None,
            [
                (
                    "source-2",
                    {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
                )
            ],
            id="name_contains_is_case_insensitive",
        ),
    ],
)
def test_cloud_workspace_list_connectors(
    monkeypatch: pytest.MonkeyPatch,
    connector_type: ConnectorType | None,
    feature_filter: ConnectorFeature | None,
    name_contains: str | None,
    limit: int | None,
    expected: list[tuple[str, set[ConnectorFeature]]],
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    calls = _patch_workspace_connectors(
        monkeypatch, workspace, external_access_source_ids=["source-1", "source-2"]
    )

    connectors = workspace.list_connectors(
        connector_type=connector_type,
        feature_filter=feature_filter,
        name_contains=name_contains,
        limit=limit,
    )

    assert [(c.connector_id, set(c.enabled_features)) for c in connectors] == expected
    assert all(
        isinstance(c, CloudSource if c.connector_type == "source" else CloudDestination)
        for c in connectors
    )
    # Features come from at most one enablement call per listed connector, never docs.
    assert calls["list"] == 0
    assert calls["enablement"] <= 5


def test_cloud_workspace_list_connectors_stops_probing_at_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    connectors = [
        _seed_source(workspace, "source-1", "GitHub Issues"),
        _seed_source(workspace, "source-2", "Salesforce"),
        _seed_source(workspace, "source-3", "Jira"),
    ]
    monkeypatch.setattr(workspace, "list_sources", lambda **_: connectors)
    monkeypatch.setattr(workspace, "list_destinations", lambda **_: [])

    get_features = MagicMock(return_value=frozenset())
    monkeypatch.setattr(workspace, "_get_connector_features", get_features)

    assert len(workspace.list_connectors(limit=1)) == 1
    assert get_features.call_count == 0

    get_features.reset_mock()
    get_features.side_effect = [
        frozenset(),
        frozenset({ConnectorFeature.DIRECT_ACCESS}),
        frozenset({ConnectorFeature.DIRECT_ACCESS}),
    ]

    results = workspace.list_connectors(
        feature_filter=ConnectorFeature.DIRECT_ACCESS,
        limit=1,
    )

    assert [connector.connector_id for connector in results] == ["source-2"]
    assert get_features.call_count == 2


def test_cloud_workspace_list_connectors_does_not_probe_without_feature_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without `feature_filter`, features stay lazy and no docs probe is issued."""
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    connectors = [
        _seed_source(workspace, "source-1", "GitHub Issues"),
        _seed_source(workspace, "source-2", "Salesforce"),
    ]
    monkeypatch.setattr(workspace, "list_sources", lambda **_: connectors)
    monkeypatch.setattr(workspace, "list_destinations", lambda **_: [])

    get_features = MagicMock()
    monkeypatch.setattr(workspace, "_get_connector_features", get_features)

    results = workspace.list_connectors()

    get_features.assert_not_called()
    assert all(connector._enabled_features is None for connector in results)  # noqa: SLF001


def test_cloud_workspace_list_connectors_rejects_non_positive_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    with pytest.raises(AirbyteLibInputError, match="`limit` must be greater than 0."):
        workspace.list_connectors(limit=0)


def test_cloud_workspace_features_false_without_context_layer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    calls = _patch_workspace_connectors(
        monkeypatch,
        workspace,
        context_layer=False,
        external_access_source_ids=["source-1"],
    )

    connectors = workspace.list_connectors()

    assert workspace.enabled_features == frozenset()
    assert not workspace.is_feature_enabled(OrganizationFeature.SEARCH_INDEXING)
    assert len(connectors) == 5
    assert not any(c.enabled_features for c in connectors)
    assert (
        workspace.list_connectors(feature_filter=ConnectorFeature.DIRECT_ACCESS) == []
    )
    assert calls == {"list": 0, "enablement": 0}


def test_cloud_connector_features_resolve_lazily_and_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    calls = _patch_workspace_connectors(
        monkeypatch, workspace, external_access_source_ids=["source-1"]
    )
    source = _seed_source(workspace, "source-1", "GitHub Issues")
    destination = _seed_destination(workspace, "snowflake", SNOWFLAKE_DEFINITION_ID)

    assert calls == {"list": 0, "enablement": 0}
    assert source.enabled_features == frozenset({
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_API_QUERY,
    })
    assert not source.is_feature_enabled(ConnectorFeature.SEARCH_INDEXING)
    assert calls == {"list": 0, "enablement": 1}
    assert destination.enabled_features == frozenset({
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_SQL_QUERY,
    })
    # Every connector kind resolves features through one enablement call.
    assert calls == {"list": 0, "enablement": 2}
    # Checking more features reuses the cached result.
    for feature in ConnectorFeature:
        source.is_feature_enabled(feature)
        destination.is_feature_enabled(feature)
    assert calls == {"list": 0, "enablement": 2}


@pytest.mark.parametrize(
    ("kind", "agent_access", "indexing", "expected"),
    [
        pytest.param(
            "source",
            True,
            True,
            {
                ConnectorFeature.DIRECT_ACCESS,
                ConnectorFeature.DIRECT_API_QUERY,
                ConnectorFeature.SEARCH_INDEXING,
            },
            id="source_all",
        ),
        pytest.param(
            "source",
            True,
            False,
            {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_API_QUERY},
            id="source_agent_access_only",
        ),
        pytest.param("source", False, False, set(), id="source_none"),
        pytest.param(
            "sql_destination",
            True,
            True,
            {
                ConnectorFeature.DIRECT_ACCESS,
                ConnectorFeature.DIRECT_SQL_QUERY,
                ConnectorFeature.SEARCH_INDEXING,
            },
            id="sql_destination_all",
        ),
        pytest.param(
            "sql_destination",
            True,
            False,
            {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_SQL_QUERY},
            id="sql_destination_agent_access_only",
        ),
        pytest.param(
            "other_destination",
            True,
            True,
            {ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.SEARCH_INDEXING},
            id="non_sql_destination_all",
        ),
        pytest.param(
            "other_destination",
            True,
            False,
            {ConnectorFeature.DIRECT_ACCESS},
            id="non_sql_destination_agent_access_only",
        ),
        pytest.param("other_destination", False, False, set(), id="destination_none"),
    ],
)
def test_cloud_connector_features_map_from_enablement(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    agent_access: bool,
    indexing: bool,
    expected: set[ConnectorFeature],
) -> None:
    """Enablement flags map to connector features; docs are never read for them."""
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    calls = _patch_workspace_connectors(monkeypatch, workspace)
    requests_seen: list[dict[str, object]] = []

    def fake_get_enablement(**kwargs: object) -> ConnectorEnablement:
        requests_seen.append(kwargs)
        return ConnectorEnablement(
            enable_agent_access=agent_access, enable_indexing=indexing
        )

    monkeypatch.setattr(
        cloud_workspaces.agents_api_util,
        "get_cloud_connector_enablement",
        fake_get_enablement,
    )
    connector = (
        _seed_source(workspace, "connector-1", "GitHub Issues")
        if kind == "source"
        else _seed_destination(
            workspace,
            "connector-1",
            SNOWFLAKE_DEFINITION_ID
            if kind == "sql_destination"
            else "not-a-passthrough-definition",
        )
    )

    assert set(connector.enabled_features) == expected
    assert len(requests_seen) == 1
    assert requests_seen[0]["connector_id"] == "connector-1"
    assert requests_seen[0]["connector_type"] == connector.connector_type
    assert calls["list"] == 0


@pytest.mark.parametrize("status_code", [404])
def test_cloud_connector_features_empty_when_enablement_not_found(
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    _patch_workspace_connectors(
        monkeypatch, workspace, external_access_source_ids=["source-1"]
    )

    def fail(**_: object) -> ConnectorEnablement:
        raise AirbyteCloudApiError(status_code=status_code)

    monkeypatch.setattr(
        cloud_workspaces.agents_api_util, "get_cloud_connector_enablement", fail
    )
    source = _seed_source(workspace, "source-1", "GitHub Issues")

    assert source.enabled_features == frozenset()
    assert not source.is_feature_enabled(ConnectorFeature.SEARCH_INDEXING)


_ENABLEMENT_FAILURES = [
    pytest.param(AirbyteCloudApiError(status_code=403), id="forbidden"),
    pytest.param(AirbyteCloudApiError(status_code=500), id="server_error"),
    pytest.param(AirbyteCloudApiError(status_code=503), id="service_unavailable"),
    pytest.param(requests.ConnectionError("connection reset"), id="transport"),
    pytest.param(AirbyteCloudError(message="Malformed enablement"), id="malformed"),
]


@pytest.mark.parametrize("error", _ENABLEMENT_FAILURES)
def test_cloud_connector_features_raise_on_enablement_failure(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    _patch_workspace_connectors(monkeypatch, workspace)

    def fail(**_: object) -> ConnectorEnablement:
        raise error

    monkeypatch.setattr(
        cloud_workspaces.agents_api_util, "get_cloud_connector_enablement", fail
    )
    destination = _seed_destination(workspace, "snowflake", SNOWFLAKE_DEFINITION_ID)

    with pytest.raises(type(error)):
        _ = destination.enabled_features


def test_cloud_connector_enablement_rejects_malformed_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A response missing the enablement flags raises `AirbyteCloudError`, not "not enabled"."""
    monkeypatch.setattr(
        cloud_workspaces.agents_api_util,
        "make_cloud_agent_request",
        lambda **_: {"actorId": "source-1"},
    )
    credentials = cloud_credentials._AirbyteCredentials.from_auth(  # noqa: SLF001
        bearer_token="token", env_vars=False
    )

    with pytest.raises(
        AirbyteCloudError, match="Malformed Airbyte Cloud enablement"
    ) as exc_info:
        cloud_workspaces.agents_api_util.get_cloud_connector_enablement(
            connector_id=SOURCE_ID,
            connector_type=ConnectorType.SOURCE,
            credentials=credentials,
        )
    assert (exc_info.value.context or {})["path"] == f"/sources/{SOURCE_ID}/enablement"


def test_cloud_connector_enablement_parses_destination_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests_seen: list[dict[str, object]] = []

    def fake_request(**kwargs: object) -> dict[str, object]:
        requests_seen.append(kwargs)
        return {
            "organizationId": "organization-id",
            "workspaceId": "workspace-id",
            "actorId": "destination-1",
            "actorType": "destination",
            "enable_agent_access": True,
            "enable_indexing": True,
            "enable_backfill": True,
            "backfill_start_time": "2026-09-01T00:00:00Z",
        }

    monkeypatch.setattr(
        cloud_workspaces.agents_api_util, "make_cloud_agent_request", fake_request
    )
    credentials = cloud_credentials._AirbyteCredentials.from_auth(  # noqa: SLF001
        bearer_token="token", env_vars=False
    )

    enablement = cloud_workspaces.agents_api_util.get_cloud_connector_enablement(
        connector_id=DESTINATION_ID,
        connector_type=ConnectorType.DESTINATION,
        credentials=credentials,
    )

    assert requests_seen[0]["method"] == "GET"
    assert requests_seen[0]["path"] == f"/destinations/{DESTINATION_ID}/enablement"
    assert enablement.enable_agent_access is True
    assert enablement.enable_indexing is True
    assert enablement.enable_backfill is True
    assert enablement.workspace_id == "workspace-id"
    assert enablement.actor_type == "destination"
    assert enablement.backfill_start_time is not None


def test_cloud_destination_external_access_requires_context_layer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    calls = _patch_workspace_connectors(monkeypatch, workspace, context_layer=False)

    assert workspace.enabled_features == frozenset()
    destination = _seed_destination(workspace, "snowflake", SNOWFLAKE_DEFINITION_ID)
    assert not destination.is_feature_enabled(ConnectorFeature.DIRECT_ACCESS)
    assert calls == {"list": 0, "enablement": 0}


def test_cloud_destination_features_empty_when_agent_access_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    _patch_workspace_connectors(monkeypatch, workspace, enabled_destination_ids=[])

    destination = _seed_destination(workspace, "snowflake", SNOWFLAKE_DEFINITION_ID)
    assert destination.enabled_features == frozenset()


def test_cloud_connector_features_ignore_docs_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Docs failures no longer affect feature flags."""
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    _patch_workspace_connectors(monkeypatch, workspace)
    monkeypatch.setattr(
        cloud_workspaces.agents_api_util,
        "read_cloud_skill_docs",
        lambda **_: (_ for _ in ()).throw(
            AirbyteCloudError(context={"status_code": 500})
        ),
    )

    destination = _seed_destination(workspace, "snowflake", SNOWFLAKE_DEFINITION_ID)
    assert destination.enabled_features == frozenset({
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_SQL_QUERY,
    })


@pytest.mark.parametrize("error", _ENABLEMENT_FAILURES)
def test_mcp_list_cloud_connectors_enablement_failure_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    """Enablement failures degrade to `"unknown"` in `list_connectors`, never raise."""
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    calls = _patch_workspace_connectors(
        monkeypatch,
        workspace,
        external_access_source_ids=["source-1", "source-2", "source-3"],
    )

    def fail_for_source_2(**kwargs: object) -> ConnectorEnablement:
        calls["enablement"] += 1
        if kwargs["connector_id"] == "source-2":
            raise error
        return ConnectorEnablement(enable_agent_access=True, enable_indexing=False)

    monkeypatch.setattr(
        cloud_workspaces.agents_api_util,
        "get_cloud_connector_enablement",
        fail_for_source_2,
    )
    monkeypatch.setattr(mcp_cloud, "_get_cloud_workspace", lambda _ctx, _id: workspace)

    results = mcp_cloud.list_connectors(
        None,
        connector_type=ConnectorType.SOURCE,
        workspace_id=None,
        name_contains=None,
        limit=None,
        feature_filter=ConnectorFeature.DIRECT_ACCESS,
    )

    workspace_wide = isinstance(error, requests.RequestException) or (
        isinstance(error, AirbyteCloudApiError) and error.status_code == 503
    )
    source_features = [
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_API_QUERY,
    ]
    assert [result.id for result in results] == ["source-1", "source-2", "source-3"]
    assert [result.enabled_features for result in results] == [
        source_features,
        mcp_cloud.FEATURES_UNKNOWN,
        mcp_cloud.FEATURES_UNKNOWN if workspace_wide else source_features,
    ]
    assert any("enabled features are unknown" in w for w in results[1].warnings)
    is_forbidden = isinstance(error, AirbyteCloudApiError) and error.status_code == 403
    assert (
        any(api_util.FORBIDDEN_RESOURCE_GUIDANCE in w for w in results[1].warnings)
        is is_forbidden
    )
    # A 502/503/504 or transport failure stops further enablement lookups; a 403 does not.
    assert calls["enablement"] == (2 if workspace_wide else 3)


@pytest.mark.parametrize("error", _ENABLEMENT_FAILURES)
def test_mcp_describe_cloud_connector_enablement_failure_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    """Enablement failures degrade to `"unknown"` in `describe_connector`."""
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    calls = _patch_workspace_connectors(monkeypatch, workspace)

    def fail(**_: object) -> ConnectorEnablement:
        raise error

    monkeypatch.setattr(
        cloud_workspaces.agents_api_util, "get_cloud_connector_enablement", fail
    )
    source = _seed_source(workspace, "source-1", "GitHub Issues")
    source._connector_definition = SimpleNamespace(  # noqa: SLF001
        name="GitHub", docker_repository="airbyte/source-github"
    )

    result = mcp_cloud._describe_cloud_connector(  # noqa: SLF001
        source,
        with_config=False,
        with_replication_details=False,
        with_direct_access_guidance=False,
        with_data_replication_docs=False,
    )

    assert result.enabled_features == mcp_cloud.FEATURES_UNKNOWN
    assert result.integration_name == "GitHub"
    assert any("enabled features are unknown" in w for w in result.warnings)
    is_forbidden = isinstance(error, AirbyteCloudApiError) and error.status_code == 403
    assert (
        any(api_util.FORBIDDEN_RESOURCE_GUIDANCE in w for w in result.warnings)
        is is_forbidden
    )
    assert calls["list"] == 0


@pytest.mark.parametrize("status", [403, 404, 500])
def test_mcp_describe_cloud_connector_docs_failure_keeps_features(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
) -> None:
    """A docs lookup failure is a warning; features still come from enablement."""
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    _patch_workspace_connectors(
        monkeypatch, workspace, external_access_source_ids=["source-1"]
    )
    monkeypatch.setattr(
        cloud_workspaces.agents_api_util,
        "read_cloud_skill_docs",
        lambda **_: (_ for _ in ()).throw(
            AirbyteCloudApiError(
                status_code=status,
                context={
                    "response_text": '{"detail":"Safe detail", "data":{"message":"PRIVATE_DATA"}}'
                },
            )
        ),
    )
    source = _seed_source(workspace, "source-1", "GitHub Issues")
    source._connector_definition = SimpleNamespace(  # noqa: SLF001
        name="GitHub", docker_repository="airbyte/source-github"
    )

    result = mcp_cloud._describe_cloud_connector(  # noqa: SLF001
        source,
        with_config=False,
        with_replication_details=False,
        with_direct_access_guidance=False,
        with_data_replication_docs=False,
    )

    assert result.enabled_features == [
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_API_QUERY,
    ]
    expected = "Connector direct-access docs lookup failed: Safe detail"
    if status == 403:
        expected += " " + api_util.FORBIDDEN_RESOURCE_GUIDANCE
    assert result.warnings == [expected]


@pytest.mark.parametrize(
    ("feature_filter", "expected_ids", "expected_flags"),
    [
        pytest.param(
            None,
            ["source-1", "source-2", "source-3"],
            [mcp_cloud.FEATURES_NOT_CHECKED] * 3,
            id="no_filter",
        ),
        pytest.param(
            ConnectorFeature.SEARCH_INDEXING,
            [],
            [],
            id="search_indexing",
        ),
    ],
)
def test_mcp_list_cloud_connectors_source_features(
    monkeypatch: pytest.MonkeyPatch,
    feature_filter: ConnectorFeature | None,
    expected_ids: list[str],
    expected_flags: list[list[ConnectorFeature] | str],
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    _patch_workspace_connectors(
        monkeypatch, workspace, external_access_source_ids=["source-1", "source-2"]
    )
    monkeypatch.setattr(mcp_cloud, "_get_cloud_workspace", lambda _ctx, _id: workspace)

    results = mcp_cloud.list_connectors(
        None,
        connector_type=ConnectorType.SOURCE,
        workspace_id=None,
        name_contains=None,
        limit=None,
        feature_filter=feature_filter,
    )

    assert [result.id for result in results] == expected_ids
    assert [result.enabled_features for result in results] == expected_flags
    assert all(result.url.endswith(f"/source/{result.id}") for result in results)


@pytest.mark.parametrize(
    ("feature_filter", "expected_ids", "expected_flags"),
    [
        pytest.param(
            None,
            ["snowflake", "postgres"],
            [mcp_cloud.FEATURES_NOT_CHECKED] * 2,
            id="no_filter",
        ),
        pytest.param(
            ConnectorFeature.DIRECT_SQL_QUERY,
            ["snowflake"],
            [[ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_SQL_QUERY]],
            id="direct_sql_query",
        ),
        pytest.param(
            ConnectorFeature.DIRECT_ACCESS,
            ["snowflake"],
            [[ConnectorFeature.DIRECT_ACCESS, ConnectorFeature.DIRECT_SQL_QUERY]],
            id="direct_access",
        ),
        pytest.param(ConnectorFeature.SEARCH_INDEXING, [], [], id="search_indexing"),
    ],
)
def test_mcp_list_cloud_connectors_destination_features(
    monkeypatch: pytest.MonkeyPatch,
    feature_filter: ConnectorFeature | None,
    expected_ids: list[str],
    expected_flags: list[list[ConnectorFeature] | str],
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    _patch_workspace_connectors(monkeypatch, workspace)
    monkeypatch.setattr(mcp_cloud, "_get_cloud_workspace", lambda _ctx, _id: workspace)

    results = mcp_cloud.list_connectors(
        None,
        connector_type=ConnectorType.DESTINATION,
        workspace_id=None,
        name_contains=None,
        limit=None,
        feature_filter=feature_filter,
    )

    assert [result.id for result in results] == expected_ids
    assert [result.enabled_features for result in results] == expected_flags


@pytest.mark.parametrize(
    "connector_type",
    [
        pytest.param(ConnectorType.SOURCE, id="sources"),
        pytest.param(ConnectorType.DESTINATION, id="destinations"),
        pytest.param(None, id="all"),
    ],
)
@pytest.mark.parametrize("limit", [0, -1])
def test_mcp_list_cloud_connectors_rejects_non_positive_limit(
    monkeypatch: pytest.MonkeyPatch,
    connector_type: ConnectorType | None,
    limit: int,
) -> None:
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    monkeypatch.setattr(mcp_cloud, "_get_cloud_workspace", lambda _ctx, _id: workspace)

    with pytest.raises(AirbyteLibInputError, match="`limit` must be greater than 0."):
        mcp_cloud.list_connectors(
            None,
            connector_type=connector_type,
            workspace_id=None,
            name_contains=None,
            limit=limit,
        )


def _make_workspace(
    monkeypatch: pytest.MonkeyPatch,
    *,
    organization_info: dict[str, object] | Exception,
    configured_organization_id: str | None = None,
) -> CloudWorkspace:
    """Return a `CloudWorkspace` whose organization lookup is stubbed."""
    workspace = CloudWorkspace(
        workspace_id="workspace-id",
        bearer_token="token",
        organization_id=configured_organization_id,
    )

    def fake_organization_info(self: CloudWorkspace) -> dict[str, object]:
        if isinstance(organization_info, Exception):
            raise organization_info
        return organization_info

    monkeypatch.setattr(
        CloudWorkspace, "_organization_info", property(fake_organization_info)
    )
    return workspace


@pytest.mark.parametrize(
    ("available", "expected"),
    [
        pytest.param(True, True, id="enabled"),
        pytest.param(False, False, id="unavailable"),
    ],
)
def test_cloud_workspace_enabled_features(
    monkeypatch: pytest.MonkeyPatch,
    available: bool,
    expected: bool,
) -> None:
    """`enabled_features` is answered from API roots alone, with zero HTTP calls."""
    workspace = _make_workspace(
        monkeypatch, organization_info={"organizationId": "organization-id"}
    )
    monkeypatch.setattr(
        cloud_workspaces.deployment,
        "is_agents_api_available",
        lambda **_: available,
    )
    monkeypatch.setattr(
        "requests.request",
        lambda *_args, **_kwargs: pytest.fail("enabled_features must not call HTTP"),
    )

    assert (OrganizationFeature.DIRECT_ACCESS in workspace.enabled_features) is expected
    assert not workspace.is_feature_enabled(OrganizationFeature.SEARCH_INDEXING)


@pytest.mark.parametrize(
    ("workspaces_or_error", "expect_message", "organization_name"),
    [
        pytest.param(
            [
                CloudWorkspaceInfo(
                    workspaceId="workspace-id",
                    name="Workspace",
                    organizationId="organization-id",
                ),
                CloudWorkspaceInfo(
                    workspaceId="workspace-without-org",
                    name="Workspace without organization",
                    organizationId=None,
                ),
            ],
            False,
            "Organization",
            id="org-less-public-api",
        ),
        pytest.param(
            [
                CloudWorkspaceInfo(
                    workspaceId="workspace-id",
                    name="Workspace",
                    organizationId="organization-id",
                ),
                CloudWorkspaceInfo(
                    workspaceId="workspace-without-org",
                    name="Workspace without organization",
                    organizationId=None,
                ),
            ],
            False,
            None,
            id="org-less-public-api-without-organization-name",
        ),
        pytest.param(
            AirbyteCloudError(context={"status_code": 401}),
            True,
            None,
            id="unauthorized",
        ),
        pytest.param(
            AirbyteCloudError(context={"status_code": 403}),
            True,
            None,
            id="forbidden",
        ),
    ],
)
@pytest.mark.parametrize(
    "stored_default_id", [None, "workspace-id", "filtered-workspace"]
)
def test_mcp_list_cloud_workspaces_discovery(
    monkeypatch: pytest.MonkeyPatch,
    workspaces_or_error: list[CloudWorkspaceInfo] | AirbyteCloudError,
    expect_message: bool,
    organization_name: str | None,
    stored_default_id: str | None,
) -> None:
    captured_organization_id: str | None = "unset"

    class DiscoveryClient:
        organization_id: str | None = None
        public_api_root: str = api_util.CLOUD_API_ROOT

        def resolve_default_workspace_id(self) -> str:
            return "workspace-id"

        def get_user_default_workspace_id(self) -> str | None:
            return stored_default_id

        def list_workspaces(
            self, *, organization_id: str | None = None, **_: object
        ) -> list[CloudWorkspaceInfo]:
            nonlocal captured_organization_id
            captured_organization_id = organization_id
            if isinstance(workspaces_or_error, AirbyteCloudError):
                raise workspaces_or_error
            return workspaces_or_error

        def get_organization(self, *, organization_id: str) -> CloudOrganization:
            return CloudOrganization(
                organization_id=organization_id,
                organization_name=organization_name,
            )

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.list_workspaces(
        None,
        organization_id=None,
        organization_name=None,
        name_contains=None,
        limit=None,
        privilege_scope=WorkspacePrivilegeScope.MEMBER_OF,
    )

    assert captured_organization_id is None
    assert any(
        "set_default_workspace" in hint and "change" in hint
        for hint in result.discovery_hints
    )
    expected_default = (
        "workspace-id"
        if not expect_message and stored_default_id == "workspace-id"
        else None
    )
    assert result.default_workspace_id == expected_default
    if expect_message:
        assert result.workspaces == []
        assert "permission" in (result.message or "")
    else:
        assert result.workspaces[0].workspace_id == "workspace-id"
        assert result.workspaces[0].workspace_url == (
            "https://cloud.airbyte.com/workspaces/workspace-id"
        )
        assert result.workspaces[1].organization_id is None
        assert result.workspaces[0].organization_name == organization_name
        assert result.workspaces[1].organization_name is None
        assert result.message == (
            "Resolved organization Organization (organization-id) for these credentials."
            if organization_name is not None
            else "Resolved organization organization-id for these credentials."
        )


def test_mcp_list_cloud_organizations_forwards_filter_and_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _stub_organization_features(monkeypatch)
    captured: dict[str, object] = {}

    class DiscoveryClient:
        def list_organizations(self, **kwargs: object) -> list[CloudOrganization]:
            captured.update(kwargs)
            return [
                CloudOrganization(
                    organization_id="organization-id",
                    organization_name="Development",
                    email="test@example.com",
                )
            ]

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.list_organizations(
        None,
        name_contains="develop",
        limit=1,
    )

    assert captured == {"name_contains": "develop", "feature_filter": None, "limit": 1}
    assert len(result.organizations) == 1
    assert (
        result.message == "Showing the first 1 organizations; more may exist. "
        "Pass `name_contains` to narrow the search, or a larger `limit`."
    )


@pytest.mark.parametrize(
    ("feature_filter", "expected_fragment"),
    [
        pytest.param(None, "Verify the credentials", id="no_filter"),
        pytest.param(
            OrganizationFeature.DIRECT_ACCESS,
            "have `direct_access` enabled",
            id="feature_filter",
        ),
    ],
)
def test_mcp_list_cloud_organizations_empty_message(
    monkeypatch: pytest.MonkeyPatch,
    feature_filter: ConnectorFeature | None,
    expected_fragment: str,
) -> None:
    class DiscoveryClient:
        def list_organizations(self, **_: object) -> list[CloudOrganization]:
            return []

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.list_organizations(None, feature_filter=feature_filter)

    assert result.organizations == []
    assert expected_fragment in (result.message or "")


@pytest.mark.parametrize(
    ("context_layer", "expected"),
    [
        pytest.param(False, False, id="no_context_layer"),
        pytest.param(True, True, id="enabled"),
    ],
)
def test_cloud_organization_feature_flags(
    monkeypatch: pytest.MonkeyPatch,
    context_layer: bool,
    expected: bool,
) -> None:
    """`enabled_features` reflects Context layer availability without any HTTP call."""
    monkeypatch.setattr(
        cloud_organizations.deployment,
        "is_agents_api_available",
        lambda **_: context_layer,
    )
    organization = CloudOrganization("organization-id", bearer_token="token")

    assert (
        OrganizationFeature.DIRECT_ACCESS in organization.enabled_features
    ) is expected
    assert not organization.is_feature_enabled(OrganizationFeature.SEARCH_INDEXING)


@pytest.mark.parametrize(
    ("feature_filter", "limit", "expected_ids"),
    [
        pytest.param(None, None, ["disabled", "enabled"], id="no_filter"),
        pytest.param(
            OrganizationFeature.DIRECT_ACCESS,
            None,
            ["disabled", "enabled"],
            id="direct_access",
        ),
        pytest.param(
            OrganizationFeature.SEARCH_INDEXING, None, [], id="search_indexing"
        ),
        pytest.param(
            OrganizationFeature.DIRECT_ACCESS,
            1,
            ["disabled"],
            id="limit_after_filter",
        ),
    ],
)
def test_cloud_client_list_organizations_feature_filter(
    monkeypatch: pytest.MonkeyPatch,
    feature_filter: OrganizationFeature | None,
    limit: int | None,
    expected_ids: list[str],
) -> None:
    organizations = [
        CloudOrganization("disabled", bearer_token="token"),
        CloudOrganization("enabled", bearer_token="token"),
    ]
    client = CloudClient(bearer_token="token")
    monkeypatch.setattr(client, "_fetch_organizations", lambda: organizations)
    monkeypatch.setattr(
        cloud_organizations.deployment,
        "is_agents_api_available",
        lambda **_: True,
    )

    result = client.list_organizations(feature_filter=feature_filter, limit=limit)

    assert [organization.organization_id for organization in result] == expected_ids


def test_mcp_list_cloud_organizations_reports_feature_flags(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _stub_organization_features(monkeypatch, enabled=True)
    captured: dict[str, object] = {}

    class DiscoveryClient:
        def list_organizations(self, **kwargs: object) -> list[CloudOrganization]:
            captured.update(kwargs)
            return [CloudOrganization("organization-id", bearer_token="token")]

    monkeypatch.setattr(mcp_cloud, "_get_cloud_client", lambda _: DiscoveryClient())

    result = mcp_cloud.list_organizations(
        None, feature_filter=OrganizationFeature.DIRECT_ACCESS
    )

    assert captured["feature_filter"] is OrganizationFeature.DIRECT_ACCESS
    assert result.organizations[0].enabled_features == [
        OrganizationFeature.DIRECT_ACCESS
    ]


def test_cloud_organization_fetch_returns_cached_info_after_refresh_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    responses: list[dict[str, object] | Exception] = [
        {"organizationName": "cached"},
        RuntimeError("temporary error"),
    ]

    def fake_get_organization_info(**_: object) -> dict[str, object]:
        response = responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    monkeypatch.setattr(api_util, "get_organization_info", fake_get_organization_info)
    organization = CloudOrganization("organization-id", bearer_token="token")

    assert organization._fetch_organization_info() == {"organizationName": "cached"}  # noqa: SLF001
    assert organization._fetch_organization_info(force_refresh=True) == {  # noqa: SLF001
        "organizationName": "cached"
    }


def test_cloud_organization_get_billing_status(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        api_util,
        "get_organization_info",
        lambda **_: {
            "billing": {
                "paymentStatus": "okay",
                "subscriptionStatus": "subscribed",
            }
        },
    )
    organization = CloudOrganization(organization_id="organization-id")
    result = organization.get_billing_status()
    assert result.payment_status == "okay"
    assert result.subscription_status == "subscribed"
    assert result.is_account_locked is False


def test_cloud_organization_get_billing_status_requires_billing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        api_util, "get_organization_info", lambda **_: {"organizationId": "org-1"}
    )
    organization = CloudOrganization(organization_id="organization-id")
    with pytest.raises(AirbyteCloudError, match="billing details"):
        organization.get_billing_status()


def test_cloud_organization_get_billing_status_wraps_transport_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def get_organization_info(**_: object) -> None:
        raise requests.ConnectionError("reset")

    monkeypatch.setattr(api_util, "get_organization_info", get_organization_info)
    organization = CloudOrganization(organization_id="organization-id")
    with pytest.raises(
        AirbyteCloudError, match="Failed to retrieve organization billing"
    ):
        organization.get_billing_status()
