# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
"""Cloud connectors module for working with Cloud sources and destinations.

This module provides classes for working with Cloud sources and destinations. Rather
than creating `CloudConnector` objects directly, it is recommended to use the
`airbyte.cloud.workspaces` module to create and manage cloud connector objects.

Classes:
  - `CloudConnector`: A cloud connector object.
  - `CloudSource`: A cloud source object.
  - `CloudDestination`: A cloud destination object.

## Usage Examples

Obtain a cloud source object and run a `check` on it:

```python
from airbyte.cloud import CloudWorkspace

workspace = CloudWorkspace(
    workspace_id="...",
    client_id="...",
    client_secret="...",
)

# Get the cloud source object
cloud_source = workspace.get_source("...")

# Check the source configuration and credentials
check_result = cloud_source.check()
if check_result:
    # Truthy if the check was successful
    print("Check successful")
else:
    # Stringify the check result to get the error message
    print(f"Check failed: {check_result}")
```

Search a source's indexed data, once search indexing is enabled for it:

```python
from airbyte.cloud import ExternalSearchType

print(cloud_source.get_search_status())

search_result = cloud_source.execute_search_query(
    "refund requests from ACME",
    search_type=ExternalSearchType.KEYWORD,
    limit=5,
)
for hit in search_result.hits:
    print(hit.stream_name, hit.entity_id, hit.score)
```
"""

from __future__ import annotations

from datetime import UTC, datetime
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol
from uuid import uuid4

import jsonschema
import requests
import yaml
from pydantic import ValidationError

from airbyte import exceptions as exc
from airbyte._connector_base import _json_path_from_absolute_path
from airbyte._direct_connectors import api_util as agents_api_util
from airbyte._direct_connectors import connector_docs
from airbyte._direct_connectors.actions import (
    AgentReadAction,
    _build_params,
)
from airbyte._direct_connectors.models import (
    _SQL_PASSTHROUGH_DESTINATION_DIALECTS,
    _SQL_PASSTHROUGH_DESTINATION_NAMES,
    ConnectorEnablement,
    DirectAccessGuidance,
    ExternalApiExecuteResult,
    ExternalApiReadOnlyAction,
    ExternalApiWriteAction,
    ExternalSearchResult,
    ExternalSearchStatusResult,
    ExternalSearchStreamFilter,
    ExternalSearchType,
    _DirectConnectorInspectResult,
)
from airbyte._util import api_util, text_util
from airbyte._util.api_util import get_web_url_root
from airbyte._util.schema_validation import validate_config_against_schema
from airbyte.cloud.connector_builder import CloudConnectorBuilderProject
from airbyte.cloud.connector_builder._util import unwrap_builder_manifest
from airbyte.cloud.models import (
    DEFAULT_CHECK_TIMEOUT_SECONDS,
    CheckResult,
    CloudCustomSourceDefinitionInfo,
    CloudDestinationInfo,
    CloudSourceCatalogDiffStreamSummary,
    CloudSourceCatalogDiscoverResult,
    CloudSourceInfo,
    ConnectorFeature,
    ConnectorType,
    _DeclarativeSourceDefinitionResponseLike,
    _DestinationResponseLike,
    _SourceResponseLike,
)
from airbyte.registry import ApiDocsUrl, get_connector_api_docs_urls
from airbyte.secrets.hydration import hydrate_secrets


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from airbyte.cloud.connections import CloudConnection
    from airbyte.cloud.workspaces import CloudWorkspace
    from airbyte.secrets.base import SecretString


_MAX_SEARCH_LIMIT = 100
"""The largest `limit` the Cloud search API accepts."""

_SNIPPET_MAX_CONTEXT_CHARS = 512
"""The default `max_context_chars` for a search that leaves out `entity_data`."""

_SEARCH_NOT_ENABLED_GUIDANCE = (
    "Search requires search indexing to be enabled for this connector, or for a source "
    "synced to this destination. Check `enabled_features` on the connector for "
    "`search_indexing`."
)


_GENERIC_CONFLICT_MESSAGES = frozenset(
    {
        "The request conflicts with the current resource state.",
        "Airbyte Cloud returned HTTP 409.",
    }
)
"""409 messages that carry no Cloud detail: the platform default and PyAirbyte's fallback."""


def _get_catalog_discover_result(
    *,
    discover_request_id: str,
    api_root: str,
    config_api_root: str | None,
    client_id: SecretString | None,
    client_secret: SecretString | None,
    bearer_token: SecretString | None,
) -> CloudSourceCatalogDiscoverResult:
    """Get a source-discover result using Config API credentials."""
    if not isinstance(discover_request_id, str) or not discover_request_id.strip():
        raise exc.AirbyteLibInputError(
            message="`discover_request_id` must be a non-empty string.",
            context={"discover_request_id": discover_request_id},
        )

    command_status = api_util.get_command_status(
        discover_request_id,
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    request_status = command_status["status"]
    if request_status != "completed":
        return CloudSourceCatalogDiscoverResult(
            discover_request_id=discover_request_id,
            request_status=request_status,
        )

    output = api_util.get_discover_command_output(
        discover_request_id,
        api_root=api_root,
        config_api_root=config_api_root,
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
    )
    failure = output.get("failureReason")
    failure_reason = failure.get("externalMessage") if isinstance(failure, dict) else None
    catalog = output.get("catalog")
    stream_count = len(catalog["streams"]) if catalog is not None else None
    return CloudSourceCatalogDiscoverResult(
        discover_request_id=discover_request_id,
        request_status=request_status,
        outcome=output["status"],
        source_catalog_id=output.get("catalogId"),
        stream_count=stream_count,
        failure_reason=failure_reason,
    )


def _build_catalog_diff_result(
    source_catalog_id: str,
    response: dict[str, Any],
) -> CloudSourceCatalogDiscoverResult:
    """Build a bounded summary of the Config API catalog-diff response."""
    transforms = response["catalog_diff"]["transforms"]
    summaries = []
    for transform in transforms:
        descriptor = transform["streamDescriptor"]
        update_stream = transform.get("updateStream") or {}
        field_transforms = update_stream.get("fieldTransforms", [])
        attribute_transforms = update_stream.get("streamAttributeTransforms", [])
        breaking_flags = [
            change["breaking"]
            for change in [*field_transforms, *attribute_transforms]
            if "breaking" in change
        ]
        summaries.append(
            CloudSourceCatalogDiffStreamSummary(
                stream_name=descriptor["name"],
                stream_namespace=descriptor.get("namespace"),
                transform_type=transform["transformType"],
                breaking_flags=breaking_flags,
                field_additions_count=sum(
                    change["transformType"] == "add_field" for change in field_transforms
                ),
                field_removals_count=sum(
                    change["transformType"] == "remove_field" for change in field_transforms
                ),
            )
        )
    return CloudSourceCatalogDiscoverResult(
        source_catalog_id=source_catalog_id,
        catalog_diff_summary=summaries,
        schema_change=response["schema_change"],
    )


class _ConnectorDefinitionLike(Protocol):
    """The connector definition fields PyAirbyte reads from the Cloud public API."""

    name: str
    docker_repository: str


class CloudConnector:  # noqa: PLR0904  # Too many public methods
    """A cloud connector is a deployed source or destination on Airbyte Cloud.

    You can use a connector object to manage the connector.
    """

    def __init__(
        self,
        workspace: CloudWorkspace,
        connector_id: str,
        *,
        connector_type: ConnectorType | None = None,
    ) -> None:
        """Initialize a cloud connector object."""
        self.workspace = workspace
        """The workspace that the connector belongs to."""
        self.connector_id = connector_id
        """The ID of the connector."""

        self._connector_type: ConnectorType | None = connector_type
        """The type of the connector. (`None` until resolved for untyped connectors.)"""

        self._connector_info: CloudSourceInfo | CloudDestinationInfo | None = None
        """The connection info object. (Cached.)"""

        self._enabled_features: frozenset[ConnectorFeature] | None = None
        """Features enabled for this connector. (Cached; `None` until resolved.)"""

        self._enablement: ConnectorEnablement | None = None
        """Fusion enablement lookup result. (Cached; `None` until fetched.)"""

        self._enablement_error: exc.AirbyteCloudError | None = None
        """The 404 (no active connector of this kind) that answered the enablement
        lookup, if any. (Cached; other failures, including 403s, are never cached.)"""

        self._context_layer_details: _DirectConnectorInspectResult | None = None
        """Context Layer `inspect` result. (Cached; `None` until fetched.)"""

        self._connector_definition: _ConnectorDefinitionLike | None = None
        """The connector definition lookup result. (Cached; `None` until fetched.)"""

    def _get_enabled_features(self) -> frozenset[ConnectorFeature]:
        """Return the enabled features, resolving them through the workspace on first use."""
        if self._enabled_features is None:
            self._enabled_features = self.workspace._get_connector_features(self)  # noqa: SLF001

        return self._enabled_features

    @property
    def enabled_features(self) -> frozenset[ConnectorFeature]:
        """The features enabled for this connector. Resolved on first access and cached."""
        return self._get_enabled_features()

    def is_feature_enabled(self, feature: ConnectorFeature) -> bool:
        """Whether `feature` is enabled for this connector.

        Uses the cached feature set when available; otherwise resolves it with a single
        enablement lookup, unless `feature` can never be enabled for this connector.
        Enablement lookup failures other than a 404, including a 403, are raised.
        """
        if self._enabled_features is not None:
            return feature in self._enabled_features
        if feature == ConnectorFeature.DIRECT_API_ACTION:
            return False
        if (
            feature == ConnectorFeature.DIRECT_SQL_QUERY
            and self.connector_type == ConnectorType.SOURCE
        ) or (
            feature == ConnectorFeature.DIRECT_API_QUERY
            and self.connector_type == ConnectorType.DESTINATION
        ):
            return False
        return feature in self.enabled_features

    @property
    def name(self) -> str | None:
        """Get the display name of the connector, if available.

        E.g. "My Postgres Source", not the canonical connector name ("source-postgres").
        """
        if not self._connector_info:
            self._connector_info = self._fetch_connector_info()

        return self._connector_info.name

    @property
    def definition_id(self) -> str:
        """Get the connector definition ID.

        E.g. the definition ID for `source-postgres`, not the ID of this deployed connector.
        """
        if not self._connector_info:
            self._connector_info = self._fetch_connector_info()

        return self._connector_info.definition_id

    @property
    def connector_type(self) -> ConnectorType:
        """The connector's kind; may make an API call on first access when untyped."""
        if self._connector_type is None:
            if isinstance(self._connector_info, CloudSourceInfo):
                self._connector_type = ConnectorType.SOURCE
            elif isinstance(self._connector_info, CloudDestinationInfo):
                self._connector_type = ConnectorType.DESTINATION
            else:
                self._connector_type, response = api_util.get_connector(
                    self.connector_id,
                    api_root=self.workspace.api_root,
                    client_id=self.workspace.client_id,
                    client_secret=self.workspace.client_secret,
                    bearer_token=self.workspace.bearer_token,
                )
                self._connector_info = (
                    CloudSourceInfo.from_api_response(response)
                    if self._connector_type is ConnectorType.SOURCE
                    else CloudDestinationInfo.from_api_response(response)
                )
        return self._connector_type

    def as_cloud_source(self) -> CloudSource:
        """Return this connector as a `CloudSource`, resolving its kind if needed."""
        if isinstance(self, CloudSource):
            return self

        if self.connector_type != ConnectorType.SOURCE:
            raise exc.AirbyteLibInputError(
                message=(
                    f"Connector {self.connector_id} is a {self.connector_type}, not a source."
                ),
            )

        result = CloudSource(workspace=self.workspace, connector_id=self.connector_id)
        result._connector_info = self._connector_info  # noqa: SLF001
        return result

    def as_cloud_destination(self) -> CloudDestination:
        """Return this connector as a `CloudDestination`, resolving its kind if needed."""
        if isinstance(self, CloudDestination):
            return self

        if self.connector_type != ConnectorType.DESTINATION:
            raise exc.AirbyteLibInputError(
                message=(
                    f"Connector {self.connector_id} is a {self.connector_type}, "
                    "not a destination."
                ),
            )

        result = CloudDestination(workspace=self.workspace, connector_id=self.connector_id)
        result._connector_info = self._connector_info  # noqa: SLF001
        return result

    def _fetch_connector_info(self) -> CloudSourceInfo | CloudDestinationInfo:
        """Populate the connector with data from the API."""
        if self._connector_info is not None:
            return self._connector_info

        # `connector_type` may resolve the kind lazily and cache the fetched info.
        connector_type = self.connector_type
        if self._connector_info is not None:
            return self._connector_info

        if connector_type == ConnectorType.SOURCE:
            return CloudSourceInfo.from_api_response(
                api_util.get_source(
                    source_id=self.connector_id,
                    api_root=self.workspace.api_root,
                    client_id=self.workspace.client_id,
                    client_secret=self.workspace.client_secret,
                    bearer_token=self.workspace.bearer_token,
                )
            )

        return CloudDestinationInfo.from_api_response(
            api_util.get_destination(
                destination_id=self.connector_id,
                api_root=self.workspace.api_root,
                client_id=self.workspace.client_id,
                client_secret=self.workspace.client_secret,
                bearer_token=self.workspace.bearer_token,
            )
        )

    @property
    def connector_url(self) -> str:
        """Get the web URL of the source connector."""
        return f"{self.workspace.workspace_url}/{self.connector_type}/{self.connector_id}"

    def __repr__(self) -> str:
        """String representation of the connector."""
        return (
            f"CloudConnector(type={self.connector_type}, "
            f"workspace_id={self.workspace.workspace_id}, "
            f"connector_id={self.connector_id}, "
            f"connector_url={self.connector_url})"
        )

    def permanently_delete(self) -> None:
        """Permanently delete the connector."""
        if self.connector_type == ConnectorType.SOURCE:
            self.workspace.permanently_delete_source(self.connector_id)
        else:
            self.workspace.permanently_delete_destination(self.connector_id)

    def check(
        self,
        *,
        raise_on_error: bool = True,
        wait: bool = True,
        wait_timeout: int = DEFAULT_CHECK_TIMEOUT_SECONDS,
        command_id: str | None = None,
    ) -> CheckResult:
        """Check the connector.

        Runs the check asynchronously via the platform command API. With `wait=True` (default) this
        blocks until the check completes. With `wait=False` it returns immediately; use
        `CheckResult.wait_for_completion()` or call `check(command_id=..., wait=False)` to poll.
        Pass `command_id` to attach to an existing check command instead of starting a new one.
        The caller must supply a command belonging to this connector.
        """
        if command_id is None:
            try:
                command_id = api_util.run_check_command(
                    actor_id=self.connector_id,
                    workspace_id=self.workspace.workspace_id,
                    api_root=self.workspace.api_root,
                    config_api_root=self.workspace.config_api_root,
                    client_id=self.workspace.client_id,
                    client_secret=self.workspace.client_secret,
                    bearer_token=self.workspace.bearer_token,
                )
            except exc.AirbyteCloudError as ex:
                if (ex.context or {}).get("status_code") != HTTPStatus.UNPROCESSABLE_ENTITY:
                    raise
                check_result = CheckResult(
                    success=False,
                    error_message=(
                        "Connector configuration is incomplete or invalid; "
                        "finish setup in Airbyte Cloud."
                    ),
                )
                if raise_on_error:
                    raise exc.AirbyteConnectorCheckFailedError(
                        connector_name=(
                            self._connector_info.name if self._connector_info else None
                        ),
                        message=f"Check failed: {check_result}",
                        context={"connector_id": self.connector_id},
                    ) from ex
                return check_result
        check_result = CheckResult(
            command_id=command_id,
            connector=self,
        )
        if wait:
            check_result.wait_for_completion(
                wait_timeout=wait_timeout,
                raise_timeout=True,
                raise_failure=False,
            )
        else:
            check_result.get_status()
            if check_result.is_complete():
                check_result.refresh()

        if raise_on_error and check_result.is_complete() and not check_result:
            raise exc.AirbyteConnectorCheckFailedError(
                connector_name=(self._connector_info.name if self._connector_info else None),
                message=f"Check failed: {check_result}",
                context={"connector_id": self.connector_id},
            )

        return check_result

    def _require_context_layer_api(self) -> None:
        """Raise `AirbyteExternalAccessNotEnabledError` when there is no Context layer API.

        Answered from configuration alone, without any network call.
        """
        if not self.workspace._has_context_layer_api():  # noqa: SLF001
            raise exc.AirbyteExternalAccessNotEnabledError(
                connector_name=(self._connector_info.name if self._connector_info else None),
                connector_id=self.connector_id,
            )

    def execute_api_query(  # noqa: PLR0913  # Explicit args are the point of this public API.
        self,
        entity_type: str,
        action: ExternalApiReadOnlyAction = ExternalApiReadOnlyAction.LIST,
        api_args: dict[str, Any] | None = None,
        *,
        select_fields: list[str] | None = None,
        exclude_fields: list[str] | None = None,
        page_size: int | None = None,
        cursor: str | None = None,
        skip_truncation: bool = True,
        intent: str | None = None,
    ) -> ExternalApiExecuteResult:
        """Run a read action (`list`, `get`, or `search`) on one entity type.

        Requires external access to be enabled for this connector in its organization's
        Context Layer settings. Connectors without an entity API fail with the Agents
        API's own error.
        """
        try:
            resolved_action = ExternalApiReadOnlyAction(action)
        except ValueError:
            raise exc.AirbyteLibInputError(
                message=f"The {action!r} action is not a valid read action.",
                guidance="Use one of: list, get, search.",
                context={"entity_type": entity_type, "action": action},
            ) from None

        return self._execute_direct_action(
            entity_type=entity_type,
            action=resolved_action.value,
            api_args=api_args,
            select_fields=select_fields,
            exclude_fields=exclude_fields,
            page_size=page_size,
            cursor=cursor,
            skip_truncation=skip_truncation,
            intent=intent,
            read_only=True,
        )

    def execute_api_action(
        self,
        entity_type: str,
        action: ExternalApiWriteAction,
        api_args: dict[str, Any] | None = None,
        *,
        select_fields: list[str] | None = None,
        exclude_fields: list[str] | None = None,
        skip_truncation: bool = True,
        intent: str | None = None,
    ) -> ExternalApiExecuteResult:
        """Run a write action (`create`, `update`, or `delete`) on one entity type.

        Requires external access to be enabled for this connector in its organization's
        Context Layer settings. Connectors without an entity API fail with the Agents
        API's own error.
        """
        try:
            resolved_action = ExternalApiWriteAction(action)
        except ValueError:
            raise exc.AirbyteLibInputError(
                message=f"The {action!r} action is not a valid write action.",
                guidance="Use one of: create, update, delete.",
                context={"entity_type": entity_type, "action": action},
            ) from None

        return self._execute_direct_action(
            entity_type=entity_type,
            action=resolved_action.value,
            api_args=api_args,
            select_fields=select_fields,
            exclude_fields=exclude_fields,
            skip_truncation=skip_truncation,
            intent=intent,
            read_only=False,
        )

    def execute_sql_query(
        self,
        sql: str,
        *,
        sql_dialect: str | None = None,
        page_size: int | None = None,
        cursor: str | None = None,
        dry_run: bool = False,
    ) -> ExternalApiExecuteResult:
        """Run a read-only SQL statement through SQL passthrough.

        Accepted statements are a single `SELECT`/`WITH` query or the `SHOW TABLES`,
        `SHOW DATABASES`, or `DESCRIBE TABLE <table>` macro.

        `sql_dialect` defaults to the dialect registered for this connector's definition.
        `dry_run=True` validates the statement and returns the result columns without
        scanning rows. Requires external access to be enabled for this connector in its
        organization's Context Layer settings. Connectors without SQL passthrough fail
        with the Agents API's own error.
        """
        self._require_context_layer_api()
        if sql_dialect is None:
            sql_dialect = _SQL_PASSTHROUGH_DESTINATION_DIALECTS.get(self.definition_id)
        if sql_dialect is None:
            supported = ", ".join(
                f"{name} ({definition_id})"
                for definition_id, name in _SQL_PASSTHROUGH_DESTINATION_NAMES.items()
            )
            raise exc.AirbyteLibInputError(
                message=(
                    f"Connector {self.name!r} has no registered SQL passthrough dialect, "
                    "so `sql_dialect` is required."
                ),
                guidance=(
                    "Pass `sql_dialect` explicitly, or use a destination that supports SQL "
                    f"passthrough: {supported}."
                ),
                context={
                    "connector_id": self.connector_id,
                    "definition_id": self.definition_id,
                },
            )

        return self._execute_direct_action(
            entity_type="sql",
            action=AgentReadAction.SQL_SELECT,
            api_args={"sql": sql, "sql_dialect": sql_dialect, "dry_run": dry_run},
            page_size=page_size,
            cursor=cursor,
            read_only=True,
        )

    def execute_search_query(  # noqa: PLR0913  # Explicit args are the point of this public API.
        self,
        prompt: str,
        *,
        search_type: ExternalSearchType = ExternalSearchType.HYBRID,
        limit: int | None = None,
        streams: Sequence[ExternalSearchStreamFilter | dict[str, Any]] | None = None,
        lookback_seconds: int | None = None,
        max_context_chars: int | None = None,
        min_similarity: float | None = None,
        max_similarity_diff: float | None = None,
        destination_id: str | None = None,
        include_entity_data: bool = True,
    ) -> ExternalSearchResult:
        """Search this connector's indexed data.

        A source searches its own indexed streams; a destination searches every indexed
        source synced to it, so each `streams` entry on a destination search must name its
        `source_id`. `min_similarity` and `max_similarity_diff` apply only to
        `semantic` and `hybrid` searches. `destination_id` selects the destination for a
        source synced to more than one enabled destination. Arguments left as `None` are
        omitted so the backend defaults apply. Requires search indexing to be enabled for
        this connector.

        With `include_entity_data=False` (snippet mode), each hit's `entity_data` is `{}`
        unless a `streams` entry names its `fields`, and `max_context_chars` defaults to
        512. Stream entries without `fields` are sent with `fields: []` so the backend
        projects them away; without `streams`, `entity_data` is dropped from each hit
        after the response arrives.
        """
        self._require_context_layer_api()
        try:
            resolved_type = ExternalSearchType(search_type)
        except ValueError:
            raise exc.AirbyteLibInputError(
                message=f"The {search_type!r} search type is not valid.",
                guidance="Use one of: keyword, semantic, hybrid.",
                context={"search_type": search_type},
            ) from None

        if limit is not None and not 1 <= limit <= _MAX_SEARCH_LIMIT:
            raise exc.AirbyteLibInputError(
                message=f"`limit` must be between 1 and {_MAX_SEARCH_LIMIT}.",
                context={"limit": limit},
            )
        if resolved_type == ExternalSearchType.KEYWORD and (
            min_similarity is not None or max_similarity_diff is not None
        ):
            raise exc.AirbyteLibInputError(
                message=(
                    "`min_similarity` and `max_similarity_diff` do not apply to keyword search."
                ),
                guidance="Use a `semantic` or `hybrid` search, or omit these arguments.",
            )
        if destination_id is not None and self.connector_type == ConnectorType.DESTINATION:
            raise exc.AirbyteLibInputError(
                message="`destination_id` applies only to source-level search.",
                guidance="Omit `destination_id` when searching a destination.",
                context={"connector_id": self.connector_id},
            )

        try:
            resolved_streams = (
                None
                if streams is None
                else [
                    ExternalSearchStreamFilter.model_validate(stream).model_dump(exclude_none=True)
                    for stream in streams
                ]
            )
        except ValidationError as ex:
            raise exc.AirbyteLibInputError(
                message="A `streams` entry is invalid.",
                guidance=(
                    "Each stream needs a `stream_name`, plus optional `source_id`, "
                    "`namespace`, and `fields`."
                ),
                context={"errors": ex.errors(include_url=False)},
            ) from None
        if self.connector_type == ConnectorType.DESTINATION and any(
            "source_id" not in stream for stream in resolved_streams or []
        ):
            raise exc.AirbyteLibInputError(
                message="Every `streams` entry needs a `source_id` on a destination search.",
                guidance=(
                    "Add the `source_id` of the source each stream belongs to; the "
                    "destination's search status lists them."
                ),
                context={"connector_id": self.connector_id},
            )

        if not include_entity_data:
            resolved_streams = (
                None
                if resolved_streams is None
                else [{"fields": [], **stream} for stream in resolved_streams]
            )
            if max_context_chars is None:
                max_context_chars = _SNIPPET_MAX_CONTEXT_CHARS

        optional_fields: dict[str, Any] = {
            "limit": limit,
            "streams": resolved_streams,
            "lookback_s": lookback_seconds,
            "max_context_chars": max_context_chars,
            "min_similarity": min_similarity,
            "max_similarity_diff": max_similarity_diff,
            "destination_id": destination_id,
        }
        request_body: dict[str, Any] = {
            "type": resolved_type.value,
            "prompt": prompt,
            **{key: value for key, value in optional_fields.items() if value is not None},
        }

        try:
            result = agents_api_util.execute_cloud_connector_search(
                connector_id=self.connector_id,
                connector_type=self.connector_type,
                request_body=request_body,
                credentials=self.workspace._credentials,  # noqa: SLF001
            )
        except exc.AirbyteCloudError as error:
            self._raise_if_feature_not_enabled(
                error,
                ConnectorFeature.SEARCH_INDEXING,
                guidance=_SEARCH_NOT_ENABLED_GUIDANCE,
                enablement_url=self.connector_url,
            )
            raise
        if not include_entity_data and not resolved_streams:
            for hit in result.hits:
                hit.entity_data = {}
        return result

    def get_search_status(self) -> ExternalSearchStatusResult:
        """Report search indexing status for this connector.

        A source reports its own indexed streams; a destination reports every indexed
        source synced to it. Requires search indexing to be enabled for this connector.
        """
        self._require_context_layer_api()
        try:
            return agents_api_util.get_cloud_connector_search_status(
                connector_id=self.connector_id,
                connector_type=self.connector_type,
                credentials=self.workspace._credentials,  # noqa: SLF001
            )
        except exc.AirbyteCloudError as error:
            self._raise_if_feature_not_enabled(
                error,
                ConnectorFeature.SEARCH_INDEXING,
                guidance=_SEARCH_NOT_ENABLED_GUIDANCE,
                enablement_url=self.connector_url,
            )
            raise

    def _raise_if_feature_not_enabled(
        self,
        error: exc.AirbyteCloudError,
        feature: ConnectorFeature,
        *,
        guidance: str | None = None,
        enablement_url: str | None = None,
    ) -> None:
        """Map a forbidden or not-found `error` to a clear error, when one applies.

        Only a 403 or 404 (or a 409 without Cloud detail for `SEARCH_INDEXING`) is re-checked
        against the connector's enablement, and only an enablement lookup reporting `feature`
        as disabled raises `AirbyteExternalAccessNotEnabledError`. When the enablement lookup
        itself fails, `error` is re-raised instead: with wrong-ID guidance on a 404 (no
        connector of this kind), with access guidance on a 403, and as-is otherwise. When
        `feature` is enabled, this returns.
        """
        # Search also reports a connector with search turned off as a 409 conflict. A 409
        # with its own Cloud detail is relayed as-is instead.
        search_disabled = (
            feature == ConnectorFeature.SEARCH_INDEXING
            and isinstance(error, exc.AirbyteCloudApiError)
            and error.status_code == HTTPStatus.CONFLICT
            and (error.message is None or error.message in _GENERIC_CONFLICT_MESSAGES)
        )
        if not (agents_api_util.is_not_enabled_error(error) or search_disabled):
            return
        try:
            enabled = self.is_feature_enabled(feature)
        except (exc.AirbyteCloudError, requests.RequestException, ValueError) as lookup_error:
            if (
                isinstance(lookup_error, exc.AirbyteCloudApiError)
                and lookup_error.status_code == HTTPStatus.FORBIDDEN
            ):
                error.guidance = (
                    "Airbyte Cloud denied access to this connector's settings. Check that "
                    "the credentials have access to the workspace and connector."
                )
            raise error from None
        if enabled:
            return
        if (
            isinstance(self._enablement_error, exc.AirbyteCloudApiError)
            and self._enablement_error.status_code == HTTPStatus.NOT_FOUND
        ):
            error.guidance = (
                f"Airbyte Cloud has no active {self.connector_type} with ID "
                f"{self.connector_id!r}. Check the connector ID, and that `connector_type` "
                "(when given) matches the connector's actual type."
            )
            raise error
        not_enabled = exc.AirbyteExternalAccessNotEnabledError(
            connector_name=(self._connector_info.name if self._connector_info else None),
            connector_id=self.connector_id,
        )
        if guidance is not None:
            not_enabled.guidance = guidance
        if enablement_url is not None:
            not_enabled.enablement_url = enablement_url
        if self._enablement is not None and self._enablement.organization_id:
            not_enabled.organization_enablement_url = (
                f"{get_web_url_root(self.workspace.api_root)}/organization/"
                f"{self._enablement.organization_id}/context-layer"
            )
        raise not_enabled from error

    @property
    def _direct_access_enablement_url(self) -> str:
        """Get the web URL where the user can enable direct access for this connector."""
        return f"{self.connector_url}/enable-direct-access?skip-consent-screen=false"

    def _execute_direct_action(  # noqa: PLR0913  # Explicit args mirror the public methods.
        self,
        *,
        entity_type: str,
        action: str,
        api_args: dict[str, Any] | None = None,
        select_fields: list[str] | None = None,
        exclude_fields: list[str] | None = None,
        page_size: int | None = None,
        cursor: str | None = None,
        skip_truncation: bool = True,
        intent: str | None = None,
        read_only: bool,
    ) -> ExternalApiExecuteResult:
        """Execute a single entity/action operation through the Cloud Config API.

        Raises `AirbyteExternalAccessNotEnabledError` without any network call when the
        workspace's API roots have no Context layer API. When the Cloud Config API
        reports the connector as forbidden or not found, the error is re-raised as
        `AirbyteExternalAccessNotEnabledError` only when external access is actually
        disabled for the connector; the original `AirbyteCloudError` propagates otherwise,
        including when the enablement lookup itself fails.
        """
        self._require_context_layer_api()
        if read_only and action in {write_action.value for write_action in ExternalApiWriteAction}:
            raise exc.AirbyteLibInputError(
                message=(
                    f"The {action!r} action is a write action but was requested as read-only."
                ),
                context={"action": action, "entity_type": entity_type},
            )

        params = _build_params(api_args=api_args, page_size=page_size, cursor=cursor)
        if (
            action == AgentReadAction.SQL_SELECT.value
            and self.workspace.workspace_id is not None
            and params.get("workspace_id") is None
            and params.get("workspace_name") is None
        ):
            params.pop("workspace_name", None)
            params["workspace_id"] = self.workspace.workspace_id
        request_body: dict[str, Any] = {
            "entity": entity_type,
            "action": action,
            "params": params,
            "skip_truncation": skip_truncation,
        }
        if select_fields is not None:
            request_body["select_fields"] = select_fields
        if exclude_fields is not None:
            request_body["exclude_fields"] = exclude_fields
        if intent is not None:
            request_body["intent"] = intent

        try:
            response = agents_api_util.execute_cloud_connector_action(
                connector_id=self.connector_id,
                connector_type=self.connector_type,
                request_body=request_body,
                credentials=self.workspace._credentials,  # noqa: SLF001
            )
        except exc.AirbyteCloudError as error:
            self._raise_if_feature_not_enabled(
                error,
                ConnectorFeature.DIRECT_ACCESS,
                enablement_url=self._direct_access_enablement_url,
            )
            raise

        return response

    def _context_layer_inspect(
        self,
        *,
        warnings: list[str],
        force_refresh: bool = False,
        format_error: Callable[[exc.AirbyteCloudError], str] = str,
    ) -> _DirectConnectorInspectResult | None:
        """Fetch and cache the Context layer connector details.

        The connector's docs skill is probed: a skill doc exists only for connectors the
        Context layer knows. A 403 or 404 `AirbyteCloudError` from the docs read means the
        connector is not enabled for agent access, so a warning is appended to
        `warnings` and `None` is returned. Any other failure (auth, server, malformed
        response, transport) is raised to the caller. `format_error` lets presentation
        callers omit diagnostic context from the warning.
        """
        if self._context_layer_details is not None and not force_refresh:
            return self._context_layer_details
        skill_id = (
            connector_docs.source_skill_id(self.connector_id)
            if self.connector_type == ConnectorType.SOURCE
            else connector_docs.destination_skill_id(self.connector_id)
        )
        try:
            docs = DirectAccessGuidance.model_validate(
                agents_api_util.read_cloud_skill_docs(
                    workspace_id=self.workspace.workspace_id,
                    skill_id=skill_id,
                    credentials=self.workspace._credentials,  # noqa: SLF001
                )
            )
        except exc.AirbyteCloudError as error:
            if not agents_api_util.is_not_enabled_error(error):
                raise
            warnings.append(f"Connector direct-access docs lookup failed: {format_error(error)}")
            return None
        parsed = _DirectConnectorInspectResult(
            connector_id=self.connector_id,
            name=self.name,
            workspace_id=self.workspace.workspace_id,
            source_definition_id=(
                self.definition_id if self.connector_type == ConnectorType.SOURCE else None
            ),
            integration_name=docs.metadata.title,
            docs_skill_id=skill_id,
            warnings=list(docs.metadata.warnings),
        )
        self._context_layer_details = parsed
        return parsed

    def _fetch_enablement(self) -> ConnectorEnablement | None:
        """Fetch and cache the Fusion features enabled for this connector.

        A 404 means Airbyte Cloud has no active connector of this kind with this ID, so
        `None` is returned and the error is cached in `_enablement_error`. Any other
        failure, including a 403 (the caller lacks access to the workspace or connector),
        is raised to the caller and not cached.
        """
        if self._enablement is not None:
            return self._enablement
        if self._enablement_error is not None:
            return None
        try:
            enablement = agents_api_util.get_cloud_connector_enablement(
                connector_id=self.connector_id,
                connector_type=self.connector_type,
                credentials=self.workspace._credentials,  # noqa: SLF001
            )
        except exc.AirbyteCloudApiError as error:
            if error.status_code != HTTPStatus.NOT_FOUND:
                raise
            self._enablement_error = error
            return None
        self._enablement = enablement
        return enablement

    def _fetch_connector_definition(self) -> _ConnectorDefinitionLike:
        """Fetch and cache this connector's definition from the Cloud public API."""
        if self._connector_definition is not None:
            return self._connector_definition

        if self.connector_type == ConnectorType.SOURCE:
            definition: _ConnectorDefinitionLike = api_util.get_source_definition(
                definition_id=self.definition_id,
                workspace_id=self.workspace.workspace_id,
                api_root=self.workspace.api_root,
                client_id=self.workspace.client_id,
                client_secret=self.workspace.client_secret,
                bearer_token=self.workspace.bearer_token,
            )
        else:
            definition = api_util.get_destination_definition(
                definition_id=self.definition_id,
                workspace_id=self.workspace.workspace_id,
                api_root=self.workspace.api_root,
                client_id=self.workspace.client_id,
                client_secret=self.workspace.client_secret,
                bearer_token=self.workspace.bearer_token,
            )
        self._connector_definition = definition
        return definition

    @property
    def integration_name(self) -> str:
        """The connector's integration title, for example `GitHub` or `Snowflake`."""
        return self._fetch_connector_definition().name

    def _direct_access_guidance_id(self) -> str | None:
        """The skill ID serving this connector's direct-access docs, if any."""
        if self.connector_type == ConnectorType.SOURCE:
            docs_skill_id: str | None = None
            if self.workspace._has_context_layer_api():  # noqa: SLF001
                sink: list[str] = []
                context_layer = self._context_layer_inspect(warnings=sink)
                if context_layer is not None:
                    docs_skill_id = context_layer.docs_skill_id
            return docs_skill_id
        if self.definition_id in _SQL_PASSTHROUGH_DESTINATION_DIALECTS:
            return connector_docs.destination_skill_id(self.connector_id)
        return None

    def read_agent_skill_docs(self, *, section: str | None = None) -> DirectAccessGuidance:
        """Read this connector's skill docs from the Agents API without enrichment.

        Sources are addressed by their `connector-source:` skill ID; SQL passthrough
        destinations by their conventional `connector-destination:` skill ID.
        `section` is passed through unchanged. Not-enabled 403/404s raise
        `AirbyteExternalAccessNotEnabledError` with an `enablement_url`; when the
        Context Layer API is unavailable, that error has no URL. Other errors
        propagate. Other destinations do not support direct access docs.
        """
        if self.connector_type == ConnectorType.SOURCE:
            self._require_context_layer_api()
            skill_id = connector_docs.source_skill_id(self.connector_id)
        elif self.definition_id in _SQL_PASSTHROUGH_DESTINATION_DIALECTS:
            skill_id = connector_docs.destination_skill_id(self.connector_id)
        else:
            raise exc.AirbyteLibInputError(
                message="Destination does not support direct access docs.",
                guidance=(
                    "Direct access docs are available for SQL passthrough destinations "
                    "(Snowflake, BigQuery) and for sources enabled for external access."
                ),
                context={
                    "connector_id": self.connector_id,
                    "definition_id": self.definition_id,
                },
            )
        try:
            return DirectAccessGuidance.model_validate(
                agents_api_util.read_cloud_skill_docs(
                    workspace_id=self.workspace.workspace_id,
                    skill_id=skill_id,
                    credentials=self.workspace._credentials,  # noqa: SLF001
                    section=section,
                )
            )
        except exc.AirbyteCloudError as error:
            self._raise_if_feature_not_enabled(
                error,
                ConnectorFeature.DIRECT_ACCESS,
                enablement_url=self._direct_access_enablement_url,
            )
            raise

    def get_direct_access_guidance(self, *, section: str | None = None) -> DirectAccessGuidance:
        """Read this connector's direct-access docs, optionally scoped to a section.

        Sources are documented by the Agents API skills endpoint, addressed by the
        `docs_skill_id` reported by Context Layer `inspect`. SQL passthrough
        destinations (Snowflake, BigQuery) read server docs the same way, merged
        with a short local intro on the overview; when the destination is not
        enrolled (403/404 on an unscoped read) or the deployment has no Context
        layer API, it falls back to general guidance for the destination type plus
        guidance inferred from its connections, with a notice.
        Other destinations do not support direct access.
        """
        if self.connector_type == ConnectorType.SOURCE:
            return self.read_agent_skill_docs(section=section)

        if self.definition_id in _SQL_PASSTHROUGH_DESTINATION_DIALECTS:
            destination = self.as_cloud_destination()
            if not self.workspace._has_context_layer_api():  # noqa: SLF001
                if section is not None:
                    raise exc.AirbyteLibInputError(
                        message=(
                            "Section-scoped destination docs are unavailable without "
                            "the Context Layer API."
                        ),
                        guidance=(
                            "Request the docs without a section to get the general "
                            "destination guidance."
                        ),
                        context={"connector_id": self.connector_id, "section": section},
                    )
                return connector_docs.build_direct_access_sql_guidance(
                    destination,
                    sql_passthrough_warning=connector_docs.SQL_PASSTHROUGH_UNAVAILABLE_NOTICE,
                )
            skill_id = connector_docs.destination_skill_id(self.connector_id)
            try:
                server_docs = DirectAccessGuidance.model_validate(
                    agents_api_util.read_cloud_skill_docs(
                        workspace_id=self.workspace.workspace_id,
                        skill_id=skill_id,
                        credentials=self.workspace._credentials,  # noqa: SLF001
                        section=section,
                    )
                )
            except exc.AirbyteCloudError as error:
                if not agents_api_util.is_not_enabled_error(error) or section is not None:
                    raise
                return connector_docs.build_direct_access_sql_guidance(
                    destination,
                    sql_passthrough_warning=connector_docs.SQL_PASSTHROUGH_NOT_ENABLED_NOTICE,
                )
            return connector_docs.merge_destination_skill_docs(server_docs, destination)

        raise exc.AirbyteLibInputError(
            message="Destination does not support direct access docs.",
            guidance=(
                "Direct access docs are available for SQL passthrough destinations "
                "(Snowflake, BigQuery) and for sources enabled for external access."
            ),
            context={
                "connector_id": self.connector_id,
                "definition_id": self.definition_id,
            },
        )

    def get_data_replication_docs(self) -> list[ApiDocsUrl]:
        """Return links to this connector's upstream API documentation.

        The connector's canonical name (for example `source-github`) is resolved from the
        connector definition's Docker repository, then looked up in the connector registry.
        """
        definition = self._fetch_connector_definition()
        connector_name = definition.docker_repository.split("/")[-1]
        return get_connector_api_docs_urls(connector_name)

    def list_connections(self) -> list[CloudConnection]:
        """List the connections that read from or write to this connector."""
        if self.connector_type == ConnectorType.SOURCE:
            return [
                connection
                for connection in self.workspace.list_connections()
                if connection.source_id == self.connector_id
            ]
        return [
            connection
            for connection in self.workspace.list_connections()
            if connection.destination_id == self.connector_id
        ]


class CloudSource(CloudConnector):
    """A cloud source is a source that is deployed on Airbyte Cloud."""

    def __init__(
        self,
        workspace: CloudWorkspace,
        connector_id: str,
    ) -> None:
        """Initialize a cloud source object."""
        super().__init__(
            workspace=workspace,
            connector_id=connector_id,
            connector_type=ConnectorType.SOURCE,
        )
        self._configuration: dict[str, Any] | None = None
        """The source configuration. (Cached.)"""

    @property
    def source_id(self) -> str:
        """Get the ID of the source.

        This is an alias for `connector_id`.
        """
        return self.connector_id

    @property
    def configuration(self) -> dict[str, Any] | None:
        """The source configuration as returned by the API.

        Secret values are redacted by the API. `list_sources` responses do not
        carry a reliably typed configuration, so this is always fetched via
        `get_source` on first access.
        """
        if self._configuration is None:
            info = self._fetch_connector_info()
            self._configuration = info.configuration
            self._connector_info = info

        return self._configuration

    def _fetch_connector_info(self) -> CloudSourceInfo:
        """Populate the source with data from the API."""
        return CloudSourceInfo.from_api_response(
            api_util.get_source(
                source_id=self.connector_id,
                api_root=self.workspace.api_root,
                client_id=self.workspace.client_id,
                client_secret=self.workspace.client_secret,
                bearer_token=self.workspace.bearer_token,
            )
        )

    def _validate_source_id(self) -> None:
        if not self.source_id.strip():
            raise exc.AirbyteLibInputError(
                message="`source_id` must be a non-empty string.",
                context={"source_id": self.source_id},
            )

    def start_catalog_discover(self) -> CloudSourceCatalogDiscoverResult:
        """Start an asynchronous source catalog discover command."""
        self._validate_source_id()
        discover_request_id = str(uuid4())
        api_util.run_source_discover_command(
            source_id=self.source_id,
            discover_request_id=discover_request_id,
            api_root=self.workspace.api_root,
            config_api_root=self.workspace.config_api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
        )
        return CloudSourceCatalogDiscoverResult(
            source_id=self.source_id,
            discover_request_id=discover_request_id,
            request_status="pending",
        )

    def get_catalog_discover_result(
        self,
        discover_request_id: str,
    ) -> CloudSourceCatalogDiscoverResult:
        """Get the status and completed output of a source catalog discover."""
        result = _get_catalog_discover_result(
            discover_request_id=discover_request_id,
            api_root=self.workspace.api_root,
            config_api_root=self.workspace.config_api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
        )
        return result.model_copy(update={"source_id": self.source_id})

    def get_latest_saved_catalog(self) -> CloudSourceCatalogDiscoverResult:
        """Get the timestamp and stream count of the latest saved catalog."""
        self._validate_source_id()
        response = api_util.get_most_recent_source_catalog(
            source_id=self.source_id,
            api_root=self.workspace.api_root,
            config_api_root=self.workspace.config_api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
        )
        catalog = response.get("catalog")
        streams = catalog.get("streams", []) if isinstance(catalog, dict) else []
        if not streams:
            return CloudSourceCatalogDiscoverResult(source_id=self.source_id)

        updated_at = response.get("updatedAt")
        return CloudSourceCatalogDiscoverResult(
            source_id=self.source_id,
            stream_count=len(streams),
            updated_at=(
                datetime.fromtimestamp(updated_at, tz=UTC) if updated_at is not None else None
            ),
        )

    def rename(self, name: str) -> CloudSource:
        """Rename the source.

        Args:
            name: New name for the source

        Returns:
            Updated CloudSource object with refreshed info
        """
        updated_response = api_util.patch_source(
            source_id=self.connector_id,
            api_root=self.workspace.api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
            name=name,
        )
        self._connector_info = CloudSourceInfo.from_api_response(updated_response)
        return self

    def update_config(self, config: dict[str, Any]) -> CloudSource:
        """Update the source configuration.

        This is a destructive operation that can break existing connections if the
        configuration is changed incorrectly. Use with caution.

        Args:
            config: New configuration for the source

        Returns:
            Updated CloudSource object with refreshed info
        """
        updated_response = api_util.patch_source(
            source_id=self.connector_id,
            api_root=self.workspace.api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
            config=config,
        )
        self._connector_info = CloudSourceInfo.from_api_response(updated_response)
        return self

    @classmethod
    def _from_source_response(
        cls,
        workspace: CloudWorkspace,
        source_response: _SourceResponseLike,
    ) -> CloudSource:
        """Internal factory method.

        Creates a CloudSource object from a REST API source response object.
        """
        source_info = CloudSourceInfo.from_api_response(source_response)
        result = cls(
            workspace=workspace,
            connector_id=source_info.source_id,
        )
        result._connector_info = source_info  # noqa: SLF001  # Accessing Non-Public API
        return result


class CloudDestination(CloudConnector):
    """A cloud destination is a destination that is deployed on Airbyte Cloud."""

    def __init__(
        self,
        workspace: CloudWorkspace,
        connector_id: str,
    ) -> None:
        """Initialize a cloud destination object."""
        super().__init__(
            workspace=workspace,
            connector_id=connector_id,
            connector_type=ConnectorType.DESTINATION,
        )
        self._configuration: dict[str, Any] | None = None
        """The destination configuration. (Cached.)"""

    @property
    def destination_id(self) -> str:
        """Get the ID of the destination.

        This is an alias for `connector_id`.
        """
        return self.connector_id

    @property
    def configuration(self) -> dict[str, Any] | None:
        """The destination configuration as returned by the API.

        Secret values are redacted by the API. `list_destinations` responses do not
        carry a reliably typed configuration, so this is always fetched via
        `get_destination` on first access.
        """
        if self._configuration is None:
            info = self._fetch_connector_info()
            self._configuration = info.configuration
            self._connector_info = info

        return self._configuration

    def _fetch_connector_info(self) -> CloudDestinationInfo:
        """Populate the destination with data from the API."""
        return CloudDestinationInfo.from_api_response(
            api_util.get_destination(
                destination_id=self.connector_id,
                api_root=self.workspace.api_root,
                client_id=self.workspace.client_id,
                client_secret=self.workspace.client_secret,
                bearer_token=self.workspace.bearer_token,
            )
        )

    def rename(self, name: str) -> CloudDestination:
        """Rename the destination.

        Args:
            name: New name for the destination

        Returns:
            Updated CloudDestination object with refreshed info
        """
        updated_response = api_util.patch_destination(
            destination_id=self.connector_id,
            api_root=self.workspace.api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
            name=name,
        )
        self._connector_info = CloudDestinationInfo.from_api_response(updated_response)
        return self

    def update_config(self, config: dict[str, Any]) -> CloudDestination:
        """Update the destination configuration.

        This is a destructive operation that can break existing connections if the
        configuration is changed incorrectly. Use with caution.

        Args:
            config: New configuration for the destination

        Returns:
            Updated CloudDestination object with refreshed info
        """
        updated_response = api_util.patch_destination(
            destination_id=self.connector_id,
            api_root=self.workspace.api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
            config=config,
        )
        self._connector_info = CloudDestinationInfo.from_api_response(updated_response)
        return self

    @classmethod
    def _from_destination_response(
        cls,
        workspace: CloudWorkspace,
        destination_response: _DestinationResponseLike,
    ) -> CloudDestination:
        """Internal factory method.

        Creates a CloudDestination object from a REST API destination response object.
        """
        destination_info = CloudDestinationInfo.from_api_response(destination_response)
        result = cls(
            workspace=workspace,
            connector_id=destination_info.destination_id,
        )
        result._connector_info = destination_info  # noqa: SLF001  # Accessing Non-Public API
        return result


class CustomCloudSourceDefinition:  # noqa: PLR0904
    """A custom source connector definition in Airbyte Cloud.

    This represents either a YAML (declarative) or Docker-based custom source definition.
    """

    connector_type: ClassVar[ConnectorType] = ConnectorType.SOURCE
    """The type of the connector: 'source' or 'destination'."""

    def __init__(
        self,
        workspace: CloudWorkspace,
        definition_id: str,
        definition_type: Literal["yaml", "docker"],
    ) -> None:
        """Initialize a custom source definition object.

        Note: Only YAML connectors are currently supported. Docker connectors
        will raise NotImplementedError.
        """
        self.workspace = workspace
        self.definition_id = definition_id
        self.definition_type: Literal["yaml", "docker"] = definition_type
        self._definition_info: CloudCustomSourceDefinitionInfo | None = None
        self._connector_builder_project_id: str | None = None
        self._connector_builder_project_id_fetched: bool = False
        self._builder_project_workspace_id: str | None = None
        self._builder_project_data: dict[str, Any] | None = None

    def _fetch_definition_info(
        self,
    ) -> CloudCustomSourceDefinitionInfo:
        """Fetch definition info from the API."""
        if self.definition_type == "yaml":
            return CloudCustomSourceDefinitionInfo.from_api_response(
                api_util.get_custom_yaml_source_definition(
                    workspace_id=self.workspace.workspace_id,
                    definition_id=self.definition_id,
                    api_root=self.workspace.api_root,
                    client_id=self.workspace.client_id,
                    client_secret=self.workspace.client_secret,
                    bearer_token=self.workspace.bearer_token,
                )
            )
        raise NotImplementedError(
            "Docker custom source definitions are not yet supported. "
            "Only YAML manifest-based custom sources are currently available."
        )

    @property
    def name(self) -> str:
        """Get the display name of the custom connector definition."""
        if not self._definition_info:
            self._definition_info = self._fetch_definition_info()
        return self._definition_info.name

    @property
    def manifest(self) -> dict[str, Any] | None:
        """Get the Low-code CDK manifest. Only present for YAML connectors."""
        if self.definition_type != "yaml":
            return None
        if not self._definition_info:
            self._definition_info = self._fetch_definition_info()
        return self._definition_info.manifest

    @property
    def config_spec_jsonschema(self) -> dict[str, Any] | None:
        """Get the JSON schema for this custom source's configuration."""
        manifest = self.manifest
        if manifest is None:
            return None
        manifest_spec = manifest.get("spec")
        if not isinstance(manifest_spec, dict):
            return None
        config_spec_jsonschema = manifest_spec.get("connection_specification")
        return config_spec_jsonschema if isinstance(config_spec_jsonschema, dict) else None

    def validate_config(self, config: dict[str, Any]) -> None:
        """Validate the config against the custom source's connection specification."""
        specification = self.config_spec_jsonschema
        if specification is None:
            return

        try:
            validate_config_against_schema(hydrate_secrets(config), specification)
        except jsonschema.ValidationError as ex:
            raise exc.AirbyteConnectorValidationFailedError(
                connector_name=self.name,
                message=(
                    f"The provided config is not valid at "
                    f"`{_json_path_from_absolute_path(ex.absolute_path)}` "
                    f"(failed the `{ex.validator}` rule)."
                ),
                context={
                    "error_path": ex.path,
                    "error_schema": ex.schema,
                },
            ) from ex

    @property
    def version(self) -> str | None:
        """Get the manifest version. Only present for YAML connectors."""
        if self.definition_type != "yaml":
            return None
        if not self._definition_info:
            self._definition_info = self._fetch_definition_info()
        return self._definition_info.version

    @property
    def docker_repository(self) -> str | None:
        """Get the Docker repository. Only present for Docker connectors.

        Note: Docker connectors are not yet supported and will raise NotImplementedError.
        """
        if self.definition_type != "docker":
            return None
        raise NotImplementedError(
            "Docker custom source definitions are not yet supported. "
            "Only YAML manifest-based custom sources are currently available."
        )

    @property
    def docker_image_tag(self) -> str | None:
        """Get the Docker image tag. Only present for Docker connectors.

        Note: Docker connectors are not yet supported and will raise NotImplementedError.
        """
        if self.definition_type != "docker":
            return None
        raise NotImplementedError(
            "Docker custom source definitions are not yet supported. "
            "Only YAML manifest-based custom sources are currently available."
        )

    @property
    def documentation_url(self) -> str | None:
        """Get the documentation URL. Only present for Docker connectors.

        Note: Docker connectors are not yet supported and will raise NotImplementedError.
        """
        if self.definition_type != "docker":
            return None
        raise NotImplementedError(
            "Docker custom source definitions are not yet supported. "
            "Only YAML manifest-based custom sources are currently available."
        )

    @property
    def connector_builder_project_id(self) -> str | None:
        """Get the connector builder project ID. Only present for YAML connectors."""
        if self.definition_type != "yaml":
            return None

        if self._connector_builder_project_id_fetched:
            return self._connector_builder_project_id

        result = api_util.get_connector_builder_project_for_definition_id(
            workspace_id=self.workspace.workspace_id,
            definition_id=self.definition_id,
            api_root=self.workspace.api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
            config_api_root=self.workspace.config_api_root,
        )
        self._connector_builder_project_id = result.get("builderProjectId")
        self._connector_builder_project_id_fetched = True
        # The builder project may live in a different workspace than the caller's.
        # We must use the project's owning workspace ID when fetching its data.
        self._builder_project_workspace_id = result.get("workspaceId")

        return self._connector_builder_project_id

    @property
    def _connector_builder_project(self) -> CloudConnectorBuilderProject | None:
        """The Connector Builder project behind this definition. YAML connectors only."""
        if self.definition_type != "yaml":
            return None

        project_id = self.connector_builder_project_id
        if not project_id:
            return None

        return CloudConnectorBuilderProject(
            workspace=self.workspace,
            builder_project_id=project_id,
            owner_workspace_id=self._builder_project_workspace_id,
        )

    @property
    def connector_builder_project_url(self) -> str | None:
        """Get the connector builder project URL. Only present for YAML connectors."""
        if self.definition_type != "yaml":
            return None

        project_id = self.connector_builder_project_id
        if not project_id:
            return None

        return (
            f"{get_web_url_root(self.workspace.api_root)}/workspaces/"
            f"{self._builder_project_workspace_id or self.workspace.workspace_id}"
            f"/connector-builder/edit/{project_id}"
        )

    def get_builder_project_data(
        self,
        *,
        use_cache: bool = True,
    ) -> dict[str, Any]:
        """Fetch the full connector builder project data, including draft manifest if present.

        This calls the `/v1/connector_builder_projects/get_with_manifest` endpoint which returns
        the project metadata and draft manifest (if one exists).

        Args:
            use_cache: If True, return cached data from a previous call if available.
                Set to False to force a fresh API request. Defaults to True.

        Returns:
            A dictionary containing the builder project details. Key fields include:
            - builderProject: The project metadata (name, hasDraft,
              activeDeclarativeManifestVersion, etc.)
            - declarativeManifest: The draft manifest data (if hasDraft is True),
              which contains a 'manifest' field with the actual YAML manifest dict.

        Raises:
            NotImplementedError: If this is not a YAML custom source definition.
            AirbyteLibInputError: If the connector builder project ID cannot be found.
        """
        if self.definition_type != "yaml":
            raise NotImplementedError(
                "Builder project data is only available for YAML custom source definitions. "
                "Docker custom sources are not yet supported."
            )

        if use_cache and self._builder_project_data is not None:
            return self._builder_project_data

        builder_project_id = self.connector_builder_project_id
        if not builder_project_id:
            raise exc.AirbyteLibInputError(
                message="Could not find connector builder project ID for this definition.",
                context={
                    "definition_id": self.definition_id,
                    "workspace_id": self.workspace.workspace_id,
                },
            )

        self._builder_project_data = api_util.get_connector_builder_project(
            workspace_id=self._builder_project_workspace_id or self.workspace.workspace_id,
            builder_project_id=builder_project_id,
            api_root=self.workspace.api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
            config_api_root=self.workspace.config_api_root,
        )
        return self._builder_project_data

    @property
    def has_draft(self) -> bool | None:
        """Check whether this definition has an unpublished draft in Connector Builder.

        Returns:
            True if a draft exists, False if no draft exists,
            or None if this is not a YAML connector or the project ID is unavailable.
        """
        if self.definition_type != "yaml":
            return None

        if not self.connector_builder_project_id:
            return None

        project_data = self.get_builder_project_data()
        builder_project = project_data.get("builderProject", {})
        return builder_project.get("hasDraft", False)

    @property
    def draft_manifest(self) -> dict[str, Any] | None:
        """Get the draft (unpublished) manifest from the Connector Builder, if one exists.

        This reads the working draft that has been saved in the Connector Builder UI
        but not yet published. Returns None if no draft exists or if this is not a
        YAML connector.

        Returns:
            The draft manifest as a dictionary, or None if no draft exists.
        """
        if self.definition_type != "yaml":
            return None

        if not self.connector_builder_project_id:
            return None

        project_data = self.get_builder_project_data()
        builder_project = project_data.get("builderProject", {})
        if not builder_project.get("hasDraft", False):
            return None

        declarative_manifest = project_data.get("declarativeManifest", {})
        return unwrap_builder_manifest(declarative_manifest.get("manifest"))

    @property
    def definition_url(self) -> str:
        """Get the web URL of the custom source definition.

        For YAML connectors, this is the connector builder 'edit' URL.
        For Docker connectors, this is the custom connectors page.
        """
        return (
            self.connector_builder_project_url
            or f"{self.workspace.workspace_url}/settings/{self.connector_type}"
        )

    def permanently_delete(
        self,
        *,
        delete_guard: bool = True,
    ) -> None:
        """Permanently delete this custom source definition.

        Args:
            delete_guard: If True, requires the connector name to contain "delete-me" or "deleteme"
                (case insensitive) to prevent accidental deletion. Defaults to True.
        """
        if self.definition_type == "yaml":
            api_util.delete_custom_yaml_source_definition(
                workspace_id=self.workspace.workspace_id,
                definition_id=self.definition_id,
                api_root=self.workspace.api_root,
                client_id=self.workspace.client_id,
                client_secret=self.workspace.client_secret,
                bearer_token=self.workspace.bearer_token,
                delete_guard=delete_guard,
            )
        else:
            raise NotImplementedError(
                "Docker custom source definitions are not yet supported. "
                "Only YAML manifest-based custom sources are currently available."
            )

    def update_definition(
        self,
        *,
        manifest_yaml: dict[str, Any] | Path | str | None = None,
        docker_tag: str | None = None,
        pre_validate: bool = True,
    ) -> CustomCloudSourceDefinition:
        """Update this custom source definition.

        You must specify EXACTLY ONE of manifest_yaml (for YAML connectors) OR
        docker_tag (for Docker connectors), but not both.

        For YAML connectors: updates the manifest
        For Docker connectors: Not yet supported (raises NotImplementedError)

        Args:
            manifest_yaml: New manifest (YAML connectors only)
            docker_tag: New Docker tag (Docker connectors only, not yet supported)
            pre_validate: Whether to validate manifest (YAML only)

        Returns:
            Updated CustomCloudSourceDefinition object

        Raises:
            AirbyteLibInputError: If both or neither parameters are provided
            NotImplementedError: If docker_tag is provided (Docker not yet supported)
        """
        is_yaml = manifest_yaml is not None
        is_docker = docker_tag is not None

        if is_yaml == is_docker:
            raise exc.AirbyteLibInputError(
                message=(
                    "Must specify EXACTLY ONE of manifest_yaml (for YAML) OR "
                    "docker_tag (for Docker), but not both"
                ),
                context={
                    "manifest_yaml_provided": is_yaml,
                    "docker_tag_provided": is_docker,
                },
            )

        if is_yaml:
            manifest_dict: dict[str, Any]
            if isinstance(manifest_yaml, Path):
                manifest_dict = yaml.safe_load(manifest_yaml.read_text())
            elif isinstance(manifest_yaml, str):
                manifest_dict = yaml.safe_load(manifest_yaml)
            else:
                manifest_dict = manifest_yaml  # type: ignore[assignment]

            if pre_validate:
                api_util.validate_yaml_manifest(manifest_dict, raise_on_error=True)

            result = api_util.update_custom_yaml_source_definition(
                workspace_id=self.workspace.workspace_id,
                definition_id=self.definition_id,
                manifest=manifest_dict,
                api_root=self.workspace.api_root,
                client_id=self.workspace.client_id,
                client_secret=self.workspace.client_secret,
                bearer_token=self.workspace.bearer_token,
            )
            return CustomCloudSourceDefinition._from_yaml_response(self.workspace, result)

        raise NotImplementedError(
            "Docker custom source definitions are not yet supported. "
            "Only YAML manifest-based custom sources are currently available."
        )

    def rename(self, name: str) -> CustomCloudSourceDefinition:
        """Rename this custom source definition.

        Renames the definition and its Connector Builder project while preserving
        any unpublished draft.

        Args:
            name: New display name for the definition

        Returns:
            Updated CustomCloudSourceDefinition object

        Raises:
            AirbyteLibInputError: If the connector builder project ID cannot be found.
            NotImplementedError: If attempting to rename a Docker connector (not yet supported).
        """
        if self.definition_type == "yaml":
            project = self.get_builder_project_data(use_cache=False)
            builder_project_id = self._connector_builder_project_id
            assert builder_project_id is not None
            builder_project = project["builderProject"]
            draft_manifest = (
                project["declarativeManifest"]["manifest"]
                if builder_project.get("hasDraft")
                else None
            )
            api_util.update_connector_builder_project(
                workspace_id=self._builder_project_workspace_id or self.workspace.workspace_id,
                builder_project_id=builder_project_id,
                name=name,
                draft_manifest=draft_manifest,
                components_file_content=builder_project.get("componentsFileContent"),
                api_root=self.workspace.api_root,
                client_id=self.workspace.client_id,
                client_secret=self.workspace.client_secret,
                bearer_token=self.workspace.bearer_token,
                config_api_root=self.workspace.config_api_root,
            )
            self._definition_info = None
            self._builder_project_data = None
            return self

        raise NotImplementedError(
            "Docker custom source definitions are not yet supported. "
            "Only YAML manifest-based custom sources are currently available."
        )

    def __repr__(self) -> str:
        """String representation."""
        return (
            f"CustomCloudSourceDefinition(definition_id={self.definition_id}, "
            f"name={self.name}, definition_type={self.definition_type})"
        )

    @classmethod
    def _from_yaml_response(
        cls,
        workspace: CloudWorkspace,
        response: _DeclarativeSourceDefinitionResponseLike,
    ) -> CustomCloudSourceDefinition:
        """Internal factory method for YAML connectors."""
        definition_info = CloudCustomSourceDefinitionInfo.from_api_response(response)
        result = cls(
            workspace=workspace,
            definition_id=definition_info.definition_id,
            definition_type="yaml",
        )
        result._definition_info = definition_info  # noqa: SLF001
        return result

    def deploy_source(
        self,
        name: str,
        config: dict[str, Any],
        *,
        unique: bool = True,
        random_name_suffix: bool = False,
    ) -> CloudSource:
        """Deploy a new cloud source using this custom source definition.

        Args:
            name: The name for the new source.
            config: A dictionary containing the connection configuration for the new source.
            unique: If True, raises an error if a source with the same name already exists
                in the workspace. Default is True.
            random_name_suffix: If True, appends a random suffix to the name to ensure uniqueness.
                Default is False.

        Returns:
            A `CloudSource` object representing the newly created source.
        """
        if self.definition_type != "yaml":
            raise NotImplementedError(
                "Only YAML custom source definitions can be used to deploy new sources. "
                "Docker custom sources are not yet supported."
            )

        if random_name_suffix:
            name += f" (ID: {text_util.generate_random_suffix()})"

        if unique:
            existing = self.workspace.list_sources(name=name)
            if existing:
                raise exc.AirbyteDuplicateResourcesError(
                    resource_type="source",
                    resource_name=name,
                )

        result = api_util.create_source(
            name=name,
            definition_id=self.definition_id,
            workspace_id=self.workspace.workspace_id,
            config=config,
            api_root=self.workspace.api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
        )
        return CloudSource._from_source_response(  # noqa: SLF001  # Accessing Non-Public API
            workspace=self.workspace,
            source_response=result,
        )

    def set_testing_values(
        self,
        testing_values: dict[str, Any],
    ) -> CustomCloudSourceDefinition:
        """Set the testing values for this custom source definition's connector builder project.

        Testing values are the input configuration values used when testing the connector
        in the Connector Builder UI. Setting these values allows users to immediately
        run test read operations after deploying a custom source to the Builder UI.

        This method replaces any existing testing values with the provided dictionary.
        Pass the full set of values you want to persist, not just the fields you're changing.

        Args:
            testing_values: A dictionary containing the configuration values to use for testing.
                This should match the connector's spec schema. Replaces any existing values.

        Returns:
            This `CustomCloudSourceDefinition` object (for method chaining).

        Raises:
            NotImplementedError: If this is not a YAML custom source definition.
            AirbyteLibInputError: If the connector builder project ID cannot be found.
        """
        if self.definition_type != "yaml":
            raise NotImplementedError(
                "Testing values can only be set for YAML custom source definitions. "
                "Docker custom sources are not yet supported."
            )

        builder_project_id = self.connector_builder_project_id
        if not builder_project_id:
            raise exc.AirbyteLibInputError(
                message="Could not find connector builder project ID for this definition.",
                context={
                    "definition_id": self.definition_id,
                    "workspace_id": self.workspace.workspace_id,
                },
            )

        # Get the spec from the definition info
        if not self._definition_info:
            self._definition_info = self._fetch_definition_info()

        # Build the spec object from the manifest, matching the Builder UI pattern
        spec: dict[str, Any] = {}
        if self._definition_info.manifest:
            manifest_spec = self._definition_info.manifest.get("spec", {})
            if manifest_spec:
                spec = {
                    "documentationUrl": manifest_spec.get("documentation_url"),
                    "connectionSpecification": self.config_spec_jsonschema or {},
                    "advancedAuth": manifest_spec.get("advanced_auth"),
                }

        api_util.update_connector_builder_project_testing_values(
            workspace_id=self.workspace.workspace_id,
            builder_project_id=builder_project_id,
            testing_values=testing_values,
            spec=spec,
            api_root=self.workspace.api_root,
            client_id=self.workspace.client_id,
            client_secret=self.workspace.client_secret,
            bearer_token=self.workspace.bearer_token,
            config_api_root=self.workspace.config_api_root,
        )

        return self


__all__ = [
    "CheckResult",
    "CloudConnector",
    "CloudDestination",
    "CloudSource",
    "ConnectorFeature",
    "ConnectorType",
    "CustomCloudSourceDefinition",
]
