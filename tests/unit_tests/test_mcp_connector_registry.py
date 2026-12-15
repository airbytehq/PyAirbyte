# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
"""Unit tests for MCP connector registry tools."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest
from mcp.types import TextContent

from airbyte import exceptions as exc
from airbyte import logs
from airbyte import registry
from airbyte.mcp._tool_utils import _mcp_module_for_tool
from airbyte.mcp.interactive import (
    show_connector_definitions,
    show_workspace_sync_status,
)
from airbyte.mcp.interactive._registry_ui import (
    _connector_metadata_to_public_summary,
    _list_public_registry_connectors,
)
from airbyte.mcp.interactive._shared_models import ConnectorType, SupportLevel
from airbyte.mcp.guidance import get_api_docs_urls, get_connector_definition
from airbyte.mcp.registry import get_available_connectors, list_connector_definitions
from airbyte.registry import (
    ApiDocsUrl,
    ConnectorMetadata,
    InstallType,
    _fetch_manifest_dict,
    _manifest_url_for,
)


@pytest.fixture
def connector_metadata_cache() -> dict[str, ConnectorMetadata]:
    """Return representative connector metadata keyed by connector name."""
    connectors = [
        ConnectorMetadata(
            name="destination-snowflake",
            display_name="Snowflake",
            connector_type="destination",
            definition_id="destination-snowflake-definition",
            docker_repository="airbyte/destination-snowflake",
            latest_available_version="3.0.0",
            pypi_package_name=None,
            language=None,
            install_types=set(),
            support_level="certified",
            release_stage="generally_available",
            source_type=None,
            documentation_url="https://docs.airbyte.com/integrations/destinations/snowflake",
        ),
        ConnectorMetadata(
            name="source-faker",
            display_name="Faker",
            connector_type="source",
            definition_id="source-faker-definition",
            docker_repository="airbyte/source-faker",
            latest_available_version="1.0.0",
            pypi_package_name=None,
            language=None,
            install_types=set(),
            support_level="community",
            release_stage="alpha",
            source_type="file",
            documentation_url="https://docs.airbyte.com/integrations/sources/faker",
        ),
        ConnectorMetadata(
            name="source-github",
            display_name="GitHub",
            connector_type="source",
            definition_id="source-github-definition",
            docker_repository="airbyte/source-github",
            latest_available_version="2.0.0",
            pypi_package_name=None,
            language=None,
            install_types=set(),
            support_level="certified",
            release_stage="generally_available",
            source_type="api",
            documentation_url="https://docs.airbyte.com/integrations/sources/github",
        ),
        ConnectorMetadata(
            name="source-legacy",
            display_name="Legacy",
            connector_type="source",
            definition_id="source-legacy-definition",
            docker_repository="airbyte/source-legacy",
            latest_available_version="0.1.0",
            pypi_package_name=None,
            language=None,
            install_types=set(),
            support_level="archived",
            release_stage="alpha",
            source_type="api",
            documentation_url="https://docs.airbyte.com/integrations/sources/legacy",
        ),
    ]
    return {connector.name: connector for connector in connectors}


class TestManifestUrlFor:
    """Tests for _manifest_url_for function."""

    def test_manifest_url_for(self) -> None:
        """Test generating manifest URL for a connector."""
        url = _manifest_url_for("source-example")
        assert "source-example" in url
        assert "manifest.yaml" in url
        assert "latest" in url


class TestFetchManifestDict:
    """Tests for _fetch_manifest_dict function."""

    def test_manifest_not_found(self) -> None:
        """Test handling when manifest.yaml doesn't exist (404)."""
        with patch("airbyte.registry.requests.get") as mock_get:
            mock_response = MagicMock()
            mock_response.status_code = 404
            mock_get.return_value = mock_response

            manifest_dict = _fetch_manifest_dict("https://example.com/manifest.yaml")
            assert manifest_dict == {}

    def test_fetch_manifest_dict(self) -> None:
        """Test fetching and parsing manifest.yaml."""
        manifest_yaml = """
version: 1.0.0
type: DeclarativeSource
data:
  name: Example
"""
        with patch("airbyte.registry.requests.get") as mock_get:
            mock_response = MagicMock()
            mock_response.status_code = 200
            mock_response.text = manifest_yaml
            mock_get.return_value = mock_response

            manifest_dict = _fetch_manifest_dict("https://example.com/manifest.yaml")
            assert manifest_dict["version"] == "1.0.0"
            assert manifest_dict["type"] == "DeclarativeSource"
            assert manifest_dict["data"]["name"] == "Example"


class TestApiDocsUrlFromManifestDict:
    """Tests for ApiDocsUrl.from_manifest_dict classmethod."""

    def test_manifest_with_external_docs_urls(self) -> None:
        """Test extracting URLs from data.externalDocumentationUrls field."""
        manifest_dict = {
            "version": "1.0.0",
            "type": "DeclarativeSource",
            "data": {
                "externalDocumentationUrls": [
                    {
                        "title": "Versioning docs",
                        "url": "https://api.example.com/versioning",
                        "type": "api_reference",
                    },
                    {
                        "title": "Changelog",
                        "url": "https://api.example.com/changelog",
                        "type": "api_release_history",
                    },
                    {
                        "title": "Deprecated API calls",
                        "url": "https://api.example.com/deprecations",
                        "type": "api_deprecations",
                        "requiresLogin": True,
                    },
                ]
            },
        }

        urls = ApiDocsUrl.from_manifest_dict(manifest_dict)
        assert len(urls) == 3
        assert urls[0].title == "Versioning docs"
        assert urls[0].url == "https://api.example.com/versioning"
        assert urls[0].doc_type == "api_reference"
        assert urls[0].requires_login is False
        assert urls[1].title == "Changelog"
        assert urls[1].doc_type == "api_release_history"
        assert urls[2].title == "Deprecated API calls"
        assert urls[2].doc_type == "api_deprecations"
        assert urls[2].requires_login is True

    def test_manifest_with_external_docs_no_type(self) -> None:
        """Test extracting URLs from data.externalDocumentationUrls without type field."""
        manifest_dict = {
            "version": "1.0.0",
            "type": "DeclarativeSource",
            "data": {
                "externalDocumentationUrls": [
                    {
                        "title": "General docs",
                        "url": "https://api.example.com/docs",
                    }
                ]
            },
        }

        urls = ApiDocsUrl.from_manifest_dict(manifest_dict)
        assert len(urls) == 1
        assert urls[0].title == "General docs"
        assert urls[0].doc_type == "other"
        assert urls[0].requires_login is False

    def test_empty_manifest(self) -> None:
        """Test handling empty manifest dict."""
        urls = ApiDocsUrl.from_manifest_dict({})
        assert len(urls) == 0


class TestGetApiDocsUrls:
    """Tests for get_api_docs_urls function."""

    def test_connector_not_found(self) -> None:
        """Test handling when connector is not found."""
        with patch("airbyte.mcp.guidance.get_connector_api_docs_urls") as mock_get_docs:
            mock_get_docs.side_effect = exc.AirbyteConnectorNotRegisteredError(
                connector_name="nonexistent-connector",
                context={},
            )

            result = get_api_docs_urls("nonexistent-connector")
            assert result == "Connector not found."

    def test_deduplication_of_urls(self) -> None:
        """Test that duplicate URLs are deduplicated."""
        with patch("airbyte.mcp.guidance.get_connector_api_docs_urls") as mock_get_docs:
            mock_get_docs.return_value = [
                ApiDocsUrl(
                    title="Airbyte Documentation",
                    url="https://docs.airbyte.com/integrations/sources/example",
                    source="registry",
                )
            ]

            result = get_api_docs_urls("source-example")

            assert isinstance(result, list)
            assert len(result) == 1
            assert result[0].title == "Airbyte Documentation"


def test_show_connectors_list_limits_text_and_meta_payload() -> None:
    """Test that the model payload is capped while the UI gets all rows."""
    connector_metadata = [
        ConnectorMetadata(
            name=f"source-test-{i:02d}",
            display_name=f"Test {i:02d}",
            connector_type="source",
            definition_id=f"definition-{i:02d}",
            docker_repository=f"airbyte/source-test-{i:02d}",
            latest_available_version="1.0.0",
            pypi_package_name=None,
            language=None,
            install_types=[],
            support_level="community",
            release_stage="alpha",
            source_type="api",
            documentation_url=f"https://docs.airbyte.com/integrations/sources/test-{i:02d}",
        )
        for i in range(30)
    ]

    with patch(
        "airbyte.mcp.interactive._registry_ui._list_public_registry_connectors"
    ) as mock_list_connector_definitions:
        mock_list_connector_definitions.return_value = [
            _connector_metadata_to_public_summary(connector)
            for connector in connector_metadata
        ]
        result = show_connector_definitions()

    text_content = result.content[0]
    assert isinstance(text_content, TextContent)
    text_payload = text_content.text
    assert '"model_preview_count": 25' in text_payload
    assert '"model_preview_truncated": true' in text_payload
    assert '"full_count_rendered_to_user": 30' in text_payload
    assert result.meta is not None
    assert result.meta["airbyte_mcp_raw_result"]["model_preview_count"] == 25
    assert result.meta["airbyte_mcp_raw_result"]["full_count_rendered_to_user"] == 30
    assert result.structured_content is not None
    structured_content = result.structured_content
    assert "$prefab" in structured_content
    assert "source-test-29" in str(structured_content["view"])


def test_list_public_registry_connectors_uses_existing_registry_tool() -> None:
    """Test that the interactive list starts from the existing MCP registry tool."""
    with (
        patch(
            "airbyte.mcp.interactive._registry_ui._list_connector_definitions",
            return_value=[],
        ) as mock_list_connector_definitions,
        patch("airbyte.mcp.interactive._registry_ui.get_connector_metadata"),
    ):
        _list_public_registry_connectors(
            support_level=SupportLevel.CERTIFIED,
            min_support_level=None,
            connector_type=ConnectorType.SOURCE,
            search="github",
            limit=10,
        )

    mock_list_connector_definitions.assert_called_once_with(
        keyword_filter=None,
        connector_type_filter="source",
        install_types=None,
    )


@pytest.mark.parametrize(
    (
        "support_level",
        "min_support_level",
        "connector_type",
        "search",
        "limit",
        "expected_names",
    ),
    [
        pytest.param(
            "certified",
            None,
            None,
            "",
            None,
            ["destination-snowflake", "source-github"],
            id="exact_support_level",
        ),
        pytest.param(
            None,
            "community",
            None,
            "",
            None,
            ["destination-snowflake", "source-faker", "source-github"],
            id="minimum_support_level",
        ),
        pytest.param(
            None,
            None,
            "source",
            "",
            None,
            ["source-faker", "source-github", "source-legacy"],
            id="connector_type",
        ),
        pytest.param(
            None,
            None,
            None,
            "snow",
            None,
            ["destination-snowflake"],
            id="search",
        ),
        pytest.param(
            None,
            None,
            None,
            "",
            2,
            ["destination-snowflake", "source-faker"],
            id="limit",
        ),
    ],
)
def test_list_public_registry_connectors_applies_filters(
    connector_metadata_cache: dict[str, ConnectorMetadata],
    support_level: str | None,
    min_support_level: str | None,
    connector_type: str | None,
    search: str,
    limit: int | None,
    expected_names: list[str],
) -> None:
    """Test that connector metadata filters are applied by the interactive list."""
    with (
        patch(
            "airbyte.mcp.interactive._registry_ui._list_connector_definitions",
            return_value=list(connector_metadata_cache),
        ),
        patch(
            "airbyte.mcp.interactive._registry_ui.get_connector_metadata",
            side_effect=connector_metadata_cache.get,
        ),
    ):
        connectors = _list_public_registry_connectors(
            support_level=SupportLevel(support_level) if support_level else None,
            min_support_level=SupportLevel(min_support_level)
            if min_support_level
            else None,
            connector_type=ConnectorType(connector_type) if connector_type else None,
            search=search,
            limit=limit,
        )

    assert [connector.connector_name for connector in connectors] == expected_names


def test_show_connectors_list_rejects_negative_limit() -> None:
    """Test that negative connector limits fail clearly."""
    with pytest.raises(
        exc.AirbyteLibInputError, match="Limit parameter must be non-negative."
    ):
        show_connector_definitions(limit=-1)


def test_show_connectors_list_uses_resolved_registry_url(
    connector_metadata_cache: dict[str, ConnectorMetadata],
) -> None:
    """Test that the tool reports the active registry URL."""
    registry_url = "file:///tmp/local_registry.json"
    with (
        patch(
            "airbyte.mcp.interactive._registry_ui._list_connector_definitions",
            return_value=list(connector_metadata_cache),
        ),
        patch(
            "airbyte.mcp.interactive._registry_ui.get_connector_metadata",
            side_effect=connector_metadata_cache.get,
        ),
        patch(
            "airbyte.mcp.interactive._registry_ui._get_registry_url",
            return_value=registry_url,
        ),
    ):
        result = show_connector_definitions(limit=1)

    assert result.meta is not None
    assert result.meta["airbyte_mcp_raw_result"]["registry_url"] == registry_url


def test_show_connectors_list_rejects_conflicting_support_filters() -> None:
    """Test that support-level shorthands do not silently override each other."""
    with pytest.raises(
        ValueError, match="Cannot specify both `certified` and `support_level`"
    ):
        show_connector_definitions(certified=True, support_level="community")


@pytest.mark.parametrize(
    ("supports_ui", "expected_visible"),
    [
        pytest.param(False, False, id="hidden_without_ui"),
        pytest.param(True, True, id="visible_with_ui"),
    ],
)
def test_interactive_tools_are_filtered_by_ui_support(
    supports_ui: bool,
    expected_visible: bool,
) -> None:
    """Test that interactive tools are filtered by MCP Apps UI support."""
    from airbyte.mcp import interactive
    from fastmcp_extensions import mcp_server

    app = mcp_server(
        display_name="test",
        include_standard_tool_filters=True,
    )
    interactive.register_interactive_tools(app)

    with patch(
        "fastmcp_extensions.tool_filters.client_supports_extension",
        return_value=supports_ui,
    ):
        tools = asyncio.run(app.list_tools())

    tool_names = {tool.name for tool in tools}
    assert ("show_connector_definitions" in tool_names) is expected_visible
    assert ("show_workspace_sync_status" in tool_names) is expected_visible


def test_interactive_tools_are_rejected_by_tool_filter_without_ui_support() -> None:
    """Test that non-UI clients cannot call interactive tools directly."""
    from fastmcp_extensions import mcp_server

    from airbyte.mcp import interactive

    app = mcp_server(
        display_name="test",
        include_standard_tool_filters=True,
    )
    interactive.register_interactive_tools(app)

    with pytest.raises(ValueError, match="not available"):
        asyncio.run(app.call_tool("show_connector_definitions"))


def test_interactive_tools_include_prefab_metadata() -> None:
    """Test that Prefab metadata is registered for interactive tools."""
    from fastmcp_extensions import mcp_server

    from airbyte.mcp import interactive

    app = mcp_server(display_name="test")
    interactive.register_interactive_tools(app)

    provider = getattr(app, "_local_provider")
    tool = provider._components["tool:show_connector_definitions@"]  # noqa: SLF001

    assert tool.meta is not None
    assert tool.meta["ui"]["resourceUri"] == "ui://prefab/renderer.html"


def test_mcp_module_for_tool_uses_nearest_public_module() -> None:
    """Test that tools in private implementation modules use their public module."""
    assert _mcp_module_for_tool(show_connector_definitions) == "interactive"
    assert _mcp_module_for_tool(show_workspace_sync_status) == "interactive"
    assert _mcp_module_for_tool(get_api_docs_urls) == "guidance"


def test_get_connector_info_resolves_spec_from_registry_without_docker() -> None:
    """`get_connector_definition` must resolve the config spec over HTTP, never via install.

    The spec is fetched from the public connector registry keyed by version, so it
    works in a hosted, no-Docker runtime without constructing a connector or
    creating local connector log files.
    """
    cloud_spec = {"type": "object", "properties": {"count": {"type": "integer"}}}

    with (
        patch(
            "airbyte.mcp.guidance.get_available_connectors",
            return_value=["source-faker"],
        ),
        patch("airbyte.mcp.guidance.get_connector_metadata", return_value=None),
        patch(
            "airbyte.mcp.guidance.get_connector_spec_from_registry",
            return_value=cloud_spec,
        ) as mock_get_spec,
    ):
        result = get_connector_definition("source-faker")

    assert not isinstance(result, str)
    assert result.connector_name == "source-faker"
    assert (
        result.documentation_url
        == "https://docs.airbyte.com/integrations/sources/faker"
    )
    assert result.config_spec_jsonschema == cloud_spec
    assert result.manifest_url is not None
    mock_get_spec.assert_called_once_with(
        "source-faker", version=None, platform="cloud"
    )


def test_get_connector_info_finds_java_connector_without_docker() -> None:
    """A Java registry connector is discoverable when Docker is unavailable."""
    connector_metadata = ConnectorMetadata(
        name="source-postgres",
        display_name="Postgres",
        connector_type="source",
        definition_id="source-postgres-definition",
        docker_repository="airbyte/source-postgres",
        latest_available_version="3.0.0",
        pypi_package_name=None,
        language="java",
        install_types=set(),
        support_level="certified",
        release_stage="generally_available",
        source_type="database",
        documentation_url="https://docs.airbyte.com/integrations/sources/postgres",
    )

    with (
        patch("airbyte.registry.is_docker_installed", return_value=False),
        patch(
            "airbyte.registry._get_registry_cache",
            return_value={"source-postgres": connector_metadata},
        ),
        patch(
            "airbyte.mcp.guidance.get_connector_metadata",
            return_value=connector_metadata,
        ),
        patch(
            "airbyte.mcp.guidance.get_connector_spec_from_registry",
            return_value=None,
        ),
    ):
        assert get_available_connectors() == []
        result = get_connector_definition("source-postgres")

    assert not isinstance(result, str)
    assert result.connector_name == "source-postgres"
    assert (
        result.documentation_url
        == "https://docs.airbyte.com/integrations/sources/postgres"
    )


def test_get_connector_info_falls_back_to_oss_spec() -> None:
    """When the `cloud` spec is unavailable, `get_connector_definition` uses the `oss` spec."""
    oss_spec = {"type": "object", "properties": {"seed": {"type": "integer"}}}

    with (
        patch(
            "airbyte.mcp.guidance.get_available_connectors",
            return_value=["source-faker"],
        ),
        patch("airbyte.mcp.guidance.get_connector_metadata", return_value=None),
        patch(
            "airbyte.mcp.guidance.get_connector_spec_from_registry",
            side_effect=[None, oss_spec],
        ) as mock_get_spec,
    ):
        result = get_connector_definition("source-faker")

    assert not isinstance(result, str)
    assert result.config_spec_jsonschema == oss_spec
    assert mock_get_spec.call_args_list == [
        call("source-faker", version=None, platform="cloud"),
        call("source-faker", version=None, platform="oss"),
    ]


def test_get_connector_info_spec_none_when_registry_has_no_spec() -> None:
    """`config_spec_jsonschema` is `None` when the registry has no spec for either platform."""
    with (
        patch(
            "airbyte.mcp.guidance.get_available_connectors",
            return_value=["source-faker"],
        ),
        patch("airbyte.mcp.guidance.get_connector_metadata", return_value=None),
        patch(
            "airbyte.mcp.guidance.get_connector_spec_from_registry",
            return_value=None,
        ),
    ):
        result = get_connector_definition("source-faker")

    assert not isinstance(result, str)
    assert result.config_spec_jsonschema is None
    assert result.manifest_url is not None


def test_get_connector_definition_does_not_create_connector_logs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Metadata lookups must not construct a connector or create local log files."""
    log_root = tmp_path / "logs"
    log_root.mkdir()
    monkeypatch.setattr(logs, "AIRBYTE_LOGGING_ROOT", log_root)

    with (
        patch(
            "airbyte.mcp.guidance.get_available_connectors",
            return_value=["destination-snowflake"],
        ),
        patch("airbyte.mcp.guidance.get_connector_metadata", return_value=None),
        patch(
            "airbyte.mcp.guidance.get_connector_spec_from_registry",
            return_value=None,
        ),
    ):
        result = get_connector_definition("destination-snowflake")

    assert not isinstance(result, str)
    assert result.connector_name == "destination-snowflake"
    assert (
        result.documentation_url
        == "https://docs.airbyte.com/integrations/destinations/snowflake"
    )
    assert list(log_root.iterdir()) == []


def _registry_entry(**overrides: object) -> dict:
    """Build a minimal registry entry for `source-faker`."""
    entry: dict = {
        "dockerRepository": "airbyte/source-faker",
        "dockerImageTag": "7.2.1",
        "sourceDefinitionId": "source-faker-definition",
        "name": "Faker",
        "tags": [],
        "suggestedStreams": {"streams": []},
    }
    entry.update(overrides)
    return entry


def test_registry_entry_release_date_falls_back_to_commit_timestamp() -> None:
    """Entries without `releaseDate` use the version's git commit timestamp date."""
    from airbyte.registry import _registry_entry_to_connector_metadata

    entry = _registry_entry(
        generated={"git": {"commit_timestamp": "2026-07-10T14:26:59-07:00"}},
    )
    metadata = _registry_entry_to_connector_metadata(entry)

    assert metadata.release_date == "2026-07-10"


def test_registry_entry_release_date_prefers_release_date_field() -> None:
    """An explicit `releaseDate` wins over the commit timestamp."""
    from airbyte.registry import _registry_entry_to_connector_metadata

    entry = _registry_entry(
        releaseDate="2026-01-01",
        generated={"git": {"commit_timestamp": "2026-07-10T14:26:59-07:00"}},
    )
    metadata = _registry_entry_to_connector_metadata(entry)

    assert metadata.release_date == "2026-01-01"


def test_registry_entry_release_date_none_without_any_date() -> None:
    """Entries with neither `releaseDate` nor a commit timestamp report None."""
    from airbyte.registry import _registry_entry_to_connector_metadata

    metadata = _registry_entry_to_connector_metadata(_registry_entry())

    assert metadata.release_date is None


def _mock_registry_response(entry: dict) -> MagicMock:
    response = MagicMock()
    response.json.return_value = {"sources": [entry], "destinations": []}
    response.raise_for_status = MagicMock()
    return response


@pytest.mark.parametrize(
    "generated",
    [
        pytest.param(None, id="null_generated"),
        pytest.param({"git": None}, id="null_git"),
    ],
)
def test_registry_entry_commit_date_tolerates_null_generated_metadata(
    generated: object,
) -> None:
    """JSON null `generated`/`generated.git` values are treated as missing."""
    from airbyte._registry_utils import registry_entry_commit_date

    assert registry_entry_commit_date({"generated": generated}) is None


def test_registry_entry_release_date_none_with_null_generated() -> None:
    """An entry with `generated=None` and no `releaseDate` converts without raising."""
    from airbyte.registry import _registry_entry_to_connector_metadata

    metadata = _registry_entry_to_connector_metadata(_registry_entry(generated=None))

    assert metadata.release_date is None


@pytest.mark.parametrize(
    ("release_date", "generated", "expected_date"),
    [
        (
            "2026-07-12",
            {"git": {"commit_timestamp": "2026-07-10T14:26:59Z"}},
            "2026-07-12",
        ),
        (
            None,
            {"git": {"commit_timestamp": "2026-07-10T14:26:59-07:00"}},
            "2026-07-10",
        ),
        (None, None, "2026-07-09"),
    ],
)
def test_version_history_reuses_registry_dates(
    monkeypatch: pytest.MonkeyPatch,
    release_date: str | None,
    generated: dict | None,
    expected_date: str,
) -> None:
    monkeypatch.setattr(registry, "__cache", None)
    monkeypatch.setattr(registry, "_get_registry_url", lambda: registry._REGISTRY_URL)
    monkeypatch.setattr(registry, "AIRBYTE_OFFLINE_MODE", False)
    entry = _registry_entry(
        releaseDate=release_date,
        generated=generated,
        releases={
            "releaseCandidates": {
                "7.2.1": {
                    "generated": {"git": {"commit_timestamp": "2026-07-09T00:00:00Z"}}
                },
                "8.0.0-rc.1": {
                    "generated": {"git": {"commit_timestamp": "2026-08-01T00:00:00Z"}},
                },
                "2.0.0": {
                    "generated": {"git": {"commit_timestamp": "2026-03-01T00:00:00Z"}},
                },
                "1.0.0": {
                    "generated": {"git": {"commit_timestamp": "2026-02-01T00:00:00Z"}},
                },
                "0.0.0": {
                    "generated": {"git": {"commit_timestamp": "2025-12-31T00:00:00Z"}},
                },
            },
        },
    )
    registry_response = _mock_registry_response(entry)
    changelog_response = MagicMock()
    changelog_response.text = "".join(
        f"<tr><td>{version}<td>{date}<td><td>Change<tr>"
        for version, date in [
            ("8.0.0-rc.1", "2026-08-02"),
            ("7.2.1", "2026-07-13"),
            ("3.0.0", "2026-04-01"),
            ("2.0.0", "2026-03-02"),
            ("1.0.0", "2026-02-02"),
            ("0.0.0", "2026-01-01"),
        ]
    )
    changelog_url = "https://docs.airbyte.com/integrations/sources/faker"
    responses = {
        registry._REGISTRY_URL: registry_response,
        changelog_url: changelog_response,
    }
    with patch(
        "airbyte.registry.requests.get", side_effect=lambda url, **_: responses[url]
    ) as get:
        cold = registry.get_connector_version_history("source-faker")
        assert [request.args[0] for request in get.call_args_list] == [
            registry._REGISTRY_URL,
            changelog_url,
        ]
        get.reset_mock()
        warm = registry.get_connector_version_history("source-faker")
        assert [request.args[0] for request in get.call_args_list] == [changelog_url]

    registry_response.json.assert_called_once_with()
    assert [version.release_date for version in cold] == [
        "2026-08-01",
        expected_date,
        "2026-04-01",
        "2026-03-01",
        "2026-02-01",
        "2026-01-01",
    ]
    assert warm == cold


def test_list_connector_definitions_builds_each_install_type_once() -> None:
    connectors = {
        InstallType.ANY: ["source-z", "source-a", "source-b", "source-c"],
        InstallType.PYTHON: ["source-z", "source-a"],
        InstallType.YAML: ["source-b", "source-a"],
    }
    with patch(
        "airbyte.mcp.registry.get_available_connectors",
        side_effect=lambda *, install_type: connectors[install_type],
    ) as get:
        result = list_connector_definitions(
            keyword_filter=None,
            connector_type_filter=None,
            install_types=["python", "yaml", "python"],
        )

    assert result == ["source-a", "source-b", "source-z"]
    assert get.call_args_list == [
        call(install_type=InstallType.ANY),
        call(install_type="python"),
        call(install_type="yaml"),
    ]
