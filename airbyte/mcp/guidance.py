# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Airbyte guidance MCP tools and prompts.

.. include:: ../../docs/mcp-generated/guidance.md
"""

# No public Python API — MCP primitives are registered via decorators and
# documented via the generated Markdown include above. Setting `__all__` to an
# empty list tells pdoc (and other doc tools) not to surface the individual
# tool / helper definitions as a redundant "API Documentation" list.
__all__: list[str] = []

import contextlib
from typing import TYPE_CHECKING, Annotated, Any, Literal

import requests
from fastmcp import Context, FastMCP
from fastmcp_extensions import (
    MCPServerConfigArg,
    TraceArg,
    get_mcp_config,
    mcp_prompt,
    register_mcp_prompts,
    register_mcp_tools,
)
from pydantic import BaseModel, Field

from airbyte import exceptions as exc
from airbyte._util.registry_spec import get_connector_spec_from_registry
from airbyte.constants import is_hosted_mcp_mode
from airbyte.exceptions import AirbyteExternalAccessNotEnabledError
from airbyte.mcp._docs_results import (
    ExternalAccessSkillDocsResult,
    render_external_access_skill_docs_result,
)
from airbyte.mcp._tool_utils import mcp_tool
from airbyte.mcp.cloud import (
    RESOURCE_WORKSPACE_ID_TIP_TEXT,
    SKILL_DOCS_SECTION_HINT,
    _direct_access_disabled_message,
    _get_cloud_workspace,
    _get_cloud_workspace_for_resource,
)
from airbyte.registry import (
    _DEFAULT_MANIFEST_URL,
    ApiDocsUrl,
    ConnectorMetadata,
    ConnectorType,
    InstallType,
    get_available_connectors,
    get_connector_api_docs_urls,
    get_connector_metadata,
)


if TYPE_CHECKING:
    from airbyte.cloud.workspaces import CloudWorkspace


KAPA_API_KEY_ENV_VAR = "KAPA_API_KEY"
KAPA_RETRIEVAL_API_URL_ENV_VAR = "KAPA_RETRIEVAL_API_URL"
_KAPA_TIMEOUT_SECONDS = 30.0

KNOWLEDGE_SEARCH_CAPABILITY = "io.airbyte/knowledge-search"

KAPA_API_KEY_CONFIG_ARG = MCPServerConfigArg(
    name="kapa_api_key",
    env_var=KAPA_API_KEY_ENV_VAR,
    default="",
    sensitive=True,
)

KAPA_RETRIEVAL_API_URL_CONFIG_ARG = MCPServerConfigArg(
    name="kapa_retrieval_api_url",
    env_var=KAPA_RETRIEVAL_API_URL_ENV_VAR,
    default="",
)


def is_knowledge_search_available(app: FastMCP) -> bool:
    """Return whether hosted Kapa knowledge search is configured."""
    return (
        is_hosted_mcp_mode()
        and bool(get_mcp_config(app, "kapa_api_key").strip())
        and bool(get_mcp_config(app, "kapa_retrieval_api_url").strip())
    )


@mcp_tool(
    title="Search Airbyte knowledge sources",  # Capitalize proper noun 'Airbyte' in tool title
    read_only=True,
    idempotent=True,
    required_capabilities=[KNOWLEDGE_SEARCH_CAPABILITY],
)
def search_airbyte_knowledge_sources(
    ctx: Context,
    query: Annotated[
        str,
        Field(
            description=(
                "A single, well-formed natural-language query. " "Must be a complete sentence."
            )
        ),
        TraceArg.FINGERPRINT,
    ],
) -> list[dict[str, str]]:
    """Search Airbyte knowledge sources.

    Search Airbyte's documentation and other knowledge sources and return the most
    relevant chunks, each with its source URL and markdown content.

    Sources include documentation, the website, OpenAPI specifications, YouTube, and GitHub.
    """
    api_key = get_mcp_config(ctx, "kapa_api_key")
    url = get_mcp_config(ctx, "kapa_retrieval_api_url")
    response = requests.post(
        url,
        headers={"X-API-KEY": api_key},
        json={"query": query},
        timeout=_KAPA_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    return [
        {"source_url": item["source_url"], "content": item["content"]} for item in response.json()
    ]


TEST_MY_TOOLS_GUIDANCE = """
Test all available tools in this MCP server to confirm they are working properly.

Guidelines:
- Iterate through each tool systematically
- Use read-only operations whenever possible
- For tools that modify data, use test/safe modes or skip if no safe testing method exists
- Avoid creating persistent side effects (e.g., don't create real resources, connections, or data)
- Document which tools were tested and their status
- Report any errors or issues encountered
- Provide a summary of the test results at the end

Focus on validating that tools:
1. Accept their required parameters correctly
2. Return expected output formats
3. Handle errors gracefully
4. Connect to required services (if applicable)

Be efficient and practical in your testing approach.
""".strip()


@mcp_prompt(
    name="test-my-tools",
    description="Test all available MCP tools to confirm they are working properly",
)
def test_my_tools_prompt(
    scope: Annotated[
        str | None,
        Field(
            description=(
                "Optional free-form text to focus or constrain testing. "
                "This can be a single word, a sentence, or a paragraph "
                "describing the desired scope or constraints."
            ),
        ),
    ] = None,
) -> list[dict[str, str]]:
    """Generate a prompt that instructs the agent to test available tools."""
    content = TEST_MY_TOOLS_GUIDANCE

    if scope:
        content = f"{content}\n\n---\n\nAdditional scope or constraints:\n{scope}"

    return [
        {
            "role": "user",
            "content": content,
        }
    ]


@mcp_tool(
    read_only=True,
    idempotent=True,
    extra_help_text=SKILL_DOCS_SECTION_HINT,
    external_access=True,
)
def get_external_access_skill_docs(
    ctx: Context,
    *,
    docs_skill_id: Annotated[
        str | None,
        Field(
            description=(
                "Fully-qualified skill ID, e.g. from `describe_connector` `skill_id`. "
                "Provide this or `connector_id`."
            ),
            default=None,
        ),
    ] = None,
    connector_id: Annotated[
        str | None,
        Field(
            description=(
                "ID of a source or destination deployed in the workspace (not a connector "
                "definition ID); resolves that connector's skill docs. "
                "Provide this or `docs_skill_id`."
            ),
            default=None,
        ),
    ] = None,
    section: Annotated[
        str | None,
        Field(
            description=(
                "Optional exact section ID from the guidance's outline to read a single "
                "section. Omit for the overview, metadata, and outline."
            ),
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
    ],
) -> ExternalAccessSkillDocsResult:
    """Read a deployed connector's direct-access docs (agent skill docs).

    These docs describe the entity types, actions, and arguments that
    `execute_external_api_query` accepts for one deployed source or SQL passthrough
    destination. They are not general Airbyte guidance; for questions about Airbyte
    itself (setting up connections, sync modes, connector setup), use
    `search_airbyte_knowledge_sources` instead.

    Exactly one of `connector_id` or `docs_skill_id` is required. `connector_id` must be
    the ID of a source or destination deployed in the workspace (for example from
    `list_connectors`), not a connector definition ID from the registry.

    When direct access is disabled for the connector, `errors` holds a message with an
    enablement link to show the user.
    """
    if connector_id is not None:
        workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
            ctx, workspace_id, connector_id=connector_id
        )
    else:
        workspace = _get_cloud_workspace(ctx, workspace_id)
    try:
        docs = workspace.get_agent_skill_docs(
            docs_skill_id, connector_id=connector_id, section=section
        )
    except AirbyteExternalAccessNotEnabledError as error:
        if error.enablement_url is None:
            raise
        label = error.connector_name or f"connector {error.connector_id}"
        return ExternalAccessSkillDocsResult(
            skill_id=docs_skill_id,
            content="",
            errors=[_direct_access_disabled_message(error, label=label)],
        )
    return render_external_access_skill_docs_result(docs)


class ConnectorInfo(BaseModel):
    """@private Class to hold connector information."""

    connector_name: str
    connector_metadata: ConnectorMetadata | None = None
    documentation_url: str | None = None
    config_spec_jsonschema: dict | None = None
    manifest_url: str | None = None


def _connector_docs_url(
    connector_name: str,
    connector_metadata: ConnectorMetadata | None = None,
) -> str:
    """Return the connector's documentation URL from metadata or a canonical fallback."""
    if connector_metadata and connector_metadata.documentation_url:
        return connector_metadata.documentation_url

    lower_name = connector_name.lower()
    if (
        connector_metadata and connector_metadata.connector_type == ConnectorType.DESTINATION
    ) or lower_name.startswith("destination-"):
        slug = lower_name.removeprefix("destination-")
        return f"https://docs.airbyte.com/integrations/destinations/{slug}"

    slug = lower_name.removeprefix("source-")
    return f"https://docs.airbyte.com/integrations/sources/{slug}"


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def get_connector_definition(
    connector_name: Annotated[
        str,
        Field(description="The name of the connector to get information for."),
        TraceArg.FINGERPRINT,
    ],
) -> ConnectorInfo | Literal["Connector not found."]:
    """Get metadata, documentation URL, config spec, and manifest URL for a connector.

    This searches public registry connector types, not workspace-deployed sources, destinations,
    or connections; use `list_connectors`, `list_connections`, or
    `describe_connection` for workspace resources. For custom Builder/YAML connectors, use
    `list_custom_source_definitions` or `get_custom_source_definition`.

    `config_spec_jsonschema` is fetched from the public connector registry over
    HTTP (no Docker or local install required), preferring the `cloud` spec and
    falling back to `oss`. It is `None` when the registry has no spec available
    for the connector.
    """
    if connector_name not in get_available_connectors(install_type=InstallType.ANY):
        return "Connector not found."

    connector_metadata: ConnectorMetadata | None = None
    with contextlib.suppress(Exception):
        connector_metadata = get_connector_metadata(connector_name)

    # Resolve the config spec from the public registry endpoint keyed by version,
    # which works in any runtime (hosted or local) without installing the
    # connector. Prefer the `cloud` spec and fall back to `oss`.
    version = connector_metadata.latest_available_version if connector_metadata else None
    config_spec_jsonschema: dict[str, Any] | None = get_connector_spec_from_registry(
        connector_name,
        version=version,
        platform="cloud",
    )
    if config_spec_jsonschema is None:
        config_spec_jsonschema = get_connector_spec_from_registry(
            connector_name,
            version=version,
            platform="oss",
        )

    manifest_url = _DEFAULT_MANIFEST_URL.format(
        source_name=connector_name,
        version="latest",
    )

    resolved_name = connector_metadata.name if connector_metadata else connector_name
    return ConnectorInfo(
        connector_name=resolved_name,
        connector_metadata=connector_metadata,
        documentation_url=_connector_docs_url(resolved_name, connector_metadata),
        config_spec_jsonschema=config_spec_jsonschema,
        manifest_url=manifest_url,
    )


@mcp_tool(
    title="Get API docs URLs",  # Use capital 'API' and 'URLs' in tool title
    read_only=True,
    idempotent=True,
)
def get_api_docs_urls(
    connector_name: Annotated[
        str,
        Field(
            description=(
                "The canonical connector name "
                "(e.g., 'source-facebook-marketing', 'destination-snowflake')"
            )
        ),
        TraceArg.FINGERPRINT,
    ],
) -> list[ApiDocsUrl] | Literal["Connector not found."]:
    """Get API documentation URLs for a connector.

    This tool retrieves documentation URLs for a connector's upstream API from multiple sources:
    - Registry metadata (documentationUrl, externalDocumentationUrls)
    - Connector manifest.yaml file (data.externalDocumentationUrls)
    """
    try:
        return get_connector_api_docs_urls(connector_name)
    except exc.AirbyteConnectorNotRegisteredError:
        return "Connector not found."


def register_guidance_tools(app: FastMCP) -> None:
    """Register guidance tools and prompts with the FastMCP app."""
    register_mcp_tools(app, mcp_module=__name__)
    register_mcp_prompts(app, mcp_module=__name__)
