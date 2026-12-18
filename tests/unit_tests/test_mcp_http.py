# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for stateless HTTP extension declarations and UI tool visibility."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import httpx
import mcp_types as types
import pytest
from fastmcp.server.auth.jwt_issuer import JWTIssuer
from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import RSAKey
from mcp import MCPError
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.client.streamable_http import streamable_http_client
from starlette.middleware import Middleware

from airbyte.constants import (
    MCP_ALLOW_DESTRUCTIVE_TOOLS_ENV_VAR,
    MCP_ALLOW_EXTERNAL_ACCESS_ENV_VAR,
    MCP_ALLOW_PIPELINE_CHANGES_ENV_VAR,
    MCP_DISABLE_DELETE_GUARD_ENV_VAR,
    MCP_DOMAINS_ENV_VAR,
    MCP_EXTENSIONS_HEADER,
    MCP_INSIDERS_ENV_VAR,
    MCP_READONLY_MODE_ENV_VAR,
)
from airbyte.mcp import cloud, connector_builder, guidance
from airbyte.mcp._oidc_token_signing import (
    OidcAccessTokenSigningConfig,
    Rs256AccessTokenIssuer,
)
from airbyte.mcp.server import (
    OPENAI_APPS_CHALLENGE_PATH,
    OPENAI_APPS_CHALLENGE_TOKEN_ENV,
    app,
)
from fastmcp_extensions import CapabilityTokenMiddleware
from fastmcp_extensions import DEFAULT_EXTENSIONS_HEADER
from fastmcp_extensions.capability_tokens import decode_capability_token
from fastmcp_extensions.tool_filters import (
    ENV_EXCLUDE_MODULES,
    ENV_EXCLUDE_TOOLS,
    ENV_INCLUDE_MODULES,
    ENV_NO_DESTRUCTIVE_TOOLS,
    ENV_READONLY_MODE,
)


UI_EXTENSION = {"io.modelcontextprotocol/ui": {}}
UI_TOOL_NAMES = {
    "show_connector_definitions",
    "show_workspace_sync_status",
    "show_connection_sync_history",
}
REPO_ROOT = Path(__file__).parents[2]


def test_mcp_types_aliases_mcp_types_package() -> None:
    """`mcp.types` and `mcp_types` expose the same capability class in mcp 2."""
    import mcp.types as shim_types

    assert shim_types.ClientCapabilities is types.ClientCapabilities


def test_mcp_extensions_header_matches_fastmcp_extensions() -> None:
    """Keep the public Airbyte header constant aligned with the shared default."""
    assert MCP_EXTENSIONS_HEADER == DEFAULT_EXTENSIONS_HEADER


def test_importing_airbyte_does_not_load_mcp_dependencies() -> None:
    """Keep importing `airbyte` free of optional MCP dependencies."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import airbyte, sys; print(*sys.modules, sep='\\n')",
        ],
        capture_output=True,
        check=True,
        text=True,
        # The dev-only logfire extra auto-loads an OTel SDK Pydantic plugin.
        # Check PyAirbyte imports without this unrelated third-party hook.
        env={**os.environ, "PYDANTIC_DISABLE_PLUGINS": "logfire-plugin"},
    )
    loaded_modules = set(result.stdout.splitlines())
    forbidden_modules = {
        "opentelemetry.sdk",
        "opentelemetry.exporter",
        "fastmcp",
        "fastmcp_extensions",
        "uvicorn",
        "sentry_sdk",
        "segment",
    }
    offending_modules = sorted(
        module
        for module in loaded_modules
        if module in forbidden_modules
        or any(module.startswith(f"{prefix}.") for prefix in forbidden_modules)
    )
    assert not offending_modules, (
        "Importing `airbyte` loaded optional MCP dependencies: "
        + ", ".join(offending_modules)
    )


@pytest.fixture
def configure_client_capabilities(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Configure initialize capabilities for a test client."""
    original = types.ClientCapabilities

    def client_capabilities(**kwargs: Any) -> types.ClientCapabilities:
        kwargs["extensions"] = UI_EXTENSION
        return original(**kwargs)

    def configure(ui: bool) -> None:
        # ClientSession has no hook for declaring initialize extensions.
        monkeypatch.setattr(
            types,
            "ClientCapabilities",
            client_capabilities if ui else original,
        )

    return configure


def _http_app() -> Any:
    """Build the in-process HTTP app, mirroring `http_main`'s stateless config."""
    return app.http_app(
        path="/mcp",
        middleware=[Middleware(CapabilityTokenMiddleware)],
        transport="streamable-http",
        stateless_http=True,
    )


@asynccontextmanager
async def _stdio_session(
    *,
    ui: bool,
    configure_client_capabilities: Any,
) -> AsyncIterator[ClientSession]:
    configure_client_capabilities(ui)
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("AIRBYTE_MCP_")
    }
    parameters = StdioServerParameters(
        command=sys.executable,
        args=["-m", "airbyte.mcp.server"],
        cwd=REPO_ROOT,
        env=environment,
    )
    async with stdio_client(parameters) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            yield session


@asynccontextmanager
async def _http_session(
    *,
    headers: dict[str, str] | None,
    configure_client_capabilities: Any,
    url: str = "http://testserver/mcp",
    ui: bool = False,
    wire_headers: list[list[tuple[bytes, bytes]]] | None = None,
    response_headers: list[list[tuple[bytes, bytes]]] | None = None,
) -> AsyncIterator[ClientSession]:
    configure_client_capabilities(ui)
    http_app = _http_app()

    async def capture_request(request: httpx.Request) -> None:
        if wire_headers is not None:
            wire_headers.append(request.headers.raw)

    async def capture_response(response: httpx.Response) -> None:
        if response_headers is not None:
            response_headers.append(response.headers.raw)

    async with http_app.router.lifespan_context(http_app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=http_app),
            base_url="http://testserver",
            headers=headers,
            event_hooks={
                "request": [capture_request],
                "response": [capture_response],
            },
        ) as http_client:
            async with streamable_http_client(
                url,
                http_client=http_client,
            ) as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as session:
                    yield session


async def _tool_names(session_factory: Any) -> set[str]:
    async with session_factory as session:
        await session.initialize()
        result = await session.list_tools()
        return {tool.name for tool in result.tools}


def _http_tool_names(
    *,
    headers: dict[str, str] | None,
    configure_client_capabilities: Any,
    url: str = "http://testserver/mcp",
) -> set[str]:
    return asyncio.run(
        _tool_names(
            _http_session(
                headers=headers,
                configure_client_capabilities=configure_client_capabilities,
                url=url,
            )
        )
    )


async def _get(path: str) -> httpx.Response:
    http_app = _http_app()
    async with http_app.router.lifespan_context(http_app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=http_app),
            base_url="http://testserver",
        ) as http_client:
            return await http_client.get(path)


def test_openai_apps_challenge_serves_configured_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The challenge path returns exactly the configured token as plain text."""
    monkeypatch.setenv(OPENAI_APPS_CHALLENGE_TOKEN_ENV, " challenge-token-123 ")

    response = asyncio.run(_get(OPENAI_APPS_CHALLENGE_PATH))

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert response.text == "challenge-token-123"


def test_jwks_is_not_served_without_interactive_oidc() -> None:
    assert asyncio.run(_get("/.well-known/jwks.json")).status_code == 404


@pytest.fixture(scope="module")
def rsa_issuer() -> tuple[Rs256AccessTokenIssuer, OidcAccessTokenSigningConfig]:
    key = RSAKey.generate_key(2048, private=True)
    public = RSAKey.import_key(key.as_dict())
    config = OidcAccessTokenSigningConfig(
        key, public, {"kid": public.thumbprint()}, bytes(32)
    )
    return Rs256AccessTokenIssuer(
        "https://issuer.example", "https://mcp.example", bytes(32), config
    ), config


@pytest.mark.parametrize(
    ("claim", "value"),
    [
        ("kid", "other-key"),
        ("iss", "https://other.example"),
        ("aud", "https://mcp.example/"),
        ("exp", 1),
        ("jti", ""),
        ("user_id_hash", "not-a-digest"),
        ("auth_user_id", None),
        ("auth_user_id", 42),
        ("auth_user_id", ""),
        ("auth_user_id", " \t"),
        ("token_use", "refresh"),
    ],
)
def test_rs256_verifier_rejects_invalid_claims(
    rsa_issuer: tuple[Rs256AccessTokenIssuer, OidcAccessTokenSigningConfig],
    claim: str,
    value: object,
) -> None:
    issuer, config = rsa_issuer
    header: dict[str, Any] = {"alg": "RS256", "kid": config.public_jwk["kid"]}
    claims: dict[str, Any] = {
        "iss": issuer.issuer,
        "aud": issuer.audience,
        "jti": "valid",
        "exp": int(time.time()) + 60,
        "user_id_hash": "v1:" + "a" * 64,
    }
    if claim == "kid":
        header[claim] = value
    else:
        claims[claim] = value
    with pytest.raises(JoseError):
        issuer.verify_token(
            jwt.encode(header, claims, config.signing_key, algorithms=["RS256"])
        )


def test_rs256_verifier_accepts_legacy_access_without_login_claim(
    rsa_issuer: tuple[Rs256AccessTokenIssuer, OidcAccessTokenSigningConfig],
) -> None:
    issuer, _ = rsa_issuer
    owner_hash = "v1:" + "a" * 64
    token = issuer.issue_access_token(
        "client", [], "legacy-jti", upstream_claims={"user_id_hash": owner_hash}
    )

    claims = issuer.verify_token(token)

    assert claims["jti"] == "legacy-jti"
    assert claims["user_id_hash"] == owner_hash
    assert "auth_user_id" not in claims


def test_rs256_verifier_does_not_accept_hs256_access(
    rsa_issuer: tuple[Rs256AccessTokenIssuer, OidcAccessTokenSigningConfig],
) -> None:
    issuer, _ = rsa_issuer
    stock = JWTIssuer(issuer.issuer, issuer.audience, bytes(32))
    token = stock.issue_access_token(
        "client", [], "jti", extra_claims={"user_id_hash": "v1:" + "a" * 64}
    )
    with pytest.raises(JoseError):
        issuer.verify_token(token)


def test_openai_apps_challenge_is_not_found_when_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a token the path stays a 404, matching an unregistered route."""
    monkeypatch.delenv(OPENAI_APPS_CHALLENGE_TOKEN_ENV, raising=False)

    response = asyncio.run(_get(OPENAI_APPS_CHALLENGE_PATH))

    assert response.status_code == 404
    assert response.text == "Not Found"


def test_http_read_only_url_param_hides_non_read_only_tools(
    monkeypatch: pytest.MonkeyPatch,
    configure_client_capabilities: Any,
) -> None:
    """The shared read-only filter applies to HTTP `tools/list` requests."""
    monkeypatch.delenv(MCP_READONLY_MODE_ENV_VAR, raising=False)

    unrestricted_names = _http_tool_names(
        headers={},
        configure_client_capabilities=configure_client_capabilities,
    )
    read_only_names = _http_tool_names(
        headers={},
        configure_client_capabilities=configure_client_capabilities,
        url="http://testserver/mcp?read-only=true",
    )

    assert "run_connection_sync" in unrestricted_names
    assert "run_connection_sync" not in read_only_names
    assert "list_workspaces" in read_only_names


def test_http_read_only_url_param_cannot_disable_server_read_only_mode(
    monkeypatch: pytest.MonkeyPatch,
    configure_client_capabilities: Any,
) -> None:
    """A request cannot disable read-only mode enforced by the server."""
    monkeypatch.setenv(ENV_READONLY_MODE, "1")
    monkeypatch.delenv(MCP_READONLY_MODE_ENV_VAR, raising=False)

    names = _http_tool_names(
        headers={},
        configure_client_capabilities=configure_client_capabilities,
        url="http://testserver/mcp?read-only=false",
    )

    assert "run_connection_sync" not in names
    assert "list_workspaces" in names


@pytest.mark.parametrize(
    ("operator_env", "operator_value", "headers", "hidden_tools", "visible_tool"),
    [
        pytest.param(
            ENV_EXCLUDE_TOOLS,
            "get_api_docs_urls",
            {"X-MCP-Exclude-Tools": "list_workspaces"},
            ("get_api_docs_urls", "list_workspaces"),
            "list_connector_definitions",
            id="tool-exclusions-union",
        ),
        pytest.param(
            ENV_EXCLUDE_MODULES,
            "guidance",
            {"X-MCP-Exclude-Modules": "cloud"},
            ("get_api_docs_urls", "list_workspaces"),
            "list_connector_definitions",
            id="module-exclusions-union",
        ),
        pytest.param(
            ENV_INCLUDE_MODULES,
            "cloud,registry",
            {"X-MCP-Include-Modules": "guidance,registry"},
            ("get_api_docs_urls", "list_workspaces"),
            "list_connector_definitions",
            id="module-inclusions-intersect",
        ),
        pytest.param(
            MCP_DOMAINS_ENV_VAR,
            "registry",
            {"X-MCP-Include-Modules": "guidance"},
            ("get_api_docs_urls", "list_connector_definitions"),
            None,
            id="legacy-module-inclusions-disjoint",
        ),
        pytest.param(
            MCP_DOMAINS_ENV_VAR,
            "registry",
            {"X-MCP-Include-Modules": "registry,guidance"},
            ("get_api_docs_urls", "list_workspaces"),
            "list_connector_definitions",
            id="legacy-module-inclusions-intersect",
        ),
        pytest.param(
            MCP_DOMAINS_ENV_VAR,
            "cloud,registry",
            {"X-MCP-Include-Modules": "registry"},
            ("get_api_docs_urls", "list_workspaces"),
            "list_connector_definitions",
            id="caller-narrows-legacy-module-inclusions",
        ),
        pytest.param(
            ENV_NO_DESTRUCTIVE_TOOLS,
            "1",
            {"X-MCP-No-Destructive-Tools": "0"},
            ("permanently_delete_connector",),
            "list_workspaces",
            id="operator-blocks-destructive-tools",
        ),
    ],
)
def test_http_tool_filters_preserve_operator_and_caller_restrictions(
    monkeypatch: pytest.MonkeyPatch,
    configure_client_capabilities: Any,
    operator_env: str,
    operator_value: str,
    headers: dict[str, str],
    hidden_tools: tuple[str, ...],
    visible_tool: str | None,
) -> None:
    """Hosted tool list and dispatch apply both layers of tool restrictions."""
    monkeypatch.setenv(operator_env, operator_value)
    monkeypatch.setattr(guidance, "get_connector_api_docs_urls", lambda _: [])
    monkeypatch.setattr(cloud, "_get_cloud_client", Mock())
    monkeypatch.setattr(cloud, "_get_cloud_workspace_for_resource", Mock())
    tool_args = {
        "get_api_docs_urls": {"connector_name": "source-faker"},
        "permanently_delete_connector": {"connector_id": "test-id", "name": "test"},
    }

    async def check() -> None:
        async with _http_session(
            headers=headers,
            configure_client_capabilities=configure_client_capabilities,
        ) as session:
            await session.initialize()
            names = {tool.name for tool in (await session.list_tools()).tools}
            if visible_tool is None:
                assert not names
            else:
                assert visible_tool in names
            assert names.isdisjoint(hidden_tools)

            for tool in hidden_tools:
                with pytest.raises(MCPError, match=f"Tool '{tool}' is not available"):
                    await session.call_tool(tool, tool_args.get(tool, {}))

    asyncio.run(check())


@pytest.mark.parametrize(
    ("policy_env", "policy_value"),
    [
        pytest.param(None, None, id="unrestricted"),
        pytest.param(ENV_NO_DESTRUCTIVE_TOOLS, "1", id="standard-destructive-denial"),
        pytest.param(
            MCP_ALLOW_DESTRUCTIVE_TOOLS_ENV_VAR, "0", id="cloud-destructive-denial"
        ),
    ],
)
def test_http_builder_full_sync_follows_destructive_tool_policy(
    monkeypatch: pytest.MonkeyPatch,
    configure_client_capabilities: Any,
    policy_env: str | None,
    policy_value: str | None,
) -> None:
    monkeypatch.setenv(MCP_INSIDERS_ENV_VAR, "1")
    for env in (
        ENV_NO_DESTRUCTIVE_TOOLS,
        ENV_READONLY_MODE,
        MCP_ALLOW_DESTRUCTIVE_TOOLS_ENV_VAR,
        MCP_ALLOW_EXTERNAL_ACCESS_ENV_VAR,
        MCP_ALLOW_PIPELINE_CHANGES_ENV_VAR,
        MCP_READONLY_MODE_ENV_VAR,
    ):
        monkeypatch.delenv(env, raising=False)
    if policy_env is not None and policy_value is not None:
        monkeypatch.setenv(policy_env, policy_value)
    get_workspace = Mock()
    monkeypatch.setattr(connector_builder, "_get_cloud_workspace", get_workspace)
    full_sync_name = "run_connector_builder_full_sync"

    async def check() -> None:
        async with _http_session(
            headers=None,
            configure_client_capabilities=configure_client_capabilities,
        ) as session:
            await session.initialize()
            tools = {tool.name: tool for tool in (await session.list_tools()).tools}
            readiness = tools["run_connector_builder_readiness_checks"]
            if policy_env is not None:
                assert full_sync_name not in tools
                with pytest.raises(
                    MCPError, match=f"Tool '{full_sync_name}' is not available"
                ):
                    await session.call_tool(
                        full_sync_name, {"builder_project_id": "bp"}
                    )
                get_workspace.assert_not_called()
                return

            full_sync = tools[full_sync_name]
            assert (
                full_sync.annotations is not None
                and full_sync.annotations.destructive_hint
            )
            assert (
                readiness.annotations is not None
                and readiness.annotations.read_only_hint
            )
            assert readiness.input_schema["properties"].keys() - {"workspace_id"} == {
                "builder_project_id",
                "definition_id",
                "stream_names",
                "timeout_seconds",
            }
            assert "stream_names" in readiness.input_schema["required"]
            assert readiness.output_schema is not None
            assert "full_sync" not in readiness.output_schema["properties"]

    asyncio.run(check())


@pytest.mark.parametrize(
    ("operator_value", "header_value", "expected_guard"),
    [
        pytest.param(None, "1", True, id="caller-cannot-disable-guard"),
        pytest.param("1", "0", False, id="operator-can-disable-guard"),
    ],
)
def test_http_delete_guard_is_operator_only(
    monkeypatch: pytest.MonkeyPatch,
    configure_client_capabilities: Any,
    operator_value: str | None,
    header_value: str,
    expected_guard: bool,
) -> None:
    if operator_value is None:
        monkeypatch.delenv(MCP_DISABLE_DELETE_GUARD_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(MCP_DISABLE_DELETE_GUARD_ENV_VAR, operator_value)

    delete = Mock()
    definition = SimpleNamespace(name="test definition", permanently_delete=delete)
    workspace = SimpleNamespace(
        get_custom_source_definition=Mock(return_value=definition)
    )
    monkeypatch.setattr(cloud, "_get_cloud_workspace", Mock(return_value=workspace))

    async def check() -> None:
        async with _http_session(
            headers={"X-MCP-Disable-Delete-Guard": header_value},
            configure_client_capabilities=configure_client_capabilities,
        ) as session:
            await session.initialize()
            result = await session.call_tool(
                "permanently_delete_custom_source_definition",
                {"definition_id": "test-id", "name": definition.name},
            )
            assert isinstance(result, types.CallToolResult)
            assert not result.is_error, result.content

    asyncio.run(check())

    delete.assert_called_once_with(delete_guard=expected_guard)


@pytest.mark.parametrize(
    ("env_value", "url", "headers", "expected"),
    [
        pytest.param(None, "http://testserver/mcp", {}, False, id="hidden_by_default"),
        pytest.param(
            None, "http://testserver/mcp?insiders=true", {}, True, id="url_enables"
        ),
        pytest.param(
            None,
            "http://testserver/mcp?Insiders=TRUE",
            {},
            True,
            id="url_case_insensitive",
        ),
        pytest.param(
            None,
            "http://testserver/mcp?insiders=true",
            {"X-MCP-Insiders": "0"},
            False,
            id="header_wins",
        ),
        pytest.param(
            "1", "http://testserver/mcp?insiders=false", {}, False, id="url_narrows_env"
        ),
        pytest.param(
            "0", "http://testserver/mcp?insiders=true", {}, False, id="env_off_wins"
        ),
    ],
)
def test_http_insiders_url_param(
    monkeypatch: pytest.MonkeyPatch,
    configure_client_capabilities: Any,
    env_value: str | None,
    url: str,
    headers: dict[str, str],
    expected: bool,
) -> None:
    """The `insiders` URL param toggles insiders tools like the `X-MCP-Insiders` header."""
    if env_value is None:
        monkeypatch.delenv(MCP_INSIDERS_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(MCP_INSIDERS_ENV_VAR, env_value)

    names = _http_tool_names(
        headers=headers,
        configure_client_capabilities=configure_client_capabilities,
        url=url,
    )

    assert ("create_connector_builder_project" in names) is expected
    assert "list_workspaces" in names


@pytest.mark.parametrize("ui", [True, False], ids=["ui-client", "non-ui-client"])
def test_stdio_ui_tool_visibility(
    ui: bool,
    configure_client_capabilities: Any,
) -> None:
    """Stdio uses initialize capabilities for UI tool visibility."""
    names = asyncio.run(
        _tool_names(
            _stdio_session(
                ui=ui,
                configure_client_capabilities=configure_client_capabilities,
            )
        )
    )
    if ui:
        assert UI_TOOL_NAMES <= names
    else:
        assert UI_TOOL_NAMES.isdisjoint(names)


def test_stateless_http_initialize_capabilities_survive_via_session_token(
    configure_client_capabilities: Any,
) -> None:
    """Stateless HTTP carries initialize extensions through the session token."""
    names = asyncio.run(
        _tool_names(
            _http_session(
                headers={},
                ui=True,
                configure_client_capabilities=configure_client_capabilities,
            )
        )
    )
    assert UI_TOOL_NAMES <= names


def test_stateless_http_without_extensions_mints_extensionless_session_token(
    configure_client_capabilities: Any,
) -> None:
    """Clients without extensions get a session token that grants no UI tools."""
    response_headers: list[list[tuple[bytes, bytes]]] = []
    names = asyncio.run(
        _tool_names(
            _http_session(
                headers={},
                configure_client_capabilities=configure_client_capabilities,
                response_headers=response_headers,
            )
        )
    )
    assert UI_TOOL_NAMES.isdisjoint(names)
    tokens = [
        value.decode("latin-1")
        for headers in response_headers
        for header_name, value in headers
        if header_name.lower() == b"mcp-session-id"
    ]
    assert tokens
    assert all(decode_capability_token(token) == set() for token in tokens)


@pytest.mark.parametrize(
    "headers, expected",
    [
        pytest.param(
            {"x-McP-ExTeNsIoNs": "io.modelcontextprotocol/ui"},
            True,
            id="ui-header",
        ),
        pytest.param({}, False, id="no-header"),
        pytest.param({"X-MCP-Extensions": " "}, False, id="blank-header"),
    ],
)
def test_stateless_http_ui_tool_visibility(
    headers: dict[str, str],
    expected: bool,
    configure_client_capabilities: Any,
) -> None:
    """Stateless HTTP uses the extension header without failing open."""
    wire_headers: list[list[tuple[bytes, bytes]]] = []
    names = asyncio.run(
        _tool_names(
            _http_session(
                headers=headers,
                configure_client_capabilities=configure_client_capabilities,
                wire_headers=wire_headers,
            )
        )
    )
    if expected:
        assert UI_TOOL_NAMES <= names
        assert any(
            header_name.lower() == b"x-mcp-extensions"
            for request_headers in wire_headers
            for header_name, _ in request_headers
        )
    else:
        assert UI_TOOL_NAMES.isdisjoint(names)
