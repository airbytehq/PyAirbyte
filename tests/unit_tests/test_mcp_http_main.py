# Copyright (c) 2025 Airbyte, Inc., all rights reserved.
"""Unit tests for the HTTP transport entry point in `airbyte.mcp.http_main`.

These cover `_advertise_root_mount_resource`, which normalizes the RFC 9728
protected-resource identifier when the MCP endpoint is mounted at root behind a
path-stripping load balancer. Without it FastMCP advertises a trailing-slash
resource (e.g. `.../cloud-mcp/`) that strict clients reject because they
canonicalize the connection URL to the slash-less form (`.../cloud-mcp`).
"""

from __future__ import annotations

import asyncio

import pytest
from fastmcp.server.auth import MultiAuth
from fastmcp.server.auth.auth import TokenVerifier
from fastmcp_extensions import run_mcp_http_server

from airbyte.mcp import http_main
from airbyte.mcp.http_main import _advertise_root_mount_resource


_BASE_URL = "https://mcp.example.com/cloud-mcp"


class _FakeProvider(TokenVerifier):
    """Minimal concrete provider that inherits FastMCP's resource-URL logic."""

    async def verify_token(self, token: str) -> None:
        """Never authenticates; the resource-URL logic is what is under test."""
        return None


@pytest.mark.parametrize(
    ("mcp_path", "expected"),
    [
        pytest.param("/", _BASE_URL, id="root_mount_drops_trailing_slash"),
        pytest.param("", _BASE_URL, id="empty_path_is_root"),
        pytest.param(None, _BASE_URL, id="none_path_is_root"),
        pytest.param("/mcp", f"{_BASE_URL}/mcp", id="non_root_path_unchanged"),
    ],
)
def test_advertise_root_mount_resource(mcp_path: str | None, expected: str) -> None:
    """The helper maps a root mount to the slash-less resource, leaving others intact."""
    provider = _FakeProvider(base_url=_BASE_URL)

    _advertise_root_mount_resource(provider)

    assert str(provider._get_resource_url(mcp_path)) == expected


def test_advertise_root_mount_resource_recurses_into_multiauth() -> None:
    """The fix reaches the interactive server and every headless verifier in the tree."""
    server = _FakeProvider(base_url=_BASE_URL)
    verifier = _FakeProvider(base_url=_BASE_URL)
    multi = MultiAuth(server=server, verifiers={"headless": verifier})

    _advertise_root_mount_resource(multi)

    for provider in (multi, server, verifier):
        assert str(provider._get_resource_url("/")) == _BASE_URL
        assert str(provider._get_resource_url("/mcp")) == f"{_BASE_URL}/mcp"


@pytest.mark.parametrize(
    ("installed", "expected"),
    [
        pytest.param(
            "0.54.0",
            "https://github.com/airbytehq/PyAirbyte/releases/tag/v0.54.0",
            id="tagged_release_links_to_its_release_page",
        ),
        pytest.param(
            "0.54.0.post4.dev0+32b9886",
            "https://github.com/airbytehq/PyAirbyte/commit/32b9886",
            id="dev_build_links_to_the_commit_in_its_local_segment",
        ),
        pytest.param(
            "0.54.1a3",
            "https://github.com/airbytehq/PyAirbyte/releases",
            id="prerelease_build_without_a_sha_links_to_the_release_list",
        ),
        pytest.param(
            "0.54.1.dev3+1b1637b4",
            "https://github.com/airbytehq/PyAirbyte/commit/1b1637b4",
            id="dev_build_links_to_the_commit_it_was_cut_from",
        ),
        pytest.param(
            "0.54.1.dev3+dirty",
            "https://github.com/airbytehq/PyAirbyte/releases",
            id="local_segment_without_a_sha_links_to_the_release_list",
        ),
        pytest.param(
            "0.54.1.dev3+1b1637b4.dirty",
            "https://github.com/airbytehq/PyAirbyte/commit/1b1637b4",
            id="dirty_dev_build_links_to_the_bare_sha",
        ),
    ],
)
def test_landing_version_url(
    monkeypatch: pytest.MonkeyPatch,
    installed: str,
    expected: str,
) -> None:
    """Tagged versions link to a release page; dev builds link to their commit."""
    monkeypatch.setattr(http_main, "get_version", lambda: installed)

    assert http_main._landing_version_url() == expected
    assert http_main._landing_version_str() == f"v{installed}"


@pytest.mark.parametrize(
    ("accept", "expected_status", "expected_body"),
    [
        pytest.param(
            b"text/event-stream",
            405,
            b"",
            id="sse-get-is-rejected",
        ),
        pytest.param(
            b"text/html,application/xhtml+xml",
            200,
            b"<title>Airbyte MCP Server</title>",
            id="browser-get-reaches-landing-page",
        ),
    ],
)
def test_event_stream_get_content_negotiation(
    monkeypatch: pytest.MonkeyPatch,
    accept: bytes,
    expected_status: int,
    expected_body: bytes,
) -> None:
    """The default stateless HTTP stack rejects SSE GETs but serves browsers."""
    messages: list[dict[str, object]] = []

    async def receive() -> dict[str, object]:
        return {"type": "http.request", "body": b""}

    async def send(message: dict[str, object]) -> None:
        messages.append(message)

    async def landing_page(scope: object, receive: object, send: object) -> None:
        del scope, receive
        await send({
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-type", b"text/html")],
        })
        await send({
            "type": "http.response.body",
            "body": b"<title>Airbyte MCP Server</title>",
        })

    class FakeServer:
        def http_app(self, **_: object) -> object:
            return landing_page

    captured: dict[str, object] = {}

    def capture_run(app: object, **_: object) -> None:
        captured["app"] = app

    monkeypatch.setattr(
        "fastmcp_extensions.http_server.uvicorn.run",
        capture_run,
    )
    run_mcp_http_server(
        FakeServer(),  # type: ignore[arg-type]
        transport="streamable-http",
        stateless_http=True,
    )
    app = captured["app"]
    assert app is not None
    asyncio.run(
        app(
            {
                "type": "http",
                "method": "GET",
                "path": "/mcp",
                "headers": [(b"accept", accept)],
            },
            receive,
            send,
        )
    )

    assert messages[0]["status"] == expected_status
    assert messages[1]["body"] == expected_body


def test_main_sets_hosted_instructions(monkeypatch: pytest.MonkeyPatch) -> None:
    """`main()` swaps in hosted instructions even though `app` was built in stdio mode."""
    from airbyte.mcp import server

    monkeypatch.setenv("AIRBYTE_MCP_RATE_LIMIT_ENABLED", "false")
    monkeypatch.setattr(http_main, "_require_http_auth", lambda auth: auth)
    monkeypatch.setattr(http_main.app, "instructions", http_main.app.instructions)
    monkeypatch.setattr(http_main.app, "middleware", list(http_main.app.middleware))
    monkeypatch.setattr(http_main, "set_hosted_mcp_mode", lambda: None)
    monkeypatch.setattr("airbyte.mcp._otel.install", lambda app: None)
    monkeypatch.setattr(http_main, "run_mcp_http_server", lambda app, **kwargs: None)

    http_main.main()

    instructions = http_main.app.instructions or ""
    assert instructions == server.build_mcp_server_instructions(hosted=True)
    for local_only in (
        "AIRBYTE_CLOUD_",
        "AIRBYTE_PROJECT_DIR",
        "Local connector execution",
        "environment variables",
        "request headers",
    ):
        assert local_only not in instructions
    assert "get_default_workspace_context" in instructions
    assert "Deletion guard" in instructions
    assert "Read-only mode" in instructions
    assert "list_organizations" in instructions


@pytest.mark.parametrize("enabled", [True, False])
def test_main_installs_rate_limiter_before_identity(
    monkeypatch: pytest.MonkeyPatch, enabled: bool
) -> None:
    from airbyte.mcp._rate_limiting import (
        FIRESTORE_DATABASE_ENV,
        LAUNCHDARKLY_SDK_KEY_ENV,
        RATE_LIMIT_ENABLED_ENV,
        ToolRateLimitMiddleware,
    )
    from airbyte.mcp._user_identity import AirbyteUserMiddleware

    monkeypatch.setattr(http_main, "_require_http_auth", lambda auth: auth)
    monkeypatch.delenv(RATE_LIMIT_ENABLED_ENV, raising=False)
    monkeypatch.delenv(LAUNCHDARKLY_SDK_KEY_ENV, raising=False)
    monkeypatch.delenv(FIRESTORE_DATABASE_ENV, raising=False)
    if enabled:
        monkeypatch.setenv(RATE_LIMIT_ENABLED_ENV, "true")
        monkeypatch.setenv(FIRESTORE_DATABASE_ENV, "test-db")
        monkeypatch.setattr(
            "airbyte.mcp._rate_limiting.import_module", lambda _: object()
        )
    monkeypatch.setattr(http_main.app, "instructions", http_main.app.instructions)
    monkeypatch.setattr(http_main.app, "middleware", list(http_main.app.middleware))
    monkeypatch.setattr(http_main, "set_hosted_mcp_mode", lambda: None)
    monkeypatch.setattr("airbyte.mcp._otel.install", lambda app: None)
    monkeypatch.setattr(http_main, "run_mcp_http_server", lambda app, **kwargs: None)

    assert not any(
        isinstance(mw, ToolRateLimitMiddleware) for mw in http_main.app.middleware
    )
    http_main.main()
    if enabled:
        assert isinstance(http_main.app.middleware[0], ToolRateLimitMiddleware)
        assert any(
            isinstance(mw, AirbyteUserMiddleware) for mw in http_main.app.middleware[1:]
        )
    else:
        assert not any(
            isinstance(mw, ToolRateLimitMiddleware) for mw in http_main.app.middleware
        )


@pytest.mark.parametrize(
    "opt_in", ["AIRBYTE_MCP_RATE_LIMIT_ENABLED", "AIRBYTE_MCP_LAUNCHDARKLY_SDK_KEY"]
)
def test_main_refuses_to_serve_without_shared_store(
    monkeypatch: pytest.MonkeyPatch,
    opt_in: str,
) -> None:
    from airbyte.mcp import _rate_limiting

    monkeypatch.setattr(http_main, "_require_http_auth", lambda auth: auth)
    for key in (
        _rate_limiting.RATE_LIMIT_ENABLED_ENV,
        _rate_limiting.LAUNCHDARKLY_SDK_KEY_ENV,
        _rate_limiting.RATE_LIMIT_FIRESTORE_COLLECTION_ENV,
        _rate_limiting.FIRESTORE_PROJECT_ENV,
        _rate_limiting.FIRESTORE_DATABASE_ENV,
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv(opt_in, "true")
    monkeypatch.setattr(http_main, "configure_logging", lambda _: {})
    monkeypatch.setattr(
        http_main,
        "run_mcp_http_server",
        lambda *args, **kwargs: pytest.fail("should not serve"),
    )

    with pytest.raises(
        ValueError, match="Hosted MCP rate limiting requires a shared store"
    ):
        http_main.main()


def test_stdio_instructions_keep_local_guidance() -> None:
    from airbyte.mcp import server

    instructions = server.build_mcp_server_instructions(hosted=False)
    assert "AIRBYTE_CLOUD_BEARER_TOKEN" in instructions
    assert "AIRBYTE_PROJECT_DIR" in instructions
    assert "Local connector execution" in instructions
    assert "list_organizations" in instructions
