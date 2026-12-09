# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for hosted MCP tool call and listing rate limiting."""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from fastmcp import FastMCP
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from fastmcp.server.middleware import MiddlewareContext
from mcp import ClientSession, MCPError
from mcp.client.streamable_http import streamable_http_client
from mcp.types import CallToolRequest, CallToolRequestParams, CallToolResult

from airbyte.mcp import _rate_limiting as limits


ISSUER = "https://example.test/realms/airbyte"
APP_ISSUER = "https://example.test/realms/_airbyte-application-clients"
PRINCIPAL: limits.PrincipalKey = (ISSUER, "user", "caller")


def _token(claims: dict[str, Any]) -> AccessToken:
    return AccessToken(
        token="opaque-test-token", client_id="client", scopes=[], claims=claims
    )


@pytest.mark.parametrize(
    ("claims", "expected"),
    [
        ({"iss": ISSUER, "sub": "caller", "user_id": "ignored"}, PRINCIPAL),
        (
            {"iss": ISSUER + "-sso", "sub": "caller"},
            (ISSUER + "-sso", "user", "caller"),
        ),
        (
            {"iss": APP_ISSUER, "sub": "app", "user_id": "owner"},
            (APP_ISSUER, "user", "owner"),
        ),
        (
            {"iss": APP_ISSUER, "sub": "owner", "user_id": ""},
            (APP_ISSUER, "application", "owner"),
        ),
        ({"iss": APP_ISSUER, "azp": "client"}, None),
        ({"iss": ISSUER, "sub": 123}, None),
        ({"iss": " ", "sub": "caller"}, None),
        ({"sub": "caller"}, None),
        ({}, None),
    ],
)
def test_issuer_scoped_principal(
    claims: dict[str, Any], expected: limits.PrincipalKey | None
) -> None:
    assert limits.verified_principal_key(_token(claims)) == expected


@pytest.mark.parametrize(
    ("env", "burst", "rpm"),
    [
        ({}, 20, 120),
        (
            {
                limits.RATE_LIMIT_REQUESTS_PER_MINUTE_ENV: "6",
                limits.RATE_LIMIT_BURST_CAPACITY_ENV: "2",
            },
            2,
            6,
        ),
        ({limits.RATE_LIMIT_REQUESTS_PER_MINUTE_ENV: " "}, 20, 120),
    ],
)
def test_configuration(
    monkeypatch: pytest.MonkeyPatch,
    env: dict[str, str],
    burst: int,
    rpm: int,
) -> None:
    now = 0.0
    store_class = limits.InMemoryRateLimitStore

    def create_store(**kwargs: Any) -> limits.InMemoryRateLimitStore:
        return store_class(**kwargs, clock=lambda: now)

    monkeypatch.setattr(limits, "InMemoryRateLimitStore", create_store)
    middleware = limits.build_tool_rate_limiter(env)
    assert middleware is not None

    async def check_configuration() -> None:
        nonlocal now
        store = middleware._store
        for _ in range(burst):
            assert await store.consume(PRINCIPAL) is None
        assert await store.consume(PRINCIPAL) == pytest.approx(60 / rpm)
        now += 60 / rpm
        assert await store.consume(PRINCIPAL) is None

    asyncio.run(check_configuration())


@pytest.mark.parametrize(
    "key",
    [limits.RATE_LIMIT_REQUESTS_PER_MINUTE_ENV, limits.RATE_LIMIT_BURST_CAPACITY_ENV],
)
@pytest.mark.parametrize("value", ["0", "-1", "not-a-number"])
def test_invalid_configuration(key: str, value: str) -> None:
    with pytest.raises(ValueError, match=key):
        limits.build_tool_rate_limiter({key: value})
    assert (
        limits.build_tool_rate_limiter({
            limits.RATE_LIMIT_ENABLED_ENV: " Off ",
            key: value,
        })
        is None
    )


def test_bounded_lru_and_concurrent_admission() -> None:
    store = limits.InMemoryRateLimitStore(
        requests_per_minute=60, burst_capacity=1, max_principals=2, clock=lambda: 0
    )
    other: limits.PrincipalKey = (ISSUER, "user", "other")
    newcomer: limits.PrincipalKey = (ISSUER, "user", "newcomer")

    async def exercise_store() -> None:
        assert await asyncio.gather(*(store.consume(PRINCIPAL) for _ in range(4))) == [
            None,
            1,
            1,
            1,
        ]
        assert await store.consume(other) is None
        assert await store.consume(PRINCIPAL) == 1
        assert await store.consume(newcomer) is None
        assert await store.consume(PRINCIPAL) == 1
        assert await store.consume(other) is None
        assert len(store._buckets) == 2

    asyncio.run(exercise_store())


@pytest.mark.parametrize("authenticated", [False, True])
def test_missing_auth_and_store_failure_allow_tool_call(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    authenticated: bool,
) -> None:
    token = _token({"iss": ISSUER, "sub": "caller"}) if authenticated else None
    monkeypatch.setattr(limits, "get_access_token", lambda: token)
    store = AsyncMock(spec=limits.RateLimitStore)
    store.consume.side_effect = RuntimeError("sensitive store details")
    call_next = AsyncMock()
    context = MiddlewareContext(message=CallToolRequestParams(name="tool"))
    monkeypatch.setattr(limits.logger, "handlers", [caplog.handler])
    monkeypatch.setattr(limits.logger, "propagate", False)

    with caplog.at_level(logging.WARNING, logger=limits.__name__):
        asyncio.run(
            limits.ToolRateLimitMiddleware(store).on_call_tool(context, call_next)
        )
    call_next.assert_awaited_once_with(context)
    if authenticated:
        store.consume.assert_awaited_once_with(PRINCIPAL)
        assert "rate-limit store unavailable" in caplog.text
        assert "sensitive store details" not in caplog.text
    else:
        store.consume.assert_not_awaited()
        assert not caplog.records


def test_http_tool_calls_and_listings_share_a_verified_principal_budget() -> None:
    verifier = StaticTokenVerifier({
        "first-token": {"client_id": "client", "iss": ISSUER, "sub": "caller"},
        "rotated-token": {"client_id": "client", "iss": ISSUER, "sub": "caller"},
        "other-user-token": {"client_id": "client", "iss": ISSUER, "sub": "other"},
    })
    server = FastMCP("Test MCP", auth=verifier)
    store = limits.InMemoryRateLimitStore(
        requests_per_minute=6, burst_capacity=1, clock=lambda: 0
    )
    server.add_middleware(limits.ToolRateLimitMiddleware(store))
    calls = 0

    @server.tool
    def tool() -> str:
        nonlocal calls
        calls += 1
        return "ok"

    app = server.http_app(stateless_http=True)

    async def use_tool_endpoint(
        client: httpx.AsyncClient, bearer: str, *, listing: bool, denied: bool = False
    ) -> None:
        client.headers["Authorization"] = f"Bearer {bearer}"
        async with streamable_http_client(
            "http://testserver/mcp", http_client=client
        ) as streams:
            async with ClientSession(streams[0], streams[1]) as session:
                await session.initialize()
                await session.send_ping()
                request = CallToolRequest(params=CallToolRequestParams(name="tool"))
                if denied:
                    with pytest.raises(MCPError) as error:
                        if listing:
                            await session.list_tools()
                        else:
                            await session.send_request(request, CallToolResult)
                    assert (
                        error.value.message
                        == "MCP tool request rate limit exceeded. Retry in 10s."
                    )
                    assert error.value.data == {"retry_after_seconds": 10}
                elif listing:
                    assert [
                        listed.name for listed in (await session.list_tools()).tools
                    ] == ["tool"]
                else:
                    assert not (
                        await session.send_request(request, CallToolResult)
                    ).is_error

    async def exercise_http() -> None:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client,
        ):
            await use_tool_endpoint(client, "first-token", listing=True)
            await use_tool_endpoint(client, "rotated-token", listing=False, denied=True)
            await use_tool_endpoint(client, "other-user-token", listing=False)
            await use_tool_endpoint(
                client, "other-user-token", listing=True, denied=True
            )

    asyncio.run(exercise_http())
    assert calls == 1
