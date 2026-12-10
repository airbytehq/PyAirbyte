# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for hosted MCP tool call and listing rate limiting."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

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

    def create_store(
        *, requests_per_minute: int, burst_capacity: int, **_: Any
    ) -> limits.InMemoryRateLimitStore:
        return store_class(
            requests_per_minute=requests_per_minute,
            burst_capacity=burst_capacity,
            clock=lambda: now,
        )

    monkeypatch.setattr(limits, "FirestoreRateLimitStore", create_store)
    middleware = limits.build_tool_rate_limiter({
        **env,
        limits.RATE_LIMIT_ENABLED_ENV: "true",
        limits.FIRESTORE_DATABASE_ENV: "test-db",
    })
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
        limits.build_tool_rate_limiter({
            limits.RATE_LIMIT_ENABLED_ENV: "true",
            key: value,
        })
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


def test_firestore_shares_atomic_buckets_across_instances(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    documents: dict[str, dict[str, float | datetime]] = {}
    writes: list[dict[str, float | datetime]] = []
    now = 100.0
    lock = asyncio.Lock()

    def document(key: str) -> SimpleNamespace:
        assert key == limits.principal_digest(PRINCIPAL)

        async def get(*, transaction: Mock) -> SimpleNamespace:
            assert lock.locked()
            transaction.set.side_effect = set_document
            return SimpleNamespace(
                read_time=datetime.fromtimestamp(now, UTC),
                to_dict=lambda: documents.get(key),
            )

        def set_document(
            ref: SimpleNamespace, data: dict[str, float | datetime]
        ) -> None:
            assert lock.locked()
            assert ref is reference
            documents[key] = data
            writes.append(data)

        reference = SimpleNamespace(get=get)
        return reference

    def transactional(callback: Any) -> Any:
        async def invoke(transaction: Mock) -> float | None:
            async with lock:
                return await callback(transaction)

        return invoke

    client = Mock()
    client.collection.return_value.document.side_effect = document
    firestore = SimpleNamespace(
        AsyncClient=Mock(return_value=client), async_transactional=transactional
    )
    import_module = Mock(return_value=firestore)
    monkeypatch.setattr(limits, "import_module", import_module)

    async def exercise() -> None:
        stores = [
            limits.FirestoreRateLimitStore(
                requests_per_minute=120,
                burst_capacity=1,
                collection="limits",
                project="test-project",
                database="test-database",
            )
            for _ in range(2)
        ]
        nonlocal now
        results = await asyncio.gather(*(store.consume(PRINCIPAL) for store in stores))
        assert results.count(None) == results.count(0.5) == 1
        now += 0.25
        assert await stores[0].consume(PRINCIPAL) == 0.25
        now += 0.25
        assert await stores[1].consume(PRINCIPAL) is None
        now += 0.5
        override = limits._Budget(240, 2)
        assert await stores[0].consume(PRINCIPAL, budget=override) is None
        assert await stores[1].consume(PRINCIPAL, budget=override) is None
        assert await stores[0].consume(PRINCIPAL, budget=override) == 0.25

    asyncio.run(exercise())
    assert writes == [
        {
            "tokens": 0,
            "updated_at": 100,
            "expires_at": datetime.fromtimestamp(100, UTC) + timedelta(hours=1),
        },
        {
            "tokens": 0,
            "updated_at": 100.5,
            "expires_at": datetime.fromtimestamp(100.5, UTC) + timedelta(hours=1),
        },
        {
            "tokens": 1,
            "updated_at": 101,
            "expires_at": datetime.fromtimestamp(101, UTC) + timedelta(hours=1),
        },
        {
            "tokens": 0,
            "updated_at": 101,
            "expires_at": datetime.fromtimestamp(101, UTC) + timedelta(hours=1),
        },
    ]
    assert all("caller" not in key and len(key) == 64 for key in documents)
    assert client.transaction.call_count == 7
    assert client.collection.call_args.args == ("limits",)
    assert firestore.AsyncClient.call_count == 2
    firestore.AsyncClient.assert_called_with(
        project="test-project", database="test-database"
    )
    import_module.assert_called_with("google.cloud.firestore")


def test_firestore_timeout_does_not_wait_for_rollback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rollback_started = asyncio.Event()
    finish_rollback = asyncio.Event()

    def transactional(callback: Any) -> Any:
        async def invoke(transaction: Mock) -> float | None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                rollback_started.set()
                await finish_rollback.wait()
                raise
            return await callback(transaction)

        return invoke

    firestore = SimpleNamespace(
        AsyncClient=Mock(return_value=Mock()), async_transactional=transactional
    )
    monkeypatch.setattr(limits, "import_module", Mock(return_value=firestore))
    monkeypatch.setattr(limits.FirestoreRateLimitStore, "_TIMEOUT_SECONDS", 0.01)

    async def exercise() -> None:
        store = limits.FirestoreRateLimitStore(
            requests_per_minute=120, burst_capacity=20, collection="limits"
        )
        await store._get_client()
        with pytest.raises(TimeoutError):
            await store.consume(PRINCIPAL)
        await asyncio.wait_for(rollback_started.wait(), 1)
        with pytest.raises(limits._RollbackPendingError):
            await asyncio.wait_for(store.consume(PRINCIPAL), 0.5)
        finish_rollback.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not store._abandoned

    asyncio.run(exercise())


def test_cancelled_firestore_call_blocks_principal_until_rollback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    transaction_started = asyncio.Event()
    rollback_started = asyncio.Event()
    finish_rollback = asyncio.Event()

    def transactional(callback: Any) -> Any:
        async def invoke(transaction: Mock) -> float | None:
            transaction_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                rollback_started.set()
                await finish_rollback.wait()
                raise
            return await callback(transaction)

        return invoke

    firestore = SimpleNamespace(
        AsyncClient=Mock(return_value=Mock()), async_transactional=transactional
    )
    monkeypatch.setattr(limits, "import_module", Mock(return_value=firestore))

    async def exercise() -> None:
        store = limits.FirestoreRateLimitStore(
            requests_per_minute=120, burst_capacity=20, collection="limits"
        )
        await store._get_client()
        caller = asyncio.ensure_future(store.consume(PRINCIPAL))
        await asyncio.wait_for(transaction_started.wait(), 1)
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
        await asyncio.wait_for(rollback_started.wait(), 1)
        assert list(store._abandoned) == [limits.principal_digest(PRINCIPAL)]
        with pytest.raises(limits._RollbackPendingError):
            await asyncio.wait_for(store.consume(PRINCIPAL), 0.5)
        finish_rollback.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not store._abandoned

    asyncio.run(exercise())


def test_fallback_store_sends_one_request_per_principal_to_primary() -> None:
    in_flight: dict[limits.PrincipalKey, int] = {}
    peaks: dict[limits.PrincipalKey, int] = {}

    async def consume(principal: limits.PrincipalKey) -> None:
        in_flight[principal] = in_flight.get(principal, 0) + 1
        peaks[principal] = max(peaks.get(principal, 0), in_flight[principal])
        await asyncio.sleep(0.01)
        in_flight[principal] -= 1

    primary = AsyncMock(spec=limits.RateLimitStore)
    primary.consume.side_effect = consume
    store = limits._FallbackRateLimitStore(
        primary, AsyncMock(spec=limits.RateLimitStore)
    )
    other: limits.PrincipalKey = (ISSUER, "user", "other")

    async def exercise() -> None:
        await asyncio.gather(
            *(store.consume(principal) for principal in [PRINCIPAL, other] * 5)
        )

    asyncio.run(exercise())
    assert peaks == {PRINCIPAL: 1, other: 1}
    assert primary.consume.await_count == 10


def test_queued_requests_skip_primary_once_it_fails() -> None:
    async def stall(_: limits.PrincipalKey) -> None:
        await asyncio.sleep(0.01)
        raise TimeoutError

    primary = AsyncMock(spec=limits.RateLimitStore)
    primary.consume.side_effect = stall
    fallback = AsyncMock(spec=limits.RateLimitStore)
    fallback.consume.return_value = None
    store = limits._FallbackRateLimitStore(primary, fallback)

    async def exercise() -> None:
        await asyncio.gather(*(store.consume(PRINCIPAL) for _ in range(5)))

    asyncio.run(exercise())
    assert primary.consume.await_count == 1
    assert fallback.consume.await_count == 5


def test_pending_rollback_uses_memory_without_opening_breaker() -> None:
    other: limits.PrincipalKey = (ISSUER, "user", "other")

    async def consume(principal: limits.PrincipalKey) -> float | None:
        if principal == PRINCIPAL:
            raise limits._RollbackPendingError
        return 2

    primary = AsyncMock(spec=limits.RateLimitStore)
    primary.consume.side_effect = consume
    fallback = AsyncMock(spec=limits.RateLimitStore)
    fallback.consume.return_value = None
    store = limits._FallbackRateLimitStore(primary, fallback)

    async def exercise() -> None:
        assert await store.consume(PRINCIPAL) is None
        assert await store.consume(other) == 2

    asyncio.run(exercise())
    assert store._retry_at is None
    assert primary.consume.await_count == 2
    assert fallback.consume.await_count == 1


def test_shared_store_denial_and_outage_fallback(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primary = AsyncMock(spec=limits.RateLimitStore)
    primary.consume.side_effect = [3, OSError("private details"), TimeoutError(), None]
    memory = limits.InMemoryRateLimitStore(
        requests_per_minute=60, burst_capacity=1, clock=lambda: 0
    )
    now = 0.0
    store = limits._FallbackRateLimitStore(primary, memory, clock=lambda: now)

    async def exercise() -> None:
        nonlocal now
        assert await store.consume(PRINCIPAL) == 3
        assert await store.consume(PRINCIPAL) is None
        now = 29
        assert await store.consume(PRINCIPAL) == 1
        assert primary.consume.await_count == 2
        now = 30
        assert await store.consume(PRINCIPAL) == 1
        now = 59
        assert await store.consume(PRINCIPAL) == 1
        assert primary.consume.await_count == 3
        now = 60
        assert await store.consume(PRINCIPAL) is None
        primary.consume.side_effect = [2, OSError()]
        assert await store.consume(PRINCIPAL) == 2
        assert await store.consume(PRINCIPAL) == 1

    monkeypatch.setattr(limits.logger, "propagate", False)
    caplog.handler.setLevel(logging.WARNING)
    limits.logger.addHandler(caplog.handler)
    try:
        asyncio.run(exercise())
    finally:
        limits.logger.removeHandler(caplog.handler)
    assert "using in-memory limits" in caplog.text
    assert caplog.text.count("using in-memory limits") == 2
    assert "private details" not in caplog.text


def test_shared_store_allows_only_one_recovery_probe() -> None:
    primary = AsyncMock(spec=limits.RateLimitStore)
    fallback = AsyncMock(spec=limits.RateLimitStore)
    fallback.consume.return_value = 1
    now = 0.0
    store = limits._FallbackRateLimitStore(primary, fallback, clock=lambda: now)

    async def exercise() -> None:
        nonlocal now
        started = asyncio.Event()
        release = asyncio.Event()

        async def probe(principal: limits.PrincipalKey) -> None:
            assert principal == PRINCIPAL
            started.set()
            await release.wait()

        primary.consume.side_effect = OSError()
        assert await store.consume(PRINCIPAL) == 1
        now = 30
        primary.consume.side_effect = probe
        task = asyncio.create_task(store.consume(PRINCIPAL))
        try:
            await started.wait()
            assert await store.consume(PRINCIPAL) == 1
            assert primary.consume.await_count == 2
        finally:
            release.set()
            await task
        assert task.result() is None
        assert await store.consume(PRINCIPAL) is None
        assert primary.consume.await_count == 3

    asyncio.run(exercise())


def test_shared_store_configuration(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    firestore = Mock()
    monkeypatch.setattr(limits, "FirestoreRateLimitStore", firestore)

    monkeypatch.setattr(limits.logger, "propagate", False)
    monkeypatch.setattr(limits.logger, "handlers", [caplog.handler])
    caplog.set_level(logging.INFO, logger=limits.logger.name)

    with pytest.raises(
        ValueError, match=f"{limits.RATE_LIMIT_ENABLED_ENV}=false"
    ) as error:
        limits.build_tool_rate_limiter({limits.RATE_LIMIT_ENABLED_ENV: "true"})
    assert limits.FIRESTORE_DATABASE_ENV in str(error.value)
    firestore.assert_not_called()
    assert not caplog.records
    assert (
        limits.build_tool_rate_limiter({
            limits.RATE_LIMIT_ENABLED_ENV: "true",
            limits.FIRESTORE_DATABASE_ENV: "oauth-db",
        })
        is not None
    )
    firestore.assert_called_once_with(
        requests_per_minute=120,
        burst_capacity=20,
        collection=limits.DEFAULT_FIRESTORE_COLLECTION,
        project=None,
        database="oauth-db",
    )
    assert (
        "Firestore collection cloud-mcp-rate-limits in database oauth-db" in caplog.text
    )
    env = {
        limits.RATE_LIMIT_ENABLED_ENV: "true",
        limits.RATE_LIMIT_FIRESTORE_COLLECTION_ENV: "limits",
        limits.FIRESTORE_PROJECT_ENV: "oauth-project",
        limits.FIRESTORE_DATABASE_ENV: "oauth-db",
    }
    assert limits.build_tool_rate_limiter(env) is not None
    firestore.assert_called_with(
        requests_per_minute=120,
        burst_capacity=20,
        collection="limits",
        project="oauth-project",
        database="oauth-db",
    )
    assert (
        limits.build_tool_rate_limiter({**env, limits.RATE_LIMIT_ENABLED_ENV: "0"})
        is None
    )
    assert "MCP tool rate limiting is disabled." in caplog.text


def test_firestore_project_only_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    firestore = Mock()
    monkeypatch.setattr(limits, "FirestoreRateLimitStore", firestore)
    assert (
        limits.build_tool_rate_limiter({
            limits.RATE_LIMIT_ENABLED_ENV: "true",
            limits.FIRESTORE_PROJECT_ENV: "rate-project",
        })
        is not None
    )
    firestore.assert_called_once_with(
        requests_per_minute=120,
        burst_capacity=20,
        collection=limits.DEFAULT_FIRESTORE_COLLECTION,
        project="rate-project",
        database=None,
    )


def test_missing_optional_firestore_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(limits, "import_module", Mock(side_effect=ImportError))
    with pytest.raises(
        RuntimeError, match="requires the google-cloud-firestore package"
    ):
        limits.build_tool_rate_limiter({
            limits.RATE_LIMIT_ENABLED_ENV: "true",
            limits.RATE_LIMIT_FIRESTORE_COLLECTION_ENV: "limits",
        })


@pytest.fixture
def launchdarkly_sdk(monkeypatch: pytest.MonkeyPatch) -> tuple[Mock, Mock]:
    sdk = Mock()
    builder = sdk.Context.builder.return_value
    builder.kind.return_value = builder
    builder.anonymous.return_value = builder
    config = Mock()
    modules = {"ldclient": sdk, "ldclient.config": config}
    monkeypatch.setattr(limits, "import_module", modules.__getitem__)
    return sdk, config


@pytest.mark.parametrize("unreachable", [False, True])
def test_launchdarkly_request_overrides(
    monkeypatch: pytest.MonkeyPatch,
    launchdarkly_sdk: tuple[Mock, Mock],
    unreachable: bool,
) -> None:
    sdk, config = launchdarkly_sdk
    flags = {
        "mcp-rate-limit-requests-per-minute": 60,
        "mcp-rate-limit-burst-capacity": 1,
    }
    now = 0.0
    client = sdk.LDClient.return_value
    client.variation.side_effect = lambda name, _context, default: flags.get(
        name, default
    )
    memory_class = limits.InMemoryRateLimitStore
    memory = memory_class(requests_per_minute=120, burst_capacity=20, clock=lambda: now)
    shared = AsyncMock(spec=limits.RateLimitStore)
    shared.consume.side_effect = OSError() if unreachable else memory.consume
    monkeypatch.setattr(limits, "FirestoreRateLimitStore", Mock(return_value=shared))
    monkeypatch.setattr(limits, "InMemoryRateLimitStore", Mock(return_value=memory))
    token = _token({"iss": ISSUER, "sub": "caller", "email": "caller@example.test"})
    monkeypatch.setattr(limits, "get_access_token", lambda: token)
    limiter = limits.build_tool_rate_limiter({
        limits.LAUNCHDARKLY_SDK_KEY_ENV: "synthetic-sdk-key",
        limits.FIRESTORE_DATABASE_ENV: "test-db",
    })
    assert limiter is not None
    context = MiddlewareContext(message=CallToolRequestParams(name="tool"))
    call_next = AsyncMock()

    async def exercise() -> None:
        nonlocal now
        await limiter.on_call_tool(context, call_next)
        shared.consume.assert_not_awaited()
        flags["mcp-rate-limit-enabled"] = True
        await limiter.on_call_tool(context, call_next)
        with pytest.raises(MCPError, match="Retry in 1s"):
            await limiter.on_call_tool(context, call_next)
        now += 0.5
        flags["mcp-rate-limit-requests-per-minute"] = 240
        flags["mcp-rate-limit-burst-capacity"] = 2
        await limiter.on_call_tool(context, call_next)
        await limiter.on_call_tool(context, call_next)
        with pytest.raises(MCPError, match="Retry in 1s"):
            await limiter.on_call_tool(context, call_next)
        flags["mcp-rate-limit-enabled"] = False
        await limiter.on_call_tool(context, call_next)

    asyncio.run(exercise())
    assert call_next.await_count == 5
    assert shared.consume.await_count == (1 if unreachable else 5)
    config.Config.assert_called_once_with("synthetic-sdk-key", send_events=False)
    sdk.LDClient.assert_called_once_with(config.Config.return_value, start_wait=0)
    builder = sdk.Context.builder
    assert builder.call_count == 7
    for call in builder.call_args_list:
        assert call.args == (limits.principal_digest(PRINCIPAL),)
        assert not call.kwargs
    assert builder.return_value.kind.call_args.args == ("user",)
    builder.return_value.anonymous.assert_called_with(anonymous=True)
    assert all(
        call.args[1] is builder.return_value.build.return_value
        for call in client.variation.call_args_list
    )
    assert "caller" not in repr(client.variation.call_args_list)
    assert token.token not in repr(client.variation.call_args_list)


@pytest.mark.parametrize("invalid", [None, False, 0, -1, 2.5, "60"])
def test_launchdarkly_invalid_variations_use_env_defaults(
    launchdarkly_sdk: tuple[Mock, Mock], invalid: object
) -> None:
    sdk, _ = launchdarkly_sdk
    sdk.LDClient.return_value.variation.side_effect = (
        lambda name, _context, _default: True
        if name == "mcp-rate-limit-enabled"
        else invalid
    )
    budget = limits._Budget(80, 7)
    config = limits._LaunchDarklyRateLimitConfig(
        "test-key", enabled=True, budget=budget
    )
    assert config.budget_for(PRINCIPAL) == budget


@pytest.mark.parametrize("enabled", [True, False])
def test_launchdarkly_errors_use_env_defaults(
    launchdarkly_sdk: tuple[Mock, Mock], enabled: bool
) -> None:
    sdk, _ = launchdarkly_sdk
    sdk.LDClient.return_value.variation.side_effect = RuntimeError("unavailable")
    budget = limits._Budget(80, 7)
    config = limits._LaunchDarklyRateLimitConfig(
        "test-key", enabled=enabled, budget=budget
    )
    assert config.budget_for(PRINCIPAL) == (budget if enabled else None)


def test_missing_optional_launchdarkly_dependency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(limits, "FirestoreRateLimitStore", Mock())
    monkeypatch.setattr(limits, "import_module", Mock(side_effect=ImportError))
    with pytest.raises(
        ValueError, match="requires the launchdarkly-server-sdk package"
    ):
        limits.build_tool_rate_limiter({
            limits.FIRESTORE_DATABASE_ENV: "test-db",
            limits.LAUNCHDARKLY_SDK_KEY_ENV: "test-key",
        })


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
