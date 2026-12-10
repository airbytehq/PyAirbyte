# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Per-principal admission control for hosted MCP tool calls and listings."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import os
import time
import weakref
from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib import import_module
from typing import TYPE_CHECKING, Any, Literal, Protocol

from fastmcp.server.dependencies import get_access_token
from fastmcp.server.middleware import Middleware
from mcp import MCPError

from airbyte.constants import _str_to_bool


if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from fastmcp.server.auth import AccessToken
    from fastmcp.server.middleware import CallNext, MiddlewareContext
    from fastmcp.tools import Tool, ToolResult
    from mcp.types import CallToolRequestParams, ListToolsRequest


logger = logging.getLogger(__name__)

RATE_LIMIT_ENABLED_ENV = "AIRBYTE_MCP_RATE_LIMIT_ENABLED"
RATE_LIMIT_REQUESTS_PER_MINUTE_ENV = "AIRBYTE_MCP_RATE_LIMIT_REQUESTS_PER_MINUTE"
RATE_LIMIT_BURST_CAPACITY_ENV = "AIRBYTE_MCP_RATE_LIMIT_BURST_CAPACITY"
LAUNCHDARKLY_SDK_KEY_ENV = "LAUNCHDARKLY_SDK_KEY"
RATE_LIMIT_FIRESTORE_COLLECTION_ENV = "AIRBYTE_MCP_RATE_LIMIT_FIRESTORE_COLLECTION"
FIRESTORE_PROJECT_ENV = "AIRBYTE_MCP_FIRESTORE_PROJECT"
FIRESTORE_DATABASE_ENV = "AIRBYTE_MCP_FIRESTORE_DATABASE"
DEFAULT_FIRESTORE_COLLECTION = "cloud-mcp-rate-limits"
DEFAULT_REQUESTS_PER_MINUTE = 120
DEFAULT_BURST_CAPACITY = 20
DEFAULT_MAX_PRINCIPALS = 4096
_APPLICATION_REALM_SUFFIX = "/realms/_airbyte-application-clients"

PrincipalKey = tuple[str, Literal["user", "application"], str]


@dataclass(frozen=True)
class _Budget:
    requests_per_minute: int
    burst_capacity: int


def _claim(token: AccessToken, name: str) -> str | None:
    value = (token.claims or {}).get(name)
    return value if isinstance(value, str) and value.strip() else None


def verified_principal_key(token: AccessToken | None) -> PrincipalKey | None:
    """Return the issuer-scoped identity from a transport-verified token."""
    if token is None or (issuer := _claim(token, "iss")) is None:
        return None
    subject = _claim(token, "sub")
    if issuer.rstrip("/").endswith(_APPLICATION_REALM_SUFFIX):
        if owner := _claim(token, "user_id"):
            return issuer, "user", owner
        return (issuer, "application", subject) if subject is not None else None
    return (issuer, "user", subject) if subject is not None else None


def principal_digest(principal: PrincipalKey) -> str:
    """Hash the issuer, principal kind, and principal ID without ambiguous delimiters."""
    return hashlib.sha256(json.dumps(principal, separators=(",", ":")).encode()).hexdigest()


class RateLimitStore(Protocol):
    """Atomically charge one request to a principal's bucket."""

    async def consume(
        self, principal: PrincipalKey, *, budget: _Budget | None = None
    ) -> float | None:
        """Return seconds until the next token on denial, or `None` on admission."""


@dataclass
class _Bucket:
    tokens: float
    updated_at: float


def _charge_bucket(
    bucket: _Bucket, *, now: float, refill_rate: float, capacity: int
) -> float | None:
    now = max(now, bucket.updated_at)
    bucket.tokens = min(capacity, bucket.tokens + (now - bucket.updated_at) * refill_rate)
    bucket.updated_at = now
    if bucket.tokens < 1:
        return (1 - bucket.tokens) / refill_rate
    bucket.tokens -= 1
    return None


class InMemoryRateLimitStore:
    """Process-local token buckets with a bound on tracked principals."""

    def __init__(
        self,
        *,
        requests_per_minute: int,
        burst_capacity: int,
        max_principals: int = DEFAULT_MAX_PRINCIPALS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if requests_per_minute < 1 or burst_capacity < 1 or max_principals < 1:
            raise ValueError("Rate, burst capacity, and principal capacity must be positive.")
        self._budget = _Budget(requests_per_minute, burst_capacity)
        self._max_principals = max_principals
        self._clock = clock
        self._buckets: OrderedDict[PrincipalKey, _Bucket] = OrderedDict()
        self._lock = asyncio.Lock()

    async def consume(
        self, principal: PrincipalKey, *, budget: _Budget | None = None
    ) -> float | None:
        """Refill and charge a bucket under a single lock."""
        budget = budget or self._budget
        async with self._lock:
            now = self._clock()
            bucket = self._buckets.get(principal)
            if bucket is None:
                if len(self._buckets) >= self._max_principals:
                    self._buckets.popitem(last=False)
                bucket = self._buckets[principal] = _Bucket(float(budget.burst_capacity), now)
            else:
                self._buckets.move_to_end(principal)
            return _charge_bucket(
                bucket,
                now=now,
                refill_rate=budget.requests_per_minute / 60,
                capacity=budget.burst_capacity,
            )


class _RollbackPendingError(TimeoutError):
    """The principal's previous Firestore transaction is still rolling back."""


class FirestoreRateLimitStore:
    """Shared buckets using one Firestore document per verified principal."""

    _TIMEOUT_SECONDS = 1.0

    def __init__(
        self,
        *,
        requests_per_minute: int,
        burst_capacity: int,
        collection: str,
        project: str | None = None,
        database: str | None = None,
    ) -> None:
        try:
            self._firestore = import_module("google.cloud.firestore")
        except ImportError as exc:
            raise RuntimeError(
                "The MCP Firestore rate-limit store requires the google-cloud-firestore package. "
                "Install it with `pip install 'airbyte[firestore]'`."
            ) from exc
        self._collection = collection
        self._project = project
        self._database = database
        self._budget = _Budget(requests_per_minute, burst_capacity)
        self._client: Any = None
        self._client_lock = asyncio.Lock()
        self._abandoned: dict[str, asyncio.Task[float | None]] = {}

    async def consume(
        self, principal: PrincipalKey, *, budget: _Budget | None = None
    ) -> float | None:
        """Read and charge a bucket in a transaction, failing after one second.

        A timed-out or cancelled transaction finishes its rollback in the
        background instead of delaying the caller. Until it does, that
        principal's requests fail fast rather than open a second transaction on
        the same document.
        """
        document_id = principal_digest(principal)
        if document_id in self._abandoned:
            raise _RollbackPendingError
        task = asyncio.ensure_future(self._charge(document_id, budget or self._budget))
        try:
            done, _ = await asyncio.wait({task}, timeout=self._TIMEOUT_SECONDS)
        except asyncio.CancelledError:
            self._abandon(document_id, task)
            raise
        if task in done:
            return task.result()
        self._abandon(document_id, task)
        raise TimeoutError

    def _abandon(self, document_id: str, task: asyncio.Task[float | None]) -> None:
        task.cancel()
        self._abandoned[document_id] = task
        task.add_done_callback(lambda finished: self._forget(document_id, finished))

    def _forget(self, document_id: str, task: asyncio.Task[float | None]) -> None:
        del self._abandoned[document_id]
        if not task.cancelled():
            task.exception()

    async def _charge(self, document_id: str, budget: _Budget) -> float | None:
        capacity = budget.burst_capacity
        refill_rate = budget.requests_per_minute / 60
        client = await self._get_client()
        document = client.collection(self._collection).document(document_id)

        @self._firestore.async_transactional
        async def charge(transaction: Any) -> float | None:  # noqa: ANN401
            snapshot = await document.get(transaction=transaction)
            now = snapshot.read_time.timestamp()
            data = snapshot.to_dict()
            bucket = (
                _Bucket(data["tokens"], data["updated_at"])
                if data is not None
                else _Bucket(float(capacity), now)
            )
            delay = _charge_bucket(bucket, now=now, refill_rate=refill_rate, capacity=capacity)
            if delay is None:
                ttl = timedelta(seconds=max(3600, 2 * capacity / refill_rate))
                transaction.set(
                    document,
                    {
                        "tokens": bucket.tokens,
                        "updated_at": bucket.updated_at,
                        "expires_at": datetime.fromtimestamp(now, UTC) + ttl,
                    },
                )
            return delay

        return await charge(client.transaction())

    async def _get_client(self) -> Any:  # noqa: ANN401
        async with self._client_lock:
            if self._client is None:
                self._client = await asyncio.to_thread(
                    self._firestore.AsyncClient, project=self._project, database=self._database
                )
            return self._client


class _FallbackRateLimitStore:
    """Use the primary store, and in-memory buckets for 30s after it fails.

    Each process sends one request per principal at a time to the primary,
    because concurrent Firestore transactions on one document contend for its
    lock until they time out. A queued request rechecks the breaker once it
    holds the principal's lock, so a stalled primary delays it by at most one
    attempt.
    """

    _COOLDOWN_SECONDS = 30

    def __init__(
        self,
        primary: RateLimitStore,
        fallback: RateLimitStore,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._primary = primary
        self._fallback = fallback
        self._clock = clock
        self._retry_at: float | None = None
        self._probe_in_progress = False
        self._principal_locks: weakref.WeakValueDictionary[PrincipalKey, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )

    def _primary_paused(self) -> bool:
        return self._retry_at is not None and (
            self._probe_in_progress or self._clock() < self._retry_at
        )

    async def consume(
        self, principal: PrincipalKey, *, budget: _Budget | None = None
    ) -> float | None:
        if self._primary_paused():
            return await _consume_with_budget(self._fallback, principal, budget)
        async with self._principal_locks.setdefault(principal, asyncio.Lock()):
            return await self._consume_with_breaker(principal, budget)

    async def _consume_with_breaker(
        self, principal: PrincipalKey, budget: _Budget | None
    ) -> float | None:
        probing = self._retry_at is not None
        if self._primary_paused():
            return await _consume_with_budget(self._fallback, principal, budget)
        if probing:
            self._probe_in_progress = True

        try:
            result = await _consume_with_budget(self._primary, principal, budget)
        except _RollbackPendingError:
            pass
        except Exception:
            if self._retry_at is None:
                self._retry_at = self._clock() + self._COOLDOWN_SECONDS
                logger.warning("Shared MCP rate-limit store unavailable; using in-memory limits.")
            elif probing:
                self._retry_at = self._clock() + self._COOLDOWN_SECONDS
        else:
            if probing:
                self._retry_at = None
            return result
        finally:
            if probing:
                self._probe_in_progress = False
        return await _consume_with_budget(self._fallback, principal, budget)


async def _consume_with_budget(
    store: RateLimitStore, principal: PrincipalKey, budget: _Budget | None
) -> float | None:
    if budget is None:
        return await store.consume(principal)
    return await store.consume(principal, budget=budget)


class _LaunchDarklyRateLimitConfig:
    def __init__(self, sdk_key: str, *, enabled: bool, budget: _Budget) -> None:
        try:
            sdk = import_module("ldclient")
            config = import_module("ldclient.config")
        except ImportError as exc:
            raise ValueError(
                f"{LAUNCHDARKLY_SDK_KEY_ENV} requires the launchdarkly-server-sdk package. "
                "Install it with `pip install 'airbyte[launchdarkly]'`."
            ) from exc
        self._client = sdk.LDClient(config.Config(sdk_key, send_events=False), start_wait=0)
        self._context = sdk.Context
        self._enabled = enabled
        self._budget = budget
        logger.info("LaunchDarkly is configured for MCP tool rate limits.")

    def _variation(self, name: str, context: object, *, default: bool | int) -> object:
        try:
            return self._client.variation(name, context, default)
        except Exception:
            return default

    def _positive_int(self, name: str, context: object, default: int) -> int:
        value = self._variation(name, context, default=default)
        return (
            value
            if isinstance(value, int) and not isinstance(value, bool) and value > 0
            else default
        )

    def budget_for(self, principal: PrincipalKey) -> _Budget | None:
        try:
            context = (
                self._context.builder(principal_digest(principal))
                .kind("user")
                .anonymous(anonymous=True)
                .build()
            )
        except Exception:
            return self._budget if self._enabled else None
        enabled = self._variation("mcp-rate-limit-enabled", context, default=self._enabled)
        if not (enabled if isinstance(enabled, bool) else self._enabled):
            return None
        return _Budget(
            self._positive_int(
                "mcp-rate-limit-requests-per-minute", context, self._budget.requests_per_minute
            ),
            self._positive_int(
                "mcp-rate-limit-burst-capacity", context, self._budget.burst_capacity
            ),
        )


class ToolRateLimitMiddleware(Middleware):
    """Charge tool calls and listings backed by a verified principal."""

    def __init__(
        self, store: RateLimitStore, *, config: _LaunchDarklyRateLimitConfig | None = None
    ) -> None:
        self._store = store
        self._config = config

    async def on_call_tool(
        self,
        context: MiddlewareContext[CallToolRequestParams],
        call_next: CallNext[CallToolRequestParams, ToolResult],
    ) -> ToolResult:
        """Reject over-budget calls before invoking downstream middleware."""
        await self._charge_request()
        return await call_next(context)

    async def on_list_tools(
        self,
        context: MiddlewareContext[ListToolsRequest],
        call_next: CallNext[ListToolsRequest, Sequence[Tool]],
    ) -> Sequence[Tool]:
        """Charge tool listings against the same budget as tool calls."""
        await self._charge_request()
        return await call_next(context)

    async def _charge_request(self) -> None:
        principal = verified_principal_key(get_access_token())
        if principal is not None:
            budget = None
            if self._config is not None:
                budget = self._config.budget_for(principal)
                if budget is None:
                    return
            try:
                retry_after = await _consume_with_budget(self._store, principal, budget)
            except Exception:
                logger.warning("MCP tool rate-limit store unavailable; allowing request.")
            else:
                if retry_after is not None:
                    delay = math.ceil(retry_after)
                    raise MCPError(
                        code=-32000,
                        message=f"MCP tool request rate limit exceeded. Retry in {delay}s.",
                        data={"retry_after_seconds": delay},
                    )


def _positive_env_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    if raw.isascii() and raw.isdecimal() and (value := int(raw)) > 0:
        return value
    raise ValueError(f"{name} must be a positive integer.")


def build_tool_rate_limiter(
    env: Mapping[str, str] | None = None,
) -> ToolRateLimitMiddleware | None:
    """Build the default hosted middleware unless rate limiting is disabled."""
    source = os.environ if env is None else env
    enabled = _str_to_bool(source.get(RATE_LIMIT_ENABLED_ENV), default=False)
    sdk_key = source.get(LAUNCHDARKLY_SDK_KEY_ENV, "").strip()
    if not enabled and not sdk_key:
        logger.info("MCP tool rate limiting is disabled.")
        return None
    requests_per_minute = _positive_env_int(
        source, RATE_LIMIT_REQUESTS_PER_MINUTE_ENV, DEFAULT_REQUESTS_PER_MINUTE
    )
    burst_capacity = _positive_env_int(
        source, RATE_LIMIT_BURST_CAPACITY_ENV, DEFAULT_BURST_CAPACITY
    )
    primary = _build_shared_store(source, requests_per_minute, burst_capacity)
    memory = InMemoryRateLimitStore(
        requests_per_minute=requests_per_minute, burst_capacity=burst_capacity
    )
    config = (
        _LaunchDarklyRateLimitConfig(
            sdk_key, enabled=enabled, budget=_Budget(requests_per_minute, burst_capacity)
        )
        if sdk_key
        else None
    )
    return ToolRateLimitMiddleware(_FallbackRateLimitStore(primary, memory), config=config)


def _build_shared_store(
    env: Mapping[str, str], requests_per_minute: int, burst_capacity: int
) -> RateLimitStore:
    collection = env.get(RATE_LIMIT_FIRESTORE_COLLECTION_ENV, "").strip()
    database = env.get(FIRESTORE_DATABASE_ENV, "").strip()
    project = env.get(FIRESTORE_PROJECT_ENV, "").strip()
    if not (collection or database or project):
        raise ValueError(
            "Hosted MCP rate limiting requires a shared store. Set "
            f"{FIRESTORE_DATABASE_ENV} or {FIRESTORE_PROJECT_ENV}, "
            f"or set {RATE_LIMIT_ENABLED_ENV}=false and unset {LAUNCHDARKLY_SDK_KEY_ENV}."
        )
    store = FirestoreRateLimitStore(
        requests_per_minute=requests_per_minute,
        burst_capacity=burst_capacity,
        collection=collection or DEFAULT_FIRESTORE_COLLECTION,
        project=project or None,
        database=database or None,
    )
    logger.info(
        "MCP tool rate limiting is configured with Firestore collection %s in database %s.",
        collection or DEFAULT_FIRESTORE_COLLECTION,
        database or "(default)",
    )
    return store
