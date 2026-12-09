# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Per-principal admission control for hosted MCP tool calls and listings."""

from __future__ import annotations

import asyncio
import logging
import math
import os
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Protocol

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
DEFAULT_REQUESTS_PER_MINUTE = 120
DEFAULT_BURST_CAPACITY = 20
DEFAULT_MAX_PRINCIPALS = 4096
_APPLICATION_REALM_SUFFIX = "/realms/_airbyte-application-clients"

PrincipalKey = tuple[str, Literal["user", "application"], str]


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


class RateLimitStore(Protocol):
    """Atomically charge one request to a principal's bucket."""

    async def consume(self, principal: PrincipalKey) -> float | None:
        """Return seconds until the next token on denial, or `None` on admission."""


@dataclass
class _Bucket:
    tokens: float
    updated_at: float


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
        self._refill_rate = requests_per_minute / 60
        self._capacity = burst_capacity
        self._max_principals = max_principals
        self._clock = clock
        self._buckets: OrderedDict[PrincipalKey, _Bucket] = OrderedDict()
        self._lock = asyncio.Lock()

    async def consume(self, principal: PrincipalKey) -> float | None:
        """Refill and charge a bucket under a single lock."""
        async with self._lock:
            now = self._clock()
            bucket = self._buckets.get(principal)
            if bucket is None:
                if len(self._buckets) >= self._max_principals:
                    self._buckets.popitem(last=False)
                bucket = self._buckets[principal] = _Bucket(float(self._capacity), now)
            else:
                self._buckets.move_to_end(principal)
                bucket.tokens = min(
                    self._capacity, bucket.tokens + (now - bucket.updated_at) * self._refill_rate
                )
                bucket.updated_at = now

            if bucket.tokens < 1:
                return (1 - bucket.tokens) / self._refill_rate
            bucket.tokens -= 1
            return None


class ToolRateLimitMiddleware(Middleware):
    """Charge tool calls and listings backed by a verified principal."""

    def __init__(self, store: RateLimitStore) -> None:
        self._store = store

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
            try:
                retry_after = await self._store.consume(principal)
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
    if not _str_to_bool(source.get(RATE_LIMIT_ENABLED_ENV), default=True):
        return None
    return ToolRateLimitMiddleware(
        InMemoryRateLimitStore(
            requests_per_minute=_positive_env_int(
                source, RATE_LIMIT_REQUESTS_PER_MINUTE_ENV, DEFAULT_REQUESTS_PER_MINUTE
            ),
            burst_capacity=_positive_env_int(
                source, RATE_LIMIT_BURST_CAPACITY_ENV, DEFAULT_BURST_CAPACITY
            ),
        )
    )
