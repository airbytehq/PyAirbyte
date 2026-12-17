# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for SSO realm login on the hosted MCP server (`airbyte.mcp._sso_auth`).

Nothing here touches the network: the default realm's discovery document is
monkeypatched onto `OIDCConfiguration`, SSO realm discovery goes through an
injected fetch stub, the upstream token exchange uses a fake OAuth client, and
OAuth state lives in an in-memory `MemoryStore`. Browser-facing behavior (login
page, CSRF, cookies, callback) is exercised through Starlette's `TestClient`,
with async setup run on the client's portal so everything shares one event loop.
"""

from __future__ import annotations

import asyncio
import base64
import functools
import hashlib
import json
import re
import time
from uuid import UUID
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock
from urllib.parse import parse_qs, urlsplit

import httpx
import httpx2
import pytest
import requests
from authlib.integrations.base_client import OAuthError
from fastmcp import FastMCP
from fastmcp.server.auth import MultiAuth, TokenVerifier
from fastmcp.server.auth.auth import AccessToken
from fastmcp.server.auth.oauth_proxy import proxy as fastmcp_proxy_module
from fastmcp.server.auth.oauth_proxy.models import JTIMapping, UpstreamTokenSet
from fastmcp.server.auth.oidc_proxy import OIDCConfiguration
from fastmcp.server.auth.providers import jwt as jwt_provider
from fastmcp.server.auth.providers.jwt import JWTVerifier
from fastmcp_extensions import OIDCAuthConfig, build_mcp_auth
from key_value.aio.adapters.pydantic.base import BasePydanticAdapter
from key_value.aio.stores.memory import MemoryStore
from key_value.aio.wrappers.encryption import FernetEncryptionWrapper
from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import RSAKey
from mcp.server.auth.provider import AuthorizationParams, RefreshToken, TokenError
from mcp.shared.auth import OAuthClientInformationFull
from pydantic import AnyUrl
from starlette.applications import Starlette
from starlette.testclient import TestClient
from tests.unit_tests._mcp_signing_fixtures import (
    CODE_VERIFIER as _CODE_VERIFIER,
    HASH_KEY as _SIGNING_HASH_KEY,
    make_signing_config as _signing_config,
    signing_pem,
)


from airbyte._util import api_util
from airbyte.constants import CLOUD_API_ROOT, CLOUD_CONFIG_API_ROOT
from airbyte.exceptions import AirbyteCloudError, AirbyteMissingResourceError
from airbyte.mcp import _sso_auth as sso
from airbyte.mcp import _sso_login_page as login_page
from airbyte.mcp import server
from airbyte.mcp._oidc_token_signing import (
    OidcAccessTokenSigningConfig,
    SignedOidcProxy,
    _BoundUpstreamTokenSet,
)
from airbyte.mcp._transport_security import HostOriginGuardMiddleware
from airbyte.mcp._user_id_hash import hash_user_id
from airbyte.mcp.http_main import _advertise_root_mount_resource


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator

    from pytest import MonkeyPatch


BASE_URL = "https://mcp.example"
KEYCLOAK = "https://cloud.airbyte.com/auth/realms"
DEFAULT_REALM = "_airbyte-cloud-users"
DEFAULT_ISSUER = f"{KEYCLOAK}/{DEFAULT_REALM}"
DEFAULT_CONFIG_URL = f"{DEFAULT_ISSUER}/.well-known/openid-configuration"
TEMPLATE = f"{KEYCLOAK}/{{realm}}/.well-known/openid-configuration"
RESERVED = frozenset({"master"})
CLIENT_ID = "cloud-mcp"
CLIENT_SECRET = "s3cret"
SCOPES = ["openid", "email", "profile"]
MCP_CLIENT_ID = "client-1"
MCP_REDIRECT_URI = "http://localhost:1234/cb"


def _issuer(realm: str) -> str:
    return f"{KEYCLOAK}/{realm}"


def _discovery_doc(issuer: str, *, revocation: bool = True) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "issuer": issuer,
        "authorization_endpoint": f"{issuer}/protocol/openid-connect/auth",
        "token_endpoint": f"{issuer}/protocol/openid-connect/token",
        "jwks_uri": f"{issuer}/protocol/openid-connect/certs",
        "response_types_supported": ["code"],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["RS256"],
    }
    if revocation:
        doc["revocation_endpoint"] = f"{issuer}/protocol/openid-connect/revoke"
    return doc


def _realm_ok(realm: str) -> httpx.Response:
    return httpx.Response(200, json=_discovery_doc(_issuer(realm)))


def _config(**overrides: Any) -> sso.SsoRealmConfig:
    kwargs: dict[str, Any] = {
        "discovery_url_template": TEMPLATE,
        "idp_hint": "default",
        "reserved_realms": RESERVED,
    }
    kwargs.update(overrides)
    return sso.SsoRealmConfig(**kwargs)


def _unsigned_jwt(claims: dict[str, Any]) -> str:
    def segment(obj: dict[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")

    return f"{segment({'alg': 'none'})}.{segment(claims)}.signature"


class _FakeFetch:
    """Discovery fetch stub keyed by realm name; unknown realms 404 like Keycloak."""

    def __init__(
        self, responses: dict[str, httpx.Response | Exception] | None = None
    ) -> None:
        self.responses = responses or {}
        self.calls: list[str] = []

    async def __call__(self, url: str) -> httpx.Response:
        self.calls.append(url)
        realm = url.split("/realms/", 1)[1].split("/", 1)[0]
        result = self.responses.get(
            realm, httpx.Response(404, json={"error": "Realm does not exist"})
        )
        if isinstance(result, Exception):
            raise result
        return result


class _RecordingVerifier(TokenVerifier):
    def __init__(self, name: str, *, accept: bool = True) -> None:
        super().__init__()
        self.name = name
        self.accept = accept
        self.tokens: list[str] = []

    async def verify_token(self, token: str) -> AccessToken | None:
        self.tokens.append(token)
        if not self.accept:
            return None
        return AccessToken(token=token, client_id=self.name, scopes=[])


def _upstream_tokens(access_token: str) -> dict[str, Any]:
    return {
        "access_token": access_token,
        "refresh_token": "upstream-refresh",
        "expires_in": 300,
        "token_type": "Bearer",
        "scope": " ".join(SCOPES),
    }


class _FakeUpstreamOAuthClient:
    """Stands in for authlib's `AsyncOAuth2Client`; records the endpoint it was sent to."""

    def __init__(self, access_token: str) -> None:
        self.client_secret = CLIENT_SECRET
        self.access_token = access_token
        self.fetch_calls: list[dict[str, Any]] = []
        self.refresh_calls: list[dict[str, Any]] = []

    async def fetch_token(self, **kwargs: Any) -> dict[str, Any]:
        self.fetch_calls.append(kwargs)
        return _upstream_tokens(self.access_token)

    async def refresh_token(self, **kwargs: Any) -> dict[str, Any]:
        self.refresh_calls.append(kwargs)
        return _upstream_tokens(self.access_token)

    async def aclose(self) -> None:
        """Match authlib's async-close API used by `_upstream_oauth_client`."""


# ---------------------------------------------------------------------------
# Config and identifier validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "template, reason",
    [
        pytest.param(
            f"{KEYCLOAK}/acme/.well-known/openid-configuration",
            "one",
            id="no-placeholder",
        ),
        pytest.param(
            f"{KEYCLOAK}/{{realm}}/{{realm}}/.well-known/openid-configuration",
            "one",
            id="two-placeholders",
        ),
        pytest.param(
            f"{KEYCLOAK}/tenant-{{realm}}/.well-known/openid-configuration",
            "whole path segment",
            id="partial-segment",
        ),
        pytest.param(
            "https://{realm}.example/.well-known/openid-configuration",
            "not part of the host",
            id="host-placeholder",
        ),
        pytest.param(f"{KEYCLOAK}/{{realm}}", "well-known", id="missing-suffix"),
        pytest.param(
            "http://kc.example/auth/realms/{realm}/.well-known/openid-configuration",
            "https",
            id="plain-http",
        ),
        pytest.param(
            f"{KEYCLOAK}/{{realm}}/.well-known/openid-configuration?x=1",
            "query",
            id="query-string",
        ),
        pytest.param(
            "https:///auth/realms/{realm}/.well-known/openid-configuration",
            "host",
            id="missing-host",
        ),
    ],
)
def test_config_rejects_bad_templates(template: str, reason: str) -> None:
    with pytest.raises(ValueError, match=reason):
        _config(discovery_url_template=template)


def test_config_allows_http_for_loopback() -> None:
    config = _config(
        discovery_url_template=(
            "http://localhost:8180/realms/{realm}/.well-known/openid-configuration"
        )
    )
    assert config.issuer_for("acme") == "http://localhost:8180/realms/acme"


def test_config_derives_issuer_and_discovery_urls() -> None:
    config = _config()
    assert config.issuer_prefix == f"{KEYCLOAK}/"
    assert config.issuer_suffix == ""
    assert config.issuer_for("acme") == _issuer("acme")
    assert (
        config.discovery_url_for("acme")
        == f"{_issuer('acme')}/.well-known/openid-configuration"
    )


@pytest.mark.parametrize(
    "identifier",
    [
        "acme",
        "Acme-1_x",
        "airbyte",
        "a",
        "x" * 63,
        "example.com",
        "acme.example",
        "a.b-c_d.e",
        "x" * 30 + "." + "y" * 32,
    ],
)
def test_validate_realm_identifier_accepts(identifier: str) -> None:
    result = sso.validate_realm_identifier(
        f"  {identifier} ", config=_config(), default_issuer=DEFAULT_ISSUER
    )
    assert result == identifier


@pytest.mark.parametrize(
    "identifier",
    [
        pytest.param("", id="empty"),
        pytest.param("   ", id="blank"),
        pytest.param("_internal", id="leading-underscore"),
        pytest.param("-acme", id="leading-dash"),
        pytest.param("acme/../master", id="traversal"),
        pytest.param(".acme", id="leading-dot"),
        pytest.param("acme.", id="trailing-dot"),
        pytest.param("acme..example", id="consecutive-dots"),
        pytest.param(".", id="dot-segment"),
        pytest.param("..", id="dot-dot-segment"),
        pytest.param("../master", id="dot-dot-traversal"),
        pytest.param("acme%2f", id="percent"),
        pytest.param("user@acme", id="at"),
        pytest.param("x" * 64, id="too-long"),
        pytest.param("x" * 30 + "." + "y" * 33, id="dotted-too-long"),
        pytest.param("MASTER", id="reserved-case-insensitive"),
        pytest.param("_Airbyte-Cloud-Users", id="default-realm"),
    ],
)
def test_validate_realm_identifier_rejects(identifier: str) -> None:
    with pytest.raises(sso.InvalidRealmIdentifierError):
        sso.validate_realm_identifier(
            identifier, config=_config(), default_issuer=DEFAULT_ISSUER
        )


def test_validate_realm_identifier_rejects_the_default_realm_by_issuer() -> None:
    """A default realm that passes the pattern is still refused: it has its own button."""
    with pytest.raises(
        sso.InvalidRealmIdentifierError, match="not an SSO company identifier"
    ):
        sso.validate_realm_identifier(
            "airbyte-cloud", config=_config(), default_issuer=_issuer("airbyte-cloud")
        )


def test_airbyte_is_an_ordinary_realm() -> None:
    """`airbyte` is a real customer realm, not a reserved name."""
    config = _config()
    assert not config.is_reserved("airbyte")
    assert (
        sso.SsoRealmRegistry(config).realm_from_issuer(_issuer("airbyte")) == "airbyte"
    )


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "issuer, expected",
    [
        pytest.param(_issuer("acme"), "acme", id="round-trip"),
        pytest.param(_issuer("example.com"), "example.com", id="dotted-round-trip"),
        pytest.param(_issuer("Acme-1_x"), "Acme-1_x", id="mixed-case"),
        pytest.param("https://evil.example/auth/realms/acme", None, id="foreign-host"),
        pytest.param(f"{KEYCLOAK}/acme/../master", None, id="traversal"),
        pytest.param(f"{KEYCLOAK}/..", None, id="dot-dot-segment"),
        pytest.param(_issuer("acme..example"), None, id="consecutive-dots"),
        pytest.param(_issuer("acme."), None, id="trailing-dot"),
        pytest.param(f"{KEYCLOAK}/acme/extra", None, id="extra-segment"),
        pytest.param(_issuer("master"), None, id="reserved"),
        pytest.param(_issuer("_airbyte-internal"), None, id="internal"),
        pytest.param(f"{KEYCLOAK}/", None, id="empty-realm"),
        pytest.param(_issuer("acme") + "/", None, id="trailing-slash"),
    ],
)
def test_realm_from_issuer(issuer: str, expected: str | None) -> None:
    assert sso.SsoRealmRegistry(_config()).realm_from_issuer(issuer) == expected


def test_registry_caches_successful_discovery() -> None:
    fetch = _FakeFetch({"acme": _realm_ok("acme")})
    registry = sso.SsoRealmRegistry(_config(), fetch=fetch)

    async def scenario() -> tuple[sso.RealmEndpoints | None, sso.RealmEndpoints | None]:
        return await registry.get_endpoints("acme"), await registry.get_endpoints(
            "acme"
        )

    first, second = asyncio.run(scenario())
    assert first is not None
    assert first == second
    assert first.issuer == _issuer("acme")
    assert (
        first.authorization_endpoint
        == f"{_issuer('acme')}/protocol/openid-connect/auth"
    )
    assert first.token_endpoint == f"{_issuer('acme')}/protocol/openid-connect/token"
    assert first.jwks_uri == f"{_issuer('acme')}/protocol/openid-connect/certs"
    assert (
        first.revocation_endpoint == f"{_issuer('acme')}/protocol/openid-connect/revoke"
    )
    assert fetch.calls == [f"{_issuer('acme')}/.well-known/openid-configuration"]


def test_registry_discovers_dotted_realm() -> None:
    fetch = _FakeFetch({"example.com": _realm_ok("example.com")})
    registry = sso.SsoRealmRegistry(_config(), fetch=fetch)

    endpoints = asyncio.run(registry.get_endpoints("example.com"))

    assert endpoints is not None
    assert endpoints.issuer == _issuer("example.com")
    assert fetch.calls == [f"{_issuer('example.com')}/.well-known/openid-configuration"]


def test_registry_negative_caches_unknown_realm_until_ttl() -> None:
    fetch = _FakeFetch()
    now = [1000.0]
    registry = sso.SsoRealmRegistry(
        _config(negative_cache_ttl_seconds=60), fetch=fetch, clock=lambda: now[0]
    )

    async def scenario() -> list[sso.RealmEndpoints | None]:
        results = [
            await registry.get_endpoints("nope"),
            await registry.get_endpoints("nope"),
        ]
        now[0] += 61
        results.append(await registry.get_endpoints("nope"))
        return results

    assert asyncio.run(scenario()) == [None, None, None]
    assert len(fetch.calls) == 2


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(httpx.Response(500, text="boom"), id="server-error"),
        pytest.param(httpx.ConnectTimeout("timed out"), id="timeout"),
        pytest.param(httpx.Response(200, text="not json"), id="bad-json"),
        pytest.param(
            httpx.Response(200, json={"issuer": _issuer("acme")}), id="incomplete"
        ),
        pytest.param(
            httpx.Response(
                200, json=_discovery_doc("https://evil.example/realms/acme")
            ),
            id="issuer-mismatch",
        ),
        pytest.param(
            httpx.Response(
                200,
                json={
                    **_discovery_doc(_issuer("acme")),
                    "token_endpoint": "http://kc.example/insecure/token",
                },
            ),
            id="insecure-endpoint",
        ),
    ],
)
def test_registry_failures_raise_and_are_not_cached(
    failure: httpx.Response | Exception,
) -> None:
    fetch = _FakeFetch({"acme": failure})
    registry = sso.SsoRealmRegistry(_config(), fetch=fetch)

    async def scenario() -> None:
        for _ in range(2):
            with pytest.raises(sso.RealmDiscoveryUnavailableError):
                await registry.get_endpoints("acme")

    asyncio.run(scenario())
    assert len(fetch.calls) == 2


def test_registry_rejects_http_endpoints_for_an_https_template() -> None:
    """A production template never accepts `http://localhost` endpoints from a realm."""
    doc = {**_discovery_doc(_issuer("acme")), "jwks_uri": "http://localhost:8180/certs"}
    registry = sso.SsoRealmRegistry(
        _config(), fetch=_FakeFetch({"acme": httpx.Response(200, json=doc)})
    )
    with pytest.raises(sso.RealmDiscoveryUnavailableError, match="non-https"):
        asyncio.run(registry.get_endpoints("acme"))


def test_registry_accepts_http_endpoints_for_a_local_http_template() -> None:
    local = "http://localhost:8180/realms"
    config = _config(
        discovery_url_template=f"{local}/{{realm}}/.well-known/openid-configuration"
    )
    doc = _discovery_doc(f"{local}/acme")
    registry = sso.SsoRealmRegistry(
        config, fetch=_FakeFetch({"acme": httpx.Response(200, json=doc)})
    )
    endpoints = asyncio.run(registry.get_endpoints("acme"))
    assert endpoints is not None
    assert endpoints.token_endpoint == f"{local}/acme/protocol/openid-connect/token"


def test_registry_serializes_only_same_realm_lookups() -> None:
    """A slow realm must not block lookups for other realms."""
    order: list[str] = []
    gate: asyncio.Event | None = None

    class _GatedFetch(_FakeFetch):
        async def __call__(self, url: str) -> httpx.Response:
            assert gate is not None
            if "/realms/slow/" in url:
                await gate.wait()
            order.append(url.split("/realms/")[1].split("/")[0])
            return await super().__call__(url)

    fetch = _GatedFetch({"slow": _realm_ok("slow"), "fast": _realm_ok("fast")})
    registry = sso.SsoRealmRegistry(_config(), fetch=fetch)

    async def scenario() -> None:
        nonlocal gate
        gate = asyncio.Event()
        slow = asyncio.create_task(registry.get_endpoints("slow"))
        await asyncio.sleep(0.01)
        fast = await registry.get_endpoints("fast")
        assert fast is not None
        gate.set()
        assert await slow is not None

    asyncio.run(scenario())
    assert order == ["fast", "slow"]


def test_registry_rejects_zero_discovery_capacity() -> None:
    with pytest.raises(ValueError, match="max_concurrent_discovery_fetches"):
        _config(max_concurrent_discovery_fetches=0)


def test_registry_bounds_discovery_across_realms() -> None:
    async def scenario() -> None:
        at_capacity = asyncio.Event()
        release = asyncio.Event()
        pending: set[str] = set()

        async def fetch(url: str) -> httpx.Response:
            realm = urlsplit(url).path.split("/")[-3]
            if realm != "cached":
                pending.add(realm)
                if len(pending) == 2:
                    at_capacity.set()
                try:
                    await release.wait()
                finally:
                    pending.remove(realm)
            return _realm_ok(realm)

        registry = sso.SsoRealmRegistry(
            _config(max_concurrent_discovery_fetches=2), fetch=fetch
        )
        assert await registry.get_endpoints("cached") is not None

        first = asyncio.create_task(registry.get_endpoints("acme"))
        second = asyncio.create_task(registry.get_endpoints("globex"))
        try:
            await asyncio.wait_for(at_capacity.wait(), timeout=1)
            assert await registry.get_endpoints("cached") is not None
            with pytest.raises(sso.RealmDiscoveryUnavailableError, match="at capacity"):
                await asyncio.wait_for(registry.get_endpoints("initech"), timeout=1)
            assert pending == {"acme", "globex"}
        finally:
            release.set()
            results = await asyncio.gather(first, second)

        assert all(result is not None for result in results)
        assert await registry.get_endpoints("initech") is not None

    asyncio.run(scenario())


def test_registry_is_lru_bounded() -> None:
    fetch = _FakeFetch({r: _realm_ok(r) for r in ("acme", "globex", "initech")})
    registry = sso.SsoRealmRegistry(_config(max_cached_realms=2), fetch=fetch)

    async def scenario() -> None:
        await registry.get_endpoints("acme")
        await registry.get_endpoints("globex")
        await registry.get_endpoints("initech")  # evicts acme
        await registry.get_endpoints("globex")  # still cached
        await registry.get_endpoints("acme")  # refetched

    asyncio.run(scenario())
    realms = [url.split("/realms/")[1].split("/")[0] for url in fetch.calls]
    assert realms == ["acme", "globex", "initech", "acme"]


# ---------------------------------------------------------------------------
# Multi-realm verifier
# ---------------------------------------------------------------------------


def _verifier_under_test(
    fetch: _FakeFetch | None = None,
) -> tuple[
    sso.MultiRealmTokenVerifier, _RecordingVerifier, dict[str, _RecordingVerifier]
]:
    default = _RecordingVerifier("default")
    realm_verifiers: dict[str, _RecordingVerifier] = {}

    def factory(endpoints: sso.RealmEndpoints) -> TokenVerifier:
        verifier = _RecordingVerifier(endpoints.realm)
        realm_verifiers[endpoints.realm] = verifier
        return verifier

    registry = sso.SsoRealmRegistry(
        _config(), fetch=fetch or _FakeFetch({"acme": _realm_ok("acme")})
    )
    verifier = sso.MultiRealmTokenVerifier(
        default,
        default_issuer=DEFAULT_ISSUER,
        registry=registry,
        required_scopes=SCOPES,
        verifier_factory=factory,
    )
    return verifier, default, realm_verifiers


def test_multi_realm_verifier_exposes_required_scopes() -> None:
    verifier, _, _ = _verifier_under_test()
    assert verifier.required_scopes == SCOPES


def test_multi_realm_verifier_routes_default_issuer_to_default_verifier() -> None:
    verifier, default, realm_verifiers = _verifier_under_test()
    token = _unsigned_jwt({"iss": DEFAULT_ISSUER})
    result = asyncio.run(verifier.verify_token(token))
    assert result is not None
    assert result.client_id == "default"
    assert default.tokens == [token]
    assert realm_verifiers == {}


def test_multi_realm_verifier_routes_sso_issuer_to_realm_verifier() -> None:
    verifier, default, realm_verifiers = _verifier_under_test()
    token = _unsigned_jwt({"iss": _issuer("acme")})

    async def scenario() -> list[AccessToken | None]:
        return [await verifier.verify_token(token), await verifier.verify_token(token)]

    results = asyncio.run(scenario())
    assert [r.client_id for r in results if r] == ["acme", "acme"]
    assert default.tokens == []
    assert list(realm_verifiers) == ["acme"]
    assert realm_verifiers["acme"].tokens == [token, token]


@pytest.mark.parametrize(
    "token",
    [
        pytest.param(
            _unsigned_jwt({"iss": "https://evil.example/auth/realms/acme"}),
            id="foreign",
        ),
        pytest.param(_unsigned_jwt({"iss": _issuer("master")}), id="reserved"),
        pytest.param(_unsigned_jwt({"iss": _issuer("unknown")}), id="unknown-realm"),
        pytest.param(_unsigned_jwt({"sub": "no-iss"}), id="no-issuer"),
        pytest.param("not-a-jwt", id="opaque"),
        pytest.param("a.!!!.c", id="garbage-payload"),
    ],
)
def test_multi_realm_verifier_rejects_unroutable_tokens(token: str) -> None:
    verifier, default, realm_verifiers = _verifier_under_test()
    assert asyncio.run(verifier.verify_token(token)) is None
    assert default.tokens == []
    assert realm_verifiers == {}


def test_multi_realm_verifier_fails_closed_when_discovery_is_down() -> None:
    verifier, _, realm_verifiers = _verifier_under_test(
        fetch=_FakeFetch({"acme": httpx.ConnectTimeout("down")})
    )
    token = _unsigned_jwt({"iss": _issuer("acme")})
    assert asyncio.run(verifier.verify_token(token)) is None
    assert realm_verifiers == {}


# ---------------------------------------------------------------------------
# Login page template
# ---------------------------------------------------------------------------


def test_login_template_files_ship_inside_the_package() -> None:
    """The HTML and CSS are package data, loaded via importlib, not relative paths."""
    from importlib import resources

    templates = resources.files(login_page.TEMPLATE_PACKAGE) / login_page.TEMPLATE_DIR
    assert (templates / login_page.LOGIN_TEMPLATE).is_file()
    assert (templates / login_page.LOGIN_STYLESHEET).is_file()


def test_login_page_inlines_stylesheet_and_escapes_values() -> None:
    html = login_page.render_login_page(
        txn_id='t"1',
        csrf_token="c<1>",
        client_name="<script>alert(1)</script>",
        client_redirect_uri="http://localhost:1234/cb?x=<y>&z=1",
        company_identifier='"><img src=x>',
        error_message="<b>bad</b>",
    )
    assert "<script>alert(1)</script>" not in html
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert 'value="t&#34;1"' in html
    assert 'value="c&lt;1&gt;"' in html
    assert 'value="&#34;&gt;&lt;img src=x&gt;"' in html
    assert "&lt;b&gt;bad&lt;/b&gt;" in html
    assert "<b>bad</b>" not in html
    assert "--accent: #615eff" in html  # stylesheet inlined verbatim
    # Autoescape turns the policy's single quotes into `&#39;`, which browsers decode.
    assert f'content="{login_page.CSP_POLICY.replace(chr(39), "&#39;")}"' in html
    assert 'name="choice" value="default"' in html
    assert 'name="choice" value="sso"' in html


def test_login_page_omits_error_block_when_there_is_no_error() -> None:
    html = login_page.render_login_page(
        txn_id="t",
        csrf_token="c",
        client_name="Client",
        client_redirect_uri="http://l/cb",
    )
    assert 'role="alert"' not in html
    assert 'value=""' in html  # empty identifier prefill


# ---------------------------------------------------------------------------
# Proxy harness
# ---------------------------------------------------------------------------


def _patch_default_discovery(
    monkeypatch: MonkeyPatch, issuer: str = DEFAULT_ISSUER
) -> None:
    def fake(
        _cls: type[OIDCConfiguration], _config_url: object, **_kwargs: object
    ) -> OIDCConfiguration:
        return OIDCConfiguration.model_validate(_discovery_doc(issuer))

    monkeypatch.setattr(OIDCConfiguration, "get_oidc_configuration", classmethod(fake))


def _proxy_kwargs(**overrides: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "config_url": DEFAULT_CONFIG_URL,
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "base_url": BASE_URL,
        "required_scopes": SCOPES,
        "client_storage": MemoryStore(),
        "require_authorization_consent": "external",
        "extra_authorize_params": {"prompt": "consent"},
        "enable_cimd": False,
        "forward_resource": False,
        "signing_config": _signing_config(),
    }
    kwargs.update(overrides)
    return kwargs


def _make_proxy(
    monkeypatch: MonkeyPatch,
    *,
    fetch: _FakeFetch | None = None,
    config: sso.SsoRealmConfig | None = None,
    user_lookup_calls: list[dict[str, Any]] | None = None,
    **overrides: Any,
) -> sso.AirbyteSsoOidcProxy:
    _patch_default_discovery(monkeypatch)
    recorded_calls = user_lookup_calls if user_lookup_calls is not None else []

    def fake_get_user_by_auth_id(auth_user_id: str, **kwargs: Any) -> dict[str, Any]:
        recorded_calls.append({"auth_user_id": auth_user_id, **kwargs})
        return _fake_user_by_auth_id(auth_user_id)

    monkeypatch.setattr(api_util, "get_user_by_auth_id", fake_get_user_by_auth_id)
    return sso.AirbyteSsoOidcProxy(
        sso_config=config or _config(),
        discovery_fetch=fetch or _FakeFetch({"acme": _realm_ok("acme")}),
        **_proxy_kwargs(**overrides),
    )


@pytest.mark.parametrize("use_multi_auth", [False, True], ids=["oidc", "multi-auth"])
def test_discovery_client_is_shared_and_closed_on_server_shutdown(
    monkeypatch: MonkeyPatch, *, use_multi_auth: bool
) -> None:
    _patch_default_discovery(monkeypatch)
    proxy = sso.AirbyteSsoOidcProxy(
        sso_config=_config(
            discovery_timeout_seconds=4.0, max_concurrent_discovery_fetches=2
        ),
        **_proxy_kwargs(),
    )
    monkeypatch.setattr(
        server.app, "auth", MultiAuth(server=proxy) if use_multi_auth else proxy
    )
    monkeypatch.setattr(server, "set_mcp_mode", lambda: None)
    monkeypatch.setattr(server, "disable_secret_source", lambda _: None)
    async_client = httpx.AsyncClient
    clients: list[httpx.AsyncClient] = []
    requests_made: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests_made.append(request)
        realm = request.url.path.split("/")[-3]
        return httpx.Response(
            200,
            json=_discovery_doc(_issuer(realm)),
            headers={"set-cookie": "test=1; Path=/"},
        )

    def make_client(**kwargs: Any) -> httpx.AsyncClient:
        assert kwargs["timeout"] == 4.0
        limits = kwargs["limits"]
        assert (limits.max_connections, limits.max_keepalive_connections) == (2, 2)
        client = async_client(transport=httpx.MockTransport(respond), **kwargs)
        clients.append(client)
        return client

    monkeypatch.setattr(sso.httpx, "AsyncClient", make_client)

    async def scenario() -> None:
        app = server.app.http_app()
        async with app.router.lifespan_context(app):
            assert not clients
            for realm in ("acme", "globex"):
                assert (await proxy._resolve_sso_choice(realm))[0] == realm  # noqa: SLF001
            assert len(clients) == 1
            assert not clients[0].is_closed
        assert clients[0].is_closed

    asyncio.run(scenario())
    assert len(requests_made) == 2
    assert all("cookie" not in request.headers for request in requests_made)


class _Harness:
    """A proxy mounted in Starlette plus a `TestClient` whose portal runs async setup."""

    def __init__(
        self,
        proxy: sso.AirbyteSsoOidcProxy,
        client: TestClient,
        user_lookup_calls: list[dict[str, Any]] | None = None,
    ) -> None:
        self.proxy = proxy
        self.client = client
        self.user_lookup_calls = (
            user_lookup_calls if user_lookup_calls is not None else []
        )

    def run(self, fn: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        portal = self.client.portal
        assert portal is not None, "use the harness inside the TestClient context"
        return portal.call(functools.partial(fn, *args, **kwargs))

    def start_login(self, redirect_uri: str = MCP_REDIRECT_URI) -> str:
        """Register an MCP client and start a transaction; return its `txn_id`."""

        async def go() -> str:
            await self.proxy.register_client(
                OAuthClientInformationFull(
                    client_id=MCP_CLIENT_ID,
                    client_name="Test Client",
                    redirect_uris=[AnyUrl(redirect_uri)],
                )
            )
            client = await self.proxy.get_client(MCP_CLIENT_ID)
            assert client is not None
            url = await self.proxy.authorize(
                client,
                AuthorizationParams(
                    state="client-state",
                    scopes=SCOPES,
                    code_challenge="client-challenge",
                    redirect_uri=AnyUrl(redirect_uri),
                    redirect_uri_provided_explicitly=True,
                    resource=None,
                ),
            )
            assert url.startswith(f"{BASE_URL}{sso.SSO_LOGIN_PATH}?txn_id=")
            return parse_qs(urlsplit(url).query)["txn_id"][0]

        return self.run(go)

    def get_login_page(self, txn_id: str) -> tuple[httpx.Response, str]:
        response = self.client.get(f"{sso.SSO_LOGIN_PATH}?txn_id={txn_id}")
        match = re.search(r'name="csrf_token" value="([^"]+)"', response.text)
        return response, (match.group(1) if match else "")

    def post_login(self, form: dict[str, str], **kwargs: Any) -> httpx.Response:
        return self.client.post(
            sso.SSO_LOGIN_PATH, data=form, follow_redirects=False, **kwargs
        )

    def transaction(self, txn_id: str) -> Any:  # noqa: ANN401
        return self.run(self.proxy._transaction_store.get, key=txn_id)  # noqa: SLF001

    def choice(self, txn_id: str) -> sso.SsoRealmChoice | None:
        return self.run(self.proxy._sso_choice_store.get, key=txn_id)  # noqa: SLF001


@pytest.fixture
def harness(monkeypatch: MonkeyPatch) -> Iterator[_Harness]:
    user_lookup_calls: list[dict[str, Any]] = []
    proxy = _make_proxy(monkeypatch, user_lookup_calls=user_lookup_calls)
    app = Starlette(routes=proxy.get_routes("/mcp"))
    with TestClient(app, base_url=BASE_URL) as client:
        yield _Harness(proxy, client, user_lookup_calls)


def _route_authorize_params(client_id: str, redirect_uri: str) -> dict[str, str]:
    return {
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "state": "state",
        "scope": "openid",
        "code_challenge": "client-challenge",
        "code_challenge_method": "S256",
    }


@pytest.mark.parametrize("with_sso", [False, True], ids=["oidc", "sso"])
def test_redirect_policy_on_auth_routes(
    monkeypatch: MonkeyPatch, with_sso: bool
) -> None:
    _patch_default_discovery(monkeypatch)
    monkeypatch.setenv(server.MCP_SERVER_URL_ENV, BASE_URL)
    monkeypatch.setenv(server.OIDC_CLIENT_ID_ENV, CLIENT_ID)
    monkeypatch.setenv(server.OIDC_CLIENT_SECRET_ENV, CLIENT_SECRET)
    monkeypatch.setenv(server.OIDC_CONFIG_URL_ENV, DEFAULT_CONFIG_URL)
    monkeypatch.setenv(server.OIDC_RSA_PRIVATE_KEY_ENV, signing_pem())
    monkeypatch.setenv(
        server.USER_ID_HASH_KEY_ENV,
        base64.urlsafe_b64encode(_SIGNING_HASH_KEY).decode().rstrip("="),
    )
    if with_sso:
        monkeypatch.setenv(server.SSO_OIDC_CONFIG_URL_TEMPLATE_ENV, TEMPLATE)
    else:
        monkeypatch.delenv(server.SSO_OIDC_CONFIG_URL_TEMPLATE_ENV, raising=False)
    store = MemoryStore()
    monkeypatch.setattr(server, "_resolve_client_storage", lambda **_: store)

    allowed = "https://allowed.example/cb"
    other = "https://other.example/cb"
    pathless = "https://pathless.example"
    unlisted = "https://unlisted.example/cb"
    monkeypatch.setenv(server.ALLOWED_CLIENT_REDIRECT_URIS_ENV, unlisted)
    old_auth = server._create_auth()
    assert old_auth is not None
    with TestClient(
        Starlette(routes=old_auth.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        registration = client.post("/register", json={"redirect_uris": [unlisted]})
        assert registration.status_code == 201
        old_id = registration.json()["client_id"]

    monkeypatch.setenv(
        server.ALLOWED_CLIENT_REDIRECT_URIS_ENV,
        f"{allowed},{other},{pathless},http://localhost",
    )
    auth = server._create_auth()
    assert auth is not None
    assert isinstance(auth, sso.AirbyteSsoOidcProxy) == with_sso
    login_url = (
        f"{BASE_URL}{sso.SSO_LOGIN_PATH}"
        if with_sso
        else f"{DEFAULT_ISSUER}/protocol/openid-connect/auth"
    )
    with TestClient(
        Starlette(routes=auth.get_routes("/mcp")),
        base_url=BASE_URL,
        follow_redirects=False,
    ) as client:
        registration = client.post("/register", json={"redirect_uris": [unlisted]})
        assert registration.status_code == 400
        assert registration.json()["error"] == "invalid_redirect_uri"
        assert "location" not in registration.headers

        registration = client.post(
            "/register", json={"redirect_uris": [allowed, pathless, MCP_REDIRECT_URI]}
        )
        assert registration.status_code == 201
        client_id = registration.json()["client_id"]

        for registered_id, callback in [
            (client_id, other),
            (client_id, unlisted),
            (old_id, unlisted),
            (CLIENT_ID, unlisted),
            (client_id, "http://localhost:5678/different"),
        ]:
            response = client.get(
                "/authorize", params=_route_authorize_params(registered_id, callback)
            )
            assert response.status_code == 400
            assert "location" not in response.headers

        for registered_id, callback in [
            (client_id, allowed),
            (client_id, pathless),
            (client_id, "http://localhost:5678/cb"),
            (CLIENT_ID, allowed),
        ]:
            response = client.get(
                "/authorize", params=_route_authorize_params(registered_id, callback)
            )
            assert response.status_code == 302
            assert response.headers["location"].startswith(login_url)


def _login_default(h: _Harness) -> tuple[str, httpx.Response]:
    txn_id = h.start_login()
    _, csrf = h.get_login_page(txn_id)
    return txn_id, h.post_login({
        "txn_id": txn_id,
        "csrf_token": csrf,
        "choice": "default",
    })


def _login_sso(
    h: _Harness, identifier: str = "acme", *, redirect_uri: str = MCP_REDIRECT_URI
) -> tuple[str, httpx.Response]:
    txn_id = h.start_login(redirect_uri=redirect_uri)
    _, csrf = h.get_login_page(txn_id)
    form = {
        "txn_id": txn_id,
        "csrf_token": csrf,
        "choice": "sso",
        "company_identifier": identifier,
    }
    return txn_id, h.post_login(form)


# ---------------------------------------------------------------------------
# Proxy construction and wiring
# ---------------------------------------------------------------------------


def test_proxy_wires_multi_realm_verifier(monkeypatch: MonkeyPatch) -> None:
    proxy = _make_proxy(monkeypatch)
    assert isinstance(proxy._token_validator, sso.MultiRealmTokenVerifier)  # noqa: SLF001
    assert proxy.required_scopes == SCOPES


@pytest.mark.parametrize("with_sso", [False, True], ids=["oidc", "sso"])
@pytest.mark.parametrize(
    "api_port", ["", ":443"], ids=["implicit-port", "explicit-port"]
)
def test_interactive_oidc_starts_with_hosted_cloud_defaults(
    monkeypatch: MonkeyPatch, with_sso: bool, api_port: str
) -> None:
    monkeypatch.delenv("AIRBYTE_CLOUD_API_URL", raising=False)
    monkeypatch.delenv("AIRBYTE_CLOUD_CONFIG_API_URL", raising=False)
    if api_port:
        monkeypatch.setenv(
            "AIRBYTE_CLOUD_CONFIG_API_URL",
            f"https://cloud.airbyte.com{api_port}/api/v1",
        )
    issuer = _issuer("airbyte")
    _patch_default_discovery(monkeypatch, issuer)
    kwargs = _proxy_kwargs(config_url=f"{issuer}{sso.DISCOVERY_SUFFIX}")

    proxy = (
        sso.AirbyteSsoOidcProxy(sso_config=_config(), **kwargs)
        if with_sso
        else sso.AirbyteOIDCProxy(**kwargs)
    )

    assert str(proxy.oidc_config.issuer) == issuer


@pytest.mark.parametrize(("scheme", "port"), [("https", 443), ("http", 80)])
@pytest.mark.parametrize("discovered_port", [False, True])
def test_interactive_oidc_discovery_accepts_explicit_default_port(
    monkeypatch: MonkeyPatch, scheme: str, port: int, discovered_port: bool
) -> None:
    host = "localhost"
    monkeypatch.setenv("AIRBYTE_CLOUD_CONFIG_API_URL", f"{scheme}://{host}/api/v1")
    path = "/auth/realms/airbyte"
    configured_issuer = f"{scheme}://{host}:{port}{path}"
    issuer = configured_issuer if discovered_port else f"{scheme}://{host}{path}"
    _patch_default_discovery(monkeypatch, issuer)

    proxy = sso.AirbyteOIDCProxy(
        **_proxy_kwargs(config_url=f"{configured_issuer}{sso.DISCOVERY_SUFFIX}")
    )

    assert str(proxy.oidc_config.issuer) == issuer


def test_interactive_oidc_refuses_a_different_config_api_port(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "AIRBYTE_CLOUD_CONFIG_API_URL", "https://cloud.airbyte.com:8443/api/v1"
    )
    with pytest.raises(ValueError, match="realm on the Config API deployment"):
        sso.AirbyteOIDCProxy(**_proxy_kwargs())


@pytest.mark.parametrize("with_sso", [False, True], ids=["oidc", "sso"])
def test_interactive_oidc_refuses_discovery_on_another_deployment(
    monkeypatch: MonkeyPatch, with_sso: bool
) -> None:
    monkeypatch.delenv("AIRBYTE_CLOUD_API_URL", raising=False)
    monkeypatch.delenv("AIRBYTE_CLOUD_CONFIG_API_URL", raising=False)
    if with_sso:
        config = _config(
            discovery_url_template=TEMPLATE.replace("cloud.airbyte.com", "idp.example")
        )
        with pytest.raises(ValueError, match="realm on the Config API deployment"):
            _make_proxy(monkeypatch, config=config)
    else:
        with pytest.raises(ValueError, match="realm on the Config API deployment"):
            sso.AirbyteOIDCProxy(
                **_proxy_kwargs(
                    config_url=DEFAULT_CONFIG_URL.replace(
                        "cloud.airbyte.com", "idp.example"
                    )
                )
            )


def test_interactive_oidc_refuses_unexpected_discovered_issuer(
    monkeypatch: MonkeyPatch,
) -> None:
    _patch_default_discovery(monkeypatch)
    with pytest.raises(ValueError, match="discovery issuer does not match"):
        sso.AirbyteOIDCProxy(
            **_proxy_kwargs(config_url=f"{_issuer('airbyte')}{sso.DISCOVERY_SUFFIX}")
        )


def test_proxy_rejects_custom_token_verifier(monkeypatch: MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="token_verifier"):
        _make_proxy(monkeypatch, token_verifier=_RecordingVerifier("x"))


def test_proxy_factory_plugs_into_build_mcp_auth(monkeypatch: MonkeyPatch) -> None:
    _patch_default_discovery(monkeypatch)
    factory = sso.make_sso_proxy_factory(_config(), signing_config=_signing_config())
    assert isinstance(factory, functools.partial)
    assert factory.func is sso.AirbyteSsoOidcProxy
    auth = build_mcp_auth(
        oidc=OIDCAuthConfig(
            config_url=DEFAULT_CONFIG_URL,
            client_id=CLIENT_ID,
            client_secret=CLIENT_SECRET,
            base_url=BASE_URL,
            required_scopes=SCOPES,
            client_storage=MemoryStore(),
            require_authorization_consent="external",
            extra_authorize_params={"prompt": "consent"},
            proxy_factory=factory,
        )
    )
    assert isinstance(auth, sso.AirbyteSsoOidcProxy)


def test_upstream_properties_follow_the_active_realm(monkeypatch: MonkeyPatch) -> None:
    proxy = _make_proxy(monkeypatch)
    acme = asyncio.run(proxy._registry.get_endpoints("acme"))  # noqa: SLF001
    assert acme is not None

    default_auth = proxy._upstream_authorization_endpoint  # noqa: SLF001
    assert default_auth == f"{DEFAULT_ISSUER}/protocol/openid-connect/auth"
    assert (
        proxy._upstream_token_endpoint
        == f"{DEFAULT_ISSUER}/protocol/openid-connect/token"
    )  # noqa: SLF001
    assert proxy._extra_authorize_params == {"prompt": "consent"}  # noqa: SLF001
    assert sso.active_realm() is None

    with sso.realm_context(acme):
        assert sso.active_realm() is acme
        assert proxy._upstream_authorization_endpoint == acme.authorization_endpoint  # noqa: SLF001
        assert proxy._upstream_token_endpoint == acme.token_endpoint  # noqa: SLF001
        assert proxy._upstream_revocation_endpoint == acme.revocation_endpoint  # noqa: SLF001
        assert proxy._extra_authorize_params == {"kc_idp_hint": "default"}  # noqa: SLF001
        # Same client in every realm: the platform clones it with the same secret.
        assert proxy._upstream_client_id == CLIENT_ID  # noqa: SLF001
        assert proxy._upstream_client_secret is not None  # noqa: SLF001
        assert proxy._upstream_client_secret.get_secret_value() == CLIENT_SECRET  # noqa: SLF001

    assert proxy._upstream_authorization_endpoint == default_auth  # noqa: SLF001
    assert sso.active_realm() is None


def test_sso_branch_sends_no_idp_hint_when_unconfigured(
    monkeypatch: MonkeyPatch,
) -> None:
    proxy = _make_proxy(monkeypatch, config=_config(idp_hint=None))
    acme = asyncio.run(proxy._registry.get_endpoints("acme"))  # noqa: SLF001
    with sso.realm_context(acme):
        assert proxy._extra_authorize_params == {}  # noqa: SLF001


def test_compatibility_check_names_missing_fastmcp_members(
    monkeypatch: MonkeyPatch,
) -> None:
    sso.check_fastmcp_compatibility()
    monkeypatch.setattr(
        sso, "_OVERRIDDEN_FASTMCP_METHODS", (*sso._OVERRIDDEN_FASTMCP_METHODS, "_gone")
    )  # noqa: SLF001
    monkeypatch.setattr(
        sso,
        "_REQUIRED_TRANSACTION_FIELDS",
        (*sso._REQUIRED_TRANSACTION_FIELDS, "vanished"),  # noqa: SLF001
    )
    with pytest.raises(RuntimeError, match=r"_gone.*OAuthTransaction\.vanished"):
        sso.check_fastmcp_compatibility()


def test_compatibility_check_names_changed_fastmcp_signatures(
    monkeypatch: MonkeyPatch,
) -> None:
    def new_set_consent_binding_cookie(
        self: object,
        response: object,
        txn_id: str,
        consent_token: str,
    ) -> None: ...

    monkeypatch.setattr(
        sso.OIDCProxy, "_set_consent_binding_cookie", new_set_consent_binding_cookie
    )
    with pytest.raises(
        RuntimeError,
        match=r"_set_consent_binding_cookie\(self, request, response, txn_id, consent_token\)",
    ):
        sso.check_fastmcp_compatibility()


# ---------------------------------------------------------------------------
# Login page
# ---------------------------------------------------------------------------


def test_login_page_requires_a_live_transaction(harness: _Harness) -> None:
    assert harness.client.get(sso.SSO_LOGIN_PATH).status_code == 400
    assert harness.client.get(f"{sso.SSO_LOGIN_PATH}?txn_id=nope").status_code == 400


def test_login_page_renders_both_choices(harness: _Harness) -> None:
    txn_id = harness.start_login()
    response, csrf = harness.get_login_page(txn_id)

    assert response.status_code == 200
    assert response.headers["x-frame-options"] == "DENY"
    assert "Continue with Airbyte Cloud" in response.text
    assert "Sign in with SSO" in response.text
    assert "Test Client" in response.text
    assert MCP_REDIRECT_URI in response.text
    assert f'name="txn_id" value="{txn_id}"' in response.text
    assert csrf
    assert f"__Host-{sso.LOGIN_STATE_COOKIE}" in response.cookies
    txn = harness.transaction(txn_id)
    assert txn.csrf_token == csrf
    assert txn.consent_token is None


def test_login_page_prefills_last_sso_identifier(harness: _Harness) -> None:
    _login_sso(harness, "acme")
    txn_id = harness.start_login()
    response, _ = harness.get_login_page(txn_id)
    assert 'name="company_identifier"' in response.text
    assert 'value="acme"' in response.text


# ---------------------------------------------------------------------------
# Login submission
# ---------------------------------------------------------------------------


def test_default_choice_redirects_to_default_realm(harness: _Harness) -> None:
    txn_id, response = _login_default(harness)

    assert response.status_code == 302
    location = urlsplit(response.headers["location"])
    query = parse_qs(location.query)
    assert f"{location.scheme}://{location.netloc}{location.path}" == (
        f"{DEFAULT_ISSUER}/protocol/openid-connect/auth"
    )
    assert query["client_id"] == [CLIENT_ID]
    assert query["state"] == [txn_id]
    assert query["prompt"] == ["consent"]
    assert "kc_idp_hint" not in query
    assert query["redirect_uri"] == [f"{BASE_URL}/auth/callback"]
    assert "__Host-MCP_CONSENT_BINDING" in response.cookies
    assert harness.transaction(txn_id).consent_token
    assert harness.choice(txn_id) is None


def test_sso_choice_redirects_to_realm_with_same_client(harness: _Harness) -> None:
    txn_id, response = _login_sso(harness, "acme")

    assert response.status_code == 302
    location = urlsplit(response.headers["location"])
    query = parse_qs(location.query)
    assert f"{location.scheme}://{location.netloc}{location.path}" == (
        f"{_issuer('acme')}/protocol/openid-connect/auth"
    )
    assert query["client_id"] == [CLIENT_ID]
    assert query["state"] == [txn_id]
    assert query["kc_idp_hint"] == ["default"]
    assert "prompt" not in query
    assert query["scope"] == [" ".join(SCOPES)]
    assert query["code_challenge_method"] == ["S256"]
    txn = harness.transaction(txn_id)
    expected_challenge = (
        base64.urlsafe_b64encode(
            hashlib.sha256(txn.proxy_code_verifier.encode()).digest()
        )
        .decode()
        .rstrip("=")
    )
    assert query["code_challenge"] == [expected_challenge]
    assert txn.consent_token
    assert "__Host-MCP_CONSENT_BINDING" in response.cookies
    assert f"__Host-{sso.LAST_REALM_COOKIE}" in response.cookies
    choice = harness.choice(txn_id)
    assert choice is not None
    assert choice.realm == "acme"


@pytest.mark.parametrize(
    "identifier, expected_error",
    [
        pytest.param("", "Enter your company identifier", id="empty"),
        pytest.param("bad/realm", "letters, numbers", id="invalid-chars"),
        pytest.param("master", "not an SSO company identifier", id="reserved"),
        pytest.param(DEFAULT_REALM, "letters, numbers", id="default-realm-is-internal"),
        pytest.param(
            "unknown-co", "No SSO configuration was found", id="no-such-realm"
        ),
    ],
)
def test_sso_choice_re_renders_form_on_bad_identifier(
    harness: _Harness, identifier: str, expected_error: str
) -> None:
    txn_id, response = _login_sso(harness, identifier)

    assert response.status_code == 400
    assert expected_error in response.text
    assert "Sign in with SSO" in response.text
    assert f'name="txn_id" value="{txn_id}"' in response.text
    assert harness.choice(txn_id) is None
    assert harness.transaction(txn_id).consent_token is None


def test_sso_choice_returns_503_when_discovery_is_down(
    monkeypatch: MonkeyPatch,
) -> None:
    proxy = _make_proxy(
        monkeypatch, fetch=_FakeFetch({"acme": httpx.ConnectTimeout("down")})
    )
    with TestClient(
        Starlette(routes=proxy.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        h = _Harness(proxy, client)
        _, response = _login_sso(h, "acme")
    assert response.status_code == 503
    assert "temporarily unavailable" in response.text


def test_login_post_rejects_unknown_choice(harness: _Harness) -> None:
    txn_id = harness.start_login()
    _, csrf = harness.get_login_page(txn_id)
    response = harness.post_login({
        "txn_id": txn_id,
        "csrf_token": csrf,
        "choice": "other",
    })
    assert response.status_code == 400


def test_login_post_rejects_bad_csrf_token(harness: _Harness) -> None:
    txn_id = harness.start_login()
    harness.get_login_page(txn_id)
    response = harness.post_login({
        "txn_id": txn_id,
        "csrf_token": "wrong",
        "choice": "default",
    })
    assert response.status_code == 400
    assert harness.transaction(txn_id).consent_token is None


def test_login_post_rejects_csrf_token_without_matching_cookie(
    harness: _Harness,
) -> None:
    """A valid form token from another browser fails the double-submit check."""
    txn_id = harness.start_login()
    _, csrf = harness.get_login_page(txn_id)
    with TestClient(harness.client.app, base_url=BASE_URL) as other_browser:
        response = other_browser.post(
            sso.SSO_LOGIN_PATH,
            data={"txn_id": txn_id, "csrf_token": csrf, "choice": "default"},
            follow_redirects=False,
        )
    assert response.status_code == 403
    assert harness.transaction(txn_id).consent_token is None


def test_login_csrf_token_is_single_use(harness: _Harness) -> None:
    txn_id = harness.start_login()
    _, csrf = harness.get_login_page(txn_id)
    form = {"txn_id": txn_id, "csrf_token": csrf, "choice": "default"}
    assert harness.post_login(form).status_code == 302
    assert harness.post_login(form).status_code == 400


def test_login_post_rejects_missing_transaction(harness: _Harness) -> None:
    response = harness.post_login({
        "txn_id": "nope",
        "csrf_token": "x",
        "choice": "default",
    })
    assert response.status_code == 400


def test_login_post_passes_host_origin_guard(monkeypatch: MonkeyPatch) -> None:
    proxy = _make_proxy(monkeypatch)
    guarded = HostOriginGuardMiddleware(
        Starlette(routes=proxy.get_routes("/mcp")), allowed_hosts=("mcp.example",)
    )
    with TestClient(guarded, base_url=BASE_URL) as client:
        h = _Harness(proxy, client)
        txn_id = h.start_login()
        _, csrf = h.get_login_page(txn_id)
        form = {"txn_id": txn_id, "csrf_token": csrf, "choice": "default"}
        forged = h.post_login(form, headers={"origin": "https://attacker.example"})
        assert forged.status_code == 403
        genuine = h.post_login(form, headers={"origin": BASE_URL})
        assert genuine.status_code == 302


# ---------------------------------------------------------------------------
# IdP callback
# ---------------------------------------------------------------------------


def _install_fake_upstream(
    monkeypatch: MonkeyPatch, proxy: sso.AirbyteSsoOidcProxy, issuer: str
) -> _FakeUpstreamOAuthClient:
    claims = {"iss": issuer, "sub": "user", "user_id": "not-the-verified-subject"}
    fake = _FakeUpstreamOAuthClient(_unsigned_jwt(claims))

    async def verify(token: str) -> AccessToken | None:
        if token != fake.access_token:
            return None
        return AccessToken(
            token=token, client_id=MCP_CLIENT_ID, scopes=SCOPES, claims=claims
        )

    monkeypatch.setattr(proxy._token_validator, "verify_token", verify)
    monkeypatch.setattr(proxy, "_create_upstream_oauth_client", lambda: fake)
    return fake


def _capture_code_store_put(harness: _Harness, monkeypatch: MonkeyPatch) -> list[str]:
    code_keys: list[str] = []
    original_put = harness.proxy._code_store.put

    async def capture_put(*args: Any, **kwargs: Any) -> Any:
        code_keys.append(kwargs["key"])
        return await original_put(*args, **kwargs)

    monkeypatch.setattr(harness.proxy._code_store, "put", capture_put)
    return code_keys


def _assert_unlinked_error_redirect(
    response: httpx.Response, harness: _Harness, *, registered_code: str | None = None
) -> None:
    assert response.status_code == 302
    location = urlsplit(response.headers["location"])
    assert f"{location.scheme}://{location.netloc}{location.path}" == MCP_REDIRECT_URI
    query = parse_qs(location.query, keep_blank_values=True)
    assert query["error"] == ["access_denied"]
    assert query["error_description"] == [sso.UNLINKED_LOGIN_ERROR_DESCRIPTION]
    assert query["state"] == ["client-state"]
    assert query["iss"] == [str(harness.proxy.issuer_url)]
    if registered_code is None:
        assert "code" not in query
    else:
        assert query.get("code") == [registered_code]
    set_cookie_headers = response.headers.get_list("set-cookie")
    assert any(
        "__Host-MCP_CONSENT_BINDING" in header and "max-age=0" in header.lower()
        for header in set_cookie_headers
    )


def test_callback_rejects_browser_without_binding_cookie(harness: _Harness) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    with TestClient(harness.client.app, base_url=BASE_URL) as other_browser:
        response = other_browser.get(
            f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
        )
    assert response.status_code == 403
    assert "session mismatch" in response.text
    assert harness.choice(txn_id) is not None


def test_callback_rejects_transaction_that_skipped_the_login_page(
    harness: _Harness,
) -> None:
    """A callback for a transaction with no login-page submission has no binding."""
    txn_id = harness.start_login()
    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )
    assert response.status_code == 403


def test_callback_still_renders_fastmcp_errors(harness: _Harness) -> None:
    assert harness.client.get("/auth/callback?error=access_denied").status_code == 400
    assert harness.client.get("/auth/callback?code=x").status_code == 400
    assert harness.client.get("/auth/callback?code=x&state=nope").status_code == 400


def test_sso_callback_exchanges_code_at_the_realm_token_endpoint(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    fake = _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))

    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    assert response.status_code == 302
    location = urlsplit(response.headers["location"])
    assert f"{location.scheme}://{location.netloc}{location.path}" == MCP_REDIRECT_URI
    query = parse_qs(location.query)
    assert query["state"] == ["client-state"]
    assert query["code"]
    assert len(fake.fetch_calls) == 1
    call = fake.fetch_calls[0]
    assert call["url"] == f"{_issuer('acme')}/protocol/openid-connect/token"
    assert call["code"] == "idp-code"
    assert call["redirect_uri"] == f"{BASE_URL}/auth/callback"
    assert call["code_verifier"]
    assert harness.choice(txn_id) is None
    assert harness.transaction(txn_id) is None


def test_default_callback_exchanges_code_at_the_default_token_endpoint(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_default(harness)
    fake = _install_fake_upstream(monkeypatch, harness.proxy, DEFAULT_ISSUER)

    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    assert response.status_code == 302
    assert (
        fake.fetch_calls[0]["url"] == f"{DEFAULT_ISSUER}/protocol/openid-connect/token"
    )


_OAUTH_IDENTITY_ERROR = {
    "error": "invalid_grant",
    "error_description": "Could not verify the upstream user identity",
}


@pytest.fixture(scope="module")
def signing_config() -> OidcAccessTokenSigningConfig:
    return _signing_config()


@pytest.fixture(scope="module")
def idp_key() -> RSAKey:
    return RSAKey.generate_key(2048, private=True, parameters={"kid": "synthetic-idp"})


def _signed_idp_token(
    key: RSAKey,
    issuer: str,
    *,
    subject: str | None = "upstream-user",
    expires_in: int = 300,
) -> str:
    return jwt.encode(
        {"alg": "RS256", "kid": "synthetic-idp"},
        {
            "iss": issuer,
            "sub": subject,
            "client_id": MCP_CLIENT_ID,
            "scope": " ".join(SCOPES),
            "email": "user@example.test",
            "exp": int(time.time()) + expires_in,
        },
        key,
        algorithms=["RS256"],
    )


def _browser_callback(
    client: TestClient, portal: Any, proxy: SignedOidcProxy, *, sso_choice: str | None
) -> httpx.Response:
    portal.call(
        proxy.register_client,
        OAuthClientInformationFull(
            client_id=MCP_CLIENT_ID,
            token_endpoint_auth_method="none",
            redirect_uris=[AnyUrl(MCP_REDIRECT_URI)],
        ),
    )
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(_CODE_VERIFIER.encode()).digest())
        .decode()
        .rstrip("=")
    )
    response = client.get(
        "/authorize",
        params={
            "response_type": "code",
            "client_id": MCP_CLIENT_ID,
            "redirect_uri": MCP_REDIRECT_URI,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "scope": " ".join(SCOPES),
        },
        follow_redirects=False,
    )
    assert response.is_redirect, response.text
    if sso_choice is not None:
        login_url = urlsplit(response.headers["location"])
        txn_id = parse_qs(login_url.query)["txn_id"][0]
        assert login_url.path.endswith(sso.SSO_LOGIN_PATH)
        page = client.get(sso.SSO_LOGIN_PATH, params={"txn_id": txn_id})
        match = re.search(r'name="csrf_token" value="([^"]+)"', page.text)
        assert match is not None
        response = client.post(
            sso.SSO_LOGIN_PATH,
            data={
                "txn_id": txn_id,
                "csrf_token": match.group(1),
                "choice": sso_choice,
                "company_identifier": "acme" if sso_choice == "sso" else "",
            },
            follow_redirects=False,
        )
        assert response.is_redirect, response.text
    state = parse_qs(urlsplit(response.headers["location"]).query)["state"][0]
    callback = client.get(
        "/auth/callback",
        params={"code": "idp-code", "state": state},
        follow_redirects=False,
    )
    assert callback.is_redirect, callback.text
    return callback


def _browser_code(
    client: TestClient, portal: Any, proxy: SignedOidcProxy, *, sso_choice: str | None
) -> str:
    callback = _browser_callback(client, portal, proxy, sso_choice=sso_choice)
    query = parse_qs(urlsplit(callback.headers["location"]).query)
    assert "code" in query, query
    return query["code"][0]


def _redeem_code(client: TestClient, code: str) -> httpx.Response:
    return client.post(
        "/token",
        data={
            "grant_type": "authorization_code",
            "client_id": MCP_CLIENT_ID,
            "code": code,
            "redirect_uri": MCP_REDIRECT_URI,
            "code_verifier": _CODE_VERIFIER,
        },
    )


def _redeem_refresh(client: TestClient, refresh_token: str) -> httpx.Response:
    return client.post(
        "/token",
        data={
            "grant_type": "refresh_token",
            "client_id": MCP_CLIENT_ID,
            "refresh_token": refresh_token,
        },
    )


def _fake_user_by_auth_id(subject: str, **_kwargs: object) -> dict[str, str]:
    owner = {
        "different-user": "00000000-0000-4000-8000-000000000002",
        "refreshed-user": "00000000-0000-4000-8000-000000000002",
        "bad-owner": "not-a-uuid",
    }.get(subject, _OWNER_ID)
    return {"userId": owner}


def _stub_signed_idp(
    monkeypatch: MonkeyPatch, key: RSAKey, issuer: str, *, stub_jwks: bool = True
) -> _FakeUpstreamOAuthClient:
    fake = _FakeUpstreamOAuthClient(_signed_idp_token(key, issuer))

    async def jwks(_self: JWTVerifier) -> dict[str, Any]:
        return {"keys": [key.as_dict(private=False)]}

    if stub_jwks:
        monkeypatch.setattr(JWTVerifier, "_fetch_jwks", jwks)
    monkeypatch.setattr(api_util, "get_user_by_auth_id", _fake_user_by_auth_id)
    monkeypatch.setattr(
        fastmcp_proxy_module.OAuthProxy,
        "_create_upstream_oauth_client",
        lambda _self: _fresh_fake_client(fake),
    )
    return fake


def _fresh_fake_client(fake: _FakeUpstreamOAuthClient) -> _FakeUpstreamOAuthClient:
    client = _FakeUpstreamOAuthClient(fake.access_token)
    client.fetch_token = fake.fetch_token  # type: ignore[method-assign]
    client.refresh_token = fake.refresh_token  # type: ignore[method-assign]
    return client


_OWNER_ID = "00000000-0000-4000-8000-000000000001"


@pytest.mark.parametrize(
    ("sso_choice", "subject"),
    [(None, "upstream-user"), ("default", "upstream-user"), ("sso", "linked-subject")],
)
@pytest.mark.parametrize(
    ("base_url", "path", "expected_issuer", "expected_audience"),
    [
        pytest.param(
            f"{BASE_URL}/cloud-mcp",
            "/",
            f"{BASE_URL}/cloud-mcp",
            f"{BASE_URL}/cloud-mcp",
            id="root-mount",
        ),
        pytest.param(
            BASE_URL, "/mcp", f"{BASE_URL}/", f"{BASE_URL}/mcp", id="mcp-path"
        ),
    ],
)
def test_rs256_browser_token_and_refresh(
    monkeypatch: MonkeyPatch,
    signing_config: OidcAccessTokenSigningConfig,
    idp_key: RSAKey,
    sso_choice: str | None,
    subject: str,
    base_url: str,
    path: str,
    expected_issuer: str,
    expected_audience: str,
) -> None:
    issuer = _issuer("acme") if sso_choice == "sso" else DEFAULT_ISSUER
    fake = _stub_signed_idp(monkeypatch, idp_key, issuer)
    fake.access_token = _signed_idp_token(idp_key, issuer, subject=subject)
    calls: list[str] = []
    kwargs = _proxy_kwargs(
        signing_config=signing_config,
        base_url=base_url,
        allowed_client_redirect_uris=server.DEFAULT_ALLOWED_CLIENT_REDIRECT_URIS,
    )
    _patch_default_discovery(monkeypatch)
    proxy = (
        sso.AirbyteOIDCProxy(**kwargs)
        if sso_choice is None
        else _make_proxy(monkeypatch, **kwargs)
    )

    def lookup(auth_user_id: str, **_kwargs: Any) -> dict[str, str]:
        calls.append(auth_user_id)
        return _fake_user_by_auth_id(auth_user_id)

    monkeypatch.setattr(api_util, "get_user_by_auth_id", lookup)
    auth = MultiAuth(
        server=proxy, verifiers=[JWTVerifier(jwks_uri="https://headless.example/jwks")]
    )
    fastmcp = FastMCP("RS256 test", auth=auth)
    if path == "/":
        _advertise_root_mount_resource(auth)
    with TestClient(
        fastmcp.http_app(path=path, stateless_http=True), base_url=BASE_URL
    ) as client:
        assert client.portal is not None
        code = _browser_code(client, client.portal, proxy, sso_choice=sso_choice)
        response = _redeem_code(client, code)
        assert response.status_code == 200, response.text
        tokens = response.json()
        jwks = client.get("/.well-known/jwks.json")
        assert jwks.status_code == 200
        assert jwks.headers["content-type"] == "application/json"
        [jwk] = jwks.json()["keys"]
        assert set(jwk) == {"kty", "use", "alg", "kid", "n", "e"}
        public_key = RSAKey.import_key(jwk)
        assert jwk["kid"] == public_key.thumbprint()
        decoded = jwt.decode(tokens["access_token"], public_key, algorithms=["RS256"])
        assert decoded.header == {"alg": "RS256", "typ": "JWT", "kid": jwk["kid"]}
        claims = decoded.claims
        assert set(claims) == {
            "iss",
            "aud",
            "client_id",
            "scope",
            "exp",
            "iat",
            "jti",
            "user_id_hash",
        }
        assert claims["iss"] == str(proxy.issuer_url) == expected_issuer
        assert claims["aud"] == expected_audience
        assert claims["client_id"] == MCP_CLIENT_ID
        assert set(claims["scope"].split()) == set(SCOPES)
        assert claims["exp"] > claims["iat"]
        assert claims["jti"]
        verified = client.portal.call(proxy.load_access_token, tokens["access_token"])
        assert verified is not None and verified.token == fake.access_token
        assert claims["user_id_hash"] == hash_user_id(
            UUID(_OWNER_ID), key=_SIGNING_HASH_KEY
        )
        assert calls == [subject]

        original_access = fake.access_token
        fake.access_token = _signed_idp_token(idp_key, issuer, subject="refreshed-user")
        rejected = _redeem_refresh(client, tokens["refresh_token"])
        assert rejected.status_code == 401, rejected.text
        assert rejected.json() == _OAUTH_IDENTITY_ERROR
        verified = client.portal.call(proxy.load_access_token, tokens["access_token"])
        assert verified is not None and verified.token == original_access

        fake.access_token = _signed_idp_token(idp_key, issuer, expires_in=600)
        refreshed = _redeem_refresh(client, tokens["refresh_token"])
        assert refreshed.status_code == 200, refreshed.text
        rotated = refreshed.json()
        rotated_claims = jwt.decode(
            rotated["access_token"], public_key, algorithms=["RS256"]
        ).claims
        verified = client.portal.call(proxy.load_access_token, rotated["access_token"])
        assert verified is not None and verified.token == fake.access_token
        assert calls == [subject, "refreshed-user", "upstream-user"]
        assert rotated_claims["user_id_hash"] == claims["user_id_hash"]
        refresh_claims = proxy.jwt_issuer.verify_token(
            rotated["refresh_token"], expected_token_use="refresh"
        )
        assert refresh_claims["token_use"] == "refresh"
        assert {"user_id_hash", "upstream_claims"}.isdisjoint(refresh_claims)
        assert (
            client.portal.call(proxy.load_access_token, rotated["refresh_token"])
            is None
        )
        with pytest.raises(JoseError):
            proxy.jwt_issuer.verify_token(
                rotated["access_token"], expected_token_use="refresh"
            )
        posts = _capture_upstream_posts(monkeypatch)
        for token, hint in [
            (rotated["access_token"], "access_token"),
            (rotated["refresh_token"], "refresh_token"),
        ]:
            revoked = client.post(
                "/revoke",
                data={
                    "client_id": MCP_CLIENT_ID,
                    "client_secret": "",
                    "token": token,
                    "token_type_hint": hint,
                },
            )
            assert revoked.status_code == 200, revoked.text
        assert posts == [f"{issuer}/protocol/openid-connect/revoke"] * 2


def _raise_refresh_transport_failure(failure: str) -> None:
    if failure == "offline":
        raise httpx2.ConnectError("offline")
    if failure == "upstream_5xx":
        request = httpx2.Request(
            "POST", f"{DEFAULT_ISSUER}/protocol/openid-connect/token"
        )
        httpx2.Response(502, request=request).raise_for_status()


def _owner_lookup_unavailable(*_args: object, **_kwargs: object) -> dict[str, str]:
    raise AirbyteCloudError(message="Unavailable", context={"status_code": 503})


@pytest.mark.parametrize(
    "failure",
    [
        "bad_signature",
        "missing_principal",
        "different_principal",
        "offline",
        "upstream_5xx",
        "lookup_5xx",
        "jwks_outage",
    ],
)
def test_sso_rs256_rejected_refresh_preserves_previous_token_and_realm(
    monkeypatch: MonkeyPatch,
    signing_config: OidcAccessTokenSigningConfig,
    idp_key: RSAKey,
    failure: str,
) -> None:
    issuer = _issuer("acme")
    jwks_unavailable = False
    monotonic_offset = 0
    if failure == "jwks_outage":

        async def get_jwks(_client: httpx2.AsyncClient, url: str) -> httpx2.Response:
            if jwks_unavailable:
                raise httpx2.ConnectError("JWKS unavailable")
            return httpx2.Response(
                200,
                request=httpx2.Request("GET", url),
                json={"keys": [idp_key.as_dict(private=False)]},
            )

        clock = Mock(wraps=time)
        clock.monotonic.side_effect = lambda: time.monotonic() + monotonic_offset
        monkeypatch.setattr(jwt_provider, "time", clock)
        monkeypatch.setattr(httpx2.AsyncClient, "get", get_jwks)
    fake = _stub_signed_idp(
        monkeypatch, idp_key, issuer, stub_jwks=failure != "jwks_outage"
    )
    proxy = _make_proxy(monkeypatch, signing_config=signing_config)
    with TestClient(
        Starlette(routes=proxy.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        assert client.portal is not None
        code = _browser_code(client, client.portal, proxy, sso_choice="sso")
        login = _redeem_code(client, code)
        assert login.status_code == 200, login.text
        refresh = login.json()["refresh_token"]
        jti = proxy.jwt_issuer.verify_token(refresh, expected_token_use="refresh")[
            "jti"
        ]

        async def stored() -> UpstreamTokenSet:
            mapping = await proxy._jti_mapping_store.get(key=jti)  # noqa: SLF001
            assert mapping is not None
            state = await proxy._upstream_token_store.get(key=mapping.upstream_token_id)  # noqa: SLF001
            assert state is not None
            return state

        previous = client.portal.call(stored).model_dump()
        temporary = failure in {"offline", "upstream_5xx", "lookup_5xx", "jwks_outage"}
        jwks_unavailable = True
        monotonic_offset += 3601
        if failure == "bad_signature":
            fake.access_token = _signed_idp_token(signing_config.signing_key, issuer)
        else:
            subject = {
                "missing_principal": None,
                "different_principal": "different-user",
            }.get(failure, "upstream-user")
            fake.access_token = _signed_idp_token(idp_key, issuer, subject=subject)
        if failure == "lookup_5xx":
            monkeypatch.setattr(
                api_util, "get_user_by_auth_id", _owner_lookup_unavailable
            )
        attempted_refresh = fake.refresh_token

        async def rejected_refresh(**kwargs: Any) -> dict[str, Any]:
            response = await attempted_refresh(**kwargs)
            _raise_refresh_transport_failure(failure)
            return {
                **response,
                "refresh_token": "rejected-rotation",
            }

        monkeypatch.setattr(fake, "refresh_token", rejected_refresh)
        for _ in range(2):
            response = _redeem_refresh(client, refresh)
            if temporary:
                assert response.status_code == 503, response.text
                assert response.headers["cache-control"] == "no-store"
            else:
                assert response.status_code == 401, response.text
                assert response.json() == _OAUTH_IDENTITY_ERROR
            assert client.portal.call(stored).model_dump() == previous
        assert [call["url"] for call in fake.refresh_calls] == [
            f"{issuer}/protocol/openid-connect/token"
        ] * 2
        assert [call["refresh_token"] for call in fake.refresh_calls] == [
            "upstream-refresh"
        ] * 2
        if temporary:
            jwks_unavailable = False
            monotonic_offset += 31
            monkeypatch.setattr(api_util, "get_user_by_auth_id", _fake_user_by_auth_id)
            monkeypatch.setattr(fake, "refresh_token", attempted_refresh)
            response = _redeem_refresh(client, refresh)
            assert response.status_code == 200, response.text


@pytest.mark.parametrize("with_sso", [False, True], ids=["oidc", "sso"])
@pytest.mark.parametrize(
    "identity",
    [
        "same",
        "missing_token",
        "missing_principal",
        "invalid",
        "different",
        "bad_uuid",
        "offline",
        "upstream_5xx",
        "lookup_5xx",
        "locked_mismatch",
        "recovery_unbound",
    ],
)
def test_rs256_transparent_refresh_requires_same_identity(
    monkeypatch: MonkeyPatch,
    signing_config: OidcAccessTokenSigningConfig,
    idp_key: RSAKey,
    with_sso: bool,
    identity: str,
) -> None:
    issuer = _issuer("acme") if with_sso else DEFAULT_ISSUER
    fake = _stub_signed_idp(monkeypatch, idp_key, issuer)
    _patch_default_discovery(monkeypatch)
    proxy_kwargs = _proxy_kwargs(
        signing_config=signing_config, token_expiry_threshold_seconds=600
    )
    proxy = (
        _make_proxy(monkeypatch, **proxy_kwargs)
        if with_sso
        else sso.AirbyteOIDCProxy(**proxy_kwargs)
    )
    with TestClient(
        Starlette(routes=proxy.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        assert client.portal is not None
        sso_choice = "sso" if with_sso else None
        code = _browser_code(client, client.portal, proxy, sso_choice=sso_choice)
        login = _redeem_code(client, code)
        assert login.status_code == 200, login.text
        access_token = login.json()["access_token"]
        jti = proxy.jwt_issuer.verify_token(access_token)["jti"]

        async def stored() -> UpstreamTokenSet:
            mapping = await proxy._jti_mapping_store.get(key=jti)  # noqa: SLF001
            assert mapping is not None
            state = await proxy._upstream_token_store.get(key=mapping.upstream_token_id)  # noqa: SLF001
            assert state is not None
            return state

        previous = client.portal.call(stored).model_dump()
        if identity in {"locked_mismatch", "recovery_unbound"}:
            reads = 0
            get = proxy._upstream_token_store.get  # noqa: SLF001

            async def read_snapshot(**kwargs: Any) -> UpstreamTokenSet | None:
                nonlocal reads
                reads += 1
                snapshot = await get(**kwargs)
                assert snapshot is not None
                if identity == "locked_mismatch" and reads == 2:
                    return snapshot.model_copy(
                        update={
                            "access_token": _signed_idp_token(
                                idp_key, issuer, subject="different-user"
                            )
                        }
                    )
                if identity == "recovery_unbound" and reads == 3:
                    return snapshot.model_copy(update={"owner": None})
                return snapshot

            monkeypatch.setattr(proxy._upstream_token_store, "get", read_snapshot)  # noqa: SLF001
        subject = {
            "different": "different-user",
            "missing_principal": None,
            "bad_uuid": "bad-owner",
        }.get(identity, "upstream-user")
        key = signing_config.signing_key if identity == "invalid" else idp_key
        fake.access_token = _signed_idp_token(
            key, issuer, subject=subject, expires_in=3600
        )
        if identity == "lookup_5xx":
            monkeypatch.setattr(
                api_util, "get_user_by_auth_id", _owner_lookup_unavailable
            )
        refresh = fake.refresh_token

        async def rotate(**kwargs: Any) -> dict[str, Any]:
            response = await refresh(**kwargs)
            _raise_refresh_transport_failure(identity)
            if identity == "recovery_unbound":
                raise OAuthError(error="invalid_grant")
            if identity == "missing_token":
                response.pop("access_token")
            return {**response, "refresh_token": "rotated", "expires_in": 3600}

        monkeypatch.setattr(fake, "refresh_token", rotate)
        verify_count = 0
        verify = proxy.jwt_issuer.verify_token

        def count_verify(
            token: str, expected_token_use: str = "access"
        ) -> dict[str, Any]:
            nonlocal verify_count
            if token == access_token:
                verify_count += 1
            return verify(token, expected_token_use=expected_token_use)

        monkeypatch.setattr(proxy.jwt_issuer, "verify_token", count_verify)
        verified = client.portal.call(proxy.load_access_token, access_token)
        assert verify_count == 1
        assert [call["url"] for call in fake.refresh_calls] == (
            []
            if identity == "locked_mismatch"
            else [f"{issuer}/protocol/openid-connect/token"]
        )
        current = client.portal.call(stored)
        if identity == "same":
            assert verified is not None and verified.token == fake.access_token
            assert current.access_token == fake.access_token
            assert current.refresh_token == "rotated"
        elif identity == "recovery_unbound":
            assert verified is not None and verified.token == previous["access_token"]
            assert current.model_dump() == previous
        else:
            assert verified is None
            assert current.model_dump() == previous


@pytest.mark.parametrize("binding", ["same_owner", "unbound", "different_owner"])
def test_transparent_refresh_recovers_only_same_owner(
    monkeypatch: MonkeyPatch, idp_key: RSAKey, binding: str
) -> None:
    fake = _stub_signed_idp(monkeypatch, idp_key, DEFAULT_ISSUER)
    _patch_default_discovery(monkeypatch)
    proxy = sso.AirbyteOIDCProxy(**_proxy_kwargs(token_expiry_threshold_seconds=600))
    with TestClient(
        Starlette(routes=proxy.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        assert client.portal is not None
        code = _browser_code(client, client.portal, proxy, sso_choice=None)
        login = _redeem_code(client, code)
        assert login.status_code == 200, login.text
        access_token = login.json()["access_token"]
        old_bearer = fake.access_token
        subject = "different-user" if binding == "different_owner" else "upstream-user"
        new_bearer = _signed_idp_token(
            idp_key, DEFAULT_ISSUER, subject=subject, expires_in=3600
        )
        owner = client.portal.call(proxy._resolve_owner, new_bearer)  # noqa: SLF001
        assert owner is not None

        validator = proxy._token_validator  # noqa: SLF001
        verify_token = validator.verify_token

        async def verify(token: str) -> AccessToken | None:
            return None if token == old_bearer else await verify_token(token)

        monkeypatch.setattr(validator, "verify_token", verify)
        jti = proxy.jwt_issuer.verify_token(access_token)["jti"]
        storage = proxy._client_storage  # noqa: SLF001
        refresh = fake.refresh_token

        async def refresh_after_other_replica(**kwargs: Any) -> dict[str, Any]:
            await refresh(**kwargs)
            mapping = await proxy._jti_mapping_store.get(key=jti)  # noqa: SLF001
            assert mapping is not None
            key = mapping.upstream_token_id
            record = await storage.get(key=key, collection="mcp-upstream-tokens")
            assert record is not None
            record.update(
                access_token=new_bearer,
                expires_at=time.time() + 3600,
                refresh_token="rotated-by-other-replica",
                owner=None if binding == "unbound" else owner.model_dump(),
            )
            await storage.put(
                key=key, value=record, collection="mcp-upstream-tokens", ttl=3600
            )
            raise OAuthError(error="invalid_grant")

        monkeypatch.setattr(fake, "refresh_token", refresh_after_other_replica)
        verified = client.portal.call(proxy.load_access_token, access_token)
        assert [call["refresh_token"] for call in fake.refresh_calls] == [
            "upstream-refresh"
        ]
        if binding == "same_owner":
            assert verified is not None and verified.token == new_bearer
        else:
            assert verified is None


@pytest.mark.parametrize(
    "binding",
    ["valid", "legacy_code", "legacy_grant", "mismatched_grant", "explicit_reread"],
)
def test_oauth_owner_binding_across_replicas(
    monkeypatch: MonkeyPatch, idp_key: RSAKey, binding: str
) -> None:
    fake = _stub_signed_idp(monkeypatch, idp_key, DEFAULT_ISSUER)
    _patch_default_discovery(monkeypatch)
    shared = MemoryStore()
    first, second = (
        sso.AirbyteOIDCProxy(
            **_proxy_kwargs(
                client_storage=FernetEncryptionWrapper(
                    key_value=shared,
                    source_material="synthetic secret",
                    salt="cloud-mcp-oauth-storage",
                )
            )
        )
        for _ in range(2)
    )
    with (
        TestClient(
            Starlette(routes=first.get_routes("/mcp")), base_url=BASE_URL
        ) as login_replica,
        TestClient(
            Starlette(routes=second.get_routes("/mcp")), base_url=BASE_URL
        ) as token_replica,
    ):
        assert login_replica.portal is not None
        assert token_replica.portal is not None
        code = _browser_code(
            login_replica, login_replica.portal, first, sso_choice=None
        )

        async def edit_code() -> None:
            stored = await first._code_store.get(key=code)  # noqa: SLF001
            assert stored is not None
            await first._code_store.put(
                key=code, value=stored.model_copy(update={"owner": None})
            )  # noqa: SLF001

        if binding == "legacy_code":
            login_replica.portal.call(edit_code)
        redeemed = _redeem_code(token_replica, code)
        if binding == "legacy_code":
            assert redeemed.status_code == 401
            assert redeemed.json() == _OAUTH_IDENTITY_ERROR
            return
        assert redeemed.status_code == 200, redeemed.text
        tokens = redeemed.json()

        async def edit_grant() -> None:
            jti = first.jwt_issuer.verify_token(tokens["access_token"])["jti"]
            mapping = await first._jti_mapping_store.get(key=jti)  # noqa: SLF001
            assert mapping is not None
            store = first._upstream_token_store  # noqa: SLF001
            stored = await store.get(key=mapping.upstream_token_id)
            assert stored is not None
            update = (
                {"owner": None}
                if binding == "legacy_grant"
                else {
                    "access_token": _signed_idp_token(
                        idp_key, DEFAULT_ISSUER, subject="different-user"
                    )
                }
            )
            await store.put(
                key=mapping.upstream_token_id, value=stored.model_copy(update=update)
            )

        if binding == "explicit_reread":
            storage = first._client_storage  # noqa: SLF001
            get = storage.get
            reads = 0

            async def get_with_unbound_reread(
                key: str, *, collection: str | None = None
            ) -> dict[str, Any] | None:
                nonlocal reads
                record = await get(key=key, collection=collection)
                if collection == "mcp-upstream-tokens":
                    reads += 1
                    if reads == 2 and record is not None:
                        return {k: v for k, v in record.items() if k != "owner"}
                return record

            monkeypatch.setattr(storage, "get", get_with_unbound_reread)
            rejected = _redeem_refresh(login_replica, tokens["refresh_token"])
            assert reads == 2
            assert rejected.status_code == 401
            assert rejected.json() == _OAUTH_IDENTITY_ERROR
            assert not fake.refresh_calls
            return
        if binding != "valid":
            login_replica.portal.call(edit_grant)
        verified = login_replica.portal.call(
            first.load_access_token, tokens["access_token"]
        )
        if binding == "valid":
            assert verified is not None
            assert (
                _redeem_refresh(login_replica, tokens["refresh_token"]).status_code
                == 200
            )
        else:
            assert verified is None
            rejected = _redeem_refresh(login_replica, tokens["refresh_token"])
            assert rejected.status_code == 401
            assert rejected.json() == _OAUTH_IDENTITY_ERROR


@pytest.mark.parametrize(
    "failure", ["missing_access", "bad_signature", "missing_principal"]
)
def test_plain_rs256_rejected_authorization_code(
    monkeypatch: MonkeyPatch,
    signing_config: OidcAccessTokenSigningConfig,
    idp_key: RSAKey,
    failure: str,
) -> None:
    fake = _stub_signed_idp(monkeypatch, idp_key, DEFAULT_ISSUER)
    _patch_default_discovery(monkeypatch)
    proxy = sso.AirbyteOIDCProxy(**_proxy_kwargs(signing_config=signing_config))
    if failure == "missing_access":

        async def no_token(**_kwargs: Any) -> dict[str, Any]:
            return {"expires_in": 300}

        monkeypatch.setattr(fake, "fetch_token", no_token)
    else:
        fake.access_token = (
            _signed_idp_token(signing_config.signing_key, DEFAULT_ISSUER)
            if failure == "bad_signature"
            else _signed_idp_token(idp_key, DEFAULT_ISSUER, subject=None)
        )
    with TestClient(
        Starlette(routes=proxy.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        assert client.portal is not None
        response = _browser_callback(client, client.portal, proxy, sso_choice=None)
        query = parse_qs(urlsplit(response.headers["location"]).query)
        assert query["error"] == [
            "server_error" if failure == "missing_access" else "access_denied"
        ]
        assert "code" not in query


def test_plain_rs256_refresh_requires_an_access_token(
    monkeypatch: MonkeyPatch,
    signing_config: OidcAccessTokenSigningConfig,
    idp_key: RSAKey,
) -> None:
    fake = _stub_signed_idp(monkeypatch, idp_key, DEFAULT_ISSUER)
    _patch_default_discovery(monkeypatch)
    proxy = sso.AirbyteOIDCProxy(**_proxy_kwargs(signing_config=signing_config))

    async def no_token(**_kwargs: Any) -> dict[str, Any]:
        return {"expires_in": 300, "refresh_token": "rejected-rotation"}

    with TestClient(
        Starlette(routes=proxy.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        assert client.portal is not None
        code = _browser_code(client, client.portal, proxy, sso_choice=None)
        login = _redeem_code(client, code)
        assert login.status_code == 200, login.text
        monkeypatch.setattr(fake, "refresh_token", no_token)
        rejected = _redeem_refresh(client, login.json()["refresh_token"])
        assert rejected.status_code == 401, rejected.text
        assert rejected.json() == _OAUTH_IDENTITY_ERROR
        verified = client.portal.call(
            proxy.load_access_token, login.json()["access_token"]
        )
        assert verified is not None and verified.token == fake.access_token


@pytest.mark.parametrize(
    "method",
    [
        "_extract_upstream_claims",
        "_get_verification_token",
        "_uses_alternate_verification",
        "_try_transparent_refresh",
    ],
)
def test_rsa_only_proxy_checks_fastmcp_compatibility(
    monkeypatch: MonkeyPatch, signing_config: OidcAccessTokenSigningConfig, method: str
) -> None:
    monkeypatch.delattr(fastmcp_proxy_module.OAuthProxy, method)
    if method in vars(sso.OIDCProxy):
        monkeypatch.delattr(sso.OIDCProxy, method)
    with pytest.raises(RuntimeError, match=method):
        SignedOidcProxy(**_proxy_kwargs(signing_config=signing_config))


def test_rsa_only_proxy_checks_storage_adapter_compatibility(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.delattr(BasePydanticAdapter, "_validate_model")
    with pytest.raises(RuntimeError, match=r"PydanticAdapter\._validate_model"):
        SignedOidcProxy(**_proxy_kwargs())


def test_rsa_only_proxy_checks_client_storage(
    monkeypatch: MonkeyPatch,
) -> None:
    _patch_default_discovery(monkeypatch)
    init = sso.OIDCProxy.__init__

    def init_without_storage(proxy: sso.OIDCProxy, **kwargs: Any) -> None:
        init(proxy, **kwargs)
        delattr(proxy, "_client_storage")

    monkeypatch.setattr(sso.OIDCProxy, "__init__", init_without_storage)
    with pytest.raises(RuntimeError, match="_client_storage"):
        SignedOidcProxy(**_proxy_kwargs())


def test_sso_callback_allows_linked_airbyte_user(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    fake = _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))

    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    assert response.status_code == 302
    location = urlsplit(response.headers["location"])
    query = parse_qs(location.query)
    assert query["state"] == ["client-state"]
    assert query["code"]
    assert len(harness.user_lookup_calls) == 1
    lookup = harness.user_lookup_calls[0]
    assert lookup["auth_user_id"] == "user"
    assert str(lookup["bearer_token"]) == fake.access_token
    assert lookup["api_root"] == CLOUD_API_ROOT
    assert lookup["config_api_root"] == CLOUD_CONFIG_API_ROOT
    assert lookup["timeout"] == (10.0, 10.0)


def test_sso_callback_rejects_valid_bearer_from_wrong_realm(
    monkeypatch: MonkeyPatch, idp_key: RSAKey
) -> None:
    _stub_signed_idp(monkeypatch, idp_key, DEFAULT_ISSUER)
    lookups: list[dict[str, Any]] = []
    proxy = _make_proxy(monkeypatch, user_lookup_calls=lookups)

    with TestClient(
        Starlette(routes=proxy.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        assert client.portal is not None
        response = _browser_callback(client, client.portal, proxy, sso_choice="sso")
        query = parse_qs(urlsplit(response.headers["location"]).query)
        assert query["error"] == ["access_denied"]
        assert "code" not in query
        assert not lookups


@pytest.mark.parametrize(
    "lookup_error",
    [
        AirbyteMissingResourceError(message="not linked"),
        AirbyteCloudError(context={"status_code": 401}),
        AirbyteCloudError(context={"status_code": 404}),
    ],
    ids=["missing-resource", "unauthorized", "not-found"],
)
def test_sso_callback_rejects_unlinked_airbyte_user(
    harness: _Harness, monkeypatch: MonkeyPatch, lookup_error: AirbyteCloudError
) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))
    code_keys = _capture_code_store_put(harness, monkeypatch)

    def reject_lookup(_auth_user_id: str, **_kwargs: Any) -> dict[str, Any]:
        raise lookup_error

    monkeypatch.setattr(api_util, "get_user_by_auth_id", reject_lookup)
    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    _assert_unlinked_error_redirect(response, harness)
    assert len(code_keys) == 1
    assert harness.run(harness.proxy._code_store.get, key=code_keys[0]) is None


def test_sso_callback_rejects_lookup_result_without_user_id(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))
    monkeypatch.setattr(api_util, "get_user_by_auth_id", lambda *_args, **_kwargs: {})

    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    _assert_unlinked_error_redirect(response, harness)


def test_callback_checks_generated_code_after_registered_code_query(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_sso(
        harness, "acme", redirect_uri=f"{MCP_REDIRECT_URI}?code=existing"
    )
    _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))
    code_keys = _capture_code_store_put(harness, monkeypatch)
    lookup_calls: list[str] = []

    def reject_lookup(auth_user_id: str, **_kwargs: Any) -> dict[str, Any]:
        lookup_calls.append(auth_user_id)
        raise AirbyteCloudError(context={"status_code": 404})

    monkeypatch.setattr(api_util, "get_user_by_auth_id", reject_lookup)
    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    _assert_unlinked_error_redirect(response, harness, registered_code="existing")
    assert lookup_calls == ["user"]
    assert len(code_keys) == 1
    assert harness.run(harness.proxy._code_store.get, key=code_keys[0]) is None


def test_callback_fails_closed_when_client_code_is_missing_from_store(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))

    async def missing_code(**_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(harness.proxy._code_store, "get", missing_code)
    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    assert response.status_code == 302
    location = urlsplit(response.headers["location"])
    query = parse_qs(location.query, keep_blank_values=True)
    assert f"{location.scheme}://{location.netloc}{location.path}" == MCP_REDIRECT_URI
    assert query["error"] == ["server_error"]
    assert query["error_description"] == [
        "Login could not be completed. Please try again."
    ]
    assert query["state"] == ["client-state"]
    assert query["iss"] == [str(harness.proxy.issuer_url)]
    assert "code" not in query
    assert harness.user_lookup_calls == []


def test_default_callback_rejects_unlinked_airbyte_user(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_default(harness)
    _install_fake_upstream(monkeypatch, harness.proxy, DEFAULT_ISSUER)

    def reject_lookup(_auth_user_id: str, **_kwargs: Any) -> dict[str, Any]:
        raise AirbyteCloudError(context={"status_code": 404})

    monkeypatch.setattr(api_util, "get_user_by_auth_id", reject_lookup)
    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    _assert_unlinked_error_redirect(response, harness)


@pytest.mark.parametrize(
    "lookup_error",
    [
        AirbyteCloudError(context={"status_code": 500}),
        requests.ConnectionError("offline"),
    ],
    ids=["server-error", "connection-error"],
)
def test_callback_fails_closed_when_linked_user_lookup_is_unavailable(
    harness: _Harness, monkeypatch: MonkeyPatch, lookup_error: Exception
) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))
    code_keys = _capture_code_store_put(harness, monkeypatch)

    def fail_lookup(_auth_user_id: str, **_kwargs: Any) -> dict[str, Any]:
        raise lookup_error

    monkeypatch.setattr(api_util, "get_user_by_auth_id", fail_lookup)
    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    assert response.status_code == 302
    location = urlsplit(response.headers["location"])
    query = parse_qs(location.query, keep_blank_values=True)
    assert f"{location.scheme}://{location.netloc}{location.path}" == MCP_REDIRECT_URI
    assert query["error"] == ["server_error"]
    assert query["error_description"] == [sso.LOGIN_COMPLETION_ERROR_DESCRIPTION]
    assert query["state"] == ["client-state"]
    assert query["iss"] == [str(harness.proxy.issuer_url)]
    assert "code" not in query
    assert len(code_keys) == 1
    assert harness.run(harness.proxy._code_store.get, key=code_keys[0]) is None
    set_cookie_headers = response.headers.get_list("set-cookie")
    assert any(
        "__Host-MCP_CONSENT_BINDING" in header and "max-age=0" in header.lower()
        for header in set_cookie_headers
    )


def test_callback_reports_server_error_when_code_expires_during_owner_lookup(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))
    code_keys = _capture_code_store_put(harness, monkeypatch)
    clock = Mock(wraps=time)
    monkeypatch.setattr(sso, "time", clock)

    def expire_code(auth_user_id: str, **_kwargs: Any) -> dict[str, str]:
        clock.time.return_value = (
            time.time() + fastmcp_proxy_module.DEFAULT_AUTH_CODE_EXPIRY_SECONDS + 1
        )
        return _fake_user_by_auth_id(auth_user_id)

    monkeypatch.setattr(api_util, "get_user_by_auth_id", expire_code)
    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    assert response.status_code == 302
    query = parse_qs(urlsplit(response.headers["location"]).query)
    assert query["error"] == ["server_error"]
    assert query["error_description"] == [sso.LOGIN_COMPLETION_ERROR_DESCRIPTION]
    assert query["state"] == ["client-state"]
    assert "code" not in query
    assert len(code_keys) == 1
    assert harness.run(harness.proxy._code_store.get, key=code_keys[0]) is None


def test_linked_user_lookup_uses_environment_api_roots(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setenv("AIRBYTE_CLOUD_API_URL", "https://custom-api.example/v1")
    monkeypatch.setenv(
        "AIRBYTE_CLOUD_CONFIG_API_URL", "https://cloud.airbyte.com:443/api/v1/"
    )
    txn_id, _ = _login_sso(harness, "acme")
    _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))

    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    assert response.status_code == 302
    assert len(harness.user_lookup_calls) == 1
    lookup = harness.user_lookup_calls[0]
    assert lookup["api_root"] == "https://custom-api.example/v1"
    assert lookup["config_api_root"] == "https://cloud.airbyte.com:443/api/v1"


def test_linked_user_lookup_rejects_changed_config_api_deployment(
    harness: _Harness, monkeypatch: MonkeyPatch
) -> None:
    txn_id, _ = _login_sso(harness, "acme")
    _install_fake_upstream(monkeypatch, harness.proxy, _issuer("acme"))
    monkeypatch.setenv("AIRBYTE_CLOUD_CONFIG_API_URL", "https://other.example/api/v1")

    response = harness.client.get(
        f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
    )

    _assert_unlinked_error_redirect(response, harness)
    assert not harness.user_lookup_calls


def test_token_without_user_id_or_sub_is_unlinked(monkeypatch: MonkeyPatch) -> None:
    def unexpected_lookup(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        pytest.fail("user lookup should not run for a token without a subject")

    proxy = _make_proxy(monkeypatch)
    monkeypatch.setattr(api_util, "get_user_by_auth_id", unexpected_lookup)
    assert (
        asyncio.run(proxy._resolve_owner(_unsigned_jwt({"iss": DEFAULT_ISSUER})))
        is None
    )  # noqa: SLF001


def test_sso_callback_returns_503_when_realm_discovery_is_down(
    monkeypatch: MonkeyPatch,
) -> None:
    fetch = _FakeFetch({"acme": _realm_ok("acme")})
    proxy = _make_proxy(
        monkeypatch, fetch=fetch, config=_config(discovery_cache_ttl_seconds=0)
    )
    with TestClient(
        Starlette(routes=proxy.get_routes("/mcp")), base_url=BASE_URL
    ) as client:
        h = _Harness(proxy, client)
        txn_id, _ = _login_sso(h, "acme")
        fetch.responses["acme"] = httpx.ConnectTimeout("down")
        response = client.get(
            f"/auth/callback?code=idp-code&state={txn_id}", follow_redirects=False
        )
    assert response.status_code == 503


# ---------------------------------------------------------------------------
# Refresh and revocation route by the upstream token's issuer
# ---------------------------------------------------------------------------


def _upstream_token_set(
    issuer: str, *, token_id: str = "upstream-1"
) -> UpstreamTokenSet:
    now = time.time()
    return UpstreamTokenSet(
        upstream_token_id=token_id,
        access_token=_unsigned_jwt({"iss": issuer, "sub": "user"}),
        refresh_token="upstream-refresh",
        refresh_token_expires_at=now + 3600,
        expires_at=now - 1,
        token_type="Bearer",
        scope=" ".join(SCOPES),
        client_id=MCP_CLIENT_ID,
        created_at=now,
    )


@pytest.mark.parametrize(
    "issuer, expected_realm_issuer",
    [
        pytest.param(_issuer("acme"), _issuer("acme"), id="sso-realm"),
        pytest.param(DEFAULT_ISSUER, DEFAULT_ISSUER, id="default-realm"),
        pytest.param(
            "https://evil.example/realms/acme", DEFAULT_ISSUER, id="foreign-falls-back"
        ),
    ],
)
def test_transparent_refresh_uses_the_issuing_realm(
    monkeypatch: MonkeyPatch, issuer: str, expected_realm_issuer: str
) -> None:
    proxy = _make_proxy(monkeypatch)
    fake = _install_fake_upstream(monkeypatch, proxy, issuer)
    token_set = _upstream_token_set(issuer)

    refreshed = asyncio.run(proxy._try_transparent_refresh(token_set))  # noqa: SLF001

    assert refreshed.access_token == fake.access_token
    assert fake.refresh_calls[0]["url"] == (
        f"{expected_realm_issuer}/protocol/openid-connect/token"
    )
    assert fake.refresh_calls[0]["refresh_token"] == "upstream-refresh"


def test_refresh_token_exchange_uses_the_issuing_realm(
    monkeypatch: MonkeyPatch,
    idp_key: RSAKey,
) -> None:
    proxy = _make_proxy(monkeypatch)
    proxy.get_routes("/mcp")  # initializes the JWT issuer
    fake = _stub_signed_idp(monkeypatch, idp_key, _issuer("acme"))

    async def scenario() -> list[dict[str, Any]]:
        await proxy.register_client(
            OAuthClientInformationFull(
                client_id=MCP_CLIENT_ID, redirect_uris=[AnyUrl(MCP_REDIRECT_URI)]
            )
        )
        client = await proxy.get_client(MCP_CLIENT_ID)
        assert client is not None
        upstream = _upstream_token_set(_issuer("acme"))
        upstream.access_token = _signed_idp_token(idp_key, _issuer("acme"))
        endpoints = await proxy._endpoints_for_upstream_token(upstream)  # noqa: SLF001
        with sso.realm_context(endpoints):
            owner = await proxy._resolve_owner(upstream.access_token)  # noqa: SLF001
        assert owner is not None
        await proxy._upstream_token_store.put(  # noqa: SLF001
            key="upstream-1",
            value=_BoundUpstreamTokenSet(**upstream.model_dump(), owner=owner),
            ttl=3600,
        )
        await proxy._jti_mapping_store.put(  # noqa: SLF001
            key="refresh-jti",
            value=JTIMapping(
                jti="refresh-jti",
                upstream_token_id="upstream-1",
                created_at=time.time(),
            ),
            ttl=3600,
        )
        proxy_refresh = proxy.jwt_issuer.issue_refresh_token(
            client_id=MCP_CLIENT_ID, scopes=SCOPES, jti="refresh-jti", expires_in=3600
        )
        verify = Mock(wraps=proxy.jwt_issuer.verify_token)
        mapping_store = proxy._jti_mapping_store  # noqa: SLF001
        upstream_store = proxy._upstream_token_store  # noqa: SLF001
        get_mapping = AsyncMock(wraps=mapping_store.get)
        get_upstream = AsyncMock(wraps=upstream_store.get)
        monkeypatch.setattr(proxy.jwt_issuer, "verify_token", verify)
        monkeypatch.setattr(mapping_store, "get", get_mapping)
        monkeypatch.setattr(upstream_store, "get", get_upstream)
        result = await proxy.exchange_refresh_token(
            client,
            RefreshToken(
                token=proxy_refresh,
                client_id=MCP_CLIENT_ID,
                scopes=SCOPES,
                expires_at=None,
            ),
            SCOPES,
        )
        assert result.access_token
        assert verify.call_count == 2
        assert get_mapping.await_count == 2
        assert get_upstream.await_count == 2
        return fake.refresh_calls

    calls = asyncio.run(scenario())
    assert calls[0]["url"] == f"{_issuer('acme')}/protocol/openid-connect/token"


def test_transparent_refresh_fails_closed_when_realm_discovery_is_down(
    monkeypatch: MonkeyPatch,
) -> None:
    proxy = _make_proxy(
        monkeypatch, fetch=_FakeFetch({"acme": httpx.ConnectTimeout("down")})
    )
    fake = _install_fake_upstream(monkeypatch, proxy, _issuer("acme"))
    with pytest.raises(sso.RealmDiscoveryUnavailableError):
        asyncio.run(
            proxy._try_transparent_refresh(_upstream_token_set(_issuer("acme")))
        )  # noqa: SLF001
    assert fake.refresh_calls == []


def test_refresh_token_exchange_fails_closed_when_realm_discovery_is_down(
    monkeypatch: MonkeyPatch,
) -> None:
    """A refresh for an SSO token must not be retried against the default realm."""
    proxy = _make_proxy(
        monkeypatch, fetch=_FakeFetch({"acme": httpx.ConnectTimeout("down")})
    )
    proxy.get_routes("/mcp")
    fake = _install_fake_upstream(monkeypatch, proxy, _issuer("acme"))

    async def scenario() -> None:
        await proxy.register_client(
            OAuthClientInformationFull(
                client_id=MCP_CLIENT_ID, redirect_uris=[AnyUrl(MCP_REDIRECT_URI)]
            )
        )
        client = await proxy.get_client(MCP_CLIENT_ID)
        assert client is not None
        await proxy._upstream_token_store.put(  # noqa: SLF001
            key="upstream-1", value=_upstream_token_set(_issuer("acme")), ttl=3600
        )
        await proxy._jti_mapping_store.put(  # noqa: SLF001
            key="refresh-jti",
            value=JTIMapping(
                jti="refresh-jti",
                upstream_token_id="upstream-1",
                created_at=time.time(),
            ),
            ttl=3600,
        )
        proxy_refresh = proxy.jwt_issuer.issue_refresh_token(
            client_id=MCP_CLIENT_ID, scopes=SCOPES, jti="refresh-jti", expires_in=3600
        )
        with pytest.raises(TokenError) as excinfo:
            await proxy.exchange_refresh_token(
                client,
                RefreshToken(
                    token=proxy_refresh,
                    client_id=MCP_CLIENT_ID,
                    scopes=SCOPES,
                    expires_at=None,
                ),
                SCOPES,
            )
        assert excinfo.value.error == "invalid_grant"

    asyncio.run(scenario())
    assert fake.refresh_calls == []


def _capture_upstream_posts(monkeypatch: MonkeyPatch) -> list[str]:
    """Replace `httpx2.AsyncClient` inside FastMCP's proxy with a stub that records POST URLs."""
    posts: list[str] = []

    class _FakeAsyncClient:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> _FakeAsyncClient:
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

        async def post(self, url: str, **_kwargs: Any) -> httpx.Response:
            posts.append(url)
            return httpx.Response(200)

    monkeypatch.setattr(fastmcp_proxy_module.httpx2, "AsyncClient", _FakeAsyncClient)
    return posts


def test_revocation_of_upstream_access_token_posts_to_the_issuing_realm(
    monkeypatch: MonkeyPatch,
) -> None:
    proxy = _make_proxy(monkeypatch)
    proxy.get_routes("/mcp")  # initializes the JWT issuer
    _install_fake_upstream(monkeypatch, proxy, _issuer("acme"))
    posts = _capture_upstream_posts(monkeypatch)
    upstream_access = AccessToken(
        token=_unsigned_jwt({"iss": _issuer("acme")}),
        client_id=MCP_CLIENT_ID,
        scopes=SCOPES,
    )
    asyncio.run(proxy.revoke_token(upstream_access))
    assert posts == [f"{_issuer('acme')}/protocol/openid-connect/revoke"]


def test_revocation_skips_upstream_when_realm_discovery_is_down(
    monkeypatch: MonkeyPatch,
) -> None:
    """Revocation never falls back to the default realm; it just skips the upstream call."""
    proxy = _make_proxy(
        monkeypatch, fetch=_FakeFetch({"acme": httpx.ConnectTimeout("down")})
    )
    proxy.get_routes("/mcp")  # initializes the JWT issuer
    _install_fake_upstream(monkeypatch, proxy, _issuer("acme"))
    posts = _capture_upstream_posts(monkeypatch)
    upstream_access = AccessToken(
        token=_unsigned_jwt({"iss": _issuer("acme")}),
        client_id=MCP_CLIENT_ID,
        scopes=SCOPES,
    )
    asyncio.run(proxy.revoke_token(upstream_access))
    assert posts == []


def test_revocation_of_proxy_refresh_token_posts_to_the_issuing_realm(
    monkeypatch: MonkeyPatch,
) -> None:
    """A FastMCP refresh token names no realm itself; it resolves through the JTI mapping."""
    proxy = _make_proxy(monkeypatch)
    proxy.get_routes("/mcp")  # initializes the JWT issuer
    _install_fake_upstream(monkeypatch, proxy, _issuer("acme"))
    posts = _capture_upstream_posts(monkeypatch)

    async def scenario() -> None:
        await proxy._upstream_token_store.put(  # noqa: SLF001
            key="upstream-1", value=_upstream_token_set(_issuer("acme")), ttl=3600
        )
        await proxy._jti_mapping_store.put(  # noqa: SLF001
            key="refresh-jti",
            value=JTIMapping(
                jti="refresh-jti",
                upstream_token_id="upstream-1",
                created_at=time.time(),
            ),
            ttl=3600,
        )
        proxy_refresh = proxy.jwt_issuer.issue_refresh_token(
            client_id=MCP_CLIENT_ID, scopes=SCOPES, jti="refresh-jti", expires_in=3600
        )
        await proxy.revoke_token(
            RefreshToken(
                token=proxy_refresh,
                client_id=MCP_CLIENT_ID,
                scopes=SCOPES,
                expires_at=None,
            )
        )

    asyncio.run(scenario())
    assert posts == [f"{_issuer('acme')}/protocol/openid-connect/revoke"]
