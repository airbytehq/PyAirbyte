# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Synthetic OAuth login and IdP helpers for hosted MCP tests."""

from __future__ import annotations

import base64
import hashlib
import re
import time
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit

import httpx
from airbyte._util import api_util
from airbyte.mcp import _sso_auth as sso
from fastmcp.server.auth.oauth_proxy import proxy as fastmcp_proxy_module
from fastmcp.server.auth.oidc_proxy import OIDCConfiguration
from fastmcp.server.auth.providers.jwt import JWTVerifier
from joserfc import jwt
from joserfc.jwk import RSAKey
from key_value.aio.stores.memory import MemoryStore
from mcp.shared.auth import OAuthClientInformationFull
from pydantic import AnyUrl
from tests.unit_tests._mcp_signing_fixtures import CODE_VERIFIER, make_signing_config

if TYPE_CHECKING:
    from airbyte.mcp._oidc_token_signing import SignedOidcProxy
    from pytest import MonkeyPatch
    from starlette.testclient import TestClient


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
OWNER_ID = "00000000-0000-4000-8000-000000000001"


def issuer_for_realm(realm: str) -> str:
    return f"{KEYCLOAK}/{realm}"


def discovery_doc(issuer: str, *, revocation: bool = True) -> dict[str, Any]:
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


def realm_ok(realm: str) -> httpx.Response:
    return httpx.Response(200, json=discovery_doc(issuer_for_realm(realm)))


def sso_config(**overrides: Any) -> sso.SsoRealmConfig:
    kwargs: dict[str, Any] = {
        "discovery_url_template": TEMPLATE,
        "idp_hint": "default",
        "reserved_realms": RESERVED,
    }
    kwargs.update(overrides)
    return sso.SsoRealmConfig(**kwargs)


class FakeFetch:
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


def _upstream_tokens(access_token: str) -> dict[str, Any]:
    return {
        "access_token": access_token,
        "refresh_token": "upstream-refresh",
        "expires_in": 300,
        "token_type": "Bearer",
        "scope": " ".join(SCOPES),
    }


class FakeUpstreamOAuthClient:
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


def patch_default_discovery(
    monkeypatch: MonkeyPatch, issuer: str = DEFAULT_ISSUER
) -> None:
    def fake(
        _cls: type[OIDCConfiguration], _config_url: object, **_kwargs: object
    ) -> OIDCConfiguration:
        return OIDCConfiguration.model_validate(discovery_doc(issuer))

    monkeypatch.setattr(OIDCConfiguration, "get_oidc_configuration", classmethod(fake))


def proxy_kwargs(**overrides: Any) -> dict[str, Any]:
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
        "signing_config": make_signing_config(),
    }
    kwargs.update(overrides)
    return kwargs


def make_proxy(
    monkeypatch: MonkeyPatch,
    *,
    fetch: FakeFetch | None = None,
    config: sso.SsoRealmConfig | None = None,
    user_lookup_calls: list[dict[str, Any]] | None = None,
    **overrides: Any,
) -> sso.AirbyteSsoOidcProxy:
    patch_default_discovery(monkeypatch)
    recorded_calls = user_lookup_calls if user_lookup_calls is not None else []

    def fake_get_user_by_auth_id(auth_user_id: str, **kwargs: Any) -> dict[str, Any]:
        recorded_calls.append({"auth_user_id": auth_user_id, **kwargs})
        return fake_user_by_auth_id(auth_user_id)

    monkeypatch.setattr(api_util, "get_user_by_auth_id", fake_get_user_by_auth_id)
    return sso.AirbyteSsoOidcProxy(
        sso_config=config or sso_config(),
        discovery_fetch=fetch or FakeFetch({"acme": realm_ok("acme")}),
        **proxy_kwargs(**overrides),
    )


def make_idp_key() -> RSAKey:
    return RSAKey.generate_key(2048, private=True, parameters={"kid": "synthetic-idp"})


def signed_idp_token(
    key: RSAKey,
    issuer: str,
    *,
    subject: str | None = "upstream-user",
    expires_in: int = 300,
    extra_claims: dict[str, object] | None = None,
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
            **(extra_claims or {}),
        },
        key,
        algorithms=["RS256"],
    )


def browser_callback(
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
        base64.urlsafe_b64encode(hashlib.sha256(CODE_VERIFIER.encode()).digest())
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


def browser_code(
    client: TestClient, portal: Any, proxy: SignedOidcProxy, *, sso_choice: str | None
) -> str:
    callback = browser_callback(client, portal, proxy, sso_choice=sso_choice)
    query = parse_qs(urlsplit(callback.headers["location"]).query)
    assert "code" in query, query
    return query["code"][0]


def redeem_code(client: TestClient, code: str) -> httpx.Response:
    return client.post(
        "/token",
        data={
            "grant_type": "authorization_code",
            "client_id": MCP_CLIENT_ID,
            "code": code,
            "redirect_uri": MCP_REDIRECT_URI,
            "code_verifier": CODE_VERIFIER,
        },
    )


def fake_user_by_auth_id(subject: str, **_kwargs: object) -> dict[str, str]:
    owner = {
        "different-user": "00000000-0000-4000-8000-000000000002",
        "refreshed-user": "00000000-0000-4000-8000-000000000002",
        "bad-owner": "not-a-uuid",
    }.get(subject, OWNER_ID)
    return {"userId": owner}


def stub_signed_idp(
    monkeypatch: MonkeyPatch, key: RSAKey, issuer: str, *, stub_jwks: bool = True
) -> FakeUpstreamOAuthClient:
    fake = FakeUpstreamOAuthClient(signed_idp_token(key, issuer))

    async def jwks(_self: JWTVerifier) -> dict[str, Any]:
        return {"keys": [key.as_dict(private=False)]}

    if stub_jwks:
        monkeypatch.setattr(JWTVerifier, "_fetch_jwks", jwks)
    monkeypatch.setattr(api_util, "get_user_by_auth_id", fake_user_by_auth_id)
    monkeypatch.setattr(
        fastmcp_proxy_module.OAuthProxy,
        "_create_upstream_oauth_client",
        lambda _self: _fresh_fake_client(fake),
    )
    return fake


def _fresh_fake_client(fake: FakeUpstreamOAuthClient) -> FakeUpstreamOAuthClient:
    client = FakeUpstreamOAuthClient(fake.access_token)
    client.fetch_token = fake.fetch_token  # type: ignore[method-assign]
    client.refresh_token = fake.refresh_token  # type: ignore[method-assign]
    return client
