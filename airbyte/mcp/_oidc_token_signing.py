# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Asymmetric signing for OAuth proxy access tokens."""

from __future__ import annotations

import base64
import json
import math
import re
import time
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.jwt_issuer import JWTIssuer
from fastmcp.server.auth.oidc_proxy import OIDCProxy
from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import RSAKey
from mcp.server.auth.provider import TokenError
from starlette.responses import JSONResponse
from starlette.routing import Route

from airbyte.mcp._user_id_hash import hash_user_id, hash_verified_user_claims


if TYPE_CHECKING:
    from fastmcp.server.auth.oauth_proxy.models import UpstreamTokenSet
    from fastmcp.server.auth.oauth_proxy.upstream import AsyncOAuth2Client
    from mcp.server.auth.provider import AuthorizationCode, RefreshToken
    from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
    from starlette.requests import Request


SIGNING_FASTMCP_METHODS = (
    "get_routes",
    "set_mcp_path",
    "exchange_authorization_code",
    "exchange_refresh_token",
    "load_access_token",
    "_create_upstream_oauth_client",
    "_extract_upstream_claims",
)
_REQUIRED_FASTMCP_ATTRIBUTES = (
    "_code_store",
    "_jwt_signing_key",
    "_token_validator",
    "_jwt_issuer",
    "_jti_mapping_store",
    "_upstream_token_store",
)
_ALGORITHM = "RS256"
_MIN_RSA_BITS = 2048
_HASH_CLAIM = "user_id_hash"
_JWT_SEGMENT_COUNT = 3
_HASH_PATTERN = re.compile(r"[0-9a-f]{64}")
_IDENTITY_ERROR = "Could not verify the upstream user identity"


def missing_fastmcp_methods(methods: tuple[str, ...]) -> list[str]:
    """List expected override points missing from the installed FastMCP proxy."""
    return [name for name in methods if not hasattr(OIDCProxy, name)]


def _check_fastmcp_compatibility(*, proxy: OIDCProxy | None = None) -> None:
    missing = (
        missing_fastmcp_methods(SIGNING_FASTMCP_METHODS)
        if proxy is None
        else [name for name in _REQUIRED_FASTMCP_ATTRIBUTES if not hasattr(proxy, name)]
    )
    if missing:
        msg = (
            f"The installed FastMCP lacks OAuth signing members: {', '.join(missing)}. "
            "Install the FastMCP version locked by PyAirbyte."
        )
        raise RuntimeError(msg)


@dataclass(frozen=True, repr=False)
class OidcAccessTokenSigningConfig:
    """Validated signing, verification, and identity-hash material."""

    signing_key: RSAKey
    verification_key: RSAKey
    public_jwk: dict[str, str]
    user_hash_key: bytes

    @classmethod
    def from_pem(
        cls, pem: str, *, user_hash_key: bytes, env_name: str
    ) -> OidcAccessTokenSigningConfig:
        """Load an unencrypted PEM RSA key of at least 2048 bits."""
        msg = (
            f"{env_name} must be an unencrypted RSA private key of at least "
            "2048 bits. Supply a PKCS#8 or PKCS#1 PEM with literal line breaks."
        )
        try:
            private_key = load_pem_private_key(pem.encode(), password=None)
        except (ValueError, TypeError, UnsupportedAlgorithm):
            raise ValueError(msg) from None
        if not isinstance(private_key, RSAPrivateKey) or private_key.key_size < _MIN_RSA_BITS:
            raise ValueError(msg)
        public_key = RSAKey.import_key(private_key.public_key())
        public_parameters = public_key.as_dict()
        return cls(
            signing_key=RSAKey.import_key(private_key),
            verification_key=public_key,
            public_jwk={
                "kty": "RSA",
                "use": "sig",
                "alg": _ALGORITHM,
                "kid": public_key.thumbprint(),
                "n": str(public_parameters["n"]),
                "e": str(public_parameters["e"]),
            },
            user_hash_key=user_hash_key,
        )


def _valid_hash(value: object) -> bool:
    return isinstance(value, str) and _HASH_PATTERN.fullmatch(value) is not None


def peek_jwt_claims(token: str) -> dict[str, Any] | None:
    """Decode the claims of a JWT without verifying its signature."""
    parts = token.split(".")
    if len(parts) != _JWT_SEGMENT_COUNT:
        return None
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        decoded = json.loads(base64.urlsafe_b64decode(payload))
    except ValueError:
        return None
    return decoded if isinstance(decoded, dict) else None


def _valid_expiry(value: object) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and (not isinstance(value, float) or math.isfinite(value))
        and value > time.time()
    )


class Rs256AccessTokenIssuer(JWTIssuer):
    """Sign access tokens with RSA while keeping refresh tokens symmetric."""

    def __init__(
        self,
        issuer: str,
        audience: str,
        signing_key: bytes,
        config: OidcAccessTokenSigningConfig,
        *,
        signing_grant: ContextVar[_Grant | None] | None = None,
    ) -> None:
        super().__init__(issuer, audience, signing_key)
        self._config = config
        self._kid = config.public_jwk["kid"]
        self._signing_grant = signing_grant

    def issue_access_token(
        self,
        client_id: str,
        scopes: list[str],
        jti: str,
        expires_in: int = 3600,
        upstream_claims: dict[str, Any] | None = None,
        subject: str | None = None,
        extra_claims: dict[str, Any] | None = None,
    ) -> str:
        """Issue an RSA-signed reference JWT carrying only a hashed identity."""
        digest = (upstream_claims or {}).get(_HASH_CLAIM)
        if not _valid_hash(digest) or subject is not None or extra_claims:
            msg = "RS256 access tokens require a verified OAuth principal."
            raise JoseError(msg)
        now = int(time.time())
        return jwt.encode(
            {"alg": _ALGORITHM, "typ": "JWT", "kid": self._kid},
            {
                "iss": self.issuer,
                "aud": self.audience,
                "client_id": client_id,
                "scope": " ".join(scopes),
                "exp": now + expires_in,
                "iat": now,
                "jti": jti,
                _HASH_CLAIM: digest,
            },
            self._config.signing_key,
            algorithms=[_ALGORITHM],
        )

    def issue_refresh_token(
        self,
        client_id: str,
        scopes: list[str],
        jti: str,
        expires_in: int,
        upstream_claims: dict[str, Any] | None = None,  # noqa: ARG002
    ) -> str:
        """Issue a symmetric refresh reference without any identity claims."""
        return super().issue_refresh_token(client_id, scopes, jti, expires_in)

    def verify_token(self, token: str, expected_token_use: str = "access") -> dict[str, Any]:
        """Verify a proxy token with the algorithm selected by its expected use."""
        if expected_token_use == "refresh":
            return super().verify_token(token, expected_token_use="refresh")
        if expected_token_use != "access":
            msg = "Invalid token use"
            raise JoseError(msg)
        decoded = jwt.decode(token, self._config.verification_key, algorithms=[_ALGORITHM])
        claims = decoded.claims
        jti, expiry = claims.get("jti"), claims.get("exp")
        wrong_context = (
            decoded.header.get("kid") != self._kid
            or claims.get("iss") != self.issuer
            or claims.get("aud") != self.audience
            or claims.get("token_use", "access") != "access"
        )
        if (
            wrong_context
            or not isinstance(jti, str)
            or not jti.strip()
            or not _valid_expiry(expiry)
            or not _valid_hash(claims.get(_HASH_CLAIM))
        ):
            msg = "Invalid RS256 access token claims"
            raise JoseError(msg)
        if self._signing_grant is not None and (grant := self._signing_grant.get()) is not None:
            grant.expected_digest = claims[_HASH_CLAIM]
        return claims


class _InvalidUpstreamIdentityError(Exception):
    pass


@dataclass
class _Grant:
    refresh: bool = False
    digest: str | None = None
    expected_digest: str | None = None
    rejected: bool = False


class SignedOidcProxy(OIDCProxy):
    """OIDC proxy with RSA access-token signing.

    FastMCP 4.1.6 verifies the client access JWT during loading, before our
    post-load identity check. Its explicit refresh stores the upstream response
    before calling the claims hook; transparent refresh stores it without that
    hook. Wrap the upstream client to validate both responses before storage.
    """

    def __init__(
        self,
        *,
        signing_config: OidcAccessTokenSigningConfig,
        **oidc_kwargs: Any,  # noqa: ANN401
    ) -> None:
        _check_fastmcp_compatibility()
        self._signing_config = signing_config
        self._signing_grant: ContextVar[_Grant | None] = ContextVar(
            "mcp_oidc_signing_grant", default=None
        )
        super().__init__(**oidc_kwargs)
        _check_fastmcp_compatibility(proxy=self)

    def set_mcp_path(self, mcp_path: str | None) -> None:
        """Use FastMCP's advertised issuer and audience for the RSA tokens."""
        super().set_mcp_path(mcp_path)
        issuer = self.jwt_issuer
        self._jwt_issuer = Rs256AccessTokenIssuer(
            issuer.issuer,
            issuer.audience,
            self._jwt_signing_key,
            self._signing_config,
            signing_grant=self._signing_grant,
        )

    def get_routes(self, mcp_path: str | None = None) -> list[Route]:
        """Expose the active public key alongside the OAuth routes."""
        routes = super().get_routes(mcp_path)
        routes.append(Route("/.well-known/jwks.json", self._jwks, methods=["GET"]))
        return routes

    async def _jwks(self, _request: Request) -> JSONResponse:
        return JSONResponse({"keys": [self._signing_config.public_jwk]})

    async def _verified_digest(self, idp_tokens: dict[str, Any], *, key: bytes) -> str:
        token = idp_tokens.get("access_token")
        if isinstance(token, str) and token.strip():
            verified = await self._token_validator.verify_token(token)
            if digest := hash_user_id(verified, key=key):
                return digest
        raise _InvalidUpstreamIdentityError

    async def exchange_authorization_code(
        self, client: OAuthClientInformationFull, authorization_code: AuthorizationCode
    ) -> OAuthToken:
        """Validate identity before FastMCP stores the upstream grant."""
        code = await self._code_store.get(key=authorization_code.code)
        if code is None:
            return await super().exchange_authorization_code(client, authorization_code)
        try:
            digest = await self._verified_digest(
                code.idp_tokens, key=self._signing_config.user_hash_key
            )
        except _InvalidUpstreamIdentityError:
            raise TokenError("invalid_grant", _IDENTITY_ERROR) from None
        grant = self._signing_grant.set(_Grant(digest=digest))
        try:
            return await super().exchange_authorization_code(client, authorization_code)
        finally:
            self._signing_grant.reset(grant)

    async def exchange_refresh_token(
        self, client: OAuthClientInformationFull, refresh_token: RefreshToken, scopes: list[str]
    ) -> OAuthToken:
        """Require the refreshed identity to match the original grant."""
        upstream = await self._load_refresh_upstream_token(refresh_token.token)
        if upstream is None:
            raise TokenError("invalid_grant", _IDENTITY_ERROR)
        return await self._exchange_refresh_token(client, refresh_token, scopes, upstream)

    async def _load_refresh_upstream_token(self, token: str) -> UpstreamTokenSet | None:
        try:
            jti = self.jwt_issuer.verify_token(token, expected_token_use="refresh")["jti"]
        except (JoseError, KeyError, TypeError) as exc:
            raise TokenError("invalid_grant", "Invalid refresh token") from exc
        mapping = await self._jti_mapping_store.get(key=jti)
        return (
            await self._upstream_token_store.get(key=mapping.upstream_token_id) if mapping else None
        )

    async def _exchange_refresh_token(
        self,
        client: OAuthClientInformationFull,
        refresh_token: RefreshToken,
        scopes: list[str],
        upstream: UpstreamTokenSet,
    ) -> OAuthToken:
        # Stored access tokens were verified before storage and may now be expired.
        claims = peek_jwt_claims(upstream.access_token)
        expected_digest = hash_verified_user_claims(
            claims or {}, key=self._signing_config.user_hash_key
        )
        if expected_digest is None:
            raise TokenError("invalid_grant", _IDENTITY_ERROR)
        grant = self._signing_grant.set(_Grant(refresh=True, expected_digest=expected_digest))
        try:
            return await super().exchange_refresh_token(client, refresh_token, scopes)
        except _InvalidUpstreamIdentityError:
            raise TokenError("invalid_grant", _IDENTITY_ERROR) from None
        finally:
            self._signing_grant.reset(grant)

    async def load_access_token(self, token: str) -> AccessToken | None:
        """Require the backing upstream token to match the signed client identity."""
        active_grant = _Grant(refresh=True)
        grant = self._signing_grant.set(active_grant)
        try:
            verified = await super().load_access_token(token)
            # FastMCP may accept the previous bearer after a proactive refresh fails.
            if active_grant.rejected or not isinstance(verified, AccessToken):
                return None
            digest = hash_user_id(verified, key=self._signing_config.user_hash_key)
            return (
                verified if digest is not None and digest == active_grant.expected_digest else None
            )
        finally:
            self._signing_grant.reset(grant)

    def _create_upstream_oauth_client(self) -> AsyncOAuth2Client:
        client = super()._create_upstream_oauth_client()
        grant = self._signing_grant.get()
        if grant is None or not grant.refresh:
            return client
        active_grant: _Grant = grant
        key = self._signing_config.user_hash_key
        refresh = client.refresh_token

        async def validated_refresh(
            url: str, *, refresh_token: str | None = None, **params: object
        ) -> dict[str, Any]:
            response = await refresh(url=url, refresh_token=refresh_token, **params)
            try:
                digest = await self._verified_digest(response, key=key)
            except _InvalidUpstreamIdentityError:
                active_grant.rejected = True
                raise
            if active_grant.expected_digest is not None and digest != active_grant.expected_digest:
                active_grant.rejected = True
                raise _InvalidUpstreamIdentityError
            active_grant.digest = digest
            return response

        client.refresh_token = validated_refresh  # type: ignore[method-assign]
        return client

    async def _extract_upstream_claims(
        self,
        idp_tokens: dict[str, Any],  # noqa: ARG002
    ) -> dict[str, Any] | None:
        grant = self._signing_grant.get()
        return {_HASH_CLAIM: grant.digest} if grant is not None else None
