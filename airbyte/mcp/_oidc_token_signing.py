# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Asymmetric signing for OAuth proxy access tokens."""

from __future__ import annotations

import base64
import hmac
import json
import math
import os
import re
import time
from asyncio import to_thread
from contextvars import ContextVar
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit
from uuid import UUID

import httpx
import httpx2
import requests
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from fastmcp.server.auth import AccessToken
from fastmcp.server.auth.jwt_issuer import JWTIssuer
from fastmcp.server.auth.oauth_proxy.models import ClientCode, UpstreamTokenSet
from fastmcp.server.auth.oidc_proxy import OIDCProxy
from fastmcp.server.auth.providers.jwt import JWTVerifier
from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import RSAKey
from key_value.aio.adapters.pydantic import PydanticAdapter
from mcp.server.auth.provider import TokenError
from pydantic import BaseModel
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse
from starlette.routing import Route

from airbyte import exceptions as exc
from airbyte._util import api_util
from airbyte.constants import CLOUD_API_ROOT, CLOUD_API_ROOT_ENV_VAR, CLOUD_CONFIG_API_ROOT_ENV_VAR
from airbyte.mcp._user_id_hash import hash_user_id, is_user_id_hash
from airbyte.mcp._user_identity import lookup_airbyte_user_by_subject
from airbyte.secrets.base import SecretString


if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import SupportsFloat
    from urllib.parse import SplitResult

    from fastmcp.server.auth import TokenVerifier
    from fastmcp.server.auth.oauth_proxy.upstream import AsyncOAuth2Client
    from mcp.server.auth.provider import AuthorizationCode, RefreshToken
    from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
    from pydantic import AnyHttpUrl
    from starlette.requests import Request


SIGNING_FASTMCP_METHODS = (
    "get_routes",
    "set_mcp_path",
    "exchange_authorization_code",
    "exchange_refresh_token",
    "load_access_token",
    "get_token_verifier",
    "_create_upstream_oauth_client",
    "_extract_upstream_claims",
    "_get_verification_token",
    "_uses_alternate_verification",
    "_try_transparent_refresh",
)
_REQUIRED_FASTMCP_ATTRIBUTES = (
    "_client_storage",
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
_LOGIN_CLAIM = "auth_user_id"
_JWT_SEGMENT_COUNT = 3
_IDENTITY_ERROR = "Could not verify the upstream user identity"
_LINKED_USER_CHECK_TIMEOUT_SECONDS = 10.0
_VERIFYING_REFRESH_OWNER: ContextVar[bool] = ContextVar("verifying_refresh_owner", default=False)


def missing_fastmcp_methods(methods: tuple[str, ...]) -> list[str]:
    """List expected override points missing from the installed FastMCP proxy."""
    return [name for name in methods if not hasattr(OIDCProxy, name)]


def _check_fastmcp_compatibility(*, proxy: OIDCProxy | None = None) -> None:
    missing = (
        missing_fastmcp_methods(SIGNING_FASTMCP_METHODS)
        if proxy is None
        else [name for name in _REQUIRED_FASTMCP_ATTRIBUTES if not hasattr(proxy, name)]
    )
    if proxy is None and not hasattr(PydanticAdapter, "_validate_model"):
        missing.append("PydanticAdapter._validate_model")
    if proxy is None:
        missing.extend(
            f"JWTVerifier.{name}"
            for name in ("_fetch_jwks", "_get_jwks_key")
            if not hasattr(JWTVerifier, name)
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


DISCOVERY_SUFFIX = "/.well-known/openid-configuration"


def _owner_lookup_roots() -> tuple[str, str]:
    api_root = os.getenv(CLOUD_API_ROOT_ENV_VAR, "").strip() or CLOUD_API_ROOT
    config_api_root = os.getenv(CLOUD_CONFIG_API_ROOT_ENV_VAR, "").strip() or None
    return api_root, api_util.get_config_api_root(api_root, config_api_root=config_api_root)


def _deployment_origin(url: SplitResult) -> tuple[str, str]:
    default_port = {"http": 80, "https": 443}.get(url.scheme)
    authority = (
        url.netloc.rsplit(":", 1)[0] if default_port and url.port == default_port else url.netloc
    )
    return url.scheme, authority


def _is_deployment_issuer(issuer: str, config_api_root: str) -> bool:
    if any(character in issuer + config_api_root for character in "?#\r\n\t"):
        return False
    try:
        root, realm = urlsplit(config_api_root), urlsplit(issuer)
        same_origin = _deployment_origin(root) == _deployment_origin(realm)
    except ValueError:
        return False
    deployment_path = root.path.removesuffix("/api/v1")
    return bool(
        deployment_path != root.path
        and root.hostname
        and not (root.username or root.password or realm.username or realm.password)
        and same_origin
        and re.fullmatch(
            rf"{re.escape(deployment_path)}/auth/realms/[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*",
            realm.path.rstrip("/"),
        )
    )


def _lookup_airbyte_user(access_token: str, subject: str, issuer: str) -> UUID | None:
    try:
        api_root, config_api_root = _owner_lookup_roots()
    except NotImplementedError:
        return None
    if not _is_deployment_issuer(issuer, config_api_root):
        return None
    try:
        user = lookup_airbyte_user_by_subject(
            subject,
            api_root=api_root,
            config_api_root=config_api_root,
            bearer_token=SecretString(access_token),
            timeout=_LINKED_USER_CHECK_TIMEOUT_SECONDS,
        )
    except exc.AirbyteMissingResourceError:
        return None
    except exc.AirbyteCloudError as error:
        if error.context is not None and error.context.get("status_code") in {401, 404}:
            return None
        raise

    try:
        return UUID(user.user_id) if user is not None else None
    except ValueError:
        return None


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
        """Issue an RSA-signed reference JWT with verified identity claims."""
        identity = upstream_claims or {}
        digest = identity.get(_HASH_CLAIM)
        login = identity.get(_LOGIN_CLAIM)
        if not is_user_id_hash(digest) or subject is not None or extra_claims:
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
                **({_LOGIN_CLAIM: login} if isinstance(login, str) and login else {}),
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
        login = claims.get(_LOGIN_CLAIM)
        wrong_context = (
            decoded.header.get("kid") != self._kid
            or claims.get("iss") != self.issuer
            or claims.get("aud") != self.audience
            or claims.get("token_use", "access") != "access"
        )
        invalid_login = _LOGIN_CLAIM in claims and (not isinstance(login, str) or not login.strip())
        invalid_jti = not isinstance(jti, str) or not jti.strip()
        if (
            wrong_context
            or invalid_jti
            or not _valid_expiry(expiry)
            or not is_user_id_hash(claims.get(_HASH_CLAIM))
            or invalid_login
        ):
            msg = "Invalid RS256 access token claims"
            raise JoseError(msg)
        if self._signing_grant is not None and (grant := self._signing_grant.get()) is not None:
            grant.expected_digest = claims[_HASH_CLAIM]
            grant.expected_login = login
        return claims


class _InvalidUpstreamIdentityError(Exception):
    pass


class _UpstreamJwksUnavailableError(Exception):
    pass


class RefreshAwareJWTVerifier(JWTVerifier):
    """Keep JWKS outages distinguishable during refresh owner verification."""

    _jwks_unavailable = False

    async def _fetch_jwks(self) -> dict[str, Any]:
        self._jwks_unavailable = False
        try:
            return await super()._fetch_jwks()
        except (httpx.TransportError, httpx2.TransportError):
            self._jwks_unavailable = True
            raise
        except (httpx.HTTPStatusError, httpx2.HTTPStatusError) as error:
            self._jwks_unavailable = error.response.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR
            raise

    async def _get_jwks_key(self, kid: str | None) -> str:
        try:
            return await super()._get_jwks_key(kid)
        except ValueError:
            # FastMCP also reports a missing key during its cooldown after a failed fetch.
            if self._jwks_unavailable and _VERIFYING_REFRESH_OWNER.get():
                raise _UpstreamJwksUnavailableError from None
            raise


class _OwnerBinding(BaseModel):
    digest: str
    fingerprint: str
    login: str | None = None


class _BoundClientCode(ClientCode):
    owner: _OwnerBinding | None = None


class _BoundUpstreamTokenSet(UpstreamTokenSet):
    owner: _OwnerBinding | None = None


class _BoundCodeStore(PydanticAdapter[_BoundClientCode]):
    async def put(
        self,
        key: str,
        value: ClientCode,
        *,
        collection: str | None = None,
        ttl: SupportsFloat | None = None,
    ) -> None:
        bound = (
            value
            if isinstance(value, _BoundClientCode)
            else _BoundClientCode.model_validate(value.model_dump())
        )
        await super().put(key, bound, collection=collection, ttl=ttl)


class _BoundUpstreamStore(PydanticAdapter[_BoundUpstreamTokenSet]):
    on_read: Callable[[_BoundUpstreamTokenSet], None]
    on_write: Callable[[UpstreamTokenSet], _BoundUpstreamTokenSet]

    def _validate_model(self, value: dict[str, Any]) -> _BoundUpstreamTokenSet | None:
        record = super()._validate_model(value)
        if record is not None:
            self.on_read(record)
        return record

    async def put(
        self,
        key: str,
        value: UpstreamTokenSet,
        *,
        collection: str | None = None,
        ttl: SupportsFloat | None = None,
    ) -> None:
        await super().put(key, self.on_write(value), collection=collection, ttl=ttl)


@dataclass
class _Grant:
    refresh: bool = False
    explicit_refresh: bool = False
    upstream_id: str | None = None
    binding: _OwnerBinding | None = None
    expected_digest: str | None = None
    expected_login: str | None = None
    accepted_fingerprints: set[str] = field(default_factory=set)
    rejected: bool = False


class OwnerBoundAccessToken(AccessToken):
    """The upstream token with the owner hash verified by the proxy."""

    owner_hash: str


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
        config_url: AnyHttpUrl | str,
        **oidc_kwargs: Any,  # noqa: ANN401
    ) -> None:
        _check_fastmcp_compatibility()
        self._signing_config = signing_config
        self._signing_grant: ContextVar[_Grant | None] = ContextVar(
            "mcp_oidc_signing_grant", default=None
        )
        discovery_url = str(config_url)
        expected_issuer = discovery_url.removesuffix(DISCOVERY_SUFFIX)
        if expected_issuer == discovery_url:
            msg = "Interactive OIDC requires an Airbyte realm discovery URL."
            raise ValueError(msg)
        self._require_deployment_issuer(expected_issuer)
        expected = urlsplit(expected_issuer)
        super().__init__(config_url=config_url, **oidc_kwargs)
        discovered_issuer = str(self.oidc_config.issuer)
        discovered = urlsplit(discovered_issuer)
        if (
            not _is_deployment_issuer(discovered_issuer, _owner_lookup_roots()[1])
            or _deployment_origin(discovered) != _deployment_origin(expected)
            or discovered.path.rstrip("/") != expected.path
        ):
            msg = "Interactive OIDC discovery issuer does not match its configured Airbyte realm."
            raise ValueError(msg)
        _check_fastmcp_compatibility(proxy=self)
        if self._uses_alternate_verification():
            msg = "Signed OAuth grants require upstream access token verification."
            raise ValueError(msg)
        self._code_store = _BoundCodeStore(  # type: ignore[assignment]
            key_value=self._client_storage,
            pydantic_model=_BoundClientCode,
            default_collection="mcp-authorization-codes",
            raise_on_validation_error=True,
        )
        upstream_store = _BoundUpstreamStore(
            key_value=self._client_storage,
            pydantic_model=_BoundUpstreamTokenSet,
            default_collection="mcp-upstream-tokens",
            raise_on_validation_error=True,
        )
        upstream_store.on_read = self._check_explicit_refresh_snapshot
        upstream_store.on_write = self._bind_upstream_write
        self._upstream_token_store = upstream_store  # type: ignore[assignment]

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

    def _owner_issuer(self) -> str:
        return str(self.oidc_config.issuer)

    def get_token_verifier(
        self,
        *,
        algorithm: str | None = None,
        audience: str | None = None,
        required_scopes: list[str] | None = None,
        timeout_seconds: int | None = None,  # noqa: ARG002
    ) -> TokenVerifier:
        """Build the default realm verifier with refresh-time outage reporting."""
        return RefreshAwareJWTVerifier(
            jwks_uri=str(self.oidc_config.jwks_uri),
            issuer=str(self.oidc_config.issuer),
            algorithm=algorithm,
            audience=audience,
            required_scopes=required_scopes,
        )

    @staticmethod
    def _require_deployment_issuer(issuer: str) -> None:
        try:
            _, config_api_root = _owner_lookup_roots()
        except NotImplementedError as error:
            msg = "Interactive OIDC requires an Airbyte Config API root."
            raise ValueError(msg) from error
        if not _is_deployment_issuer(issuer, config_api_root):
            msg = "Interactive OIDC requires an Airbyte realm on the Config API deployment."
            raise ValueError(msg)

    def _matches_owner_issuer(self, issuer: object) -> bool:
        return isinstance(issuer, str) and issuer.rstrip("/") == self._owner_issuer().rstrip("/")

    def _fingerprint(self, token: str) -> str:
        return hmac.digest(
            self._signing_config.user_hash_key,
            b"mcp-oauth-bearer\x00" + token.encode("utf-8"),
            "sha256",
        ).hex()

    def _matches_bearer(self, binding: _OwnerBinding | None, token: object) -> bool:
        return (
            binding is not None
            and is_user_id_hash(binding.digest)
            and isinstance(token, str)
            and binding.fingerprint == self._fingerprint(token)
        )

    async def _resolve_owner(self, token: object) -> _OwnerBinding | None:
        if not isinstance(token, str) or not token:
            return None

        claimed_issuer = (peek_jwt_claims(token) or {}).get("iss")
        if not self._matches_owner_issuer(claimed_issuer):
            return None
        verified = await self._token_validator.verify_token(token)
        if verified is None or verified.token != token:
            return None
        claims = verified.claims or {}
        issuer, subject = claims.get("iss"), claims.get("sub")
        if (
            not isinstance(issuer, str)
            or not self._matches_owner_issuer(issuer)
            or not isinstance(subject, str)
            or not subject.strip()
        ):
            return None
        user_id = await to_thread(_lookup_airbyte_user, token, subject, issuer)
        if user_id is None:
            return None
        return _OwnerBinding(
            digest=hash_user_id(user_id, key=self._signing_config.user_hash_key),
            fingerprint=self._fingerprint(token),
            login=subject,
        )

    def _check_explicit_refresh_snapshot(self, upstream: _BoundUpstreamTokenSet) -> None:
        grant = self._signing_grant.get()
        if grant is None or not grant.explicit_refresh:
            return
        binding = upstream.owner
        issuer = (peek_jwt_claims(upstream.access_token) or {}).get("iss")
        if (
            upstream.upstream_token_id != grant.upstream_id
            or binding is None
            or (binding.digest, binding.login) != (grant.expected_digest, grant.expected_login)
            or not self._matches_bearer(binding, upstream.access_token)
            or not self._matches_owner_issuer(issuer)
        ):
            raise _InvalidUpstreamIdentityError

    def _bind_upstream_write(self, upstream: UpstreamTokenSet) -> _BoundUpstreamTokenSet:
        if not isinstance(upstream, _BoundUpstreamTokenSet):
            upstream = _BoundUpstreamTokenSet.model_validate(upstream.model_dump())
        grant = self._signing_grant.get()
        if grant is not None:
            if not self._matches_bearer(grant.binding, upstream.access_token):
                grant.rejected = True
                raise _InvalidUpstreamIdentityError
            upstream.owner = grant.binding
        return upstream

    async def exchange_authorization_code(
        self, client: OAuthClientInformationFull, authorization_code: AuthorizationCode
    ) -> OAuthToken:
        """Validate identity before FastMCP stores the upstream grant."""
        # The SDK's code omits the owner binding; load it before FastMCP consumes the record.
        code = await self._code_store.get(key=authorization_code.code)
        if not isinstance(code, _BoundClientCode) or not self._matches_bearer(
            code.owner, code.idp_tokens.get("access_token")
        ):
            raise TokenError("invalid_grant", _IDENTITY_ERROR)
        grant = self._signing_grant.set(_Grant(binding=code.owner))
        try:
            return await super().exchange_authorization_code(client, authorization_code)
        except _InvalidUpstreamIdentityError:
            raise TokenError("invalid_grant", _IDENTITY_ERROR) from None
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
        binding = upstream.owner if isinstance(upstream, _BoundUpstreamTokenSet) else None
        if binding is None or not self._matches_bearer(binding, upstream.access_token):
            raise TokenError("invalid_grant", _IDENTITY_ERROR)
        grant = self._signing_grant.set(
            _Grant(
                refresh=True,
                explicit_refresh=True,
                upstream_id=upstream.upstream_token_id,
                expected_digest=binding.digest,
                expected_login=binding.login,
            )
        )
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
            if self._fingerprint(verified.token) not in active_grant.accepted_fingerprints:
                return None
            if active_grant.expected_digest is None:
                return None
            return OwnerBoundAccessToken(
                **verified.model_dump(), owner_hash=active_grant.expected_digest
            )
        finally:
            self._signing_grant.reset(grant)

    def _get_verification_token(self, upstream_token_set: UpstreamTokenSet) -> str | None:
        token = super()._get_verification_token(upstream_token_set)
        grant = self._signing_grant.get()
        if grant is None:
            return token
        binding = (
            upstream_token_set.owner
            if isinstance(upstream_token_set, _BoundUpstreamTokenSet)
            else None
        )
        if (
            binding is None
            or binding.digest != grant.expected_digest
            or (grant.expected_login is not None and binding.login != grant.expected_login)
            or not self._matches_bearer(binding, token)
        ):
            return None
        grant.accepted_fingerprints.add(binding.fingerprint)
        return token

    async def _try_transparent_refresh(
        self, upstream_token_set: UpstreamTokenSet
    ) -> UpstreamTokenSet:
        grant = self._signing_grant.get()
        if grant is not None and self._get_verification_token(upstream_token_set) is None:
            grant.rejected = True
            raise _InvalidUpstreamIdentityError
        return await super()._try_transparent_refresh(upstream_token_set)

    def _create_upstream_oauth_client(self) -> AsyncOAuth2Client:
        client = super()._create_upstream_oauth_client()
        grant = self._signing_grant.get()
        if grant is None or not grant.refresh:
            return client
        active_grant: _Grant = grant
        refresh = client.refresh_token

        async def validated_refresh(
            url: str, *, refresh_token: str | None = None, **params: object
        ) -> dict[str, Any]:
            try:
                response = await refresh(url=url, refresh_token=refresh_token, **params)
                verification = _VERIFYING_REFRESH_OWNER.set(True)
                try:
                    binding = await self._resolve_owner(response.get("access_token"))
                finally:
                    _VERIFYING_REFRESH_OWNER.reset(verification)
            except (
                _UpstreamJwksUnavailableError,
                exc.AirbyteCloudError,
                requests.RequestException,
                httpx.TransportError,
                httpx2.TransportError,
                httpx.HTTPStatusError,
                httpx2.HTTPStatusError,
            ) as error:
                if (
                    isinstance(error, (httpx.HTTPStatusError, httpx2.HTTPStatusError))
                    and error.response.status_code < HTTPStatus.INTERNAL_SERVER_ERROR
                ):
                    raise
                active_grant.rejected = True
                raise HTTPException(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    "Upstream refresh is temporarily unavailable. Retry the request.",
                    headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
                ) from None
            if (
                binding is None
                or binding.digest != active_grant.expected_digest
                or (
                    not active_grant.explicit_refresh
                    and active_grant.expected_login is not None
                    and binding.login != active_grant.expected_login
                )
            ):
                active_grant.rejected = True
                raise _InvalidUpstreamIdentityError
            active_grant.binding = binding
            return response

        client.refresh_token = validated_refresh  # type: ignore[method-assign]
        return client

    async def _extract_upstream_claims(
        self,
        idp_tokens: dict[str, Any],  # noqa: ARG002
    ) -> dict[str, Any] | None:
        grant = self._signing_grant.get()
        if grant is None or grant.binding is None:
            return None
        return {_HASH_CLAIM: grant.binding.digest, _LOGIN_CLAIM: grant.binding.login}
