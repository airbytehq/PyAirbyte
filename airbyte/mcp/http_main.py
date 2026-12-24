# Copyright (c) 2025 Airbyte, Inc., all rights reserved.
"""HTTP transport entry point for the Airbyte MCP server.

Starts the MCP server with HTTP transport, suitable for hosted deployment
behind a load balancer. Transport auth is assembled in `server.py`, which maps
this server's branded `AIRBYTE_MCP_*` env vars into the typed configs consumed
by `fastmcp_extensions.build_mcp_auth` (interactive OIDC and/or headless
bearer-token verification, combined via `MultiAuth`). Hosted HTTP startup
requires at least one configured auth provider. This module declares only the env
var *names* — the concrete values are supplied at deploy time by the
deployment's own repo. See `server.py` and `_client_credentials.py` for
details.

Stateless streamable HTTP does not retain initialize-time client capabilities
internally. For clients that declare extensions at initialize, the server
returns a self-describing `Mcp-Session-Id`, and spec-compliant clients echo it
on subsequent requests. This makes MCP Apps `interactive-ui` tools available
without a client-specific header. Clients that do not echo session IDs can use
the explicit fallback `X-MCP-Extensions: io.modelcontextprotocol/ui` header on
each HTTP request. Multiple extension IDs may be comma-separated (recommended)
or whitespace-separated. The capability-token and SSE GET middleware are
provided by the installed `fastmcp-extensions` package.

The eventual spec-aligned replacement is per-request `_meta` under
`io.modelcontextprotocol/clientCapabilities`. That path exists in the modern
`mcp` 2.x server architecture, while this project currently resolves the
legacy `fastmcp` 3.x and `mcp` 1.x stack. Using it requires a stack migration
rather than a version-only change.

Environment variables:

- `MCP_SERVER_URL`: Public base URL. Used for OIDC redirect callbacks and to
  derive the MCP endpoint mount path (serves at `/` when the URL has a path
  prefix, otherwise defaults to `/mcp`).
- `AIRBYTE_MCP_ALLOWED_HOSTS`: Comma-separated allowed hostnames or `fnmatch`
  patterns for HTTP `Host` and `Origin` validation. Ports are ignored: an entry
  may carry one for readability, but matching is on hostname only, so
  `example.com:8443` also allows `example.com` on any port.
- `AIRBYTE_MCP_HTTP_HOST`: Host interface to bind for the HTTP server. Defaults
  to `127.0.0.1`. Set `AIRBYTE_MCP_HTTP_HOST=0.0.0.0` to bind to all interfaces.
- `AIRBYTE_MCP_LOG_FORMAT`: log output format, case-insensitive. Valid values:
  - `text` (default; also used when unset or blank): leaves the existing
    console logging untouched. Root loggers use the handler `airbyte_cdk`
    installs on import (AirbyteMessage-shaped lines on stdout), fastmcp
    writes Rich console output to stderr, and uvicorn uses its own text
    handlers.
  - `json`: one JSON object per line on stdout for every logger, including
    fastmcp and uvicorn. Each line has `timestamp`, `severity`, `logger.name`,
    and `message`; exceptions go in `error.kind`, `error.message`, and
    `error.stack`, so a traceback stays in one entry. With `DD_LOGS_INJECTION`
    enabled under `ddtrace-run`, it also includes `dd.trace_id`, `dd.span_id`,
    `dd.service`, `dd.env`, and `dd.version`, which Datadog uses to link logs
    to traces. `severity` uses the stdlib level names, which both Datadog and
    Cloud Logging accept. Lines logged while `airbyte.mcp.server` is imported
    (such as the auth provider's setup messages) come before this is applied
    and keep the default format.

  Any other value fails startup.
- `KAPA_API_KEY`: optional secret for Kapa's Retrieval API.
- `KAPA_RETRIEVAL_API_URL`: optional Kapa Retrieval API endpoint, including the project ID.

Both settings are required to enable `search_airbyte_knowledge_sources`, which
belongs to the `guidance` domain and can be selected with `AIRBYTE_MCP_DOMAINS` or
`AIRBYTE_MCP_DOMAINS_DISABLED`.

- `AIRBYTE_MCP_OPENAI_APPS_CHALLENGE_TOKEN`: optional OpenAI Apps SDK
  domain-verification token, served as plain text at
  `/.well-known/openai-apps-challenge`. The path is a 404 when unset.

Interactive OIDC (Keycloak Authorization Code + PKCE), enabled when the client
credentials are set. Browser sign-ins show the MCP client's redirect destination
at `/auth/login` before continuing to the identity provider.

- `AIRBYTE_MCP_OIDC_CLIENT_ID`: OIDC client identifier
- `AIRBYTE_MCP_OIDC_CLIENT_SECRET`: OIDC client secret
- `AIRBYTE_MCP_OIDC_CONFIG_URL`: OIDC discovery URL (required when the client
  credentials are set)
- `AIRBYTE_MCP_OIDC_RSA_PRIVATE_KEY`: unencrypted RSA private key
  (at least 2048 bits), in PKCS#8 or PKCS#1 PEM with literal line breaks.
  Required with `AIRBYTE_MCP_TELEMETRY_HMAC_KEY` for interactive OIDC;
  missing or invalid keys fail startup. Access tokens use RS256 with a
  `user_id_hash` claim, and the public key is served at
  `/.well-known/jwks.json`. Refresh tokens remain HS256. Clients using an old
  RSA key may need to sign in again after key rotation.
  All replicas must use the same `AIRBYTE_MCP_TELEMETRY_HMAC_KEY`. Browser grants
  without an owner binding or bound under an old HMAC key require sign-in again.
- `AIRBYTE_MCP_OIDC_CLIENT_STORAGE_FACTORY`: optional `"package.module:callable"`
  naming a durable OAuth-state store factory (defaults to in-memory)
- `AIRBYTE_MCP_ALLOWED_CLIENT_REDIRECT_URIS`: comma-separated patterns that replace
  the default trusted destinations. Destinations outside this set show a stronger
  warning; they are not rejected solely for being unlisted.
- `AIRBYTE_MCP_SSO_OIDC_CONFIG_URL_TEMPLATE`: optional; enables SSO realm login.
  The default realm's discovery URL with the realm name replaced by `{realm}`.
  Adds the option to sign in with a company identifier on the login page.
- `AIRBYTE_MCP_SSO_IDP_HINT`: optional identity-provider alias forwarded as
  Keycloak's `kc_idp_hint` on SSO logins

Headless bearer-token verification (for agents/CI that mint their own
short-lived token via the client credentials grant). The verifier activates
once a signing-key source — the JWKS URI or a static public key — is set;
issuer, audience, and algorithm refine verification when provided:

- `AIRBYTE_MCP_AUTH_JWKS_URI`: JWKS endpoint used to verify token signatures
- `AIRBYTE_MCP_AUTH_JWT_PUBLIC_KEY`: static public key (alternative to the JWKS
  URI)
- `AIRBYTE_MCP_AUTH_ISSUER`: expected token issuer
- `AIRBYTE_MCP_AUTH_AUDIENCE`: expected token audience
- `AIRBYTE_MCP_AUTH_ALGORITHM`: signing algorithm override

Opt-in static client credentials:

- `AIRBYTE_MCP_AUTH_ALLOW_CLIENT_CREDENTIALS`: enable `Client-Id` /
  `Client-Secret` headers and HTTP Basic credentials. This is an exchange-and-
  rewrite layer, not a bearer-token verifier. An application-realm JWT verifier
  is required at startup; configure `AIRBYTE_MCP_AUTH_JWKS_URI` or
  `AIRBYTE_MCP_AUTH_JWT_PUBLIC_KEY`.
- `AIRBYTE_MCP_AUTH_CLIENT_CREDENTIALS_TOKEN_URL`: OAuth token endpoint for the
  exchange; defaults to the Airbyte Cloud application-token endpoint

Tracing backend selection:

- `AIRBYTE_MCP_TRACING_BACKEND=otel` selects OpenTelemetry; `datadog-otlp` adds
  Datadog metadata and approved tool Input; `datadog` uses native Datadog.
- Without an explicit backend, `AIRBYTE_MCP_OTEL_VENDOR=datadog` selects
  `datadog-otlp`; otherwise `DD_LLMOBS_ENABLED=1` or `true` selects `datadog`,
  with `otel` as the default.
- OTel tracing uses `fastmcp-extensions` tool-call spans and stays dormant until
  `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT` is set.
- `DO_NOT_TRACK` also disables hosted OTel trace export, even with an OTLP endpoint set.
- Hosted OTel startup refuses an existing global tracer provider or pre-instrumented
  `requests`; `requests` spans exclude `api.segment.io`.
- `OTEL_EXPORTER_OTLP_TRACES_HEADERS` (or `OTEL_EXPORTER_OTLP_HEADERS`) supplies
  exporter credentials; `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` and
  `OTEL_TRACES_SAMPLER` control standard OpenTelemetry resource and sampling settings.
- `AIRBYTE_MCP_INTENT_CAPTURE=1` enables optional top-level intent capture; intent
  is free text, so do not include credentials, identifiers or data values.
- `AIRBYTE_MCP_TELEMETRY_HMAC_KEY` accepts unpadded base64url for a 32-byte key
  and is required for RS256 access-token identity hashes;
  argument records under `airbyte.mcp.arg.<name>` are HMAC-hashed only for
  verified (authenticated) callers with a valid key; otherwise, presence-only.
- Spans include `analytic_source`, `auth_method`, `workspace_id`, `organization_id`
  and `scope_source` when available; session identifiers are digests.
- `agent.action` and `agent.entity_type` record validated external-query metadata;
  entity names must be printable, have no surrounding whitespace and be at most 256
  characters; others are dropped.
- Raw tool arguments/results, exception messages/stacks, status descriptions,
  HTTP header values, user agents and URL queries are excluded; unrecognized
  outbound routes are redacted.
- The client's `_meta.traceparent` trace ID is retained while its parent is dropped;
  `tools/list` spans and `unknown_tool` outcomes are exported.
- `datadog-otlp` adds `_dd.ml_obs.metadata` and only intent/action/entity_name to
  `gen_ai.tool.call.arguments`; native Datadog behavior remains deployment-configured.
- Session header digests, exporter retention and deployment-owned HTTP/log tracing
  remain subject to their existing policies; local stdio behavior is unchanged.
"""

from __future__ import annotations

import logging
import os
import re
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from fastmcp.server.auth import MultiAuth
from fastmcp.server.auth.providers.jwt import JWTVerifier
from fastmcp_extensions import (
    ClientAllowlistJWTVerifier,
    assert_http_trusted_execution_disabled,
    register_landing_page,
    run_mcp_http_server,
)

from airbyte._util.unsupported_inputs import check_unsupported_env_vars
from airbyte.cloud._credentials import (
    BEARER_TOKEN_ENV_VAR,
    CLIENT_ID_ENV_VAR,
    CLIENT_SECRET_ENV_VAR,
)
from airbyte.constants import (
    CLOUD_BEARER_TOKEN_ENV_VAR,
    CLOUD_CLIENT_ID_ENV_VAR,
    CLOUD_CLIENT_SECRET_ENV_VAR,
    set_hosted_mcp_mode,
)
from airbyte.mcp._client_credentials import (
    client_credentials_enabled,
    wrap_if_enabled,
)
from airbyte.mcp._logging import (
    apply_json_logger_overrides,
    configure_logging,
    resolve_log_format,
)
from airbyte.mcp._telemetry import McpRequestTelemetryMiddleware
from airbyte.mcp._transport_security import (
    HTTP_HOST_ENV,
    HostOriginGuardMiddleware,
    resolve_allowed_hosts,
)
from airbyte.mcp.server import (
    DEFAULT_HTTP_HOST,
    DEFAULT_HTTP_PORT,
    DEFAULT_MCP_SERVER_URL,
    MCP_SERVER_URL_ENV,
    _env_or_default,
    build_mcp_server_instructions,
    initialize_http_app,
    lifecycle_telemetry_sinks,
)
from airbyte.version import get_version


if TYPE_CHECKING:
    from fastmcp.server.auth import AuthProvider
    from starlette.types import ASGIApp

logger = logging.getLogger(__name__)

# Human-facing landing page shown when a browser GETs the MCP endpoint.
MCP_LANDING_TITLE = "Airbyte MCP Server"
MCP_LANDING_DOCS_URL = "https://docs.airbyte.com/platform/airbyte-mcp"
RELEASE_TAG_URL_TEMPLATE = "https://github.com/airbytehq/PyAirbyte/releases/tag/v{}"
COMMIT_URL_TEMPLATE = "https://github.com/airbytehq/PyAirbyte/commit/{}"
RELEASES_URL = "https://github.com/airbytehq/PyAirbyte/releases"
_FINAL_VERSION_PATTERN = re.compile(r"\d+(?:\.\d+)*")
_COMMIT_SHA_PATTERN = re.compile(r"[0-9a-f]{7,40}")


def _landing_version_str() -> str:
    """Return the installed PyAirbyte version for the landing-page footer."""
    return f"v{get_version()}"


def _landing_version_url() -> str:
    """Return the URL the landing-page version footer links to.

    A final version links to its release page. A dev build has no release of its
    own, so it links to the commit it was cut from, which its local segment
    carries (`0.54.0.post4.dev0+32b9886`). A non-final version built without a
    local segment (the prerelease workflow's `{base}.dev{pr}{run_id}`) identifies
    no commit, so it falls back to the release list.
    """
    public, _, local = get_version().partition("+")
    commit_sha = local.split(".")[0]
    if _COMMIT_SHA_PATTERN.fullmatch(commit_sha):
        return COMMIT_URL_TEMPLATE.format(commit_sha)
    if not _FINAL_VERSION_PATTERN.fullmatch(public):
        return RELEASES_URL
    return RELEASE_TAG_URL_TEMPLATE.format(public)


def _get_server_url() -> str:
    """Return the public base URL from `MCP_SERVER_URL`, defaulting to localhost.

    Uses the same blank-as-unset handling as `server._create_auth` so the HTTP
    mount/landing URL and the auth redirect/base URL agree on the effective
    server URL even when `MCP_SERVER_URL` is set but blank.
    """
    return _env_or_default(MCP_SERVER_URL_ENV, DEFAULT_MCP_SERVER_URL)


def _advertise_root_mount_resource(auth: AuthProvider) -> None:
    """Advertise the slash-less public URL as the RFC 9728 resource at a root mount.

    Behind a path-stripping load balancer the MCP endpoint is mounted at root
    (`mcp_path="/"`), and FastMCP derives the protected-resource identifier from
    that mount path — appending a trailing slash (e.g. `.../cloud-mcp/`). Strict
    RFC 9728 clients canonicalize the connection URL to the slash-less form
    (`.../cloud-mcp`) and reject the mismatch, so they cannot attach. FastMCP
    already returns the bare base URL for a *root* mount path (`None`/`""`), so
    this maps the `"/"` mount path onto that root case, leaving non-root mounts
    (e.g. the local `"/mcp"` default) untouched.

    Applied to every provider in the tree because the protected-resource
    metadata document and the `WWW-Authenticate` challenge are built from
    different providers (the interactive server versus the top-level `MultiAuth`).
    """
    original = auth._get_resource_url  # noqa: SLF001  # FastMCP has no public seam for this.

    def resolve_resource_url(path: str | None = None):  # noqa: ANN202
        normalized = path if path and path != "/" else None
        return original(normalized)

    auth._get_resource_url = resolve_resource_url  # type: ignore[method-assign]  # noqa: SLF001

    if isinstance(auth, MultiAuth):
        if auth.server is not None:
            _advertise_root_mount_resource(auth.server)
        for verifier in auth.verifiers:
            _advertise_root_mount_resource(verifier)


def _is_application_jwt_verifier(auth: AuthProvider | None) -> bool:
    """Distinguish the application-realm verifier from the allowlisted user verifier."""
    return isinstance(auth, JWTVerifier) and not isinstance(auth, ClientAllowlistJWTVerifier)


def _require_http_auth(auth: AuthProvider | None) -> AuthProvider:
    """Require authentication and an application-realm verifier for token exchange."""
    if client_credentials_enabled() and not (
        _is_application_jwt_verifier(auth)
        or (
            isinstance(auth, MultiAuth)
            and any(_is_application_jwt_verifier(verifier) for verifier in auth.verifiers)
        )
    ):
        raise ValueError(
            "Hosted MCP client credentials require an application-realm JWT verifier. Set "
            "AIRBYTE_MCP_AUTH_JWKS_URI or AIRBYTE_MCP_AUTH_JWT_PUBLIC_KEY."
        )
    if auth is None:
        raise ValueError(
            "Hosted MCP requires a token verifier. Configure interactive OIDC "
            "(AIRBYTE_MCP_OIDC_CLIENT_ID, AIRBYTE_MCP_OIDC_CLIENT_SECRET, "
            "AIRBYTE_MCP_OIDC_CONFIG_URL) or set AIRBYTE_MCP_AUTH_JWKS_URI "
            "or AIRBYTE_MCP_AUTH_JWT_PUBLIC_KEY."
        )
    return auth


def _reject_hosted_cloud_credentials() -> None:
    """Reject process-wide Cloud credentials for the hosted server."""
    configured_names = [
        name
        for name in (
            CLOUD_BEARER_TOKEN_ENV_VAR,
            CLOUD_CLIENT_ID_ENV_VAR,
            CLOUD_CLIENT_SECRET_ENV_VAR,
            BEARER_TOKEN_ENV_VAR,
            CLIENT_ID_ENV_VAR,
            CLIENT_SECRET_ENV_VAR,
        )
        if name in os.environ
    ]
    if configured_names:
        raise ValueError(
            "Hosted Cloud MCP cannot start with Cloud credential environment variables set: "
            f"{', '.join(configured_names)}. Unset these variables and restart."
        )


def main() -> None:
    """Start the Airbyte MCP server with HTTP transport."""
    from airbyte.mcp._otel import SessionIdHeaderDigest, install  # noqa: PLC0415

    _reject_hosted_cloud_credentials()
    log_format = resolve_log_format()
    app = initialize_http_app()
    auth = _require_http_auth(app.auth)
    uvicorn_config = configure_logging(log_format)
    set_hosted_mcp_mode()
    check_unsupported_env_vars()
    app.instructions = build_mcp_server_instructions(hosted=True)
    install(app)
    if log_format == "json":
        apply_json_logger_overrides()

    # When deployed behind a path-stripping LB (MCP_SERVER_URL has a path
    # component like /cloud-mcp), serve the MCP endpoint at root so the
    # public URL is just the base path. Otherwise keep the FastMCP default.
    server_url = _get_server_url()
    mcp_path = "/" if urlparse(server_url).path.strip("/") else "/mcp"

    # The advertised endpoint must match where the MCP route is actually mounted:
    # the bare server URL when mounted at root, otherwise the server URL + mcp_path.
    endpoint_url = server_url if mcp_path == "/" else server_url.rstrip("/") + mcp_path

    # At a root mount FastMCP would advertise a trailing-slash resource that
    # strict RFC 9728 clients reject; pin it to the slash-less public URL.
    if mcp_path == "/":
        _advertise_root_mount_resource(auth)

    # Serve a browser-friendly landing page on GET at the MCP path. In stateless
    # mode FastMCP only binds POST/DELETE there, so this GET route does not
    # interfere with MCP traffic.
    register_landing_page(
        app,
        path=mcp_path,
        title=MCP_LANDING_TITLE,
        endpoint_url=endpoint_url,
        docs_url=MCP_LANDING_DOCS_URL,
        version_str=_landing_version_str(),
        version_url=_landing_version_url(),
    )

    logger.info("HTTP transport authentication is enabled (%s).", type(auth).__name__)

    http_host = _env_or_default(HTTP_HOST_ENV, DEFAULT_HTTP_HOST)
    allowed_hosts = resolve_allowed_hosts(server_url)
    logger.info("Resolved HTTP transport allowed hosts: %s", allowed_hosts)

    logger.info(
        "Starting Airbyte MCP HTTP server on %s:%d (mcp_path=%r)",
        http_host,
        DEFAULT_HTTP_PORT,
        mcp_path,
    )

    # Trusted execution grants local filesystem, connector-execution, and
    # server-side secret-resolution capability, which must never be reachable
    # over HTTP. Hard-fail startup if it was explicitly enabled on this hosted
    # entrypoint (a permanent gate; the per-request filter also forces it off).
    assert_http_trusted_execution_disabled(app)

    def wrap_http_app(http_app: ASGIApp) -> ASGIApp:
        return HostOriginGuardMiddleware(
            McpRequestTelemetryMiddleware(
                wrap_if_enabled(SessionIdHeaderDigest(http_app)),
                sinks=lifecycle_telemetry_sinks,
                mcp_path=mcp_path,
            ),
            allowed_hosts,
        )

    try:
        run_mcp_http_server(
            app,
            path=mcp_path,
            transport="streamable-http",
            stateless_http=True,
            wrapper=wrap_http_app,
            host=http_host,
            port=DEFAULT_HTTP_PORT,
            uvicorn_config=uvicorn_config,
        )
    except KeyboardInterrupt:
        logger.info("Airbyte MCP HTTP server interrupted by user.")


if __name__ == "__main__":
    main()
