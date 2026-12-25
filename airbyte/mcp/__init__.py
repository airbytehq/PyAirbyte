# Copyright (c) 2024 Airbyte, Inc., all rights reserved.

r"""***Airbyte Replication MCP Server - Model Context Protocol Integration***

> **NOTE:**
> This MCP server implementation is experimental and may change without notice between minor
> versions of PyAirbyte. The API may be modified or entirely refactored in future versions.

The Airbyte Replication MCP (Model Context Protocol) server provides a standardized interface
for managing Airbyte connectors through MCP-compatible clients. This PyAirbyte-powered
experimental feature allows you to list connectors, validate configurations, and run sync
operations using the MCP protocol.

## Getting Started with Airbyte Replication MCP

To get started with the Airbyte Replication MCP server, follow these steps:

1. Create a Dotenv secrets file.
2. Register the MCP server with your MCP client.
3. Test the MCP server connection using your MCP client.

### Step 1: Generate a Dotenv Secrets File

To get started with the Airbyte Replication MCP server, you will need to create a dotenv
file containing your Airbyte Cloud credentials, as well as credentials for any
third-party services you wish to connect to via Airbyte.

Create a file named `~/.mcp/airbyte_mcp.env` with the following content:

```ini
# Airbyte Project Artifacts Directory
AIRBYTE_PROJECT_DIR=/path/to/any/writeable/project-dir

# Airbyte Cloud Credentials (Required for Airbyte Cloud Operations)
AIRBYTE_CLOUD_CLIENT_ID=your_api_key
AIRBYTE_CLOUD_CLIENT_SECRET=your_api_secret
AIRBYTE_CLOUD_WORKSPACE_ID=your_workspace_id

# API-Specific Credentials (Optional, depending on your connectors)

# For example, for a PostgreSQL source connector:
# POSTGRES_HOST=your_postgres_host
# POSTGRES_PORT=5432
# POSTGRES_DB=your_database_name
# POSTGRES_USER=your_database_user
# POSTGRES_PASSWORD=your_database_password

# For example, for a Stripe source connector:
# STRIPE_API_KEY=your_stripe_api_key
# STRIPE_API_SECRET=your_stripe_api_secret
# STRIPE_WEBHOOK_SECRET=your_stripe_webhook_secret
```

Note:
1. You can add more environment variables to this file as needed for different connectors. To start,
   you only need to create the file and pass it to the MCP server.
2. Ensure that this file is kept secure, as it contains sensitive information. Your LLM
   *should never* be given direct access to this file or its contents.
3. The MCP tools will give your LLM the ability to view *which* variables are available, but it
   does not give access to their values.
4. The `AIRBYTE_PROJECT_DIR` variable specifies a directory where the MCP server can
   store temporary project files. Ensure this directory is writable by the user running
   the MCP server.

### Step 2: Registering the MCP Server

First install `uv` (`brew install uv`).

Then, create a file named `server_config.json` (or the file name required by your MCP client)
with the following content. This uses `uvx` (from `brew install uv`) to run the MCP
server. If a matching version Python is not yet installed, a `uv`-managed Python
version will be installed automatically. This will also auto-update to use the
"latest" Airbyte MCP release at time of launch. You can alternatively pin to a
specific version of Python and/or of the Airbyte library if you have special
requirements.

```json
{
  "mcpServers": {
    "airbyte": {
      "command": "uvx",
      "args": [
        "--python=3.11",
        "--from=airbyte@latest",
        "airbyte-mcp"
      ],
      "env": {
        "AIRBYTE_MCP_ENV_FILE": "/path/to/my/.mcp/airbyte_mcp.env",
        "AIRBYTE_CLOUD_MCP_READONLY_MODE": "0"
      }
    }
  }
}
```

Note:
- Replace `/path/to/my/.mcp/airbyte_mcp.env` with the absolute path to your dotenv file created in
  Step 1.

### Step 3: Testing the MCP Server Connection

You can test the MCP server connection using your MCP client.

Helpful prompts to try:

1. "Use your MCP tools to list all available Airbyte connectors."
2. "Use your MCP tools to get information about the Airbyte Stripe connector."
3. "Use your MCP tools to list all variables you have access to in the dotenv secrets
   file."
4. "Use your MCP tools to check your connection to your Airbyte Cloud workspace."
5. "Use your MCP tools to list all available destinations in my Airbyte Cloud workspace."

## Airbyte Cloud MCP Server Safety

The Airbyte Replication MCP server supports environment variables to control safety and access
levels for Airbyte Cloud operations.

**Important:** The below settings only affect Cloud operations; local operations are not affected.

### Airbyte Cloud Read-Only Mode

Read-only mode is not enabled by default and is controlled by the
`AIRBYTE_CLOUD_MCP_READONLY_MODE` environment variable.

When enabled, only read-only Cloud tools are available. Write and destructive operations are
disabled. Running and cancelling syncs are also disabled.

Set the environment variable `AIRBYTE_CLOUD_MCP_READONLY_MODE=1` to enable read-only mode.
HTTP clients that cannot send custom headers can use the shared standard filter's
`?read-only=true` URL parameter, for example
`https://mcp.airbyte.com/mcp?read-only=true`.

### Local Demo Mode

Local demo mode is opt-in and STDIO-only: set `AIRBYTE_CLOUD_MCP_LOCAL_DEMO_MODE=1` to
enable it (it is ignored over the hosted HTTP transport). When enabled, updates (including
renames), deletions (including cascade targets), starting syncs, and requesting search
backfills are only allowed on resources created in the current session. Local demo mode
does not restrict cancelling syncs. The delete guard still applies.

### Delete Guard

Deletion tools only delete resources whose names contain `delete-me` or `deleteme` (case
insensitive). Only the server operator can opt out by setting
`AIRBYTE_CLOUD_MCP_DISABLE_DELETE_GUARD=1` in the server environment.
The stronger option is to disable deletions entirely with
`AIRBYTE_CLOUD_MCP_ALLOW_DESTRUCTIVE_TOOLS=0` or `X-MCP-Allow-Destructive-Tools: 0`.

## Airbyte Cloud Pipeline and External Access Permissions

Pipeline changes and external access can be controlled independently. The
`AIRBYTE_CLOUD_MCP_ALLOW_PIPELINE_CHANGES` environment variable and
`X-MCP-Allow-Pipeline-Changes` request header control pipeline-changing tools. The
`AIRBYTE_CLOUD_MCP_ALLOW_EXTERNAL_ACCESS` environment variable and
`X-MCP-Allow-External-Access` request header control external-access tools, such as
`execute_external_api_query`, which can run connector passthrough queries, search, and inspect
external data or skill documentation. The `AIRBYTE_CLOUD_MCP_ALLOW_DESTRUCTIVE_TOOLS`
environment variable and `X-MCP-Allow-Destructive-Tools` request header control
destructive-annotated tools.

Each setting accepts `1`, `true`, or `yes` to allow, and `0`, `false`, or `no` to deny. An
explicit environment denial cannot be overridden by a request header. An environment allow can
be narrowed by a request header denial. If the environment setting is unset, the request header
decides. `AIRBYTE_CLOUD_MCP_READONLY_MODE=1` also disables pipeline changes.

Read-only mode blocks both pipeline changes and running or cancelling syncs. However, running
or cancelling a sync is _not_ considered a pipeline change, so those tools stay available when
pipeline changes are disabled, unless read-only mode is also enabled.

## Authentication for Remote (HTTP) Servers

The steps above run the MCP server over **stdio** — the client launches the
server process locally, so there is no transport-layer auth and the only
credentials that matter are your Airbyte Cloud creds in the dotenv file.

When the server is instead exposed over **HTTP** (`airbyte-mcp-http` /
`poe mcp-serve-http`), transport auth verifies an `Authorization: Bearer
<token>` on every request once it is configured. Auth is driven entirely by the
`AIRBYTE_MCP_*` env values a deployment sets — the hosted Airbyte Cloud MCP
deployment supplies its realm's values, and a self-hosted deployment supplies
its own. Two client shapes are supported on the same deployment (combined
automatically when both are configured):

### Humans → interactive OIDC

Set `AIRBYTE_MCP_OIDC_CLIENT_ID`, `AIRBYTE_MCP_OIDC_CLIENT_SECRET`, and
`AIRBYTE_MCP_OIDC_CONFIG_URL` (the OIDC discovery URL). Interactive clients open
a browser (Keycloak Authorization Code + PKCE) and the resulting token is
verified by the server. No bearer token to manage by hand.
The default discovery URL and optional SSO discovery URL template must use
Keycloak realms on the same Airbyte deployment as the Config API.

Interactive OIDC requires `AIRBYTE_MCP_OIDC_RSA_PRIVATE_KEY` and
`AIRBYTE_MCP_TELEMETRY_HMAC_KEY`. It issues RS256 access tokens with a
`user_id_hash` claim and publishes the active public key at
`/.well-known/jwks.json`. Refresh tokens remain HS256. The MCP verifies access
tokens with one RSA key at a time, so clients using an old key may need to
sign in again after rotation.

Browser access tokens carry the versioned hash of the canonical Airbyte user ID.
All replicas must use the same `AIRBYTE_MCP_TELEMETRY_HMAC_KEY`.
Browser grants without an owner binding or bound under an old HMAC key require sign-in again.

**SSO customers.** Airbyte Cloud SSO customers sign in through their own Keycloak
realm, named after their company identifier. When the deployment also sets
`AIRBYTE_MCP_SSO_OIDC_CONFIG_URL_TEMPLATE`, every interactive login first shows a
small page served by the MCP server at `/auth/login` with two choices: continue
with a regular Airbyte Cloud account, or type the company identifier (the same
one used on the Cloud webapp's `/sso` page) to sign in with SSO. The server then
runs the same Authorization Code + PKCE flow against that realm, and the token it
verifies and forwards to the Cloud API is an SSO-realm token. This requires the
deployment's OIDC client to exist, with the same client id, secret, and callback
URL, in every SSO realm; Airbyte Cloud provisions that automatically.

### Machines / agents → headless bearer token

There is **no** transport mode that accepts a raw `client_id` + `client_secret`
in a header. A headless agent **mints its own short-lived bearer token** and
sends it as `Authorization: Bearer <token>`; the server verifies the signature
(no browser, no stored/rotating refresh token).

The server verifies tokens against whatever realm the deployment configures via
the `AIRBYTE_MCP_AUTH_*` env values below. Against the hosted Airbyte Cloud MCP
(configured for Airbyte Cloud's application-client realm), the agent mints an
Airbyte Cloud access token from its
`AIRBYTE_CLOUD_CLIENT_ID` / `AIRBYTE_CLOUD_CLIENT_SECRET` (the
`https://api.airbyte.com/v1/applications/token` endpoint) and sends it as the
bearer. That single token both authenticates transport (verified by the server)
and authorizes downstream Cloud API calls, because an Airbyte-Cloud-issued token
is itself a valid Cloud API bearer. Tokens are short-lived (~15 min), so
re-mint on expiry / on a `401` rather than pinning a static token.

Clients that support HTTP transports can pass the token via a `headers` block in
their MCP config:

```json
{
  "mcpServers": {
    "airbyte": {
      "url": "https://<host>/mcp",
      "headers": {
        "Authorization": "Bearer ${AIRBYTE_MCP_TOKEN}"
      }
    }
  }
}
```

### Server environment variables (HTTP mode)

The auth vars use this server's branded `AIRBYTE_MCP_*` namespace. This server
declares only the env var *names* and reads them; the concrete *values* (a
realm's JWKS URI, issuer, audience, discovery URL, etc.) are supplied at deploy
time by the deployment's own repo — none are baked in here. The headless
verifier activates once a signing-key source (JWKS URI or static public key) is
set; the interactive path activates once the OIDC client credentials are set.
`MCP_SERVER_URL` is a deployment URL (not an auth var) and stays unbranded.

- `MCP_SERVER_URL` — public base URL of the server (also used for OIDC redirect
  callbacks); defaults to `http://localhost:8080`.
- `AIRBYTE_MCP_ALLOWED_HOSTS` — comma-separated allowed hostnames or `fnmatch`
  patterns for HTTP `Host` and `Origin` validation. Ports are ignored: an entry
  may carry one for readability, but matching is on hostname only, so
  `example.com:8443` also allows `example.com` on any port.
- `AIRBYTE_MCP_HTTP_HOST` — host interface to bind for the HTTP server. Defaults
  to `127.0.0.1`. Set `AIRBYTE_MCP_HTTP_HOST=0.0.0.0` to bind to all interfaces.
- `AIRBYTE_MCP_LOG_FORMAT` — `text` (default) leaves the existing console
  logging untouched; `json` writes one JSON object per line on stdout,
  including fastmcp and uvicorn logs and Datadog trace-correlation fields.
  Case-insensitive; any other value fails startup. Field details are
  documented in `airbyte.mcp.http_main`.
- `AIRBYTE_MCP_OPENAI_APPS_CHALLENGE_TOKEN` — optional OpenAI Apps SDK
  domain-verification token, served as plain text at
  `/.well-known/openai-apps-challenge` (a 404 when unset).
- `AIRBYTE_MCP_OIDC_CLIENT_ID`, `AIRBYTE_MCP_OIDC_CLIENT_SECRET` — enable
  interactive OIDC (both required).
- `AIRBYTE_MCP_OIDC_CONFIG_URL` — OIDC discovery URL (required when the client
  credentials are set).
- `AIRBYTE_MCP_OIDC_RSA_PRIVATE_KEY` — unencrypted RSA private key
  (at least 2048 bits), in PKCS#8 or PKCS#1 PEM with literal line breaks.
  Required with `AIRBYTE_MCP_TELEMETRY_HMAC_KEY` for interactive OIDC;
  missing or invalid keys fail startup.
- `AIRBYTE_MCP_OIDC_CLIENT_STORAGE_FACTORY` — optional `"package.module:callable"`
  naming a durable OAuth-state store factory for the interactive proxy (defaults
  to in-memory).
- `AIRBYTE_MCP_SSO_OIDC_CONFIG_URL_TEMPLATE` — optional; enables SSO realm login.
  The default realm's discovery URL with the realm name replaced by `{realm}`,
  e.g. `https://cloud.airbyte.com/auth/realms/{realm}/.well-known/openid-configuration`.
  Requires the interactive OIDC vars above.
- `AIRBYTE_MCP_SSO_IDP_HINT` — optional identity-provider alias forwarded as
  Keycloak's `kc_idp_hint` on SSO logins (`default` on Airbyte Cloud), so the
  realm hands straight off to the customer IdP.
- `AIRBYTE_MCP_AUTH_JWKS_URI` / `AIRBYTE_MCP_AUTH_JWT_PUBLIC_KEY` — JWKS URL or
  static public key for verifying headless tokens (one activates the verifier).
- `AIRBYTE_MCP_AUTH_ISSUER` / `AIRBYTE_MCP_AUTH_AUDIENCE` /
  `AIRBYTE_MCP_AUTH_ALGORITHM` — expected `iss` / `aud` claims and signing
  algorithm.

For stateless HTTP clients that need MCP Apps `interactive-ui` tools, clients
that declare extensions at initialize receive a self-describing `Mcp-Session-Id`
which spec-compliant clients echo on subsequent requests. Clients that do not
echo session IDs can use the explicit fallback
`X-MCP-Extensions: io.modelcontextprotocol/ui` header on each request instead.
Multiple extension IDs may be comma-separated (recommended) or
whitespace-separated.
The stateless capability-token middleware and extension resolver are provided
by the installed `fastmcp-extensions` package.

The eventual spec-aligned replacement is per-request `_meta` under
`io.modelcontextprotocol/clientCapabilities`. That path exists in the modern
`mcp` 2.x server architecture, while this project currently resolves the
legacy `fastmcp` 3.x and `mcp` 1.x stack. Using it requires a stack migration
rather than a version-only change.

With no auth variables set, the HTTP server falls back to unauthenticated local
behavior. This server maps the `AIRBYTE_MCP_*` variables into the typed config
objects consumed by
[`fastmcp-extensions`](https://github.com/airbytehq/fastmcp-extensions), which
assembles the verifier(s) and reads no environment variables itself.

## Optional Hosted Tool Intent Observability

Hosted HTTP tracing uses `fastmcp-extensions` tool-call spans for `otel` and
`datadog-otlp`; export remains dormant without an OTLP endpoint, and
`DO_NOT_TRACK` also disables it. The optional
top-level `intent` is enabled by `AIRBYTE_MCP_INTENT_CAPTURE=1`; never include
credentials, identifiers or data values.

`AIRBYTE_MCP_TRACING_BACKEND` accepts `otel`, `datadog-otlp` or `datadog`.
Without it, `AIRBYTE_MCP_OTEL_VENDOR=datadog` selects `datadog-otlp`;
otherwise `DD_LLMOBS_ENABLED=1` or `true` selects `datadog`, with `otel` as default.

`AIRBYTE_MCP_TELEMETRY_HMAC_KEY` is an unpadded base64url-encoded 32-byte key
for HMAC argument hashes and is required for RS256 access-token identity hashes.
Argument records are HMAC-hashed only for verified
(authenticated) callers with a valid key, and are otherwise presence-only.
Records use `airbyte.mcp.arg.<name>` and are copied to LLM Observability
metadata as `arg.<name>`. The client's `_meta.traceparent` trace ID
is retained and its parent is dropped. `tools/list` spans and `unknown_tool`
outcomes are exported.

OTel tool spans include available `analytic_source`, `auth_method`,
`workspace_id`, `organization_id` and `scope_source` fields. External query tools
record validated `agent.action` and bounded `agent.entity_type` metadata.
`datadog-otlp` adds `_dd.ml_obs.metadata` and only intent/action/entity_name to
Datadog tool Input; raw arguments/results remain excluded. Native `datadog`
continues to use deployment LLM Observability configuration.

Hosted OTel tracing refuses an existing global provider or pre-instrumented
`requests`; Segment requests are excluded. URL queries and unrecognized outbound
routes are redacted. Session identifiers remain digests, and exporter retention
and deployment-owned HTTP/log tracing follow their existing policies.

## Usage Telemetry

Unless `DO_NOT_TRACK` or `AIRBYTE_OFFLINE_MODE` is set, the server sends anonymous
usage events to Segment: one per tool call, `Airbyte.MCP.ServerConnected` on each
`initialize` or `server/discover` handshake, and, on hosted HTTP,
`Airbyte.MCP.AuthFailed` when supplied credentials are rejected (`401`/`403` on
the MCP endpoint or an OAuth callback error). Requests that carry no credentials,
such as the first step of OAuth discovery, are not reported.

Every event carries the same context: `is_hosted_mcp`, `edition` (`cloud` or
`oss`), `transport`, `auth_method` (`bearer`, `client_credentials` or `none`),
`session_id`, `application_name`, `mcp_client_name`, `mcp_client_version`,
`mcp_protocol_version`, `organization_id` and `workspace_id`. Over hosted HTTP,
`session_id` is the SHA-256 digest of the client-echoed `Mcp-Session-Id`, and client
info is recovered from the session token minted on `initialize`. A non-hosted server
run over HTTP (e.g. `app.run(transport="http")`) reports its FastMCP transport
(`streamable-http` or `sse`) and the SHA-256 digest of its FastMCP session ID. Over
stdio, `session_id` is a random ID for the server process. `X-Airbyte-Application-Name` is
stripped and lowercased, other characters are replaced with `-`, and the result is
capped at 128 characters (e.g. `io.airbyte.coral-support-agent`); it is reported as
`application_name`. Organization
and workspace IDs come from the MCP config headers or environment and are `null` when
not configured. Tokens, secrets, tool arguments and results are never sent.

## Troubleshooting

### Troubleshooting Local Connector Installation Issues

The MCP server uses PyAirbyte under the hood to manage Airbyte connectors. PyAirbyte
supports both Python-native connectors (installed via pip/uv) and Docker-based connectors
(run in containers).

To ensure docker connectors run correctly, please make sure `which docker` returns a valid
path and that Docker Desktop (or an alternative container runtime) is running.

To ensure Python connectors run correctly, please make sure the Python version used to run the
MCP server is compatible with the connector requirements. See the MCP server conifiguration
section above for details on how to specify the Python version used by the MCP server.

### Using Abolute Paths

**Always use absolute paths in your environment files.** Relative paths, tilde (`~`), or
environment variables like `$HOME` will not work correctly, due to the way MCP servers
are loaded and executed.

The `AIRBYTE_PROJECT_DIR` environment variable is critical - it specifies where PyAirbyte
stores connector artifacts, cache files, and temporary data. Ensure this directory:

- Uses an absolute path. (For example: `/Users/username/airbyte-projects`.)
- Exists on the filesystem. (Use `mkdir -p /path/to/dir` to create it if needed.)
- Is writable by the user account running the MCP server.

Note:
- In rare cases, your agent may not be able to find `uv` or `uvx` if they are not in the system
  `PATH` or if the agent has a stale `PATH` value. In these cases, you can use `which uvx` from
  your own terminal to discover the full path to the `uvx` binary, and then provide the full path
  in your MCP configuration file.

### Securing Your Secrets

The MCP server implements a security model that protects your credentials:

- **LLM sees only environment variable names** - The AI assistant can see which variables
  are available (e.g., `POSTGRES_PASSWORD`) but never their actual values.
- **MCP server reads actual values** - Only the MCP server process accesses the secret
  values when executing operations.
- **Credentials never exposed to LLM** - Your API keys, passwords, and other secrets remain secure.

This design allows AI assistants to help configure connectors without compromising security.

Note: While the MCP server takes steps to secure your credentials, you are responsible for
ensuring the agent is not given access to your secrets by other means. For example, Claude Code
may have *full* local disk access when run in certain modes. Consult your agent's documentation
for details on securing local files.

## Contributing to the Airbyte MCP Server

- [PyAirbyte Contributing Guide](https://github.com/airbytehq/PyAirbyte/blob/main/docs/CONTRIBUTING.md)

### Additional resources

- [Airbyte AI Agents Documentation Home](https://docs.airbyte.com/ai-agents/)
- [MCP Documentation Home](https://modelcontextprotocol.io/)

For issues and questions:
- [PyAirbyte GitHub Issues](https://github.com/airbytehq/pyairbyte/issues)
- [PyAirbyte Discussions](https://github.com/airbytehq/pyairbyte/discussions)

"""  # noqa: D415

from airbyte.mcp import cloud, connector_builder, guidance, interactive, local, registry


__all__: list[str] = [
    "cloud",
    "connector_builder",
    "guidance",
    "interactive",
    "local",
    "registry",
]

__docformat__ = "google"
