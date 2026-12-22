# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Test the Cloud MCP trusted redirect URI resource and its packaging."""

from __future__ import annotations

import re
import subprocess
from importlib.resources import files
from pathlib import Path
from zipfile import ZipFile

import pytest

from airbyte.mcp import server


_RESOURCE_NAME = "trusted_client_redirect_uris.txt"


def test_default_trusted_redirect_uris_include_legacy_patterns() -> None:
    resource = files("airbyte.mcp").joinpath("_data", _RESOURCE_NAME)
    patterns = server._load_trusted_client_redirect_uris(resource)
    assert patterns == server.DEFAULT_ALLOWED_CLIENT_REDIRECT_URIS
    assert {
        "https://claude.ai/api/mcp/auth_callback",
        "https://chatgpt.com/connector_platform_oauth_redirect",
        "https://chatgpt.com/connector/oauth/*",
        "cursor://anysphere.cursor-mcp/oauth/callback",
        "https://www.cursor.com/agents/mcp/oauth/callback",
        "https://www.cursor.com/bot/mcp/oauth/callback",
        "https://vscode.dev/redirect",
        "https://insiders.vscode.dev/redirect",
        "https://api.devin.ai/mcp/oauth/callback",
        "https://www.perplexity.ai/rest/connections/oauth_callback",
        "https://enterprise.perplexity.ai/rest/connections/oauth_callback",
        "https://www.perplexity.com/rest/connections/oauth_callback",
        "https://enterprise.perplexity.com/rest/connections/oauth_callback",
        "https://callback.mistral.ai/v1/integrations_auth/oauth2_callback",
        "https://antigravity.google/oauth-callback",
        "https://antigravity.google.com/oauth/callback",
        "https://vertexaisearch.cloud.google.com/oauth-redirect",
        "http://localhost",
        "http://127.0.0.1",
        "http://[::1]",
    }.issubset(patterns)


def test_load_trusted_redirect_uris_with_comments_and_request_metadata(
    tmp_path: Path,
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        "# Legacy patterns\n"
        "http://localhost\n"
        "  \n"
        "  # Verified domains\n"
        "https://example.com/callback EXAMPLE.COM 1234\n"
        "https://App.Example.com/oauth/callback example.com 5678\n",
        encoding="utf-8",
    )

    assert server._load_trusted_client_redirect_uris(resource) == [
        "http://localhost",
        "https://example.com/callback",
        "https://App.Example.com/oauth/callback",
    ]


@pytest.mark.parametrize(
    ("contents", "line", "reason"),
    [
        pytest.param("", 1, "Expected at least one redirect URI pattern.", id="empty"),
        pytest.param(
            "# No entries\n\n",
            1,
            "Expected at least one redirect URI pattern.",
            id="only-comments",
        ),
        pytest.param(
            "https://example.com/cb\n\nhttps://example.com/cb example.com 1234",
            3,
            "Duplicate redirect URI pattern.",
            id="duplicate",
        ),
        pytest.param(
            "# Vendor\nhttps://example.com/cb#fragment",
            2,
            "OAuth redirect URIs must not contain a fragment.",
            id="redirect-uri-fragment",
        ),
        pytest.param(
            "https://user@example.com/cb",
            1,
            "HTTP(S) redirect URIs must not contain user info.",
            id="redirect-uri-user-info",
        ),
        pytest.param(
            "https://notexample.com/cb example.com 1234",
            1,
            "Verified domain must match the URL host or a parent domain.",
            id="not-a-parent-label",
        ),
        pytest.param(
            "custom:/cb example.com 1234",
            1,
            "Verified domain must match the URL host or a parent domain.",
            id="no-host",
        ),
        pytest.param(
            "https://example.com/cb example.com abc",
            1,
            "Issue number must be a positive integer.",
            id="non-numeric-issue",
        ),
        pytest.param(
            "https://example.com/cb example.com 0",
            1,
            "Issue number must be a positive integer.",
            id="zero-issue",
        ),
        pytest.param(
            "https://example.com/cb example.com -1234",
            1,
            "Issue number must be a positive integer.",
            id="negative-issue",
        ),
        pytest.param(
            "https://example.com/cb example.com",
            1,
            "Expected a pattern alone or a pattern, domain and issue number.",
            id="missing-field",
        ),
        pytest.param(
            "https://example.com/cb example.com 1234 extra",
            1,
            "Expected a pattern alone or a pattern, domain and issue number.",
            id="extra-field",
        ),
    ],
)
def test_load_trusted_redirect_uris_rejects_invalid_data(
    tmp_path: Path,
    contents: str,
    line: int,
    reason: str,
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(contents, encoding="utf-8")

    with pytest.raises(
        ValueError, match=re.escape(f"{_RESOURCE_NAME}:{line}: {reason}")
    ):
        server._load_trusted_client_redirect_uris(resource)


def test_wheel_includes_trusted_redirect_uris(tmp_path: Path) -> None:
    subprocess.run(
        ["uv", "build", "--wheel", "--out-dir", str(tmp_path)],
        cwd=Path(__file__).resolve().parents[2],
        check=True,
    )
    (wheel,) = tmp_path.glob("*.whl")
    with ZipFile(wheel) as archive:
        assert f"airbyte/mcp/_data/{_RESOURCE_NAME}" in archive.namelist()
