# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Test the Cloud MCP trusted redirect URI resource and its packaging."""

from __future__ import annotations

import subprocess
from importlib.resources import files
from pathlib import Path
from zipfile import ZipFile

import pytest
import yaml

from airbyte.mcp import server


_RESOURCE_NAME = "trusted_client_redirect_uris.yaml"
_ERROR_PREFIX = r"^trusted_client_redirect_uris\.yaml:"
_VERIFIED_ENTRY = {
    "uri": "https://App.Example.com/oauth/callback",
    "verified_domain": "example.com",
    "issue_number": 1234,
}


def test_default_trusted_redirect_uris_loaded_from_resource() -> None:
    resource = files("airbyte.mcp").joinpath("_data", _RESOURCE_NAME)
    patterns = server._load_trusted_client_redirect_uris(resource)
    assert patterns == server.DEFAULT_ALLOWED_CLIENT_REDIRECT_URIS
    assert patterns
    assert len(set(patterns)) == len(patterns)


def test_trusted_redirect_uri_resource_uses_canonical_yaml() -> None:
    resource = files("airbyte.mcp").joinpath("_data", _RESOURCE_NAME)
    contents = resource.read_text(encoding="utf-8")
    assert contents == yaml.safe_dump(
        yaml.safe_load(contents), sort_keys=False, allow_unicode=True
    )


def test_load_trusted_redirect_uris_with_request_metadata(tmp_path: Path) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        yaml.safe_dump(
            {
                "entries": [
                    {"uri": "http://localhost"},
                    {
                        "uri": "https://example.com/callback",
                        "verified_domain": "EXAMPLE.COM",
                        "issue_number": 5678,
                    },
                    _VERIFIED_ENTRY,
                ],
            },
        ),
        encoding="utf-8",
    )

    assert server._load_trusted_client_redirect_uris(resource) == [
        "http://localhost",
        "https://example.com/callback",
        "https://App.Example.com/oauth/callback",
    ]


@pytest.mark.parametrize(
    "contents", ["", "entries: [}"], ids=["empty-file", "malformed"]
)
def test_load_trusted_redirect_uris_rejects_invalid_yaml(
    tmp_path: Path, contents: str
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(contents, encoding="utf-8")

    with pytest.raises(ValueError, match=_ERROR_PREFIX):
        server._load_trusted_client_redirect_uris(resource)


@pytest.mark.parametrize(
    ("document", "reason"),
    [
        pytest.param({"entries": []}, "at least 1 item", id="empty-entries"),
        pytest.param(
            {"entries": [_VERIFIED_ENTRY, {"uri": _VERIFIED_ENTRY["uri"]}]},
            "Duplicate redirect URI pattern.",
            id="duplicate",
        ),
        pytest.param(
            {"entries": [_VERIFIED_ENTRY], "unexpected": True},
            "Extra inputs are not permitted",
            id="unknown-document-field",
        ),
        pytest.param(
            {"entries": [{**_VERIFIED_ENTRY, "unexpected": True}]},
            "Extra inputs are not permitted",
            id="unknown-entry-field",
        ),
        pytest.param(
            {"entries": [{"uri": "https://example.com/cb#fragment"}]},
            "OAuth redirect URIs must not contain a fragment.",
            id="redirect-uri-fragment",
        ),
        pytest.param(
            {"entries": [{"uri": "https://user@example.com/cb"}]},
            r"HTTP\(S\) redirect URIs must not contain user info",
            id="redirect-uri-user-info",
        ),
        pytest.param(
            {"entries": [{"uri": ""}]},
            "Redirect URI must be non-empty and contain no whitespace.",
            id="empty-uri",
        ),
        pytest.param(
            {"entries": [{**_VERIFIED_ENTRY, "uri": "https://notexample.com/cb"}]},
            "Verified domain must match the URL host or a parent domain.",
            id="not-a-parent-label",
        ),
        pytest.param(
            {"entries": [{**_VERIFIED_ENTRY, "uri": "custom:/cb"}]},
            "Verified domain must match the URL host or a parent domain.",
            id="no-host",
        ),
        pytest.param(
            {"entries": [{"uri": _VERIFIED_ENTRY["uri"], "issue_number": 1234}]},
            "Verified domain and issue number must be provided together.",
            id="missing-domain",
        ),
        pytest.param(
            {
                "entries": [
                    {"uri": _VERIFIED_ENTRY["uri"], "verified_domain": "example.com"}
                ]
            },
            "Verified domain and issue number must be provided together.",
            id="missing-issue",
        ),
    ],
)
def test_load_trusted_redirect_uris_rejects_invalid_document(
    tmp_path: Path,
    document: object,
    reason: str,
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(yaml.safe_dump(document), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"(?s){_ERROR_PREFIX}.*{reason}"):
        server._load_trusted_client_redirect_uris(resource)


@pytest.mark.parametrize("issue_number", ["abc", "1234", False, True, 1234.0, 0, -1234])
def test_load_trusted_redirect_uris_requires_a_positive_integer_issue_number(
    tmp_path: Path,
    issue_number: object,
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        yaml.safe_dump({
            "entries": [{**_VERIFIED_ENTRY, "issue_number": issue_number}]
        }),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match=rf"(?s){_ERROR_PREFIX}.*issue_number"):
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
