# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Test the Cloud MCP trusted redirect URI resource and its packaging."""

from __future__ import annotations

import json
import runpy
import subprocess
from importlib.resources import files
from pathlib import Path
from zipfile import ZipFile

import pytest
from fastmcp.server.auth.redirect_validation import matches_allowed_pattern

from airbyte.mcp import server


_RESOURCE_NAME = "trusted_client_redirect_uris.json"
_ERROR_PREFIX = r"^trusted_client_redirect_uris\.json:"
_VERIFIED_ENTRY = {
    "uri": "https://app.example.com/oauth/callback",
    "verified_domain": "example.com",
    "issue_number": 1234,
}
_REQUEST_SCRIPT = (
    Path(__file__).resolve().parents[2] / "scripts/airbyte_mcp_domain_verification.uv"
)
_SHARED_VALIDATION_CASES = json.loads(
    Path(__file__)
    .with_name("fixtures")
    .joinpath("trusted_redirect_uri_validation_cases.json")
    .read_text(encoding="utf-8")
)


def test_default_trusted_redirect_uris_loaded_from_resource() -> None:
    resource = files("airbyte.mcp").joinpath("_data", _RESOURCE_NAME)
    patterns = server._load_trusted_client_redirect_uris(resource)
    assert patterns == server.DEFAULT_ALLOWED_CLIENT_REDIRECT_URIS
    assert patterns
    assert len(set(patterns)) == len(patterns)


def test_packaged_legacy_redirect_uris_are_frozen() -> None:
    resource = files("airbyte.mcp").joinpath("_data", _RESOURCE_NAME)
    legacy = json.loads(resource.read_text(encoding="utf-8"))["legacy"]
    # Deliberately duplicated so changes to the frozen legacy list require a visible test edit.
    assert legacy == [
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
    ]


def test_trusted_redirect_uri_resource_uses_canonical_json() -> None:
    resource = files("airbyte.mcp").joinpath("_data", _RESOURCE_NAME)
    contents = resource.read_text(encoding="utf-8")
    assert contents == json.dumps(json.loads(contents), indent=2) + "\n"


@pytest.mark.parametrize(
    ("uri", "trusted"),
    [
        ("https://claude.ai/api/mcp/auth_callback", True),
        ("http://localhost:8080/cb", True),
        ("https://untrusted.example.com/cb", False),
    ],
)
def test_default_redirect_patterns_preserve_trust_decisions(
    uri: str, trusted: bool
) -> None:
    assert (
        any(
            matches_allowed_pattern(uri, pattern)
            for pattern in server.DEFAULT_ALLOWED_CLIENT_REDIRECT_URIS
        )
        == trusted
    )


@pytest.mark.parametrize("issue_number", [1234, 9_999_999])
def test_load_trusted_redirect_uris_with_request_metadata(
    tmp_path: Path, issue_number: int
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        json.dumps(
            {
                "legacy": ["http://localhost"],
                "verified": [
                    {
                        "uri": "https://example.com/callback",
                        "verified_domain": "example.com",
                        "issue_number": 5678,
                    },
                    {**_VERIFIED_ENTRY, "issue_number": issue_number},
                ],
            },
        ),
        encoding="utf-8",
    )

    assert server._load_trusted_client_redirect_uris(resource) == [
        "http://localhost",
        "https://example.com/callback",
        "https://app.example.com/oauth/callback",
    ]


@pytest.mark.parametrize(
    "contents", ["", '{"legacy": [}'], ids=["empty-file", "malformed"]
)
def test_load_trusted_redirect_uris_rejects_invalid_json(
    tmp_path: Path, contents: str
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(contents, encoding="utf-8")

    with pytest.raises(ValueError, match=_ERROR_PREFIX):
        server._load_trusted_client_redirect_uris(resource)


@pytest.mark.parametrize(
    ("contents", "key"),
    [
        (
            '{"legacy": [], "legacy": ["http://localhost"], "verified": []}',
            "legacy",
        ),
        (
            '{"legacy": [], "verified": [{"uri": "", "uri": "https://example.com/cb", '
            '"verified_domain": "example.com", "issue_number": 1234}]}',
            "uri",
        ),
    ],
)
def test_load_trusted_redirect_uris_rejects_duplicate_json_keys(
    tmp_path: Path, contents: str, key: str
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(contents, encoding="utf-8")

    with pytest.raises(
        ValueError, match=rf"{_ERROR_PREFIX} Duplicate JSON object key: '{key}'"
    ):
        server._load_trusted_client_redirect_uris(resource)


@pytest.mark.parametrize(
    ("document", "reason"),
    [
        pytest.param(
            {"legacy": ["http://localhost"]}, "Field required", id="missing-verified"
        ),
        pytest.param(
            {"verified": [_VERIFIED_ENTRY]}, "Field required", id="missing-legacy"
        ),
        pytest.param(
            {"legacy": [], "verified": []}, "at least one URI", id="empty-lists"
        ),
        pytest.param(
            {"legacy": [_VERIFIED_ENTRY["uri"]], "verified": [_VERIFIED_ENTRY]},
            "Duplicate redirect URI pattern.",
            id="duplicate-across-lists",
        ),
        pytest.param(
            {"legacy": ["http://localhost", "http://localhost"], "verified": []},
            "Duplicate redirect URI pattern.",
            id="duplicate-legacy",
        ),
        pytest.param(
            {"legacy": [], "verified": [_VERIFIED_ENTRY, _VERIFIED_ENTRY]},
            "Duplicate redirect URI pattern.",
            id="duplicate-verified",
        ),
        pytest.param(
            {"legacy": [], "verified": [_VERIFIED_ENTRY], "unexpected": True},
            "Extra inputs are not permitted",
            id="unknown-document-field",
        ),
        pytest.param(
            {"legacy": [], "verified": [{**_VERIFIED_ENTRY, "unexpected": True}]},
            "Extra inputs are not permitted",
            id="unknown-entry-field",
        ),
        pytest.param(
            {
                "legacy": [],
                "verified": [
                    {**_VERIFIED_ENTRY, "uri": "https://example.com/cb#fragment"}
                ],
            },
            "OAuth redirect URIs must not contain a fragment.",
            id="redirect-uri-fragment",
        ),
        pytest.param(
            {
                "legacy": [],
                "verified": [{**_VERIFIED_ENTRY, "uri": "https://user@example.com/cb"}],
            },
            r"HTTP\(S\) redirect URIs must not contain user info",
            id="redirect-uri-user-info",
        ),
        pytest.param(
            {"legacy": [""], "verified": []},
            "Redirect URI must be non-empty and contain no whitespace.",
            id="empty-uri",
        ),
        pytest.param(
            {"legacy": ["https://example.com/cb#fragment"], "verified": []},
            "OAuth redirect URIs must not contain a fragment.",
            id="legacy-redirect-uri-fragment",
        ),
        pytest.param(
            {
                "legacy": [],
                "verified": [{**_VERIFIED_ENTRY, "uri": "https://notexample.com/cb"}],
            },
            "Verified domain must match the URL host or a parent domain.",
            id="not-a-parent-label",
        ),
        pytest.param(
            {"legacy": [], "verified": [{**_VERIFIED_ENTRY, "uri": "custom:/cb"}]},
            "must start with https://",
            id="no-host",
        ),
        pytest.param(
            {
                "legacy": [],
                "verified": [{"uri": _VERIFIED_ENTRY["uri"], "issue_number": 1234}],
            },
            "Field required",
            id="missing-domain",
        ),
        pytest.param(
            {
                "legacy": [],
                "verified": [
                    {"uri": _VERIFIED_ENTRY["uri"], "verified_domain": "example.com"}
                ],
            },
            "Field required",
            id="missing-issue",
        ),
        pytest.param(
            {"legacy": [], "verified": ["http://localhost"]},
            "Input should be a valid dictionary",
            id="verified-string",
        ),
        pytest.param(
            {"legacy": [{"uri": "http://localhost", "legacy": True}], "verified": []},
            "Input should be a valid string",
            id="legacy-object",
        ),
        pytest.param(
            {"legacy": [1], "verified": []},
            "Input should be a valid string",
            id="legacy-integer",
        ),
        pytest.param(
            {"legacy": [], "verified": [{**_VERIFIED_ENTRY, "legacy": True}]},
            "Extra inputs are not permitted",
            id="mixed-entry",
        ),
        pytest.param(
            {"legacy": [], "verified": [{**_VERIFIED_ENTRY, "verified_domain": None}]},
            "Input should be a valid string",
            id="null-domain",
        ),
    ],
)
def test_load_trusted_redirect_uris_rejects_invalid_document(
    tmp_path: Path,
    document: object,
    reason: str,
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(json.dumps(document), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"(?s){_ERROR_PREFIX}.*{reason}"):
        server._load_trusted_client_redirect_uris(resource)


@pytest.mark.parametrize(
    "issue_number", [None, "abc", "1234", False, True, 1234.0, 0, -1234]
)
def test_load_trusted_redirect_uris_requires_a_positive_integer_issue_number(
    tmp_path: Path,
    issue_number: object,
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        json.dumps({
            "legacy": [],
            "verified": [{**_VERIFIED_ENTRY, "issue_number": issue_number}],
        }),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match=rf"(?s){_ERROR_PREFIX}.*issue_number"):
        server._load_trusted_client_redirect_uris(resource)


@pytest.mark.parametrize("issue_number", [10_000_000, 12_345_678_901_234_567_890_123])
def test_load_trusted_redirect_uris_rejects_out_of_range_issue_numbers(
    tmp_path: Path, issue_number: int
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        json.dumps({
            "legacy": [],
            "verified": [{**_VERIFIED_ENTRY, "issue_number": issue_number}],
        }),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match=rf"(?s){_ERROR_PREFIX}.*less than 10000000"):
        server._load_trusted_client_redirect_uris(resource)


_NON_CANONICAL_CALLBACKS = [
    pytest.param(
        "https://app.example.com/c\x00b",
        "must not contain control characters",
        id="control",
    ),
    pytest.param("http://app.example.com/cb", "must start with https://", id="http"),
    pytest.param(
        "https://app.example.com:443/cb", "must not specify a port", id="port"
    ),
    pytest.param(
        "https://app.example.com:/cb", "must not specify a port", id="empty-port"
    ),
    pytest.param(
        "https://app.example.com/cb?a=1", "must not contain a query", id="query"
    ),
    pytest.param(
        "https://app.example.com/cb?", "must not contain a query", id="empty-query"
    ),
    pytest.param("https://app.example.com", "must have a non-root", id="empty-path"),
    pytest.param("https://app.example.com/", "must have a non-root", id="root-path"),
    pytest.param(
        "https://*.example.com/cb",
        "must use a lowercase DNS hostname",
        id="host-pattern",
    ),
    pytest.param(
        "https://app.example.com/cb/*", "must have a non-root", id="path-pattern"
    ),
    pytest.param(
        "https://app.example.com/c[ab]", "must have a non-root", id="bracket-pattern"
    ),
    pytest.param(
        "https://app.example.com/c%62", "must have a non-root", id="encoded-path"
    ),
    pytest.param(
        "https://app.example.com/c/../cb", "dot-only segments", id="dot-segment"
    ),
    pytest.param("https://app.example.com/..", "dot-only segments", id="double-dot"),
    pytest.param("https://app.example.com/...", "dot-only segments", id="triple-dot"),
    pytest.param(
        "https://app.example.com//cb", "empty or dot-only", id="double-leading-slash"
    ),
    pytest.param(
        "https://app.example.com/c//b", "empty or dot-only", id="internal-double-slash"
    ),
    pytest.param(
        "https://app.example.com/cb/", "empty or dot-only", id="trailing-slash"
    ),
    pytest.param(
        "https://127.0.0.1/cb", "must use a lowercase DNS hostname", id="ip-host"
    ),
    pytest.param(
        "https://-app.example.com/cb",
        "must use a lowercase DNS hostname",
        id="dns-label",
    ),
]


@pytest.mark.parametrize(("uri", "reason"), _NON_CANONICAL_CALLBACKS)
def test_verified_redirect_uri_rejects_non_canonical_callbacks(
    tmp_path: Path, uri: str, reason: str
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        json.dumps({"legacy": [], "verified": [{**_VERIFIED_ENTRY, "uri": uri}]}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match=rf"(?s){_ERROR_PREFIX}.*{reason}"):
        server._load_trusted_client_redirect_uris(resource)


@pytest.mark.parametrize(
    "overrides",
    [
        {"uri": "https://App.Example.com/cb"},
        {"verified_domain": "Example.com"},
        {"verified_domain": "com"},
        {"verified_domain": "127.0.0.1"},
    ],
    ids=["upper-host", "upper-domain", "bare-tld", "ip-domain"],
)
def test_verified_redirect_uri_requires_canonical_dns_names(
    tmp_path: Path, overrides: dict[str, str]
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        json.dumps({"legacy": [], "verified": [{**_VERIFIED_ENTRY, **overrides}]}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match=rf"(?s){_ERROR_PREFIX}.*lowercase DNS"):
        server._load_trusted_client_redirect_uris(resource)


@pytest.mark.skipif(
    not _REQUEST_SCRIPT.is_file(), reason="Verification script is on a separate branch"
)
def test_verified_redirect_uri_matches_request_script_contract(tmp_path: Path) -> None:
    with pytest.MonkeyPatch.context() as import_path:
        import_path.syspath_prepend(str(_REQUEST_SCRIPT.parent))
        canonical_uri = runpy.run_path(str(_REQUEST_SCRIPT))["canonical_uri"]
    uri = canonical_uri("https://App.Example.com/oauth/callback", "example.com")
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        json.dumps({"legacy": [], "verified": [{**_VERIFIED_ENTRY, "uri": uri}]}),
        encoding="utf-8",
    )
    assert server._load_trusted_client_redirect_uris(resource) == [uri]
    for rejected_uri, _reason in (case.values for case in _NON_CANONICAL_CALLBACKS):
        with pytest.raises(ValueError):
            canonical_uri(rejected_uri, "example.com")


@pytest.mark.parametrize(
    ("verified", "valid"),
    [
        pytest.param(case["verified"], valid, id=case["id"])
        for group, valid in (
            ("valid_verified_entries", True),
            ("invalid_verified_entries", False),
            ("valid_grouped_lists", True),
            ("invalid_grouped_lists", False),
        )
        for case in _SHARED_VALIDATION_CASES[group]
    ],
)
def test_shared_verified_redirect_validation_cases(
    tmp_path: Path, verified: list[dict[str, object]], valid: bool
) -> None:
    resource = tmp_path / _RESOURCE_NAME
    resource.write_text(
        json.dumps({"legacy": [], "verified": verified}), encoding="utf-8"
    )
    if valid:
        assert server._load_trusted_client_redirect_uris(resource) == [
            entry["uri"] for entry in verified
        ]
    else:
        with pytest.raises(ValueError, match=_ERROR_PREFIX):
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
