# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for the standalone trusted redirect request script."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPT_FILE = (
    Path(__file__).resolve().parents[2]
    / "scripts"
    / "airbyte_mcp_domain_verification.uv"
)
LOADER = importlib.machinery.SourceFileLoader(
    "airbyte_mcp_domain_verification", str(SCRIPT_FILE)
)
SPEC = importlib.util.spec_from_file_location(LOADER.name, SCRIPT_FILE, loader=LOADER)
assert SPEC is not None
verification = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = verification
LOADER.exec_module(verification)

VALID_FORM = {
    "Company or app name": "Example App",
    "Contact email": "owner@contact.example.com",
    "Domain to verify": "example.com",
    "Redirect URIs": "https://APP.Example.com/oauth/Callback\nhttps://app.example.com/oauth/Callback",
    "Public documentation link": "https://docs.example.com/mcp",
    "Company links": "https://example.com\nhttps://example.com/about",
}


def _body(fields: dict[str, str]) -> str:
    return "\n\n".join(f"### {label}\n\n{value}" for label, value in fields.items())


def test_complete_form() -> None:
    request, errors = verification.check(_body(VALID_FORM), 123)

    assert not errors
    assert request is not None
    assert request.uris == ("https://app.example.com/oauth/Callback",)
    comment = verification.pending_comment(request)
    assert "_airbyte-mcp.example.com" in comment
    assert "https://github.com/airbytehq/PyAirbyte/issues/123" in comment
    assert "Comment `/verify` when the record is live" in comment
    assert "owner@contact.example.com" not in comment


def test_missing_section() -> None:
    fields = {
        label: value for label, value in VALID_FORM.items() if label != "Redirect URIs"
    }
    request, errors = verification.check(_body(fields), 123)

    assert request is None
    assert len(errors) == 1
    assert errors[0].startswith("**Redirect URIs:**")


@pytest.mark.parametrize("value", ["", "   ", "_No response_"])
def test_required_field_has_no_response(value: str) -> None:
    request, errors = verification.check(
        _body({**VALID_FORM, "Company or app name": value}), 123
    )

    assert request is None
    assert errors == ["**Company or app name:** Fill in this required field."]


def test_blank_issue() -> None:
    request, errors = verification.check("", 123)

    assert request is None
    assert len(errors) == len(VALID_FORM)


@pytest.mark.parametrize(
    ("uri", "message"),
    [
        ("http://app.example.com/cb", "Start"),
        ("HTTPS://app.example.com/cb", "Start"),
        ("https://app.example.com", "callback path"),
        ("https://app.example.com/", "callback path"),
        ("https://app.example.com/cb?x=1", "Remove"),
        ("https://app.example.com/c[ab]", "Remove"),
        ("https://app.example.com/cb#x", "Remove"),
        ("https://app.example.com:443/cb", "port"),
        ("https://app.example.com:*/cb", "Remove"),
        ("https://*.example.com/cb", "Remove"),
        ("https://user@app.example.com/cb", "Remove"),
        ("https://app.example.com/cb\\", "Remove"),
        ("https://app.example.com/cb ", "Remove"),
        ("https://app.example.com/cb\x00", "Remove"),
        ("https://notexample.com/cb", "hostname"),
        ("https://example.com.evil.test/cb", "hostname"),
        ("https://127.0.0.1/cb", "hostname"),
        ("https://[::1]/cb", "Remove"),
        ("https://app.example.com/cb!x", "only letters"),
        ("https://app.example.com/cb%2fx", "only letters"),
        ("https://app.example.com/./cb", "segments"),
        ("https://app.example.com/cb/..", "segments"),
        ("https://app.example.com/" + "x" * 2048, "2048 characters"),
    ],
)
def test_uri_rejections(uri: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        verification.canonical_uri(uri, "example.com")


@pytest.mark.parametrize("path", ["/cb", "/cb/", "/CB", "/a-_.~/cb"])
def test_exact_uri_preserves_path(path: str) -> None:
    assert (
        verification.canonical_uri(f"https://APP.Example.COM{path}", "example.com")
        == f"https://app.example.com{path}"
    )


@pytest.mark.parametrize(
    ("uris", "message"),
    [
        ("\n".join(f"https://example.com/{i}" for i in range(11)), "at most 10"),
        ("\n".join(f"https://host{i}.example.com/cb" for i in range(6)), "at most 5"),
    ],
)
def test_uri_limits(uris: str, message: str) -> None:
    request, errors = verification.check(
        _body({**VALID_FORM, "Redirect URIs": uris}), 123
    )

    assert request is None
    assert message in errors[0]


def test_invalid_uri_comment_does_not_echo_rejected_line() -> None:
    rejected = "https://app.example.com/cb?private-data"
    request, errors = verification.check(
        _body({
            **VALID_FORM,
            "Redirect URIs": f"https://app.example.com/cb\n{rejected}",
        }),
        123,
    )

    assert request is None
    comment = verification.invalid_comment(errors)
    assert "Redirect URIs (line 2)" in comment
    assert "private-data" not in comment


@pytest.mark.parametrize(
    "domain",
    [
        "Example.com",
        "https://example.com",
        "example.com/path",
        "example.com:443",
        "example.com.",
        "_example.com",
        "example",
        "127.0.0.1",
        "::1",
        "exämple.com",
    ],
)
def test_invalid_domain(domain: str) -> None:
    request, errors = verification.check(
        _body({**VALID_FORM, "Domain to verify": domain}), 123
    )

    assert request is None
    assert errors[0].startswith("**Domain to verify:**")


def test_idn_domain_uses_ascii_form() -> None:
    request, errors = verification.check(
        _body(
            {
                **VALID_FORM,
                "Domain to verify": "xn--bcher-kva.example",
                "Contact email": "owner@xn--bcher-kva.example",
                "Redirect URIs": "https://xn--bcher-kva.example/cb",
            },
        ),
        123,
    )

    assert not errors
    assert request is not None
    assert request.domain == "xn--bcher-kva.example"


@pytest.mark.parametrize("email", ["owner@example.com", "owner@CONTACT.EXAMPLE.COM"])
def test_valid_email(email: str) -> None:
    request, errors = verification.check(
        _body({**VALID_FORM, "Contact email": email}), 123
    )

    assert not errors
    assert request is not None


@pytest.mark.parametrize(
    "email",
    [
        "example.com",
        "@example.com",
        "a..b@example.com",
        "a@notexample.com",
        "a@example.com.evil.test",
    ],
)
def test_invalid_email(email: str) -> None:
    request, errors = verification.check(
        _body({**VALID_FORM, "Contact email": email}), 123
    )

    assert request is None
    assert errors[0].startswith("**Contact email:**")


@pytest.mark.parametrize("field", ["Public documentation link", "Company links"])
def test_links_require_https(field: str) -> None:
    request, errors = verification.check(
        _body({**VALID_FORM, field: "http://example.com/mcp"}), 123
    )

    assert request is None
    assert errors[0].startswith(f"**{field}:**")


def test_check_writes_file_and_github_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    body_file, comment_file, output_file = (
        tmp_path / name for name in ("body", "comment", "output")
    )
    body_file.write_text(_body(VALID_FORM), encoding="utf-8")
    monkeypatch.setenv("GITHUB_OUTPUT", str(output_file))
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(SCRIPT_FILE),
            "check",
            "--issue-number",
            "123",
            "--body-file",
            str(body_file),
            "--comment-file",
            str(comment_file),
        ],
    )

    verification.main()

    assert "Add a DNS record" in comment_file.read_text(encoding="utf-8")
    assert output_file.read_text(encoding="utf-8") == "result=pending\n"
