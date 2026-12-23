# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for the standalone trusted redirect request script."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import argparse
import hashlib
import json
import ssl
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

try:
    import dns.exception
    import dns.flags
    import dns.message
    import dns.name
    import dns.rrset
except ModuleNotFoundError:
    if sys.version_info >= (3, 11):
        raise
    pytest.skip(
        "The verification script requires Python 3.11 or newer.",
        allow_module_level=True,
    )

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
    "Domain to verify": "example.com",
    "Redirect URIs": "https://APP.Example.com/oauth/Callback\nhttps://app.example.com/oauth/Callback",
    "Public documentation link": "https://docs.example.com/mcp",
}

_SHARED_CASES_PATH = (
    Path(__file__).with_name("fixtures") / "trusted_redirect_uri_validation_cases.json"
)
_SHARED_CASES = json.loads(_SHARED_CASES_PATH.read_bytes())


def test_shared_redirect_contract_fixture_hash() -> None:
    assert hashlib.sha256(
        _SHARED_CASES_PATH.read_bytes().replace(b"\r\n", b"\n")
    ).hexdigest() == (
        "97b87609d8913d97b9b44272a7c13b0f80a32affce6312ae1ee0b08a19c2209c"
    )


@pytest.mark.parametrize(
    ("entry", "valid"),
    [
        pytest.param(case["verified"][0], valid, id=case["id"])
        for section, valid in (
            ("valid_verified_entries", True),
            ("invalid_verified_entries", False),
        )
        for case in _SHARED_CASES[section]
    ],
)
def test_request_matches_shared_redirect_contract(entry: dict, valid: bool) -> None:
    uri, domain, issue = (
        entry[key] for key in ("uri", "verified_domain", "issue_number")
    )
    try:
        canonical = verification.canonical_uri(uri, domain)
        checked_issue = verification._positive_issue(str(issue))
    except (ValueError, argparse.ArgumentTypeError):
        accepted = False
    else:
        accepted = canonical == uri and type(issue) is int and checked_issue == issue
    assert accepted is valid
    if valid:
        request = verification.Request(issue, domain, (uri,))
        comment = verification._verified_comment(request, "a" * 64)
        assert json.loads(comment.split("```json\n")[1].split("\n```")[0]) == [entry]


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
    assert "It is not bound to the redirect URL list." in comment


@pytest.mark.parametrize(
    "case", ["valid", "altered", "duplicate-uri", "existing-issue", "too-many-hosts"]
)
def test_prepare_listing_revalidates_artifact_and_list(
    case: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(SCRIPT_FILE.parent))
    body = tmp_path / "body.md"
    body.write_text(_body(VALID_FORM), encoding="utf-8", newline="\r\n")
    request, _ = verification.check(body.read_bytes().decode("utf-8"), 123)
    assert request is not None
    expected = verification._verified_entries(request)
    entries = tmp_path / "entries.json"
    comment = tmp_path / "comment.md"
    args = argparse.Namespace(
        command="verify",
        body_file=body,
        issue_number=123,
        entries_file=entries,
        comment_file=comment,
        list_file=tmp_path / "list.json",
    )
    monkeypatch.setattr(verification, "verify", lambda request: [])
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    verification._run_request(args)
    assert entries.read_bytes() == expected.encode("utf-8")
    if case == "altered":
        entries.write_bytes(
            expected.replace(
                '"issue_number": 123', '"issue_number": 123, "issue_number": 123'
            ).encode("utf-8")
        )
    legacy = [
        request.uris[0] if case == "duplicate-uri" else "http://localhost/callback"
    ]
    current = json.loads(expected) if case == "existing-issue" else []
    if case == "too-many-hosts":
        current = [
            {
                "uri": f"https://app{i}.example.com/callback",
                "verified_domain": "example.com",
                "issue_number": 99,
            }
            for i in range(6)
        ]
    listing = args.list_file
    original = json.dumps({"legacy": legacy, "verified": current})
    listing.write_text(original, encoding="utf-8")
    if case != "valid":
        with pytest.raises(ValueError):
            verification._prepare_addition(args)
        assert listing.read_text(encoding="utf-8") == original
        return

    verification._prepare_addition(args)
    assert json.loads(listing.read_text(encoding="utf-8")) == {
        "legacy": legacy,
        "verified": json.loads(expected),
    }
    assert comment.read_text(encoding="utf-8") == verification._verified_comment(
        request, hashlib.sha256(body.read_bytes()).hexdigest()
    )


def test_missing_section() -> None:
    fields = {
        label: value for label, value in VALID_FORM.items() if label != "Redirect URIs"
    }
    request, errors = verification.check(_body(fields), 123)

    assert request is None
    assert len(errors) == 1
    assert errors[0].startswith("**Redirect URIs:**")


def test_comma_separated_redirect_uris_report_line_number() -> None:
    fields = {
        **VALID_FORM,
        "Redirect URIs": "https://example.com/cb\nhttps://example.com/a, https://example.com/b",
    }

    request, errors = verification.check(_body(fields), 123)

    assert request is None
    assert errors == [
        "**Redirect URIs (line 2):** Enter one URL per line, without commas."
    ]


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
    assert len(errors) == len(verification.FORM_FIELDS)


@pytest.mark.parametrize(
    "field", ["Company or app name", "Domain to verify", "Public documentation link"]
)
@pytest.mark.parametrize("line_break", ["\n", "\r\n", "\r"])
def test_single_line_fields_reject_line_breaks(field: str, line_break: str) -> None:
    body = _body({**VALID_FORM, field: f"{VALID_FORM[field]}{line_break}More text"})

    request, errors = verification.check(body, 123)

    assert request is None
    assert errors == [f"**{field}:** Enter the value on one line."]


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ("Introduction\n" + _body(VALID_FORM), "Remove text before the first heading"),
        (_body(VALID_FORM) + "\n### Other\n\nText", "Keep only the headings"),
        (_body(VALID_FORM) + "\n<!-- text -->", "Remove HTML"),
        (_body(VALID_FORM) + "\n<div>text</div>", "Remove HTML"),
    ],
)
def test_form_rejects_unexpected_markup(body: str, message: str) -> None:
    request, errors = verification.check(body, 123)

    assert request is None
    assert message in errors[0]


def test_redirect_uri_feedback_is_bounded() -> None:
    fields = {**VALID_FORM, "Redirect URIs": "invalid URL\n" * 2000}

    request, errors = verification.check(_body(fields), 123)

    assert request is None
    assert len(errors) == verification.MAX_DISPLAYED_URI_ERRORS + 1
    assert "remaining URLs" in errors[-1]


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
        ("https://app.example.com/cb/...", "segments"),
        ("https://app.example.com/cb//next", "segments"),
        ("https://app.example.com/cb/", "segments"),
        ("https://app.example.com/" + "x" * 2048, "2048 characters"),
    ],
)
def test_uri_rejections(uri: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        verification.canonical_uri(uri, "example.com")


@pytest.mark.parametrize("path", ["/cb", "/CB", "/a-_.~/cb"])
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
                "Redirect URIs": "https://xn--bcher-kva.example/cb",
            },
        ),
        123,
    )

    assert not errors
    assert request is not None
    assert request.domain == "xn--bcher-kva.example"


@pytest.mark.parametrize(
    "link",
    [
        "http://example.com/mcp",
        "https://localhost/mcp",
        "https://a.localhost/mcp",
        "https://127.0.0.1/mcp",
        "https://127.0x1/mcp",
        "https://[::1]/mcp",
        "https://user:password@example.com/mcp",
        "https://@example.com/mcp",
        "https://example.com:443/mcp",
        "https://example.com:/mcp",
    ],
)
def test_documentation_link_requires_public_https_hostname(link: str) -> None:
    request, errors = verification.check(
        _body({**VALID_FORM, "Public documentation link": link}),
        123,
    )

    assert request is None
    assert errors[0].startswith("**Public documentation link:**")


@pytest.mark.parametrize(
    "domain", ["127.1", "0177.00.00.01", "127.0x1", "127.0x", "name.09"]
)
def test_numeric_last_label_rejected_for_callback_and_domain(domain: str) -> None:
    assert not verification._is_hostname(domain)
    with pytest.raises(ValueError, match="hostname"):
        verification.canonical_uri(f"https://{domain}/cb", domain)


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


@pytest.fixture
def request_data() -> verification.Request:
    return verification.Request(123, "example.com", ("https://app.example.com/cb",))


def test_verify_comment_binds_json_entry_to_checked_body(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    body = _body(VALID_FORM).replace("\n", "\r\n").encode()
    body_file = tmp_path / "body.md"
    comment_file = tmp_path / "comment.md"
    body_file.write_bytes(body)
    monkeypatch.setattr(verification, "verify", lambda _: [])
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(SCRIPT_FILE),
            "verify",
            "--issue-number",
            "123",
            "--body-file",
            str(body_file),
            "--comment-file",
            str(comment_file),
        ],
    )

    verification.main()

    comment = comment_file.read_text(encoding="utf-8")
    assert hashlib.sha256(body).hexdigest() in comment
    assert "Verified domain: `example.com`" in comment
    entries = comment.split("```json\n", 1)[1].split("\n```", 1)[0]
    assert entries == json.dumps(
        [
            {
                "uri": "https://app.example.com/oauth/Callback",
                "verified_domain": "example.com",
                "issue_number": 123,
            }
        ],
        indent=2,
    )


def test_public_resolver_uses_tcp(monkeypatch: pytest.MonkeyPatch) -> None:
    def resolve(*_args: object, tcp: bool, **_kwargs: object) -> None:
        assert tcp

    monkeypatch.setattr(dns.resolver.Resolver, "resolve", resolve)
    resolver = verification._PublicResolver(
        time.monotonic() + verification.REQUEST_TIMEOUT
    )
    resolver.resolve("example.com", "NS", tcp=False)


@pytest.mark.parametrize(
    ("outcome", "passes"),
    [
        ("all match", True),
        ("missing", False),
        ("timeout", False),
        ("split strings", True),
        ("multiple records", True),
        ("wrong issue", False),
        ("cname", False),
        ("not authoritative", False),
        ("non-public server", False),
        ("tcp fallback", True),
        ("tcp disconnect", False),
    ],
)
def test_authoritative_txt(
    monkeypatch: pytest.MonkeyPatch,
    request_data: verification.Request,
    outcome: str,
    passes: bool,
) -> None:
    calls: list[str] = []
    servers = ("ns1.example.com.", "ns2.example.com.")
    addresses = {
        servers[0]: ("1.1.1.1",),
        servers[1]: ("127.0.0.1", "8.8.8.8")
        if outcome == "non-public server"
        else ("8.8.8.8",),
    }
    monkeypatch.setattr(verification, "_nameservers", lambda *_: servers)
    monkeypatch.setattr(verification, "_addresses", lambda host, *_: addresses[host])

    def txt_answer(query: dns.message.Message, address: str) -> dns.message.Message:
        response = dns.message.make_response(query)
        response.flags |= dns.flags.AA
        name = query.question[0].name
        value = [f'"{request_data.record_value}"']
        if address == "8.8.8.8":
            if outcome == "missing":
                return response
            if outcome == "timeout":
                raise dns.exception.Timeout
            if outcome == "split strings":
                value = ['"https://github.com/airbytehq/PyAirbyte/issues/" "123"']
            if outcome == "multiple records":
                value += ['"another record"']
            if outcome == "wrong issue":
                value = ['"https://github.com/airbytehq/PyAirbyte/issues/124"']
            if outcome == "cname":
                response.answer.append(
                    dns.rrset.from_text(name, 60, "IN", "CNAME", "proof.test.")
                )
                name = dns.name.from_text("proof.test.")
            if outcome == "not authoritative":
                response.flags &= ~dns.flags.AA
        response.answer.append(dns.rrset.from_text(name, 60, "IN", "TXT", *value))
        return response

    def udp(
        query: dns.message.Message,
        address: str,
        *,
        timeout: float,
        raise_on_truncation: bool,
    ) -> dns.message.Message:
        assert query.flags & dns.flags.RD == 0
        assert 0 < timeout <= verification.DNS_TIMEOUT
        assert raise_on_truncation
        calls.append(address)
        if address == "8.8.8.8" and outcome in {"tcp fallback", "tcp disconnect"}:
            raise dns.message.Truncated
        return txt_answer(query, address)

    def tcp(
        query: dns.message.Message, address: str, *, timeout: float
    ) -> dns.message.Message:
        assert outcome in {"tcp fallback", "tcp disconnect"}
        assert address == "8.8.8.8"
        assert 0 < timeout <= verification.DNS_TIMEOUT
        if outcome == "tcp disconnect":
            raise EOFError
        return txt_answer(query, address)

    monkeypatch.setattr(verification.dns.query, "udp", udp)
    monkeypatch.setattr(verification.dns.query, "tcp", tcp)
    deadline = time.monotonic() + verification.REQUEST_TIMEOUT
    errors = verification._txt_errors(
        request_data, verification._PublicResolver(deadline), deadline
    )

    assert (not errors) is passes
    if errors:
        assert "ns2.example.com" in errors[0]
    if outcome == "timeout":
        assert calls.count("8.8.8.8") == verification.DNS_ATTEMPTS
    if outcome == "non-public server":
        assert calls == ["1.1.1.1"]


def test_nameserver_limits(
    monkeypatch: pytest.MonkeyPatch, request_data: verification.Request
) -> None:
    checked_names: list[str] = []
    checked_addresses: list[str] = []
    deadline = time.monotonic() + verification.REQUEST_TIMEOUT
    resolver = verification._PublicResolver(deadline)
    names = [f"ns{index:02d}.example.com." for index in reversed(range(10))]
    zone = dns.name.from_text("example.com.")

    def resolve(qname: dns.name.Name, rdtype: str) -> list[SimpleNamespace]:
        assert qname == zone
        assert rdtype == "NS"
        return [SimpleNamespace(target=dns.name.from_text(name)) for name in names]

    def addresses(
        host: str, _kind: str, _resolver: verification._PublicResolver
    ) -> tuple[str, ...]:
        checked_names.append(host)
        return ("1.1.1.1", "8.8.4.4", "8.8.8.8")

    def txt(_name: str, address: str, _deadline: float) -> tuple[bytes, ...]:
        checked_addresses.append(address)
        return ()

    monkeypatch.setattr(
        verification.dns.resolver, "zone_for_name", lambda *_, **__: zone
    )
    monkeypatch.setattr(resolver, "resolve", resolve)
    monkeypatch.setattr(verification, "_addresses", addresses)
    monkeypatch.setattr(verification, "_authoritative_txt", txt)

    assert len(verification._txt_errors(request_data, resolver, deadline)) == 8
    assert checked_names == sorted(names)[:8]
    assert checked_addresses == ["1.1.1.1", "8.8.4.4"] * 8


@pytest.mark.parametrize(
    ("ipv4", "ipv6", "tls_error", "reason"),
    [
        (("8.8.8.8", "1.1.1.1"), ("2001:4860:4860::8888",), None, None),
        (("10.0.0.1",), (), None, "non-public"),
        (("8.8.8.8", "169.254.169.254"), (), None, "non-public"),
        (("8.8.8.8",), ("::1",), None, "non-public"),
        (("224.0.0.1",), (), None, "non-public"),
        ((), ("2001:4860:4860::8888",), None, "No IPv4 address"),
        (
            ("8.8.8.8",),
            tuple(f"2600::{index}" for index in range(8)),
            None,
            "8 addresses",
        ),
        (
            tuple(f"8.8.8.{index}" for index in range(1, 6)),
            (),
            None,
            "4 IPv4 addresses",
        ),
        (("8.8.8.8",), (), "connection", "handshake failed"),
        (("8.8.8.8",), (), "mismatch", "does not match"),
        (("8.8.8.8",), (), "expired", "has expired"),
    ],
)
def test_hosts(
    monkeypatch: pytest.MonkeyPatch,
    request_data: verification.Request,
    ipv4: tuple[str, ...],
    ipv6: tuple[str, ...],
    tls_error: str | None,
    reason: str | None,
) -> None:
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(verification, "_txt_errors", lambda *_: [])
    monkeypatch.setattr(
        verification,
        "_addresses",
        lambda _host, kind, _resolver: ipv4 if kind == "A" else ipv6,
    )

    def handshake(host: str, address: str, _deadline: float) -> None:
        calls.append((host, address))
        if tls_error == "connection":
            raise ConnectionError
        if tls_error:
            error = ssl.SSLCertVerificationError()
            error.verify_code = 10 if tls_error == "expired" else 62
            raise error

    monkeypatch.setattr(verification, "_tls_handshake", handshake)
    errors = verification.verify(request_data)

    if reason is None:
        assert errors == []
        assert calls == [("app.example.com", address) for address in ipv4]
    else:
        assert reason in errors[0]
        assert bool(calls) is bool(tls_error)


@pytest.mark.parametrize("deadline_exceeded", [False, True])
def test_verify_stops_before_host_lookup_on_txt_failure(
    monkeypatch: pytest.MonkeyPatch,
    request_data: verification.Request,
    deadline_exceeded: bool,
) -> None:
    def txt_failure(*_args: object) -> list[str]:
        if deadline_exceeded:
            raise verification._DeadlineExceededError
        return ["TXT record not found"]

    def unexpected(*_args: object) -> None:
        pytest.fail("Must not look up redirect hosts when DNS proof failed")

    monkeypatch.setattr(verification, "_txt_errors", txt_failure)
    monkeypatch.setattr(verification, "_host_error", unexpected)
    expected = (
        "Verification did not finish within 90 seconds."
        if deadline_exceeded
        else "TXT record not found"
    )
    assert verification.verify(request_data) == [expected]
