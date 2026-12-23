# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for the standalone trusted redirect request script."""

from __future__ import annotations

import argparse
import hashlib
import importlib.machinery
import importlib.util
import json
import ssl
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone, tzinfo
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
with pytest.MonkeyPatch.context() as import_path:
    import_path.syspath_prepend(str(SCRIPT_FILE.parent))
    LOADER.exec_module(verification)
    trusted_list = importlib.import_module("airbyte_mcp_trusted_list")
    recheck_results = importlib.import_module("airbyte_mcp_recheck_results")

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


def test_request_script_exports_canonical_uri_through_runpy(tmp_path: Path) -> None:
    code = "; ".join([
        "import runpy, sys",
        "canonical_uri = runpy.run_path(sys.argv[1])['canonical_uri']",
        "uri = canonical_uri('https://App.Example.com/cb', 'example.com')",
        "assert uri == 'https://app.example.com/cb'",
    ])
    subprocess.run(
        [sys.executable, "-I", "-c", code, str(SCRIPT_FILE)],
        cwd=tmp_path,
        check=True,
        timeout=10,
    )


@pytest.mark.parametrize(
    ("case", "valid"),
    [
        pytest.param(case, valid, id=case["id"])
        for section, valid in (
            ("valid_verified_entries", True),
            ("invalid_verified_entries", False),
        )
        for case in _SHARED_CASES[section]
    ],
)
def test_request_and_trusted_reader_share_callback_rules(
    tmp_path: Path, case: dict, valid: bool
) -> None:
    entry = case["verified"][0]
    path = tmp_path / "list.json"
    path.write_bytes(
        (json.dumps({"legacy": [], "verified": [entry]}, indent=2) + "\n").encode()
    )
    if not valid:
        with pytest.raises(ValueError):
            trusted_list.TrustedList.read(path)
        return
    trusted = trusted_list.TrustedList.read(path)
    assert trusted.groups()[entry["issue_number"]][0].model_dump() == entry


@pytest.mark.parametrize(
    ("case", "valid"),
    [
        pytest.param(case, valid, id=case["id"])
        for section, valid in (
            ("valid_grouped_lists", True),
            ("invalid_grouped_lists", False),
        )
        for case in _SHARED_CASES[section]
    ],
)
def test_recheck_uses_shared_grouped_contract(
    tmp_path: Path, case: dict, valid: bool
) -> None:
    path = tmp_path / "list.json"
    path.write_bytes(json.dumps({"legacy": [], "verified": case["verified"]}).encode())
    groups = trusted_list.TrustedList.read(path).groups()
    accepted = True
    for issue, entries in groups.items():
        try:
            request = verification._listed_request(issue, entries)
        except ValueError:
            accepted = False
        else:
            assert request.uris == tuple(entry.uri for entry in entries)
    assert accepted is valid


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
    trusted_file = tmp_path / "entries.json"
    trusted_file.write_bytes(
        (
            json.dumps({"legacy": [], "verified": json.loads(entries)}, indent=2) + "\n"
        ).encode()
    )
    assert trusted_list.TrustedList.read(trusted_file).groups()[123][0].uri == (
        "https://app.example.com/oauth/Callback"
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


SAMPLE_LEGACY = ["https://*.legacy.test/callback"]
SAMPLE_VERIFIED = [
    {
        "uri": f"https://{host}.example.com/{path}",
        "verified_domain": "example.com",
        "issue_number": issue,
    }
    for host, path, issue in [
        ("good", "cb", 123),
        ("bad", "cb", 123),
        ("good", "other", 124),
    ]
]
SAMPLE_LIST = (
    json.dumps({"legacy": SAMPLE_LEGACY, "verified": SAMPLE_VERIFIED}, indent=2) + "\n"
)


def _history_origin(run_id: int) -> recheck_results.HistoryOrigin:
    return recheck_results.HistoryOrigin(run_id=run_id, run_attempt=1, dry_run=False)


def test_recheck_checks_each_listed_issue_and_retries_failures(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    trusted_file = tmp_path / "trusted.json"
    trusted_file.write_bytes(SAMPLE_LIST.encode())
    results_file = tmp_path / "results.json"
    previous = tmp_path / "previous.json"
    now = datetime.now(tz=timezone.utc)
    trusted = trusted_list.TrustedList.read(trusted_file)
    prior = verification._recheck_action(
        123,
        trusted_list.fingerprint(trusted.groups()[123]),
        ["Prior DNS failure"],
        None,
        now - timedelta(days=7),
    )
    verification._save_recheck_results(
        previous, trusted.digest, {123: prior}, _history_origin(12)
    )
    checked: list[str] = []
    delays: list[int] = []
    monkeypatch.setattr(verification, "_txt_errors", lambda *_: [])
    clock = [0.0]
    monkeypatch.setattr(verification.time, "monotonic", lambda: clock[0])

    def sleep(delay: float) -> None:
        delays.append(delay)
        clock[0] += delay

    monkeypatch.setattr(verification.time, "sleep", sleep)

    def host_error(host: str, *_args: object) -> str | None:
        checked.append(host)
        return "TLS failed" if host == "bad.example.com" else None

    monkeypatch.setattr(verification, "_host_error", host_error)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(SCRIPT_FILE),
            "recheck",
            "--list-file",
            str(trusted_file),
            "--previous-results-file",
            str(previous),
            "--previous-run-created-at",
            (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "--results-file",
            str(results_file),
        ],
    )

    verification.main()

    outcomes = json.loads(results_file.read_text(encoding="utf-8"))["results"]
    assert delays == [30]
    assert sorted(checked) == sorted([
        "good.example.com",
        "bad.example.com",
        "good.example.com",
        "good.example.com",
        "bad.example.com",
    ])
    groups = trusted_list.TrustedList.read(trusted_file).groups()
    outcomes.sort(key=lambda result: result["issue"])
    assert outcomes == [
        {
            "issue": 123,
            "status": "fail",
            "action": "propose-removal",
            "errors": ["TLS failed"],
            "previous_errors": ["Prior DNS failure"],
            "fingerprint": trusted_list.fingerprint(groups[123]),
            "first_failure_at": prior.model_dump(mode="json")["first_failure_at"],
        },
        {
            "issue": 124,
            "status": "pass",
            "action": "none",
            "errors": [],
            "previous_errors": [],
            "fingerprint": trusted_list.fingerprint(groups[124]),
        },
    ]


def test_recheck_without_readable_history_starts_a_new_warning_interval(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    trusted_file = tmp_path / "trusted.json"
    trusted_file.write_bytes(SAMPLE_LIST.encode())
    previous = tmp_path / "previous.json"
    previous.write_text("not JSON")
    results_file = tmp_path / "results.json"
    monkeypatch.setattr(
        verification, "_verify_before", lambda *_: ["Missing DNS proof"]
    )
    monkeypatch.setattr(verification, "RECHECK_RETRY_DELAY", 0)

    verification._recheck_list(
        trusted_file,
        results_file,
        previous,
        _history_origin(13),
        previous_run_created_at=datetime.now(tz=timezone.utc),
    )

    results = json.loads(results_file.read_bytes())["results"]
    assert sorted((row["issue"], row["status"], row["action"]) for row in results) == [
        (123, "fail", "warn"),
        (124, "fail", "warn"),
    ]


def test_recheck_surfaces_invalid_group_without_counting_it_as_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    trusted_file = tmp_path / "trusted.json"
    verified = [
        SAMPLE_VERIFIED[0],
        {**SAMPLE_VERIFIED[1], "verified_domain": "bad.example.com"},
        SAMPLE_VERIFIED[2],
    ]
    trusted_file.write_bytes(
        json.dumps({"legacy": SAMPLE_LEGACY, "verified": verified}).encode()
    )
    results_file = tmp_path / "results.json"
    checked = []

    def verify(request: verification.Request, _deadline: float) -> list[str]:
        checked.append(request.issue)
        return []

    monkeypatch.setattr(verification, "_verify_before", verify)

    verification._recheck_list(trusted_file, results_file)

    assert checked == [124]
    error, passing = sorted(
        json.loads(results_file.read_bytes())["results"], key=lambda row: row["issue"]
    )
    assert (error["issue"], error["status"], error["action"]) == (123, "error", "none")
    assert error["errors"] == ["Each issue must use one valid verification domain."]
    assert error["previous_errors"] == []
    assert passing["status"] == "pass"


def test_recheck_keeps_same_domain_issues_independent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "trusted.json"
    verified = [
        {
            "uri": f"https://host{issue}-{host}.example.com/cb",
            "verified_domain": "example.com",
            "issue_number": issue,
        }
        for issue in (11, 12, 13)
        for host in range(4)
    ]
    path.write_bytes(json.dumps({"legacy": [], "verified": verified}).encode())
    output = tmp_path / "results.json"
    monkeypatch.setattr(
        verification,
        "_verify_before",
        lambda request, _: [] if len(request.uris) == 4 else ["Wrong group"],
    )
    verification._recheck_list(path, output)
    assert sorted(
        (row["issue"], row["status"])
        for row in json.loads(output.read_bytes())["results"]
    ) == [(11, "pass"), (12, "pass"), (13, "pass")]
    remaining = json.loads(trusted_list.TrustedList.read(path).without_issue(12))
    assert remaining["verified"] == [
        row for row in verified if row["issue_number"] != 12
    ]


def test_recheck_orders_unfinished_before_completed_and_rotates() -> None:
    now = datetime(2026, 12, 21, tzinfo=timezone.utc)
    previous = {
        2: verification._recheck_action(2, "a" * 64, [], None, now),
        3: verification._recheck_error(3, "b" * 64),
    }
    issues = [1, 2, 3, 4]
    assert verification._ordered_issues(issues, previous, now)[-1] == 2
    assert verification._ordered_issues(
        issues, previous, now
    ) != verification._ordered_issues(issues, previous, now + timedelta(weeks=1))


def test_shared_redirect_contract_command(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.syspath_prepend(str(SCRIPT_FILE.parent))
    monkeypatch.setattr(
        sys,
        "argv",
        [str(SCRIPT_FILE), "check-contract", "--fixture", str(_SHARED_CASES_PATH)],
    )
    verification.main()
    bad_fixture = tmp_path / "bad.json"
    wrong = {
        **_SHARED_CASES,
        "valid_grouped_lists": [_SHARED_CASES["invalid_grouped_lists"][0]],
    }
    bad_fixture.write_text(json.dumps(wrong))
    sys.argv[-1] = str(bad_fixture)
    with pytest.raises(SystemExit) as error:
        verification.main()
    assert error.value.code == 2


def test_recheck_request_timeouts_advance_failure_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "trusted.json"
    path.write_bytes(
        json.dumps({"legacy": [], "verified": SAMPLE_VERIFIED[:1]}).encode()
    )
    output = tmp_path / "results.json"
    now = datetime(2026, 12, 7, tzinfo=timezone.utc)
    days = [0]

    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            return now + timedelta(days=days[0])

    monkeypatch.setattr(verification, "datetime", Clock)
    clock = [0.0]

    def verify(_request: verification.Request, deadline: float) -> list[str]:
        clock[0] = deadline
        raise verification._DeadlineExceededError()

    def sleep(delay: float) -> None:
        clock[0] += delay

    monkeypatch.setattr(verification.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(verification.time, "sleep", sleep)
    monkeypatch.setattr(verification, "_verify_before", verify)
    verification._recheck_list(path, output, history=_history_origin(21))
    first = json.loads(output.read_bytes())["results"][0]
    assert (first["status"], first["action"]) == ("fail", "warn")
    previous = tmp_path / "previous.json"
    output.rename(previous)
    days[0] = 7
    verification._recheck_list(
        path, output, previous, _history_origin(22), previous_run_created_at=now
    )
    second = json.loads(output.read_bytes())["results"][0]
    assert (second["status"], second["action"]) == ("fail", "propose-removal")
    assert second["first_failure_at"] == first["first_failure_at"]
    output.replace(previous)
    days[0] = 14
    with monkeypatch.context() as budget:
        budget.setattr(verification, "RECHECK_TIMEOUT", 1)
        verification._recheck_list(
            path,
            output,
            previous,
            _history_origin(23),
            previous_run_created_at=now + timedelta(days=7),
        )
    exhausted = json.loads(output.read_bytes())["results"][0]
    assert (exhausted["status"], exhausted["action"]) == ("error", "none")
    assert exhausted["first_failure_at"] == first["first_failure_at"]
    assert exhausted["fingerprint"] == first["fingerprint"]
    assert exhausted["previous_errors"] == first["errors"]
    exhausted_history = output.rename(tmp_path / "exhausted.json")
    days[0] = 21
    verification._recheck_list(
        path,
        output,
        exhausted_history,
        _history_origin(24),
        previous_run_created_at=now + timedelta(days=14),
    )
    retried = json.loads(output.read_bytes())["results"][0]
    assert (retried["status"], retried["action"]) == ("fail", "propose-removal")
    assert retried["first_failure_at"] == first["first_failure_at"]
    assert retried["previous_errors"] == first["errors"]


@pytest.mark.parametrize(("budget", "attempts"), [(100, 1), (130, 2)])
def test_recheck_keeps_first_failure_when_budget_prevents_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, budget: int, attempts: int
) -> None:
    trusted = tmp_path / "trusted.json"
    trusted.write_text(json.dumps({"legacy": [], "verified": SAMPLE_VERIFIED[:1]}))
    clock = 0.0
    deadlines: list[float] = []
    start = datetime(2026, 12, 7, tzinfo=timezone.utc)
    now = start

    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            return now

    def verify(_request: verification.Request, deadline: float) -> list[str]:
        nonlocal clock
        deadlines.append(deadline)
        clock = deadline
        raise verification._DeadlineExceededError

    def sleep(delay: float) -> None:
        nonlocal clock
        clock += delay

    monkeypatch.setattr(verification, "datetime", Clock)
    monkeypatch.setattr(verification, "RECHECK_TIMEOUT", budget)
    monkeypatch.setattr(verification, "_verify_before", verify)
    monkeypatch.setattr(verification.time, "monotonic", lambda: clock)
    monkeypatch.setattr(verification.time, "sleep", sleep)
    previous = tmp_path / "previous.json"
    verification._recheck_list(trusted, previous, history=_history_origin(1))
    [first] = json.loads(previous.read_bytes())["results"]
    assert (first["status"], first["action"]) == ("fail", "warn")
    assert len(deadlines) == attempts

    for age, expected in [(5, "none"), (10, "propose-removal"), (11, "warn")]:
        now = start + timedelta(days=age)
        output = tmp_path / "results.json"
        verification._recheck_list(
            trusted, output, previous, previous_run_created_at=start
        )
        [result] = json.loads(output.read_bytes())["results"]
        assert (result["status"], result["action"]) == ("fail", expected)
        assert (result["first_failure_at"] == first["first_failure_at"]) == (age <= 10)


@pytest.mark.parametrize("changed_fingerprint", [False, True])
def test_interrupted_recheck_checkpoints_unchecked_issue_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, changed_fingerprint: bool
) -> None:
    trusted = tmp_path / "trusted.json"
    trusted.write_text(json.dumps({"legacy": [], "verified": SAMPLE_VERIFIED[:1]}))
    previous = tmp_path / "previous.json"
    output = tmp_path / "results.json"
    monkeypatch.setattr(verification, "RECHECK_RETRY_DELAY", 0)
    errors = ["Missing DNS proof"]
    monkeypatch.setattr(verification, "_verify_before", lambda *_: errors)
    verification._recheck_list(trusted, previous, history=_history_origin(1))
    [first] = json.loads(previous.read_bytes())["results"]
    if changed_fingerprint:
        trusted.write_text(json.dumps({"legacy": [], "verified": SAMPLE_VERIFIED[:2]}))

    def interrupted(*_: object) -> list[str]:
        raise KeyboardInterrupt

    monkeypatch.setattr(verification, "_verify_before", interrupted)
    with pytest.raises(KeyboardInterrupt):
        verification._recheck_list(
            trusted,
            output,
            previous,
            _history_origin(2),
            previous_run_created_at=datetime.now(tz=timezone.utc),
        )
    [unfinished] = json.loads(output.read_bytes())["results"]
    assert (unfinished["status"], unfinished["action"]) == ("error", "none")
    if changed_fingerprint:
        assert "first_failure_at" not in unfinished
        assert unfinished["previous_errors"] == []
    else:
        assert unfinished["first_failure_at"] == first["first_failure_at"]
        assert unfinished["previous_errors"] == errors


@pytest.mark.parametrize(
    ("failed_now", "days_ago", "expected_action"),
    [
        (False, None, "none"),
        (True, None, "warn"),
        (True, 6, "propose-removal"),
        (True, 5, "none"),
        (False, 5, "recover"),
    ],
)
def test_recheck_state_matrix(
    failed_now: bool, days_ago: int | None, expected_action: str
) -> None:
    now = datetime(2026, 12, 21, 14, tzinfo=timezone.utc)
    previous = (
        None
        if days_ago is None
        else verification._recheck_action(
            123, "a" * 64, ["Prior failure"], None, now - timedelta(days=days_ago)
        )
    )
    errors = ["Current failure"] if failed_now else []
    assert (
        verification._recheck_action(123, "a" * 64, errors, previous, now).action
        == expected_action
    )


def test_weekly_rechecks_carry_artifact_state_even_with_2000_new_comments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    start = datetime(2026, 12, 7, tzinfo=timezone.utc)
    day = 0
    errors = ["Missing DNS proof"]

    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            return start + timedelta(days=day)

    trusted = tmp_path / "trusted.json"
    trusted.write_text(json.dumps({"legacy": [], "verified": SAMPLE_VERIFIED[:1]}))
    history: Path | None = None
    history_day = 0
    monkeypatch.setattr(verification, "datetime", Clock)
    monkeypatch.setattr(verification, "_verify_before", lambda *_: errors)
    monkeypatch.setattr(verification, "RECHECK_RETRY_DELAY", 0)

    def run(expected: str) -> dict[str, str]:
        nonlocal history, history_day
        results = tmp_path / f"results-{day}.json"
        verification._recheck_list(
            trusted,
            results,
            history,
            _history_origin(100 + day),
            previous_run_created_at=start + timedelta(days=history_day),
        )
        history = results
        history_day = day
        [row] = json.loads(results.read_bytes())["results"]
        assert row["action"] == expected
        return row

    first = run("warn")
    (tmp_path / "123.json").write_text(
        json.dumps({"comments": [{"body": "Unrelated"}] * 2000})
    )
    day = 5
    assert run("none")["first_failure_at"] == first["first_failure_at"]
    day = 7
    assert run("propose-removal")["first_failure_at"] == first["first_failure_at"]
    day = 14
    assert history is not None
    history.unlink()
    restarted = run("warn")
    assert restarted["first_failure_at"] != first["first_failure_at"]
    day = 19
    assert run("none")["first_failure_at"] == restarted["first_failure_at"]
    day = 21
    assert run("propose-removal")["first_failure_at"] == restarted["first_failure_at"]
    errors = []
    day = 28
    assert "first_failure_at" not in run("recover")
    errors = ["Missing DNS proof"]
    day = 35
    assert run("warn")["first_failure_at"] != restarted["first_failure_at"]
    trusted.write_text(json.dumps({"legacy": [], "verified": SAMPLE_VERIFIED[:2]}))
    day = 42
    assert run("warn")["first_failure_at"] != first["first_failure_at"]


@pytest.mark.parametrize(
    "origin", ["valid", "dry", "wrong-run", "wrong-attempt", "legacy"]
)
def test_history_validation_binds_artifact_to_non_dry_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, origin: str
) -> None:
    artifact = tmp_path / "results.json"
    data: dict[str, object] = {"list_sha256": "a" * 64, "results": []}
    if origin != "legacy":
        data["history"] = {
            "run_id": 2 if origin == "wrong-run" else 1,
            "run_attempt": 2 if origin == "wrong-attempt" else 1,
            "dry_run": origin == "dry",
        }
    artifact.write_text(json.dumps(data))
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(SCRIPT_FILE),
            "validate-recheck-history",
            "--results-file",
            str(artifact),
            "--run-id",
            "1",
            "--run-attempt",
            "1",
            "--run-created-at",
            datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        ],
    )
    if origin == "valid":
        verification.main()
    else:
        with pytest.raises(SystemExit) as error:
            verification.main()
        assert error.value.code == 2


def test_remove_deletes_only_target_issue_lines(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    trusted_file = tmp_path / "trusted.json"
    trusted_file.write_bytes(SAMPLE_LIST.encode())
    assert (
        trusted_list.TrustedList.read(trusted_file).without_issue(999)
        == SAMPLE_LIST.encode()
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(SCRIPT_FILE),
            "remove",
            "--list-file",
            str(trusted_file),
            "--issue",
            "123",
        ],
    )

    verification.main()

    expected = (
        json.dumps(
            {"legacy": SAMPLE_LEGACY, "verified": [SAMPLE_VERIFIED[-1]]}, indent=2
        )
        + "\n"
    )
    assert trusted_file.read_bytes() == expected.encode()


def test_list_issues_skips_legacy_entries_and_duplicates(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    trusted_file = tmp_path / "trusted.json"
    trusted_file.write_bytes(SAMPLE_LIST.encode())
    monkeypatch.setattr(
        sys, "argv", [str(SCRIPT_FILE), "list-issues", "--list-file", str(trusted_file)]
    )

    verification.main()

    assert capsys.readouterr().out == "123\n124\n"
