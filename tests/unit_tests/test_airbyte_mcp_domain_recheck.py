# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for weekly reporting and removal orchestration."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
LOADER = importlib.machinery.SourceFileLoader(
    "airbyte_mcp_domain_recheck", str(SCRIPTS / "airbyte_mcp_domain_recheck.uv")
)
SPEC = importlib.util.spec_from_file_location(
    LOADER.name, SCRIPTS / "airbyte_mcp_domain_recheck.uv", loader=LOADER
)
assert SPEC is not None
reporter = importlib.util.module_from_spec(SPEC)
with pytest.MonkeyPatch.context() as import_path:
    import_path.syspath_prepend(str(SCRIPTS))
    import_path.setitem(sys.modules, SPEC.name, reporter)
    LOADER.exec_module(reporter)


def test_prepare_attempts_every_removal_before_failing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    path = tmp_path / "list.json"
    path.write_text(json.dumps({"legacy": ["https://example.com/cb"], "verified": []}))
    rows = [
        reporter._Result(
            issue=issue,
            status="fail",
            action="propose-removal",
            errors=["Failed"],
            previous_errors=["Failed last week"],
            fingerprint="a" * 64,
        )
        for issue in (123, 124)
    ]
    results = reporter._Results(list_sha256="a" * 64, results=rows)

    def prepare(issue: int, _trusted: object, stage: Path, *_args: str) -> None:
        if issue == 123:
            raise subprocess.CalledProcessError(1, "git")
        (stage / f"{issue}.commit").write_text("abc")

    monkeypatch.setattr(reporter, "_prepare_removal", prepare)
    with pytest.raises(SystemExit) as error:
        reporter._prepare(
            results, reporter.TrustedList.read(path), tmp_path, "list.json", "rc"
        )
    assert error.value.code == 1
    assert "#123" in capsys.readouterr().out
    assert not (tmp_path / "123.commit").exists()
    assert (tmp_path / "124.commit").read_text() == "abc"


def test_workflow_flags_fixture_mismatch_after_saving_rechecks() -> None:
    workflow = yaml.safe_load(
        (
            SCRIPTS.parent / ".github/workflows/airbyte-mcp-domain-recheck.yml"
        ).read_text()
    )
    jobs = workflow["jobs"]
    steps = jobs["recheck"]["steps"]
    positions = {step["name"]: index for index, step in enumerate(steps)}
    compare = positions["Compare and check the redirect contract cases"]
    verify = positions["Recheck redirects and determine actions"]
    upload = positions["Upload recheck results"]
    flag = positions["Flag incomplete rechecks"]
    assert compare < verify < upload < flag
    assert steps[compare]["continue-on-error"] is True
    assert "steps.contract.outcome" in steps[flag]["env"]["CONTRACT_OUTCOME"]
    assert '[[ "$CONTRACT_OUTCOME" != success ]]' in steps[flag]["run"]
    assert "!cancelled()" in jobs["report"]["if"]
    assert (
        "github.ref == format('refs/heads/{0}', github.event.repository.default_branch)"
        in jobs["report"]["if"]
    )
    assert jobs["report"]["steps"][-1]["if"].endswith(
        "steps.prepare.outcome == 'failure')"
    )
    assert workflow[True]["workflow_dispatch"]["inputs"]["dry-run"]["default"] is True


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("jq") is None,
    reason="Requires Linux and jq",
)
def test_history_fetch_starts_at_newest_and_distinguishes_no_marker_from_an_api_error(
    tmp_path: Path,
) -> None:
    mock_api = r"""
    timeout() {
      local issue=${*: -3:1} before=${*: -1} nodes='[]'
      printf '%s %s\n' "$issue" "$before" >&2
      if [[ "$issue $before" == 'issue=123 before=older' ]]; then return 124; fi
      if [[ "$issue $before" == 'issue=125 before=older' ]]; then
        nodes=$(jq -nc --arg marker "$MOCK_MARKER" '[{
          author: {__typename: "Bot", login: "github-actions"}, fullDatabaseId: "123",
          createdAt: "2026-12-20T12:00:00Z",
          body: ("### Weekly domain verification failed\n\n- Missing DNS proof\n\n" + $marker +
            "\n<!-- airbyte-mcp-recheck: failed -->\n")
        }]')
      fi
      jq -nc --argjson nodes "$nodes" '{data: {repository: {issue: {comments: {
        nodes: $nodes, pageInfo: {hasPreviousPage: true, startCursor: "older"}
      }}}}}'
    }
    source "$1" "$2"
    """
    digest = "a" * 64
    result = subprocess.run(
        [
            "bash",
            "-c",
            mock_api,
            "test",
            str(SCRIPTS / "airbyte_mcp_recheck_history.sh"),
            str(tmp_path),
        ],
        env={
            **os.environ,
            "GITHUB_REPOSITORY": "example/test",
            "MOCK_MARKER": f"<!-- airbyte-mcp-recheck-entries: {digest} -->",
        },
        input="".join(f"{issue}\t{digest}\n" for issue in (123, 124, 125)),
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert "Could not read recheck history for issue #123" in result.stdout
    assert sorted(path.name for path in tmp_path.glob("*.json")) == [
        "124.json",
        "125.json",
    ]
    assert json.loads((tmp_path / "124.json").read_text()) == [[]]
    ([[state]]) = json.loads((tmp_path / "125.json").read_text())
    assert state["id"] == "123"
    assert state["body"].endswith("<!-- airbyte-mcp-recheck: failed -->\n")
    assert result.stderr.count("issue=124") == 10
    assert result.stderr.count("issue=125") == 2


@pytest.mark.parametrize(
    ("status", "action", "open_pr", "expected"),
    [
        ("pass", "none", False, []),
        ("fail", "warn", False, [("issue", "comment")]),
        (
            "pass",
            "recover",
            True,
            [("gh", "api"), ("pr", "comment"), ("issue", "comment")],
        ),
        ("fail", "propose-removal", True, [("gh", "api")]),
        (
            "fail",
            "propose-removal",
            False,
            [("gh", "api"), ("pr", "create"), ("issue", "comment")],
        ),
    ],
)
def test_report_actions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    status: str,
    action: str,
    open_pr: bool,
    expected: list[tuple[str, str]],
) -> None:
    gh_calls: list[tuple[str, ...]] = []
    git_calls: list[tuple[str, ...]] = []
    (tmp_path / "123.commit").write_text("abc", encoding="utf-8")

    def gh(*args: str, body: str | None = None) -> str:
        gh_calls.append(args)
        if args[:2] == ("pr", "create"):
            assert "--draft" in args
        if args[:2] == ("issue", "comment"):
            assert body is not None and "airbyte-mcp-recheck-entries:" in body
        return "https://github.example/removal"

    def run(*args: str) -> str:
        gh_calls.append(args)
        return json.dumps(
            [
                {
                    "head": {"repo": {"full_name": "example/test"}},
                    "html_url": "https://github.example/removal",
                }
            ]
            if open_pr
            else []
        )

    monkeypatch.setenv("GITHUB_REPOSITORY", "example/test")
    monkeypatch.setattr(reporter, "_gh", gh)
    monkeypatch.setattr(reporter, "_run", run)
    monkeypatch.setattr(reporter, "_git", lambda *args: git_calls.append(args))
    row = reporter._Result(
        issue=123,
        status=status,
        action=action,
        fingerprint="a" * 64,
        errors=[] if status == "pass" else ["DNS proof missing"],
        previous_errors=["DNS proof missing"] if action == "propose-removal" else [],
    )

    reporter._report(row, tmp_path, "release-candidate/v1")

    assert [call[:2] for call in gh_calls] == expected
    if expected and expected[0] == ("gh", "api"):
        assert "repos/example/test/pulls" in gh_calls[0]
        assert "head=example:airbyte-mcp-domain-removal/123" in gh_calls[0]
        assert "base=release-candidate/v1" in gh_calls[0]
        assert "state=open" in gh_calls[0]
        assert "per_page=30" in gh_calls[0]
    if action == "propose-removal" and not open_pr:
        assert git_calls[0][-3:] == (
            "push",
            "origin",
            "abc:refs/heads/airbyte-mcp-domain-removal/123",
        )
    else:
        assert not git_calls


def test_report_stops_when_pull_request_lookup_is_incomplete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[tuple[str, ...]] = []

    def run(*args: str) -> str:
        calls.append(args)
        return json.dumps([{"head": {"repo": {"full_name": "example/fork"}}}] * 30)

    monkeypatch.setenv("GITHUB_REPOSITORY", "example/test")
    monkeypatch.setattr(reporter, "_run", run)
    row = reporter._Result(
        issue=123,
        status="fail",
        action="propose-removal",
        fingerprint="a" * 64,
        errors=["DNS proof missing"],
        previous_errors=["DNS proof missing"],
    )

    with pytest.raises(
        ValueError, match="Could not confirm whether a removal pull request"
    ):
        reporter._report(row, tmp_path, "release-candidate/v1")

    assert [call[:2] for call in calls] == [("gh", "api")]


def test_changed_list_rejects_result_before_action(tmp_path: Path) -> None:
    path = tmp_path / "list.json"
    path.write_bytes(
        (
            json.dumps({"legacy": ["https://example.com"], "verified": []}, indent=2)
            + "\n"
        ).encode()
    )
    results = tmp_path / "results.json"
    results.write_text(
        json.dumps({"list_sha256": "a" * 64, "results": []}), encoding="utf-8"
    )

    with pytest.raises(ValueError, match="trusted list changed"):
        reporter._load_results(results, reporter.TrustedList.read(path))


@pytest.mark.parametrize(
    "overrides",
    [
        {"uri": "https://App.example.com/callback"},
        {"uri": "https://app.example.com:443/callback"},
        {"uri": "https://app.example.com/callback?"},
        {"uri": "https://app.example.com/../callback"},
        {"verified_domain": "unrelated.example.com"},
        {"issue_number": True},
        {"issue_number": 10_000_000},
    ],
)
def test_trusted_list_rejects_invalid_verified_entries(
    tmp_path: Path, overrides: dict[str, object]
) -> None:
    entry = {
        "uri": "https://app.example.com/callback",
        "verified_domain": "example.com",
        "issue_number": 123,
        **overrides,
    }
    path = tmp_path / "list.json"
    path.write_bytes(
        (json.dumps({"legacy": [], "verified": [entry]}, indent=2) + "\n").encode()
    )

    with pytest.raises(ValueError):
        reporter.TrustedList.read(path)


@pytest.mark.parametrize(
    "payload",
    [
        '{"legacy":["cursor://client/cb"],"legacy":[],"verified":[]}',
        (
            '{"legacy":[],"verified":[{"uri":"https://example.com/cb",'
            + '"verified_domain":"example.com","issue_number":1,"issue_number":2}]}'
        ),
    ],
)
def test_trusted_list_rejects_duplicate_json_keys(tmp_path: Path, payload: str) -> None:
    path = tmp_path / "list.json"
    path.write_bytes(payload.encode())
    with pytest.raises(ValueError, match="Duplicate JSON object key"):
        reporter.TrustedList.read(path)
