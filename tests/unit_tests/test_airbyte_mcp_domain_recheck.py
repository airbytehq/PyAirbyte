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
    assert (
        jobs["recheck"]["outputs"]["contract-outcome"]
        == "${{ steps.contract.outcome }}"
    )
    prepare, report = jobs["report"]["steps"][-2:]
    assert prepare["if"] == "needs.recheck.outputs.contract-outcome == 'success'"
    assert "needs.recheck.outputs.contract-outcome != 'success'" in report["if"]
    assert "flags+=(--hold-removals)" in report["run"]
    assert workflow[True]["workflow_dispatch"]["inputs"]["dry-run"]["default"] is True


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("jq") is None,
    reason="Requires Linux and jq",
)
@pytest.mark.parametrize("artifact", ["valid", "missing", "invalid", "earlier"])
def test_history_fetch_skips_ineligible_runs_and_never_uses_stale_artifacts(
    tmp_path: Path, artifact: str
) -> None:
    workflow = yaml.safe_load(
        (
            SCRIPTS.parent / ".github/workflows/airbyte-mcp-domain-recheck.yml"
        ).read_text()
    )
    steps = {step["name"]: step for step in workflow["jobs"]["recheck"]["steps"]}
    fetch = steps["Fetch results from the previous scheduled recheck"]
    assert "github.event.repository.default_branch" in fetch["if"]
    assert "-f event=schedule" in fetch["run"]
    assert "-f status=completed" in fetch["run"]
    assert "/actions/workflows/airbyte-mcp-domain-recheck.yml/runs" in fetch["run"]
    assert "Fetch request issue comments" not in steps
    assert "inputs.dry-run != true" in steps["Upload recheck results"]["if"]
    assert "always()" in steps["Upload recheck results"]["if"]
    assert list(steps).index("Upload recheck results") < list(steps).index(
        "Flag incomplete rechecks"
    )
    assert steps["Upload recheck results"]["with"]["retention-days"] == 90
    assert (
        "github.event_name == 'schedule'"
        in steps["Recheck redirects and determine actions"]["env"]["RECORD_HISTORY"]
    )
    candidates = [
        {
            "id": run,
            "run_number": run,
            "run_attempt": 3,
            "head_branch": branch,
            "event": event,
            "status": "completed" if conclusion else "in_progress",
            "conclusion": conclusion,
            "created_at": "2026-12-21T14:00:00Z",
        }
        for run, branch, event, conclusion in [
            (13, "main", "schedule", "success"),
            (12, "main", "schedule", None),
            (11, "feature", "schedule", "success"),
            (10, "main", "workflow_dispatch", "success"),
            (9, "main", "schedule", "failure"),
            (8, "main", "schedule", "success"),
            (7, "main", "schedule", "success"),
            (6, "main", "schedule", "success"),
        ]
    ]
    mock_api = r"""
    timeout() {
      shift 2
      case "$*" in
        "gh api "*"workflows/"*) printf '%s\n' "$MOCK_RUNS" ;;
        "gh api "*"runs/9/artifacts "*)
          printf '%s\n' "$MOCK_ARTIFACTS"
          ;;
        "gh run download "*)
          echo "download:$4:$8" >&2
          printf '%s\n' "$8" > "${*: -1}/recheck-results.json"
          ;;
        "mock-verifier validate-recheck-history "*)
          echo "validate:$6:$8:${10}" >&2
          [[ "$MOCK_ARTIFACT" != invalid ]]
          ;;
        *) return 1 ;;
      esac
    }
    """
    names = ["unrelated", "domain-recheck-results-99"]
    if artifact != "missing":
        names.extend(["domain-recheck-results-1", "domain-recheck-results-2"])
    if artifact in {"valid", "invalid"}:
        names.append("domain-recheck-results-3")
    outputs = tmp_path / "outputs"
    result = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", mock_api + fetch["run"]],
        env={
            **os.environ,
            "GITHUB_REPOSITORY": "example/test",
            "GITHUB_RUN_NUMBER": "13",
            "GITHUB_OUTPUT": str(outputs),
            "DEFAULT_BRANCH": "main",
            "RUNNER_TEMP": str(tmp_path),
            "SCRIPT": "mock-verifier",
            "MOCK_RUNS": json.dumps({"workflow_runs": candidates}),
            "MOCK_ARTIFACT": artifact,
            "MOCK_ARTIFACTS": json.dumps({
                "total_count": len(names),
                "artifacts": [{"name": name} for name in names],
            }),
        },
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    attempt = 2 if artifact == "earlier" else 3
    assert result.stderr.splitlines() == (
        []
        if artifact == "missing"
        else [
            f"download:9:domain-recheck-results-{attempt}",
            f"validate:9:{attempt}:2026-12-21T14:00:00Z",
        ]
    )
    selected = tmp_path / "previous-recheck-results.json"
    if artifact in {"valid", "earlier"}:
        assert selected.read_text() == f"domain-recheck-results-{attempt}\n"
        assert outputs.read_text() == "run-created-at=2026-12-21T14:00:00Z\n"
    else:
        assert not selected.exists()
        assert "Failure warnings start a new interval" in result.stdout


@pytest.mark.parametrize(
    ("status", "action", "open_pr", "expected"),
    [
        ("pass", "none", False, [("gh", "api")]),
        ("fail", "warn", False, [("gh", "api"), ("issue", "comment")]),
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
            assert body is not None
            assert reporter._fingerprint_marker("a" * 64) in body
            assert "- `app.example.com : DNS proof missing.`" in body
            assert "- `noisy i HTML i someone Caf link`" in body
            assert "- `" + "x" * 400 + "`" in body
            assert "x" * 401 not in body
        if args[:2] == ("issue", "comment"):
            assert body is not None and "airbyte-mcp-recheck-entries:" not in body
            if action in {"warn", "propose-removal"}:
                assert "- `noisy i HTML i someone Caf link`" in body
        if body is not None:
            assert not any(char in body for char in ("@", "<", "é", "\x00", "\t", "\r"))
        return "https://github.example/removal"

    def run(*args: str) -> str:
        gh_calls.append(args)
        return json.dumps(
            [
                {
                    "head": {"repo": {"full_name": "example/test"}},
                    "html_url": "https://github.example/removal",
                    "body": reporter._fingerprint_marker("a" * 64),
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
        errors=(
            []
            if status == "pass"
            else ["**noisy** <i>HTML</i> @someone\x00\t Café\r\n[link]()", "x" * 500]
        ),
        previous_errors=(
            ["`app.example.com`: DNS proof missing."]
            if action == "propose-removal"
            else []
        ),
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


@pytest.mark.parametrize(
    "body", [None, "<!-- airbyte-mcp-recheck-fingerprint: " + "b" * 64 + " -->"]
)
@pytest.mark.parametrize("action", ["warn", "propose-removal", "none"])
def test_report_closes_stale_removal_pr_without_refreshing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, action: str, body: str | None
) -> None:
    calls = []
    url = "https://github.example/removal"

    def gh(*args: str, body: str | None = None) -> str:
        calls.append(args)
        return ""

    monkeypatch.setenv("GITHUB_REPOSITORY", "example/test")
    monkeypatch.setattr(reporter, "_gh", gh)
    monkeypatch.setattr(
        reporter,
        "_run",
        lambda *args: json.dumps([
            {
                "head": {"repo": {"full_name": "example/test"}},
                "html_url": url,
                "body": body,
            }
        ]),
    )
    reporter._report(
        reporter._Result(
            issue=1,
            status="fail",
            action=action,
            fingerprint="a" * 64,
            errors=["DNS check failed."],
            previous_errors=["DNS check failed."]
            if action == "propose-removal"
            else [],
        ),
        tmp_path,
        "release-candidate/v1",
    )
    assert calls[0][:4] == ("pr", "close", url, "--comment")
    assert "current list" in calls[0][4]
    assert [call[:2] for call in calls[1:]] == (
        [("issue", "comment")] if action == "warn" else []
    )


def test_contract_failure_holds_removals_but_posts_warnings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls = []

    def gh(*args: str, body: str | None = None) -> str:
        calls.append(args)
        return ""

    monkeypatch.setattr(reporter, "_gh", gh)
    for action in ("propose-removal", "warn"):
        result = reporter._Result(
            issue=1,
            status="fail",
            action=action,
            errors=["DNS check failed."],
            previous_errors=["DNS check failed."]
            if action == "propose-removal"
            else [],
            fingerprint="a" * 64,
        )
        reporter._report(result, tmp_path, "release-candidate/v1", hold_removals=True)
    assert calls == [("issue", "comment", "1", "--body-file", "-")]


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
