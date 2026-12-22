# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Regression checks for the request workflow's job and step dependencies."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml


WORKFLOW = (
    Path(__file__).resolve().parents[2]
    / ".github/workflows/airbyte-mcp-domain-verification.yml"
)


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("jq") is None,
    reason="Requires Linux and jq",
)
def test_failure_comment_is_rendered_from_plain_bounded_lines(tmp_path: Path) -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = workflow["jobs"]["report"]["steps"]
    render = next(
        step
        for step in steps
        if step["name"] == "Render verification failure for posting"
    )
    post = next(step for step in steps if step.get("id") == "post")
    assert steps.index(render) < steps.index(post)
    assert "needs.check.outputs.result == 'not-verified'" in render["if"]
    artifact = tmp_path / "domain-verification-comment.md"
    artifact.write_text(
        "### Domain not verified yet\n\n"
        "- `app.example.com`: The host's TLS check failed.\n"
        "- **bold** <b>HTML</b> @someone\x00\t Café [link](example)\r\n"
        "## Extra section\n" + "- " + "x" * 500 + "\n" + "- Extra item.\n" * 8,
        encoding="utf-8",
    )
    subprocess.run(
        ["bash", "-eo", "pipefail", "-c", render["run"]],
        env={**os.environ, "RUNNER_TEMP": str(tmp_path)},
        check=True,
        timeout=10,
    )
    lines = artifact.read_text(encoding="utf-8").splitlines()
    assert lines[:4] == [
        "### Domain not verified yet",
        "",
        "- `app.example.com : The host's TLS check failed.`",
        "- `bold b HTML b someone Caf link example`",
    ]
    assert lines[4] == "- `" + "x" * 400 + "`"
    assert lines[5:10] == ["- `Extra item.`"] * 5
    assert lines[10:] == [
        "",
        "Comment `/verify` again after the DNS and TLS checks can pass.",
    ]


def test_body_edits_have_a_separate_concurrency_group_from_verify_comments() -> None:
    with WORKFLOW.open(encoding="utf-8") as source:
        workflow = yaml.safe_load(source)

    concurrency = workflow["concurrency"]
    invalidation, request = concurrency["group"].split("&& 'invalidate' ||")
    assert "github.event.action == 'reopened'" in invalidation
    assert (
        "(github.event.action == 'edited' && github.event.changes.body)" in invalidation
    )
    assert "github.event.issue.state == 'open'" not in invalidation
    assert "github.event.issue.state == 'open'" in request
    assert "github.event.comment.body == '/verify'" in request
    assert concurrency["cancel-in-progress"] is False
    prepare_if = workflow["jobs"]["prepare"]["if"]
    assert "github.event.comment.body == '/verify'" in prepare_if
    assert prepare_if.index("github.event.changes.body") < prepare_if.index(
        "github.event.issue.state == 'open'"
    )


def test_unassociated_non_authors_cannot_enqueue_verification() -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    group = workflow["concurrency"]["group"]
    assert "github.event.comment.user.login == github.event.issue.user.login" in group
    assert (
        """contains(fromJSON('["OWNER","MEMBER","COLLABORATOR"]'), github.event.comment.author_association)"""
        in group
    )
    assert "&& 'request' || github.run_id" in group


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("jq") is None,
    reason="Requires Linux and jq",
)
@pytest.mark.parametrize(
    ("permission", "allowed"), [("write", "allowed=true\n"), ("read", "")]
)
def test_unassociated_commenters_reach_repository_permission_lookup(
    tmp_path: Path, permission: str, allowed: str
) -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    prepare = workflow["jobs"]["prepare"]
    assert "author_association" not in prepare["if"]
    assert "github.event.comment.user.login" not in prepare["if"]
    assert "github.event.comment.body == '/verify'" in prepare["if"]
    authorize = next(step for step in prepare["steps"] if step.get("id") == "attempts")
    assert authorize["if"] == (
        "steps.issue.outputs.body-hash != '' && steps.event.outputs.command == 'verify'"
    )
    (tmp_path / "request.json").write_text('{"user":{"login":"author"}}')
    output = tmp_path / "output"
    output.touch()
    mock_api = r"""
    timeout() {
      [[ "${*: -3:1}" == "repos/example/test/collaborators/private-member/permission" ]] || return 1
      printf '%s\n' "$MOCK_PERMISSION"
    }
    export -f timeout
    """
    subprocess.run(
        ["bash", "-eo", "pipefail", "-c", mock_api + authorize["run"]],
        cwd=WORKFLOW.parents[2],
        env={
            **os.environ,
            "COMMENTER": "private-member",
            "MOCK_PERMISSION": permission,
            "RUNNER_TEMP": str(tmp_path),
            "GITHUB_OUTPUT": str(output),
            "GITHUB_REPOSITORY": "example/test",
        },
        check=True,
        timeout=10,
    )
    assert output.read_text() == allowed


def test_invalidation_can_report_when_the_offline_check_is_skipped() -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    jobs = workflow["jobs"]
    fetch = next(step for step in jobs["prepare"]["steps"] if step["id"] == "issue")
    assert '$command != "verify" or .state == "open"' in fetch["run"]
    report = jobs["report"]
    assert "needs.prepare.outputs.body-hash != ''" in report["if"]
    assert "needs.prepare.result != 'success'" in report["if"]
    assert "needs.prepare.result != 'skipped'" in report["if"]
    assert (
        "github.event.action == 'edited' || github.event.action == 'reopened'"
        in report["if"]
    )
    current = report["steps"][0]["run"]
    assert '[[ "$EVENT_ACTION" != reopened ]] || after=$(latest_reopen_time)' in current
    removal = next(
        step for step in report["steps"] if step["name"] == "Remove verification label"
    )
    assert "steps.current.outputs.invalidate == 'true'" in removal["if"]


def test_edit_uses_latest_verified_comment_before_removing_label_or_posting() -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = workflow["jobs"]["report"]["steps"]
    current = steps[0]["run"]
    assert 'select(.author.__typename == "Bot" and' in current
    assert 'startswith("### Domain verified\\n")' in current
    assert "Checked issue body SHA-256:" in current
    assert "page <= 10" in current
    assert "timeout --kill-after=1s 5s gh api" in current
    assert "comments(last: 100, before: $before)" in current
    assert "first(.nodes | reverse[]" in current
    still_verified = current.index('if [[ "$verified_hash" == "$current_hash" ]]; then')
    invalidate = current.index('echo "invalidate=true"')
    matches = current.index('echo "matches=true"')
    assert still_verified < invalidate < matches
    assert "exit 0" in current[still_verified:invalidate]
    post = next(step for step in steps if step.get("id") == "post")
    assert "steps.current.outputs.matches == 'true'" in post["if"]


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("jq") is None,
    reason="Requires Linux and jq",
)
@pytest.mark.parametrize(
    "history",
    [
        "timeout",
        "oversized",
        "current",
        "verify-failed",
        "verify-passed",
        "reopen-before",
        "reopen-after",
        "reopen-no-event",
        "reopen-bad-time",
    ],
)
def test_edit_report_handles_bounded_history(tmp_path: Path, history: str) -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    script = workflow["jobs"]["report"]["steps"][0]["run"]
    output = tmp_path / "output"
    calls = tmp_path / "calls"
    calls.touch()
    mock_api = r"""
    timeout() {
      case "${*: -1}" in
        issue=1)
          [[ "$*" == *'timelineItems(last: 1, itemTypes: [REOPENED_EVENT])'* ]] || return 1
          jq -nc --arg scenario "$MOCK_HISTORY" '{data: {repository: {issue: {timelineItems: {
            nodes: (if $scenario == "reopen-no-event" then []
              elif $scenario == "reopen-bad-time" then [{createdAt: "not-a-time"}]
              else [{createdAt: "2026-12-21T11:00:00Z"}] end)
          }}}}}'
          ;;
        before=*)
          printf '%s\n' "${*: -1}" >> "$MOCK_CALLS"
          if [[ "$MOCK_HISTORY" == timeout ]]; then
            return 124
          elif [[ "$MOCK_HISTORY" == oversized || "${*: -1}" == before=null ]]; then
            echo '{"data":{"repository":{"issue":{"comments":{"nodes":[],"pageInfo":{"hasPreviousPage":true,"startCursor":"older"}}}}}}'
          else
            jq -nc --arg hash "$CHECKED_HASH" --arg scenario "$MOCK_HISTORY" '{data: {repository: {issue: {comments: {
              pageInfo: {hasPreviousPage: true, startCursor: "unneeded"},
              nodes: [{author: {login: "github-actions", __typename: "Bot"},
                createdAt: (if $scenario == "reopen-before" then "2026-12-21T10:00:00Z" else "2026-12-21T12:00:00Z" end),
                body: ("### Domain verified\n\nChecked issue body SHA-256: \u0060" + $hash + "\u0060\n")}]
            }}}}}'
          fi
          ;;
        *)
          if [[ "$MOCK_HISTORY" == verify-* ]]; then return 124; fi
          printf '%s\n' '{"state":"open","body":"","labels":[{"name":"verified"},{"name":"request"}]}'
          ;;
      esac
    }
    """
    result = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", mock_api + script],
        env={
            **os.environ,
            "MOCK_HISTORY": history,
            "MOCK_CALLS": str(calls),
            "RUNNER_TEMP": str(tmp_path),
            "GITHUB_OUTPUT": str(output),
            "GITHUB_REPOSITORY": "example/test",
            "ISSUE_NUMBER": "1",
            "REQUEST_LABEL": "request",
            "VERIFIED_LABEL": "verified",
            "EVENT_ACTION": (
                "created"
                if history.startswith("verify-")
                else "reopened"
                if history.startswith("reopen-")
                else "edited"
            ),
            "COMMAND": "verify" if history.startswith("verify-") else "check",
            "CHECK_RESULT": "verified" if history == "verify-passed" else "failed",
            "CHECKED_HASH": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
        text=True,
        capture_output=True,
        check=False,
        timeout=10,
    )
    if history == "verify-failed":
        assert result.returncode == 0
        assert output.read_text().splitlines() == ["labeled=true", "invalidate=true"]
        return
    if history == "verify-passed":
        assert result.returncode == 1
        assert not output.exists()
        return
    assert result.returncode == 0, result.stderr
    assert (
        len(calls.read_text().splitlines())
        == {
            "timeout": 1,
            "oversized": 10,
            "current": 2,
            "reopen-before": 10,
            "reopen-after": 2,
            "reopen-no-event": 0,
            "reopen-bad-time": 0,
        }[history]
    )
    if history in {"current", "reopen-after"}:
        assert output.read_text().splitlines() == ["labeled=true"]
    else:
        assert "Could not read the latest verification result" in result.stdout
        assert output.read_text().splitlines() == [
            "labeled=true",
            "invalidate=true",
            "matches=true",
        ]


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("jq") is None,
    reason="Requires Linux and jq",
)
@pytest.mark.parametrize(
    ("history", "pages", "status", "outputs"),
    [
        ("complete", 2, 0, ["allowed=true", "counted=true", "last=true"]),
        ("limit", 1, 0, []),
        ("incomplete", 10, 1, []),
    ],
)
def test_attempt_scan_never_treats_truncated_history_as_a_fresh_limit(
    tmp_path: Path, history: str, pages: int, status: int, outputs: list[str]
) -> None:
    script = WORKFLOW.parents[2] / "scripts/airbyte_mcp_verify_attempt.sh"
    (tmp_path / "request.json").write_text('{"user":{"login":"author"}}')
    output = tmp_path / "output"
    output.touch()
    mock_api = r"""
    timeout() {
      case "${*: -1}" in
        before=*)
          echo saw-page >&2
          if [[ "$MOCK_HISTORY" == limit ]]; then size=10; else size=0; fi
          if [[ "$MOCK_HISTORY" == complete && "${*: -1}" == before=older ]]; then
            size=9; more=false
          else
            more=true
          fi
          jq -nc --argjson size "$size" --argjson more "$more" --arg marker "$ATTEMPT_MARKER" '
            {data: {repository: {issue: {comments: {pageInfo: {hasPreviousPage: $more, startCursor: "older"},
              nodes: [range($size) | {author: {login: "github-actions", __typename: "Bot"}, body: $marker}]}
            }}}}'
          ;;
        *) echo read ;;
      esac
    }
    export -f timeout
    bash "$1"
    """
    result = subprocess.run(
        [
            "bash",
            "-c",
            mock_api,
            "test",
            str(script),
        ],
        env={
            **os.environ,
            "MOCK_HISTORY": history,
            "RUNNER_TEMP": str(tmp_path),
            "GITHUB_OUTPUT": str(output),
            "GITHUB_REPOSITORY": "example/test",
            "ISSUE_NUMBER": "1",
            "COMMENTER": "author",
            "ATTEMPT_MARKER": "attempt",
            "ATTEMPT_LIMIT": "10",
        },
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == status, result.stderr
    assert result.stderr.count("saw-page") == pages
    assert output.read_text().splitlines() == outputs


def test_verification_label_requires_posted_evidence() -> None:
    with WORKFLOW.open(encoding="utf-8") as source:
        workflow = yaml.safe_load(source)

    steps = workflow["jobs"]["report"]["steps"]
    by_name = {step["name"]: (index, step) for index, step in enumerate(steps)}
    download, _ = by_name["Download comment"]
    post, post_step = by_name["Post verification comment"]
    label, label_step = by_name["Add verification label if the checked body is current"]
    assert download < post < label
    assert "needs.check.result == 'success'" in post_step["if"]
    assert "needs.check.outputs.artifact-id != ''" in post_step["if"]
    assert f"steps.{post_step['id']}.outcome == 'success'" in label_step["if"]
    stale = label_step["run"].split(
        'if ! fresh_hash=$(current_hash) || [[ "$fresh_hash" != "$CHECKED_HASH" ]]; then',
        1,
    )[1]
    assert stale.index("--remove-label") < stale.index("--add-label")


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("jq") is None,
    reason="Requires Linux and jq",
)
@pytest.mark.parametrize("change", ["body", "state", "label"])
@pytest.mark.parametrize("timing", ["before", "after"])
def test_label_guard_rechecks_current_request_on_both_sides_of_write(
    change: str,
    timing: str,
) -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    label = workflow["jobs"]["report"]["steps"][-1]
    assert (
        label["if"]
        == "steps.post.outcome == 'success' && needs.check.outputs.result == 'verified'"
    )
    mock = r"""
    write_happened=false
    timeout() {
      if [[ "${*: -1}" == "$VERIFIED_LABEL" ]]; then
        echo "${*: -2:1}"
        write_happened=true
      elif [[ "$TIMING" == before || "$write_happened" == true ]]; then
        case "$CHANGE" in
          body) echo '{"state":"open","body":"changed","labels":[{"name":"request"}]}' ;;
          state) echo '{"state":"closed","body":"","labels":[{"name":"request"}]}' ;;
          label) echo '{"state":"open","body":"","labels":[]}' ;;
        esac
      else
        echo '{"state":"open","body":"","labels":[{"name":"request"}]}'
      fi
    }
    """
    result = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", mock + label["run"]],
        env={
            **os.environ,
            "TIMING": timing,
            "CHANGE": change,
            "GITHUB_REPOSITORY": "example/test",
            "ISSUE_NUMBER": "1",
            "REQUEST_LABEL": "request",
            "VERIFIED_LABEL": "verified",
            "CHECKED_HASH": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert result.stdout.splitlines() == (
        ["--remove-label"] if timing == "before" else ["--add-label", "--remove-label"]
    )
