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


def test_invalidation_can_report_when_the_offline_check_is_skipped() -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    jobs = workflow["jobs"]
    fetch = next(step for step in jobs["prepare"]["steps"] if step["id"] == "issue")
    assert '$command != "verify" or .state == "open"' in fetch["run"]
    report = jobs["report"]
    assert "needs.prepare.outputs.body-hash != ''" in report["if"]
    assert (
        "github.event.action == 'edited' || github.event.action == 'reopened'"
        in report["if"]
    )
    current = report["steps"][0]["run"]
    assert 'elif [[ "$EVENT_ACTION" == reopened ]]; then' in current
    removal = next(
        step for step in report["steps"] if step["name"] == "Remove verification label"
    )
    assert "steps.current.outputs.invalidate == 'true'" in removal["if"]


def test_edit_uses_latest_verified_comment_before_removing_label_or_posting() -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = workflow["jobs"]["report"]["steps"]
    current = steps[0]["run"]
    assert (
        'select(.user.login == "github-actions[bot]" and .user.type == "Bot")'
        in current
    )
    assert 'startswith("### Domain verified\\n")' in current
    assert "Checked issue body SHA-256:" in current
    assert "page <= 10" in current
    assert "timeout --kill-after=1s 5s gh api" in current
    assert "verified_hash=${page_hash:-$verified_hash}" in current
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
@pytest.mark.parametrize("history", ["timeout", "oversized", "current"])
def test_edit_report_handles_bounded_history(tmp_path: Path, history: str) -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    script = workflow["jobs"]["report"]["steps"][0]["run"]
    output = tmp_path / "output"
    calls = tmp_path / "calls"
    mock_api = """
    timeout() {
      case "${*: -1}" in
        *comments*)
          printf '%s\n' "${*: -1}" >> "$MOCK_CALLS"
          if [[ "$MOCK_HISTORY" == timeout ]]; then
            return 124
          elif [[ "$MOCK_HISTORY" == oversized || "${*: -1}" == *'&page=1' ]]; then
            jq -nc '[range(100) | {user: {login: "reader", type: "User"}}]'
          else
            jq -nc --arg hash "$CHECKED_HASH" '[{user: {login: "github-actions[bot]", type: "Bot"},
                body: ("### Domain verified\n\nChecked issue body SHA-256: \u0060" + $hash + "\u0060\n")}]'
          fi
          ;;
        *)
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
            "EVENT_ACTION": "edited",
            "CHECKED_HASH": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
        text=True,
        capture_output=True,
        check=True,
        timeout=10,
    )
    assert (
        len(calls.read_text().splitlines())
        == {"timeout": 1, "oversized": 10, "current": 2}[history]
    )
    if history == "current":
        assert output.read_text().splitlines() == ["labeled=true"]
    else:
        assert "Could not read the latest verification result" in result.stdout
        assert output.read_text().splitlines() == [
            "labeled=true",
            "invalidate=true",
            "matches=true",
        ]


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
