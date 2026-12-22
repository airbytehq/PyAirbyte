# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Regression checks for the request workflow's job and step dependencies."""

from pathlib import Path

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
    assert "| tail -n 1); then" in current
    still_verified = current.index('if [[ "$verified_hash" == "$current_hash" ]]; then')
    invalidate = current.index('echo "invalidate=true"')
    matches = current.index('echo "matches=true"')
    assert still_verified < invalidate < matches
    assert "exit 0" in current[still_verified:invalidate]
    post = next(step for step in steps if step.get("id") == "post")
    assert "steps.current.outputs.matches == 'true'" in post["if"]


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
        'if [[ "$fresh_hash" != "$CHECKED_HASH" ]]; then', 1
    )[1]
    assert stale.index("--remove-label") < stale.index("--add-label")
