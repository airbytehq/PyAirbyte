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
    assert (
        "github.event.action == 'edited' && 'invalidate' || 'request'"
        in concurrency["group"]
    )
    assert concurrency["cancel-in-progress"] is False
    assert "github.event.comment.body == '/verify'" in workflow["jobs"]["prepare"]["if"]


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
