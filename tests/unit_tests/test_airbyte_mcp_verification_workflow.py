# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Regression checks for the request workflow's job and step dependencies."""

import hashlib
import json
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


def test_listing_and_invalidation_permissions_and_event_gates() -> None:
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]
    assert all(level == "read" for level in jobs["check"]["permissions"].values())
    assert jobs["listing"]["permissions"] == {
        "contents": "write",
        "pull-requests": "write",
    }
    assert jobs["listing"]["needs"] == ["prepare", "check", "report"]
    assert (
        "github.event.comment.user.login == github.event.issue.user.login"
        in jobs["listing"]["if"]
    )
    assert "needs.check.outputs.entries-artifact-id" in jobs["listing"]["if"]
    assert "needs.report.outputs.verification-comment-id" in jobs["listing"]["if"]
    assert jobs["listing"]["concurrency"]["group"] == "airbyte-mcp-listing-publish"
    assert jobs["listing"]["concurrency"]["cancel-in-progress"] is False
    assert jobs["invalidate-listing"]["permissions"] == {
        "contents": "write",
        "pull-requests": "write",
    }
    invalidate = jobs["invalidate-listing"]["if"]
    for action in ("closed", "deleted", "transferred", "unlabeled", "reopened"):
        assert (
            action
            in yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))[True]["issues"][
                "types"
            ]
        )
        assert f"github.event.action == '{action}'" in invalidate
    assert "needs.prepare.outputs.allowed == 'true'" in invalidate
    assert "needs.check.outputs.result != 'verified'" in invalidate
    assert [
        name
        for name, job in jobs.items()
        if job["permissions"].get("contents") == "write"
    ] == ["invalidate-listing", "listing"]


def test_listing_notice_runs_after_a_canceled_publish() -> None:
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]
    notice = jobs["notify-listing-capacity"]
    assert notice["needs"] == "listing"
    assert notice["permissions"] == {"issues": "write"}
    assert "concurrency" not in notice
    assert notice["if"] == (
        "always() && (needs.listing.result == 'cancelled' || "
        "needs.listing.outputs.capacity != '')"
    )
    canceled, capacity = notice["steps"]
    assert canceled["if"] == "needs.listing.result == 'cancelled'"
    assert "/issues/$ISSUE_NUMBER/comments" in canceled["run"]
    assert "comment /verify again to retry" in canceled["run"]
    assert capacity["if"] == "needs.listing.result != 'cancelled'"


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("uv") is None,
    reason="Requires Linux and uv",
)
@pytest.mark.parametrize(
    ("requested_domain", "open_domain", "expected"),
    [
        ("b.example.com", "a.example.com", "domain"),
        ("b.example.co.uk", "a.example.co.uk", "domain"),
        ("other.co.uk", "example.co.uk", "available"),
        ("second.github.io", "first.github.io", "available"),
        ("second.duckdns.org", "first.duckdns.org", "available"),
    ],
)
def test_listing_domain_quota_key(
    requested_domain: str, open_domain: str, expected: str
) -> None:
    script = WORKFLOW.parents[2] / "scripts/airbyte_mcp_listing_domain.uv"
    result = subprocess.run(
        [str(script), requested_domain, json.dumps([open_domain])],
        capture_output=True,
        check=True,
        text=True,
        timeout=60,
    )
    assert result.stdout.strip() == expected


@pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("jq") is None,
    reason="Requires Linux and jq",
)
@pytest.mark.parametrize(
    ("event", "scenario", "closed", "message"),
    [
        ("edited", "stale", True, ""),
        ("edited", "matching", False, ""),
        ("edited", "read-failure", True, ""),
        ("reopened", "stale", True, ""),
        ("reopened", "matching", False, ""),
        ("closed", "matching", True, ""),
        ("deleted", "matching", True, ""),
        ("transferred", "matching", True, ""),
        ("unlabeled", "matching", True, ""),
        ("created", "failed-verify", True, ""),
        ("created", "duplicate", False, "Expected at most one listing PR"),
        ("created", "mismatch", False, "redirect contracts differ"),
        (
            "created",
            "stale-result",
            False,
            "successful verification is no longer current",
        ),
        ("created", "replace", True, "https://github.com/owner/repo/pull/91"),
        ("created", "stale-closed-head", True, "https://github.com/owner/repo/pull/91"),
        ("created", "domain", False, "availability is domain"),
        ("created", "global", False, "availability is global"),
        ("created", "orphan-branches", False, "https://github.com/owner/repo/pull/91"),
        ("created", "young-orphans", False, "https://github.com/owner/repo/pull/91"),
        ("created", "undated-orphans", False, "https://github.com/owner/repo/pull/91"),
        (
            "created",
            "unreadable-orphans",
            False,
            "https://github.com/owner/repo/pull/91",
        ),
        ("created", "unowned-heads", False, "https://github.com/owner/repo/pull/91"),
        ("created", "unrelated-base", False, "https://github.com/owner/repo/pull/91"),
        ("created", "incomplete", False, "availability is unknown"),
        ("created", "duplicate-ref", False, "availability is unknown"),
        ("created", "too-many-refs", False, "availability is unknown"),
        ("created", "later-domain", False, "availability is domain"),
        ("created", "requester", False, "availability is requester"),
        ("created", "unreadable-requester", False, "availability is unknown"),
        ("created", "forbidden-requester", False, "availability is unknown"),
        ("created", "timeout-requester", False, "availability is unknown"),
        ("created", "404-requester", False, "https://github.com/owner/repo/pull/91"),
        ("created", "410-requester", False, "https://github.com/owner/repo/pull/91"),
        ("created", "301-requester", False, "https://github.com/owner/repo/pull/91"),
        ("created", "moved-requester", False, "https://github.com/owner/repo/pull/91"),
        ("created", "deleted-global", False, "availability is global"),
        (
            "created",
            "different-requester",
            False,
            "https://github.com/owner/repo/pull/91",
        ),
        ("created", "unknown-domain", False, "https://github.com/owner/repo/pull/91"),
        ("created", "same-ref", True, "https://github.com/owner/repo/pull/91"),
    ],
)
def test_listing_job_guardrails(
    tmp_path: Path, event: str, scenario: str, closed: bool, message: str
) -> None:
    body_hash = hashlib.sha256(b"current body").hexdigest()
    pr = {
        "number": 90,
        "body": f"Checked issue body SHA-256: `{body_hash}`"
        if scenario == "matching"
        else "",
        "user": {"login": "github-actions[bot]"},
        "base": {"ref": "release-candidate/v1"},
        "head": {
            "ref": "airbyte-mcp-listing/issue-123",
            "repo": {"full_name": "owner/repo"},
            "sha": "a" * 40,
        },
    }
    gh = tmp_path / "gh"
    gh.write_text(
        """#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$RUNNER_TEMP/api.log"
if [[ "$2" == repos/owner/repo/issues/123 ]]; then
  [[ "$SCENARIO" != read-failure ]] || exit 1
  printf '%s' '{"number":123,"body":"current body","state":"open","user":{"login":"requester"},"labels":[{"name":"request"},{"name":"verified"}]}'
elif [[ "$2" == --include && "$3" == repos/owner/repo/issues/200 ]]; then
  case "$SCENARIO" in
    unreadable-requester) exit 1 ;;
    forbidden-requester) printf 'HTTP/2.0 403 Forbidden\r\n\r\n{}\n'; exit 1 ;;
    timeout-requester) printf 'HTTP/2.0 404 Not Found\r\n'; exit 124 ;;
    404-requester|deleted-global) printf 'HTTP/2.0 404 Not Found\r\n\r\n{}\n'; exit 1 ;;
    410-requester) printf 'HTTP/2.0 410 Gone\r\n\r\n{}\n'; exit 1 ;;
    301-requester) printf 'HTTP/2.0 301 Moved Permanently\r\n\r\n{}\n'; exit 1 ;;
    moved-requester) printf 'HTTP/2.0 200 OK\r\n\r\n%s\n' '{"number":201,"repository_url":"https://api.github.com/repos/owner/destination","user":{"login":"Requester"}}' ;;
    requester) printf 'HTTP/2.0 200 OK\r\n\r\n%s\n' '{"number":200,"repository_url":"https://api.github.com/repos/owner/repo","user":{"login":"Requester"}}' ;;
    *) printf 'HTTP/2.0 200 OK\r\n\r\n%s\n' '{"number":200,"repository_url":"https://api.github.com/repos/owner/repo","user":{"login":"different-author"}}' ;;
  esac
elif [[ "$2" == --method && "$3" == GET && "$4" == repos/owner/repo/pulls &&
        "$6" == state=open && "$8" == head=owner:airbyte-mcp-listing/issue-123 ]]; then
  if [[ -e "$RUNNER_TEMP/closed" && "$SCENARIO" != stale-closed-head ]]; then
    echo '[]'
  else
    printf '%s' "$PULLS"
  fi
elif [[ "$2" == --method && "$3" == GET && "$4" == repos/owner/repo/pulls &&
        "$6" == state=open && "$8" == head=owner:airbyte-mcp-listing/issue-* &&
        "$9" == -F && "${10}" == per_page=2 ]]; then
  head=${8#head=owner:}
  case "$SCENARIO" in
    orphan-branches|*-orphans) echo '[]'; exit 0 ;;
    later-domain) [[ "$head" != */issue-199 ]] || { echo '[]'; exit 0; } ;;
  esac
  jq -cn --arg head "$head" --arg scenario "$SCENARIO" '
    [{number: 99, head:{ref:$head,repo:{full_name:(if $scenario == "unowned-heads" then "fork/repo" else "Owner/Repo" end)}},
      user:{login:"github-actions[bot]"},
      base:{ref:(if $scenario == "unrelated-base" then "main" else "release-candidate/v1" end)},
      body:(if ($scenario == "unknown-domain" or $scenario == "deleted-global") then ""
        elif ($scenario == "domain" or $scenario == "later-domain" or $scenario == "404-requester" or
          $scenario == "410-requester" or $scenario == "301-requester" or $scenario == "moved-requester")
        then "Verified domain: \u0060example.com\u0060" else "Verified domain: \u0060other.example.com\u0060" end)}]'
elif [[ "$2" == repos/owner/repo/git/matching-refs/heads/airbyte-mcp-listing/ ]]; then
  [[ "$SCENARIO" != incomplete ]] || exit 1
  jq -cn --arg scenario "$SCENARIO" '
    [range(0; if ($scenario == "global" or $scenario == "deleted-global") then 10
      elif $scenario == "too-many-refs" then 101
      elif ($scenario == "orphan-branches" or ($scenario | endswith("-orphans"))) then 11
      elif ($scenario == "duplicate-ref" or $scenario == "later-domain") then 2
      elif ($scenario == "domain" or $scenario == "unknown-domain" or $scenario == "unowned-heads" or
        $scenario == "stale-closed-head" or $scenario == "unrelated-base" or
        ($scenario | endswith("requester"))) then 1 else 0 end) |
      {ref:("refs/heads/airbyte-mcp-listing/issue-" +
        ((if $scenario == "duplicate-ref" then 200 elif $scenario == "later-domain" then . + 199
          elif $scenario == "stale-closed-head" then 123 else . + 200 end) | tostring)),
       object:{type:"commit",sha:((if $scenario == "stale-closed-head" then "a" else "b" end) * 40)}}]'
elif [[ "$2" == repos/owner/repo/git/commits/* ]]; then
  case "$SCENARIO" in
    young-orphans) date=$(date -u +%Y-%m-%dT%H:%M:%SZ) ;;
    undated-orphans) date=invalid ;;
    unreadable-orphans) exit 1 ;;
    *) date=2000-01-01T00:00:00Z ;;
  esac
  jq -cn --arg sha "${2##*/}" --arg date "$date" '{sha:$sha,committer:{date:$date}}'
elif [[ "$2" == repos/owner/repo/issues/90/comments ]]; then
  echo '{}'
elif [[ "$2" == --method && "$3" == PATCH && "$4" == repos/owner/repo/pulls/90 ]]; then
  touch "$RUNNER_TEMP/closed"
elif [[ "$2" == repos/owner/repo/issues/comments/5 ]]; then
  printf '%s' '{"created_at":"2026-01-01T00:00:00Z","issue_url":"https://api.github.com/repos/owner/repo/issues/123","body":"/verify","user":{"login":"requester"}}'
elif [[ "$2" == graphql ]]; then
  [[ "$4" != *pullRequests* && "$4" != *refPrefix* ]] || exit 2
  id=6
  [[ "$SCENARIO" != stale-result ]] || id=8
  jq -cn --argjson id "$id" '{data:{repository:{issue:{timelineItems:{nodes:[]},comments:{nodes:[{fullDatabaseId:$id,body:"### Domain verified\\n",createdAt:"2026-01-01T00:01:00Z",author:{__typename:"Bot",login:"github-actions"}}],pageInfo:{hasPreviousPage:false}}}}}}'
elif [[ "$2" == repos/owner/repo/git/ref/heads/release-candidate/v1 ]]; then
  echo '{"object":{"sha":"base"}}'
elif [[ "$2" == repos/owner/repo/pulls && "$4" == base=release-candidate/v1 &&
        "$6" == head=owner:airbyte-mcp-listing/issue-123 && "$8" == draft=true ]]; then
  echo '{"number":91,"html_url":"https://github.com/owner/repo/pull/91"}'
else
  exit 2
fi
""",
        encoding="utf-8",
    )
    gh.chmod(0o755)
    git = tmp_path / "git"
    git.write_text(
        """#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$RUNNER_TEMP/git.log"
case "$7" in
  rev-parse) echo base ;;
  write-tree) echo tree ;;
  -c) echo new-commit ;;
  push) if [[ "$SCENARIO" == orphan-branches && "$8" == --force-with-lease=* ]]; then exit 1; fi ;;
esac
""",
        encoding="utf-8",
    )
    git.chmod(0o755)
    source = tmp_path / "source"
    rc = tmp_path / "rc"
    for directory in (source, rc):
        directory.mkdir()
        (directory / "contract.json").write_text(
            str(directory == rc and scenario == "mismatch"), encoding="utf-8"
        )
    (source / "scripts").mkdir()
    verifier = source / "scripts/airbyte_mcp_domain_verification.uv"
    verifier.write_text(
        '#!/usr/bin/env bash\n[[ "$1" != prepare-addition ]] || '
        'printf "### Domain verified\\n" > "$RUNNER_TEMP/expected-verification.md"\n',
        encoding="utf-8",
    )
    verifier.chmod(0o755)
    quota = source / "scripts/airbyte_mcp_listing_domain.uv"
    quota.write_text(
        "#!/usr/bin/env bash\n"
        'if [[ "$1" == example.com && "$2" == \'["example.com"]\' ]]; then\n'
        "  echo domain\nelse\n  echo available\nfi\n",
        encoding="utf-8",
    )
    quota.chmod(0o755)
    (tmp_path / "verified-entries.json").write_text(
        '[{"uri":"https://example.com/callback","verified_domain":"example.com"}]',
        encoding="utf-8",
    )
    result = subprocess.run(
        [
            "bash",
            str(WORKFLOW.parents[2] / "scripts/airbyte_mcp_listing_pr.sh"),
            "publish"
            if event == "created" and scenario != "failed-verify"
            else "invalidate",
        ],
        cwd=tmp_path,
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "RUNNER_TEMP": str(tmp_path),
            "GITHUB_STEP_SUMMARY": str(tmp_path / "summary"),
            "GITHUB_OUTPUT": str(tmp_path / "output"),
            "GITHUB_REPOSITORY": "owner/repo",
            "GITHUB_API_URL": "https://api.github.com",
            "ISSUE_NUMBER": "123",
            "REQUEST_LABEL": "request",
            "VERIFIED_LABEL": "verified",
            "EVENT_ACTION": event,
            "PRESERVE_LISTING": "true"
            if scenario in {"matching", "read-failure"}
            else "false",
            "BASE": "release-candidate/v1",
            "CONTRACT_FIXTURE": "contract.json",
            "TRUSTED_LIST": "list.json",
            "CHECKED_HASH": body_hash,
            "VERIFIED_COMMENT_ID": "6",
            "VERIFY_COMMAND_ID": "5",
            "PULLS": json.dumps(
                [pr, pr]
                if scenario == "duplicate"
                else []
                if scenario
                in {
                    "domain",
                    "global",
                    "orphan-branches",
                    "young-orphans",
                    "undated-orphans",
                    "unreadable-orphans",
                    "unowned-heads",
                    "unrelated-base",
                    "incomplete",
                    "duplicate-ref",
                    "too-many-refs",
                    "later-domain",
                    "requester",
                    "unreadable-requester",
                    "forbidden-requester",
                    "timeout-requester",
                    "404-requester",
                    "410-requester",
                    "301-requester",
                    "moved-requester",
                    "deleted-global",
                    "different-requester",
                    "unknown-domain",
                }
                else [pr]
            ),
            "SCENARIO": scenario,
        },
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert (result.returncode != 0) == (scenario == "duplicate"), result.stderr
    assert (tmp_path / "closed").exists() == closed
    assert message in result.stdout + result.stderr
    api_log = (tmp_path / "api.log").read_text(encoding="utf-8")
    opens = scenario in {
        "replace",
        "stale-closed-head",
        "same-ref",
        "orphan-branches",
        "young-orphans",
        "undated-orphans",
        "unreadable-orphans",
        "unowned-heads",
        "unrelated-base",
        "different-requester",
        "404-requester",
        "410-requester",
        "301-requester",
        "moved-requester",
        "unknown-domain",
    }
    if event in {"deleted", "transferred"}:
        assert f"the request issue was {event}" in api_log
        assert "repos/owner/repo/issues/123" not in api_log
    if scenario == "unknown-domain":
        assert "repos/owner/repo/issues/200" not in api_log
    assert ("draft=true" in api_log) == opens
    git_log = tmp_path / "git.log"
    deletion = f"--force-with-lease=refs/heads/airbyte-mcp-listing/issue-123:{'a' * 40}"
    assert (git_log.exists() and deletion in git_log.read_text()) == closed
    if opens:
        if closed:
            assert api_log.index(" PATCH ") < api_log.index("draft=true")
        pr_body = (tmp_path / "listing-pr.md").read_text(encoding="utf-8")
        assert "from #123" in pr_body
        assert "- `https://example.com/callback`" in pr_body
        assert "official vendor documentation" in pr_body
    if "availability is" in message:
        assert not git_log.exists() or (
            scenario == "later-domain" and "--force-with-lease=" in git_log.read_text()
        )
        assert (tmp_path / "output").read_text().startswith("capacity=")
    if scenario == "orphan-branches":
        assert git_log.read_text().count("--force-with-lease=") == 11
    if scenario.endswith("-orphans"):
        assert api_log.count("repos/owner/repo/git/commits/") == 11
        assert "--force-with-lease=" not in git_log.read_text()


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
