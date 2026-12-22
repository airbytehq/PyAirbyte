#!/usr/bin/env bash
set -euo pipefail

[[ "$COMMENTER" =~ ^[a-zA-Z0-9][a-zA-Z0-9-]*(\[bot\])?$ ]] || exit 1
if permission=$(gh api "repos/$GITHUB_REPOSITORY/collaborators/$COMMENTER/permission" \
  --jq '.permission' 2> "$RUNNER_TEMP/permission-error"); then
  if [[ "$permission" == write || "$permission" == admin ]]; then
    echo "allowed=true" | tee -a "$GITHUB_OUTPUT"
    exit 0
  fi
elif [[ $(<"$RUNNER_TEMP/permission-error") != *"(HTTP 404)"* ]]; then
  echo "::error::Could not look up the commenter's repository permission."
  exit 1
fi
if [[ "$COMMENTER" != "$(jq -r '.user.login' "$RUNNER_TEMP/request.json")" ]]; then
  exit 0
fi
count=$(gh api --paginate "repos/$GITHUB_REPOSITORY/issues/$ISSUE_NUMBER/comments?per_page=100" |
  jq -s --arg marker "$ATTEMPT_MARKER" \
    '[.[][] | select(.user.login == "github-actions[bot]" and .user.type == "Bot") |
      select(.body | split("\n") | index($marker))] | length')
if (( count < ATTEMPT_LIMIT )); then
  echo "allowed=true" | tee -a "$GITHUB_OUTPUT"
  echo "counted=true" | tee -a "$GITHUB_OUTPUT"
  if (( count + 1 == ATTEMPT_LIMIT )); then
    echo "last=true" | tee -a "$GITHUB_OUTPUT"
  fi
fi
