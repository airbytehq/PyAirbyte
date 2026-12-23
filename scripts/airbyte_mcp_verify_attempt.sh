#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/airbyte_mcp_comment_page.sh"

[[ "$COMMENTER" =~ ^[a-zA-Z0-9][a-zA-Z0-9-]*(\[bot\])?$ ]] || exit 1
if permission=$(timeout --kill-after=1s 15s gh api "repos/$GITHUB_REPOSITORY/collaborators/$COMMENTER/permission" \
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
count=0
before=null
for (( page = 1; page <= 10; page++ )); do
  comments=$(comment_page "$ISSUE_NUMBER" "$before")
  found=$(jq --arg marker "$ATTEMPT_MARKER" \
    '[.nodes[] | select(.author.__typename == "Bot" and
      (.author.login == "github-actions" or .author.login == "github-actions[bot]")) |
      select(.body | split("\n") | index($marker))] | length' <<< "$comments")
  count=$((count + found))
  if (( count >= ATTEMPT_LIMIT )); then
    exit 0
  fi
  if [[ $(jq -r '.pageInfo.hasPreviousPage' <<< "$comments") == false ]]; then
    break
  fi
  if (( page == 10 )); then
    echo "::error::Could not confirm the verification attempt count within 1,000 comments."
    exit 1
  fi
  before=$(jq -r '.pageInfo.startCursor' <<< "$comments")
done
if (( count < ATTEMPT_LIMIT )); then
  echo "allowed=true" | tee -a "$GITHUB_OUTPUT"
  echo "counted=true" | tee -a "$GITHUB_OUTPUT"
  if (( count + 1 == ATTEMPT_LIMIT )); then
    echo "last=true" | tee -a "$GITHUB_OUTPUT"
  fi
fi
