#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/airbyte_mcp_comment_page.sh"

comments_dir=$1
mkdir -p "$comments_dir"

fetch_history() {
  local issue=$1 fingerprint=$2 page comments state before=null
  local partial="$comments_dir/$issue.tmp"
  for (( page = 1; page <= 10; page++ )); do
    comments=$(comment_page "$issue" "$before") || return 1
    state=$(jq -c --arg fingerprint "$fingerprint" 'first(
      .nodes | reverse[] |
      select(.author.__typename == "Bot" and
        (.author.login == "github-actions" or .author.login == "github-actions[bot]")) |
      select(.body | sub("\\s+$"; "") | split("\n") |
        .[-2] == "<!-- airbyte-mcp-recheck-entries: \($fingerprint) -->" and
        (.[-1] == "<!-- airbyte-mcp-recheck: failed -->" or
         .[-1] == "<!-- airbyte-mcp-recheck: passed -->")) |
      {user: {login: "github-actions[bot]", type: "Bot"}, body, created_at: .createdAt, id: .fullDatabaseId}
    ) // empty' <<< "$comments") || return 1
    if [[ -n "$state" || $(jq -r '.pageInfo.hasPreviousPage' <<< "$comments") == false ]]; then
      break
    fi
    before=$(jq -r '.pageInfo.startCursor' <<< "$comments")
  done
  # No marker in the scanned window is not evidence of a prior failure.
  printf '[[%s]]\n' "$state" > "$partial" &&
    mv -- "$partial" "$comments_dir/$issue.json"
}

while IFS=$'\t' read -r issue fingerprint; do
  if ! fetch_history "$issue" "$fingerprint"; then
    echo "::warning::Could not read recheck history for issue #$issue."
  fi
done
