#!/usr/bin/env bash
set -euo pipefail

comments_dir=$1
mkdir -p "$comments_dir"

fetch_history() {
  local issue=$1 page comments size
  local partial="$comments_dir/$issue.jsonl"
  : > "$partial" || return 1
  for (( page = 1; page <= 10; page++ )); do
    comments=$(timeout --foreground --kill-after=1s 5s gh api \
      "repos/$GITHUB_REPOSITORY/issues/$issue/comments?per_page=100&page=$page") || return 1
    size=$(jq -er 'select(type == "array") | length' <<< "$comments") || return 1
    jq -c '[.[] | select(.user.login == "github-actions[bot]" and .user.type == "Bot")]' \
      <<< "$comments" >> "$partial" || return 1
    if (( size < 100 )); then
      jq -s . "$partial" > "$partial.tmp" &&
        mv -- "$partial.tmp" "$comments_dir/$issue.json"
      return $?
    fi
  done
  return 1
}

while IFS= read -r issue; do
  if ! fetch_history "$issue"; then
    echo "::warning::Could not read recheck history for issue #$issue."
  fi
done
