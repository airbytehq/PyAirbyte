#!/usr/bin/env bash

comment_page() {
  local issue=$1 before=$2 query
  query=$(cat <<'GRAPHQL'
    query($owner: String!, $repo: String!, $issue: Int!, $before: String) {
      repository(owner: $owner, name: $repo) {
        issue(number: $issue) {
          comments(last: 100, before: $before) {
            nodes { body createdAt fullDatabaseId author { __typename login } }
            pageInfo { hasPreviousPage startCursor }
          }
        }
      }
    }
GRAPHQL
  )
  timeout --foreground --kill-after=1s 5s gh api graphql \
    -f query="$query" -f owner="${GITHUB_REPOSITORY%%/*}" -f repo="${GITHUB_REPOSITORY#*/}" \
    -F issue="$issue" -F before="$before" |
    jq -ce '.data.repository.issue.comments |
      select((.nodes | type) == "array" and (.pageInfo.hasPreviousPage | type) == "boolean") |
      select(.pageInfo.hasPreviousPage == false or (.pageInfo.startCursor | type == "string" and length > 0))'
}
