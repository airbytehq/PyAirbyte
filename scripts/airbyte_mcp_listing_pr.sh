#!/usr/bin/env bash

set -euo pipefail

[[ "$ISSUE_NUMBER" =~ ^[1-9][0-9]{0,6}$ ]]
branch="airbyte-mcp-listing/issue-$ISSUE_NUMBER"
ref="refs/heads/$branch"
listing_limit=10
owner=${GITHUB_REPOSITORY%%/*}
repository="repos/$GITHUB_REPOSITORY"
body_file="$RUNNER_TEMP/listing-request.md"
entries_file="$RUNNER_TEMP/verified-entries.json"
comment_file="$RUNNER_TEMP/expected-verification.md"
checkout=.
if [[ "$1" == publish ]]; then
  checkout=rc
fi

api() {
  timeout --kill-after=1s 15s gh api "$@"
}

summary() {
  printf '%s\n' "$1" | tee -a "$GITHUB_STEP_SUMMARY"
}

read_issue() {
  api "$repository/issues/$ISSUE_NUMBER" > "$RUNNER_TEMP/listing-issue.json" || return 1
  jq -jer '(.body // "") | strings' "$RUNNER_TEMP/listing-issue.json" > "$body_file" || return 1
  current_hash=$(sha256sum < "$body_file" | cut -d' ' -f1)
}

head_prs() {
  api --method GET "$repository/pulls" -f state=open -f head="$owner:$1" -F per_page=2 |
    jq -ce --arg repo "$GITHUB_REPOSITORY" --arg branch "$1" --argjson closed "${2:-null}" '
      if type != "array" or length >= 2 then error("Expected at most one listing PR")
      elif any(.[]; .head.ref != $branch or (.number | type != "number"))
        then error("Unexpected listing head lookup")
      else map(select(.number != $closed and
        ((.head.repo.full_name // "") | ascii_downcase) == ($repo | ascii_downcase))) end'
}

open_pr() {
  head_prs "$branch" "${1:-null}" | jq -c --arg base "$BASE" '
    if length == 0 then null
    elif .[0].base.ref != $base or .[0].user.login != "github-actions[bot]"
      then error("Unexpected listing PR")
    else .[0] end'
}

close_pr() {
  local number head_sha comment_status=0
  number=$(jq -er '.number | select(type == "number" and . > 0 and floor == .)' <<< "$pr")
  api --method PATCH "$repository/pulls/$number" -f state=closed > /dev/null || return 1
  api "$repository/issues/$number/comments" -f body="$1" > /dev/null || comment_status=$?
  if head_sha=$(jq -er --arg repo "$GITHUB_REPOSITORY" --arg branch "$branch" '
      .head | select(.ref == $branch and
        (.repo.full_name | ascii_downcase) == ($repo | ascii_downcase)) |
      .sha' <<< "$pr"); then
    remove_unused_branch "$head_sha"
  fi
  return "$comment_status"
}

remove_unused_branch() {
  local sha=$1 current
  if [[ "$sha" =~ ^[a-f0-9]{40}$ ]] && current=$(open_pr) && [[ "$current" == null ]]; then
    delete_listing_ref "$ref" "$sha"
  fi
}

delete_listing_ref() {
  local unused_ref=$1 sha=$2
  git -C "$checkout" -c credential.helper= -c 'credential.helper=!gh auth git-credential' \
    push --force-with-lease="$unused_ref:$sha" origin ":$unused_ref" ||
    summary "The unused listing branch could not be deleted safely."
}

listing_commit_old_enough() {
  api "$repository/git/commits/$1" | jq -e --arg sha "$1" '
    select(.sha == $sha) | (.committer.date | fromdateiso8601) <= (now - 3600)
  ' > /dev/null
}

eligible_issue() {
  jq -e --arg request "$REQUEST_LABEL" --arg verified "$VERIFIED_LABEL" \
      '.state == "open" and (has("pull_request") | not) and
       any(.labels[]; .name == $request) and any(.labels[]; .name == $verified)' \
      "$RUNNER_TEMP/listing-issue.json" > /dev/null
}

fresh_issue() {
  read_issue && [[ "$current_hash" == "$CHECKED_HASH" ]] && eligible_issue
}

fresh_verification() {
  local query page before=null result command author
  author=$(jq -er '.user.login' "$RUNNER_TEMP/listing-issue.json")
  command=$(api "$repository/issues/comments/$VERIFY_COMMAND_ID") || return 1
  jq -e --arg author "$author" --arg issue_url "$GITHUB_API_URL/$repository/issues/$ISSUE_NUMBER" '
    .user.login == $author and .issue_url == $issue_url and
    (.body | split("\n")[0] | sub("\r$"; "")) == "/verify"' <<< "$command" > /dev/null || return 1
  query=$(cat <<'GRAPHQL'
    query($owner: String!, $repo: String!, $issue: Int!, $before: String) {
      repository(owner: $owner, name: $repo) {
        issue(number: $issue) {
          timelineItems(last: 1, itemTypes: [REOPENED_EVENT]) {
            nodes { ... on ReopenedEvent { createdAt } }
          }
          comments(last: 100, before: $before) {
            nodes { body createdAt fullDatabaseId author { __typename login } }
            pageInfo { hasPreviousPage startCursor }
          }
        }
      }
    }
GRAPHQL
  )
  for ((page = 1; page <= 10; page++)); do
    result=$(api graphql -f query="$query" -f owner="$owner" -f repo="${GITHUB_REPOSITORY#*/}" \
      -F issue="$ISSUE_NUMBER" -F before="$before" |
      jq -ce '.data.repository.issue |
        select((.comments.nodes | type) == "array" and
        (.comments.pageInfo.hasPreviousPage | type) == "boolean" and
        (.timelineItems.nodes | type) == "array")') || return 1
    if jq -e '.comments.nodes | any(.author.__typename == "Bot" and
        (.author.login == "github-actions" or .author.login == "github-actions[bot]") and
        (.body | startswith("### Domain verified\n") or startswith("### Domain not verified yet\n")))' \
        <<< "$result" > /dev/null; then
      jq -e --arg id "$VERIFIED_COMMENT_ID" --rawfile expected "$comment_file" \
        --arg requested "$(jq -er '.created_at' <<< "$command")" '
          .timelineItems.nodes as $reopened |
          first(.comments.nodes | reverse[] | select(.author.__typename == "Bot" and
            (.author.login == "github-actions" or .author.login == "github-actions[bot]") and
            (.body | startswith("### Domain verified\n") or startswith("### Domain not verified yet\n")))) |
          (.fullDatabaseId | tostring) == $id and
          (.body | rtrimstr("\n")) == ($expected | rtrimstr("\n")) and
          (.createdAt | fromdateiso8601) >= ($requested | fromdateiso8601) and
          (($reopened | length) == 0 or
            (.createdAt | fromdateiso8601) > ($reopened[0].createdAt | fromdateiso8601))' \
        <<< "$result" > /dev/null
      return $?
    fi
    before=$(jq -er '.comments.pageInfo |
      select(.hasPreviousPage) | .startCursor | select(type == "string" and length > 0)' \
      <<< "$result") || return 1
  done
  return 1
}

listing_availability() {
  local domain=$1 closed=$2 refs candidate candidate_ref head prs listing
  local requester issue author domains domain_key open_domains='[]' count=0 open_listings=''
  requester=$(issue_author "$ISSUE_NUMBER" < "$RUNNER_TEMP/listing-issue.json") || return 1
  refs=$(api "$repository/git/matching-refs/heads/airbyte-mcp-listing/" | jq -er '
    if type != "array" or length > 100 or length != (unique_by(.ref) | length) then
      error("Incomplete listing ref lookup")
    elif any(.[]; (.ref | startswith("refs/heads/airbyte-mcp-listing/") | not)) then
      error("Unexpected listing ref")
    else
      [.[] | select(.ref | test("^refs/heads/airbyte-mcp-listing/issue-[1-9][0-9]{0,6}$")) |
        if .object.type == "commit" and (.object.sha | test("^[a-f0-9]{40}$"))
        then [.ref, .object.sha] | @tsv else error("Unexpected listing commit") end] | join("\n")
    end') || return 1
  while IFS=$'\t' read -r candidate_ref candidate; do
    [[ -n "$candidate_ref" ]] || continue
    head=${candidate_ref#refs/heads/}
    if [[ "$head" == "$branch" ]]; then
      prs=$(head_prs "$head" "$closed") || return 1
    else
      prs=$(head_prs "$head") || return 1
    fi
    if [[ "$prs" == '[]' ]]; then
      if listing_commit_old_enough "$candidate"; then
        delete_listing_ref "$candidate_ref" "$candidate" >&2
      fi
      continue
    fi
    listing=$(jq -c --arg base "$BASE" '.[0] |
      select(.user.login == "github-actions[bot]" and .base.ref == $base)' <<< "$prs") || return 1
    [[ -n "$listing" ]] || continue
    count=$((count + 1))
    if ((count >= listing_limit)); then
      echo global
      return 0
    fi
    open_listings+="$listing"$'\n'
  done <<< "$refs"
  while IFS= read -r listing; do
    [[ -n "$listing" ]] || continue
    head=$(jq -er '.head.ref' <<< "$listing") || return 1
    issue=${head##*-}
    domains=$(jq -c '[.body | strings | split("\n")[] |
      capture("^Verified domain: \u0060(?<domain>[a-z0-9.-]{1,253})\u0060$").domain]
    ' <<< "$listing") || return 1
    [[ "$domains" != '[]' ]] || continue
    if ! author=$(listing_issue_author "$issue"); then
      return 1
    fi
    [[ -n "$author" ]] || continue
    domain_key=$(jq -er 'if length == 1 then .[0] else error("Ambiguous listing PR domain") end' <<< "$domains") ||
      return 1
    open_domains=$(jq -c --arg domain "$domain_key" '. + [$domain]' <<< "$open_domains") ||
      return 1
    if [[ "$author" == "$requester" ]]; then
      echo requester
      return 0
    fi
  done <<< "$open_listings"
  env -u GH_TOKEN source/scripts/airbyte_mcp_listing_domain.uv "$domain" "$open_domains"
}

issue_author() {
  jq -er --argjson issue "$1" '
    select(.number == $issue and (has("pull_request") | not)) |
    .user.login | strings | select(length > 0) | ascii_downcase'
}

listing_issue_author() {
  local issue=$1 response status payload repo_url
  local expected_repo="$GITHUB_API_URL/$repository"
  local repo_pattern='^[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+$'
  local missing='^HTTP/[0-9.]+[[:blank:]]+(301|404|410)([[:space:]]|$)'
  if response=$(api --include "$repository/issues/$issue"); then
    payload=$(sed '1,/^[[:space:]]*$/d' <<< "$response") || return 1
    repo_url=$(jq -er '.repository_url | strings | select(length > 0)' <<< "$payload") ||
      return 1
    if [[ "${repo_url,,}" == "${expected_repo,,}" ]]; then
      issue_author "$issue" <<< "$payload"
    else
      [[ "$repo_url" == "$GITHUB_API_URL"/repos/* &&
         "${repo_url#"$GITHUB_API_URL"/repos/}" =~ $repo_pattern ]]
    fi
  else
    status=$?
    [[ "$status" == 1 && "${response%%$'\n'*}" =~ $missing ]]
  fi
}

report_capacity() {
  summary "No listing PR was opened: listing availability is $1."
  printf 'capacity=%s\n' "$1" >> "$GITHUB_OUTPUT"
}

pr=$(open_pr)
if [[ "$1" == invalidate ]]; then
  if [[ "$pr" == null ]]; then
    exit 0
  fi
  case "$EVENT_ACTION" in
    edited|reopened)
      if [[ "$PRESERVE_LISTING" == true ]] && read_issue && eligible_issue &&
        jq -e --arg hash "$current_hash" \
          '.body | strings | split("\n") | any(. == ("Checked issue body SHA-256: `" + $hash + "`"))' \
          <<< "$pr" > /dev/null; then
        exit 0
      fi
      reason="the edit or reopening did not preserve current verification"
      ;;
    closed) reason="the request issue was closed" ;;
    deleted) reason="the request issue was deleted" ;;
    transferred) reason="the request issue was transferred" ;;
    unlabeled) reason="a required request or verification label was removed" ;;
    created) reason="a later authorized verification did not pass" ;;
    *) exit 1 ;;
  esac
  close_pr "Closing because $reason. A passing requester verification can open a new draft."
  exit 0
fi
[[ "$1" == publish ]]

[[ "$CHECKED_HASH" =~ ^[a-f0-9]{64}$ && "$VERIFIED_COMMENT_ID" =~ ^[1-9][0-9]*$ &&
   "$VERIFY_COMMAND_ID" =~ ^[1-9][0-9]*$ ]]
if ! fresh_issue; then
  summary "The verified request is no longer current; no listing PR was opened."
  exit 0
fi

verifier=source/scripts/airbyte_mcp_domain_verification.uv
if ! cmp -s "source/$CONTRACT_FIXTURE" "rc/$CONTRACT_FIXTURE" ||
    ! env -u GH_TOKEN "$verifier" check-contract --fixture "rc/$CONTRACT_FIXTURE" > /dev/null 2>&1; then
  summary "The main and release-candidate redirect contracts differ or could not be checked; no listing PR was opened."
  exit 0
fi

if [[ ! -f "$entries_file" || $(wc -c < "$entries_file") -gt 25000 ]] ||
    ! env -u GH_TOKEN "$verifier" prepare-addition --issue-number "$ISSUE_NUMBER" --body-file "$body_file" \
      --entries-file "$entries_file" --comment-file "$comment_file" --list-file "rc/$TRUSTED_LIST" \
      > /dev/null 2>&1; then
  summary "The verified entries could not be added to the current trusted list; no listing PR was opened."
  exit 0
fi

domain=$(jq -er '.[0].verified_domain | strings' "$entries_file")
digest=$(sha256sum < "$entries_file" | cut -d' ' -f1)
marker="Verified entries SHA-256: \`$digest\`"
if ! fresh_issue || ! fresh_verification; then
  summary "The successful verification is no longer current; no listing PR was opened."
  exit 0
fi
superseded=null
if [[ "$pr" != null ]]; then
  if jq -e --arg marker "$marker" --arg hash "$CHECKED_HASH" '
      .body | strings | split("\n") |
      any(. == $marker) and any(. == ("Checked issue body SHA-256: `" + $hash + "`"))' \
      <<< "$pr" > /dev/null; then
    exit 0
  fi
  close_pr "Closing because a new successful verification superseded this draft; it will not be updated in place."
  superseded=$(jq -er '.number' <<< "$pr")
fi
capacity=$(listing_availability "$domain" "$superseded") || capacity=unknown
if [[ "$capacity" != available ]]; then
  report_capacity "$capacity"
  exit 0
fi

git_rc() {
  git -C rc -c credential.helper= -c 'credential.helper=!gh auth git-credential' "$@"
}
base_commit=$(git_rc rev-parse HEAD)
latest_base=$(api "$repository/git/ref/heads/$BASE" | jq -er '.object.sha')
pr=$(open_pr "$superseded")
if [[ "$base_commit" != "$latest_base" || "$pr" != null ]]; then
  summary "The release candidate or open draft changed; no listing PR was opened."
  exit 0
fi
previous=$(git_rc ls-remote --heads origin "refs/heads/$branch" | cut -f1)
parents=(-p "$base_commit")
if [[ -n "$previous" && "$previous" != "$base_commit" ]]; then
  git_rc fetch --no-tags --depth=1 origin "refs/heads/$branch"
  [[ "$(git_rc rev-parse FETCH_HEAD)" == "$previous" ]]
  parents+=(-p "$previous")
fi
git_rc add -- "$TRUSTED_LIST"
tree=$(git_rc write-tree)
commit=$(git_rc -c user.name='github-actions[bot]' \
  -c user.email='41898282+github-actions[bot]@users.noreply.github.com' \
  commit-tree "$tree" "${parents[@]}" -m "Add verified MCP redirects for issue #$ISSUE_NUMBER")

if ! fresh_issue || ! fresh_verification; then
  summary "The successful verification is no longer current; no listing PR was opened."
  exit 0
fi
git_rc push origin "$commit:refs/heads/$branch"

if ! fresh_issue || ! fresh_verification; then
  remove_unused_branch "$commit"
  summary "The successful verification is no longer current; no listing PR was opened."
  exit 0
fi

{
  printf 'Proposes listing verified redirects from #%s.\n\n' "$ISSUE_NUMBER"
  printf "Verified domain: \`%s\`\n" "$domain"
  printf "Checked issue body SHA-256: \`%s\`\n%s\n\n" "$CHECKED_HASH" "$marker"
  jq -r '.[] | "- `" + .uri + "`"' "$entries_file"
  printf '\nBefore approving, a maintainer must confirm this is a legitimate MCP client, match each callback against official vendor documentation, and confirm that the successful Domain verified comment still matches the current request. The label alone is not approval.\n'
} > "$RUNNER_TEMP/listing-pr.md"
if ! pr=$(api "$repository/pulls" -f base="$BASE" -f head="$owner:$branch" -F draft=true \
  -f title="chore: add trusted MCP redirects for issue #$ISSUE_NUMBER" \
  -F body=@"$RUNNER_TEMP/listing-pr.md"); then
  remove_unused_branch "$commit"
  exit 1
fi
if ! fresh_issue || ! fresh_verification; then
  close_pr "Closing because verification was no longer current when this draft opened."
  exit 0
fi
jq -er '.html_url' <<< "$pr"
