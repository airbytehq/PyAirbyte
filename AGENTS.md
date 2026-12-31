# Agents

> [!IMPORTANT]
> **`main` is patches-only.** The `release-candidate/v1` branch is the active trunk for new development.
>
> - **New features and enhancements:** branch from and target `release-candidate/v1`, not `main`. Only bug fixes and patches for the current release should target `main`.
> - **Investigations and debugging:** check out `release-candidate/v1` to see the latest code. Changes merged to `main` are automatically synced into the release-candidate branch by the [RC Branch: Update from `main`](.github/workflows/rc-branch-update.yml) workflow.

## Cloud MCP verified redirect URIs

The validation rules live on both `main` (workflow scripts) and `release-candidate/v1` (`airbyte/mcp/server.py`).
When changing a rule, update `tests/unit_tests/fixtures/trusted_redirect_uri_validation_cases.json` on both branches.

## MCP UI Development

When adding or changing MCP tools that return UI elements, use the
`mcp-development-and-testing` skill from `airbytehq/ai-skills`
(`plugins/common-skills/skills/mcp-development-and-testing/SKILL.md`).

Key conventions:

- Name UI-first tools with a `show_` prefix.
- Return bounded agent-readable text plus structured UI content.
- Make any capped agent preview explicit, because the agent cannot see the user-facing UI.
- Verify the server-side payload contract.
- Capture human-reviewable evidence with MCPJam or Goose Desktop when retesting is requested, including the rendered widget and any important UI interaction.

## Agent-facing Cloud Error Messages

Cloud API error text comes from the response's nonempty `detail`, falling back to `title`.
PyAirbyte preserves the selected string; fix poor Cloud wording in the platform.
Only actor-not-ready setup instructions, 403 resource/access guidance, and sync-start
409 recovery guidance are added. Sync-start 409s append narrowly typed disabled-connection or active-job recovery
guidance; other local messages and guidance never override the selected Cloud text.
Bodies must be JSON objects of at most 65,536 UTF-8 bytes; invalid or non-problem responses
use a status-only fallback. `message`, `data.message`, and `errorId` are not displayed.
Agent errors, caught-error billing messages, and connector warnings pass through credential
redaction. Native Datadog uses the selected,
unredacted Cloud message without guidance; this does not add it to LLM Obs metadata.

Non-Cloud MCP trace messages are the first line of the exception class's docstring
(trace-only, exported to Datadog as `error.message`), so keep those first lines fixed text
with no IDs, values or URLs.
