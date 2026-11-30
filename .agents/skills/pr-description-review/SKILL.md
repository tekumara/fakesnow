---
name: pr-description-review
description: Review, draft, or update pull request titles and descriptions so titles follow repo conventions and bodies explain user-stated intent without narrating the diff. Use when a user asks to review a PR title or description, write or update a PR body, enforce PR rules, or prepare a GitHub PR.
---

# PR Title and Description Review

Review, draft, or update pull request titles and descriptions using `CONTRIBUTING.md#raising-a-pr` as the single source of truth for PR conventions, and only intent the user actually supplied.

## Authoritative Rules

Read `CONTRIBUTING.md#raising-a-pr` for PR title conventions (`feat` vs `fix`, breaking-change `!`) and required PR body structure and exclusions.

## Agent Guardrails

- Never fabricate intent. If the user did not explicitly state the problem being solved and why the change is needed, ask before creating or updating the PR description.
- Do not treat a requested change as intent. `Add X`, `fix Y`, or `update Z` describes what changed, not why it matters.
- Inspect the diff only to verify accuracy and `feat` vs `fix` classification, never to narrate code changes in human language.
- Never speculate about risks. Include risks only when the user explicitly mentioned them.
- Use `#NUMBER` only for intentional issue references supplied by the user or unambiguous PR metadata. Otherwise rephrase to avoid accidental issue links.

## Workflow

1. Collect the minimum context.
   - Read `CONTRIBUTING.md#raising-a-pr`.
   - Use the PR URL, branch diff, current PR title and body, session history, and user messages as needed.
   - If asked to apply changes to GitHub, first confirm the final title/body satisfies this skill and `CONTRIBUTING.md#raising-a-pr`.

2. Identify intent.
   - Accept intent from explicit user explanation, linked issue text, or a concrete error/problem the user supplied.
   - If intent is missing, ask exactly:

     ```text
     Before creating this PR, I need to understand the intent behind this change.

     What problem does this solve, and why is this change needed?
     ```

   - Stop after asking. Do not draft a final PR description until the user answers.

3. Check the PR title (`feat` vs `fix`).
   - Verify the conventional commit prefix (and `!` if breaking) against the actual diff using the rules in `CONTRIBUTING.md#raising-a-pr`.

4. Produce or review the PR title and description.
   - For review requests, report title or body rule violations briefly and provide a corrected title/body when intent is available.
   - For create/update requests, output only the final PR title (if requested) and body unless the user asked for review notes.
   - Apply changes to GitHub only when the user explicitly asks to update/edit the PR.

## Review Checklist

| Check | Pass condition |
| --- | --- |
| PR title (`feat` vs `fix`) | Prefix matches the actual diff under `CONTRIBUTING.md#raising-a-pr`. |
| Intent | `Why?` states a real problem and need from user-provided evidence. |
| Actuality | Title and description match the actual PR changes without merely repeating discussion. |
| Body format & exclusions | Follows `CONTRIBUTING.md#raising-a-pr` (`### Why?`, `### How?`, no diff narration, file list, or testing section). |
| No speculative risk | Risks are absent unless explicitly user-supplied. |
| Issue links | `#NUMBER` appears only for intentional references. |

## Examples

Open `references/examples.md` when calibrating review output quality or updating this skill from examples.
