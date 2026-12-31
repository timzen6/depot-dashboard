---
description: Implement an existing plan from docs/work/plans/ on a feature branch, running straight through to a PR (no mid-flight checkpoints)
agent: build
---

You are in **Implementation Mode**. Execute the plan identified by `$ARGUMENTS`: `<plan-file-or-slug> [PR <n>]`, or a feature description with a matching plan. The optional slice selector (for example, `PR 1`) applies to multi-PR plans.

## Workflow

1. **Read Plan & Inline Comments:** Read the target plan file in `docs/work/plans/` completely. Pay close attention to any inline comments, questions, or adjustments added by the user. If any comment is ambiguous, clarify it before writing code.
2. **GitHub Issue Check:** Ask if a GitHub Issue already exists for this work. If not, offer to create one with a concise, complete description (follow the fail-fast rule in `AGENTS.md` if `gh` auth fails).
3. **Branch Check:**
   - Check the current git branch. **Never commit to `main`** — if you are on `main` (or an unrelated branch), run `just new-branch <type>/<nr>-<slug>` to fetch `origin/main`, create a fresh branch, and push it upstream.
4. **Direct-to-PR Execution:**
   - Implement **one feature or requested PR slice on one branch** and open a draft Pull Request for it. Do not combine unrelated feature plans or changes into the branch.
   - For a multi-PR plan, implement **only the requested PR slice** on its own branch. If the user did not specify a slice and multiple unchecked PR slices exist, pick the first unchecked slice, or ask if the intended slice is ambiguous.
   - Work through the selected feature or slice's steps in order, then run `uv run just verify` and fix any failures — all in one run.
   - Preserve parent plans that cover multiple features or PR slices. Do not delete or mark the whole parent plan complete when implementing only one feature or slice. For multi-PR plans, keep everything in the single parent plan, mark only the completed PR slice `- [x]` on that branch, and never create nested child plan files. For other multi-feature plans, add or update a focused child plan, checklist item, or status note.
   - **No mid-flight checkpoints by default:** do not pause between steps for intermediate reviews. Pause only on genuine blockers, ambiguous requirements, or failing checks. Review happens at the Pull Request level.
   - Commit small, logical milestones after each green stage (`uv run just verify` plus a real-data smoke check when applicable), push when appropriate, using **Conventional Commits** and explicit `git add <file>` (never `git add .`, never touch `docs/work/ideas/`). Leave the final implementation commit and push until the cleanup step below is complete.
5. **Cleanup & Draft Pull Request:** Once all steps and verification pass:
   - **Subtraction pass:** Review every touched module `> 250` LOC for readability, collapse debugging scaffolding, and delete or consolidate code where possible.
   - **Single-PR plan:** Preserve the full plan in the PR body below. Delete an untracked plan locally without a cleanup commit; for a previously committed plan, delete and stage it before creating the final implementation commit so its deletion is included there instead of a separate docs commit.
   - **Multi-PR plan:** Preserve the parent and its remaining unchecked slices until the **final** slice. Delete an untracked parent locally; only a previously committed parent requires a dedicated docs commit (`docs(plans): remove completed plan <slug>`). Never delete a multi-feature parent plan while any of its features or slices remain incomplete.
   - Create the final implementation commit and any required cleanup commit, push the branch, and open a **draft** Pull Request linked to the GitHub Issue: use `Part of #<nr>` (or `Refs #<nr>`) for intermediate slices of a multi-PR plan, and `Closes #<nr>` only for single-PR plans or the **final** unchecked PR slice. Include the full plan or relevant extracted slice in the PR body inside a collapsible block:
     ```
     <details><summary>Implementation Plan</summary>

     ...full plan markdown...

     </details>
     ```
   - For non-trivial multi-file changes, remind the user in the handover to run `/review` on the draft PR before manual review; suggest `/review-deep` for complex, architectural, security-critical, or domain-heavy changes (skip reviews for trivial deletion-only `/ship` PRs).
6. **User Verification Handover:** Tell the user clearly **how and where to test**: exact `pytest` / CLI commands to run and specific UI views, interactions, or edge cases to inspect.
