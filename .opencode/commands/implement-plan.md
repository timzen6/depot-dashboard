---
description: Implement an existing plan from docs/work/plans/ on a feature branch, running straight through to a PR (no mid-flight checkpoints)
agent: build
---

You are in **Implementation Mode**. Execute the plan `$ARGUMENTS` as `<plan-file> [PR <n>]` (a plan file in `docs/work/plans/` or a slug, plus an optional slice selector like `PR 1` for multi-PR plans).

## Workflow

1. **Read Plan & Inline Comments:** Read the target plan file in `docs/work/plans/` completely. Pay close attention to any inline comments, questions, or adjustments added by the user. If any comment is ambiguous, clarify it before writing code.
2. **GitHub Issue Check:** Ask if a GitHub Issue already exists for this work. If not, offer to create one with a concise, complete description.
3. **Branch Check:** Follow the branch and upstream rules in `AGENTS.md`.
4. **Direct-to-PR Execution:**
   - Implement **one feature or requested PR slice on one branch** and open a draft Pull Request for it. Do not combine unrelated feature plans or changes into the branch.
   - For a multi-PR plan, implement **only the requested PR slice** on its own branch. If the user did not specify a slice and multiple unchecked PR slices exist, pick the first unchecked slice or ask if ambiguous.
   - Work through the selected feature or slice's steps in order, then run the quality gate required by `AGENTS.md` and fix any failures — all in one run.
   - Preserve parent plans that cover multiple features. Do not delete or mark the whole parent plan complete when implementing only one feature; add or update a checklist item or status note inside the single plan file. For multi-PR plans, keep everything in the single parent plan and mark only the completed PR slice `- [x]` on that branch; never create nested child plan files.
   - **No mid-flight checkpoints by default:** do not pause between steps for intermediate reviews. Pause only on genuine blockers, ambiguous requirements, or failing checks. Review happens at the Pull Request level.
   - Commit logical milestones and push commits according to `AGENTS.md`.
5. **Cleanup & Draft Pull Request:** Once all steps and verification pass:
   - **Single-PR plan:** Preserve the full plan in the PR body below. Delete an untracked plan locally without a cleanup commit; for a previously committed plan, include its deletion in the final implementation commit instead of a separate docs commit.
   - **Multi-PR plan:** Preserve the parent and its remaining unchecked slices until the **final** slice. Delete an untracked parent locally; only a previously committed parent requires a dedicated docs commit (`docs(plans): remove completed plan <slug>`). Never delete a multi-feature parent plan.
   - Open a **draft** Pull Request linked to the GitHub Issue: use `Part of #<nr>` (or `Refs #<nr>`) for intermediate slices of a multi-PR plan, and `Closes #<nr>` only for single-PR plans or the **final** unchecked PR slice. Include the full plan or relevant extracted slice in the PR body inside a collapsible block:
     ```
     <details><summary>Implementation Plan</summary>

     ...full plan markdown...

     </details>
     ```
   - For non-trivial multi-file changes, remind the user in the handover to run `/review` on the draft PR before manual review (skip `/review` for trivial deletion-only `/ship` PRs).
6. **User Verification Handover:** Tell the user clearly **how and where to test**: exact `pytest` / CLI commands to run and specific UI views, interactions, or edge cases to inspect.
