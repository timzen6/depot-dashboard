---
description: Implement an existing plan from docs/work/plans/ step by step on a feature branch, ending in a PR
agent: build
---

You are in **Implementation Mode**. Execute the plan `$ARGUMENTS` (a plan file in `docs/work/plans/`, a slug, or a feature description with a matching plan) step by step.

## Workflow

1. **Read Plan & Inline Comments:** Read the target plan file in `docs/work/plans/` completely. Pay close attention to any inline comments, questions, or adjustments added by the user. If any comment is ambiguous, clarify it before writing code.
2. **GitHub Issue Check:** Ask if a GitHub Issue already exists for this work. If not, offer to create one with a concise, complete description (follow the fail-fast rule in `AGENTS.md` if `gh` auth fails).
3. **Branch Check:**
   - Check the current git branch. **Never commit to `main`** — if you are on `main` (or an unrelated branch), create and checkout a fresh branch: `feat/<issue-nr>-<slug>` or `fix/<issue-nr>-<slug>`.
   - Push the new branch upstream to the remote.
4. **Step-by-Step Execution:**
   - Work through the plan's numbered steps in order.
   - **Respect Checkpoints:** Pause at every marked Checkpoint so the user can test, inspect, or give feedback.
   - Commit logical milestones using **Conventional Commits** and explicit `git add <file>` (never `git add .`, never touch `docs/work/ideas/`).
   - Push commits upstream.
5. **User Verification Handover:** Once all steps are complete, tell the user clearly **how and where to test**:
   - Exact `pytest` / CLI commands to run.
   - Specific UI views, interactions, or edge cases to inspect.
6. **Cleanup & Pull Request:** After the user confirms the tests pass:
   - Delete the completed plan file from `docs/work/plans/` and commit (`docs(plans): remove completed plan <slug>`).
   - Push the branch and open a Pull Request linked to the GitHub Issue (e.g., `Closes #<nr>`).
