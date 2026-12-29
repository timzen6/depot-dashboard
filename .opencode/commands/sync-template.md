---
description: Detect drift from timzen6/py-project-template, then apply approved updates on a unique sync branch
agent: build
model: mistral/mistral-5-flash#high
---

You are syncing this repo with its upstream template **`timzen6/py-project-template`**. This is a two-step command: scan first, apply only after explicit approval.

## Step 1 — Read-Only Drift Scan (always runs first)

1. **Locate the template:** Use the local sibling path `../py-project-template` if it exists; otherwise fetch the upstream repo via the `gh` CLI (e.g., `gh api repos/timzen6/py-project-template/git/trees/main?recursive=1`, or clone it into a temp dir). Follow the fail-fast rule in `AGENTS.md` if `gh` fails.
2. **Compare template-owned files** against this repo. Template-owned areas: `AGENTS.md`, OpenCode configuration (`opencode.jsonc` if it exists; otherwise detect `opencode.json`, if present), `.opencode/commands/`, `.opencode/agents/`, template-owned `.opencode/skills/` (classify project-owned skills as Intentionally Project-Specific), `docs/` (README/structure/adr/work scaffolding), `README.md`, `justfile`, `pyproject.toml`, `uv.lock` mechanics, `.pre-commit-config.yaml`, `.github/workflows/`, `.gitignore`, `.env.example`, and `.python-version`.
3. **Present the drift report:** Output the categorized report directly in the conversation — do not write a report file, make application code edits, create a branch, or commit:
   - **Missing:** present in the template, absent here.
   - **Outdated:** present here but differing from the template (summarize the delta briefly per file).
   - **Intentionally Project-Specific:** differing by design (project logic, domain code, filled-in placeholder sections, extra pages). List these separately and do NOT propose changing them.
4. **Hard stop** after presenting the report. Ask the user which items to apply. Step 1 is read-only even though this command runs under `build`; Step 2 starts editing and committing only after explicit approval.

## Step 2 — Apply Approved Updates (only after explicit user confirmation)

Only run this step after the user explicitly approves specific items from the Step 1 report:

1. Run `just new-branch chore/sync-template-<date>-<shortsha>`, using the UTC date (YYYYMMDD) and the short SHA of `origin/main`. The recipe fetches `origin/main`, creates and checks out the branch, and pushes it upstream (never commit to `main`).
2. Apply **only the approved updates**: copy/adapt template files, preserving project-specific content (never overwrite `Intentionally Project-Specific` files, never touch `docs/work/ideas/`, stage files explicitly with `git add <file>`).
3. Verify: run `uv run just verify`. Fix only breakage caused by the sync.
4. Remove any existing `docs/work/reviews/template-drift-*.md` report file left by an earlier run; do not commit a report file. Preserve the full Step 1 report for the PR body.
5. Commit with Conventional Commits (e.g., `chore: sync template files from py-project-template`), push the branch, and open a Pull Request. Include the full drift report in the PR body inside a collapsible block:
   ```
   <details><summary>Template Drift Report</summary>

   ...full drift report markdown...

   </details>
   ```
