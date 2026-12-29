---
description: Backport proven, generic harness/tooling improvements from downstream repo PRs into py-project-template
agent: build
---

You are backporting proven, generic workflow/tooling improvements into **`timzen6/py-project-template`** from: `$ARGUMENTS`  Expected `$ARGUMENTS` format: one or more PR references such as `timzen6/quality-core#131` or `timzen6/quality-core#128 timzen6/quality-core#131`. If `$ARGUMENTS` is missing or ambiguous, ask before running commands.  This is a **two-step command**: inspect and triage first, apply edits only after explicit user approval.  ## Step 1 — Read-Only Inspection & Triage (Always Runs First)  1. **Fetch PR metadata & diffs:** For each PR in `$ARGUMENTS`, run:
   - `gh pr view <pr> --repo <owner/repo> --json number,title,body,files,mergedAt,url`
   - `gh pr diff <pr> --repo <owner/repo>`
   Follow the fail-fast rule in `AGENTS.md` if `gh` fails (retry at most once, then stop and ask).
2. **Compare against this template repo:** Read the corresponding local files in `py-project-template` (`AGENTS.md`, `opencode.jsonc`, `.opencode/`, `justfile`, `pyproject.toml`, `.github/workflows/`, `.pre-commit-config.yaml`, `.gitignore`, `docs/`).
3. **Classify every change strictly into two buckets:**
   - **Generic (Candidate for Backport):** Reusable Python/`uv`/OpenCode harness rules, agent/permission fixes, command improvements, CI lockfile hygiene, generic Ruff/MyPy settings, or `.gitignore` entries.
   - **Project-Specific (Must Exclude):** Anything under `## Project-Specific Rules` or `# --- Project-specific ... ---` / `// --- Project-specific ... ---` markers, domain code (`src/` business logic, framework/data rules), project-only `just` recipes, project-only dependencies, or repo-specific paths/configs.
4. **Present the Triage Report directly in chat** (do NOT create a branch, edit files, or commit yet):
   - Group candidates by target template file with a concise summary of each proposed change.
   - Explicitly list excluded project-specific items so the user can verify nothing leaked or was missed.
   - Flag any minor adaptations needed to keep the template generic (e.g., replacing project-specific names or paths with template placeholders).
5. **Hard Stop:** Ask the user which candidates to apply.

## Step 2 — Apply Approved Backports (Only After Explicit Confirmation)

1. **Branch:** Follow `AGENTS.md` — run `just new-branch chore/backport-<source-repo>-<YYYYMMDD>` to fetch `origin/main`, create a fresh branch, and push it upstream.
2. **Apply only approved generic changes:**
   - Preserve clear generic vs. project-specific section markers.
   - Verify no downstream project names, domain terms, personal paths, or project-specific dependencies leaked into the diff.
3. **Verify:** Run the quality gate required by `AGENTS.md` (`uv run just verify`) and fix any failures.
4. **Commit, Push & PR:**
   - Stage files explicitly (`git add <file>`), commit with Conventional Commits (e.g., `chore(harness): backport planner agent and audit command from quality-core`), push upstream, and open a Pull Request.
   - Reference all source PR URLs in the PR body and include a concise summary of what was adopted vs. intentionally excluded.
