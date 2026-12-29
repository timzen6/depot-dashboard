---
description: Read-only audit of recent local OpenCode sessions and repo workflow config
agent: plan
---

Perform a strict **Read-Only Audit** of my local OpenCode sessions and workflow configuration for this repository.
**CRITICAL:** Do NOT modify any files, do NOT run write/git-mutation commands, and do NOT create commits. Output only a structured Markdown report.

### 1. Data Gathering
1. Inspect the current workflow setup in this repo: `AGENTS.md`, `opencode.jsonc`, `justfile` (if present), `.opencode/commands/`, `.opencode/agents/`, `.opencode/skills/` (template-owned and project-specific), and CI config.
2. Locate the local OpenCode session storage (e.g. `~/.local/share/opencode/`) and inspect the **last 10–15 sessions** belonging exclusively to **this repository** (filter by working directory / repo path; ignore other projects and this active audit session).
3. Focus on recurring evidence: manual permission prompts (`ask`), forced agent switches, user corrections, nonzero exits, retry loops, and PR review feedback.

### 2. Analysis Rules
- Focus on **recurring patterns (2+ occurrences)** or high-impact security/workflow bugs; ignore one-off edge cases.
- Strictly separate recommendations into:
  - **Template-Level (General):** Reusable across all Python/`uv` repos (`py-project-template`).
  - **Project-Specific:** Specific to this repository's domain, data, or architecture.
- **Anti-Overengineering:** Prefer simple deterministic fixes (`just` wrappers, linters, tests, direct links to source-of-truth code) over prose in `AGENTS.md`, doc generators, or extra CI meta-validators.

### 3. Output Format
Structure your Markdown report using exactly these sections:

#### Executive Summary
- Sessions analyzed, date range, token/call volume, and the top 3 systemic bottlenecks preventing zero-intervention PRs.

#### 1. Permission Friction (`opencode.jsonc` & `justfile`)
- **Template-Level:** Harmless commands repeatedly triggering `ask`, schema deprecations, unsafe wildcards/injections, or `just` wrapper candidates.
- **Project-Specific:** Repo-specific read-only wrappers or path allowances.

#### 2. Context Gaps & Workflow Contradictions (`AGENTS.md` & `.opencode/`)
- **Template-Level:** Contradictions between `AGENTS.md`, `opencode.jsonc`, and `.opencode/{commands,agents,skills}/` (including agent role mismatches and template skill drift).
- **Project-Specific:** Stale or missing domain context in project docs or project-owned agents/skills that caused guessing or review rework.

#### 3. Missing Deterministic Quality Gates
- Issues caught manually in review that should be caught automatically by `just verify` (Ruff, MyPy, pytest, `AppTest`, or contract assertions).

#### 4. Efficiency & Retry Loops
- Recurring patterns of wasted tokens, failed commit loops, or redundant context loading.

#### 5. Pruning Candidates
- Up to 3 existing rules or entries in `AGENTS.md`, `opencode.jsonc`, `.opencode/{commands,agents,skills}/`, or `context_docs` that are redundant, stale, or bloated and should be removed.
