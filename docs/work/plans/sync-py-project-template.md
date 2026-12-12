# Sync repo with py-project-template (AGENTS.md & opencode config)

Related issue: #90

## 1. Goal & Scope

Sync this repo's agent-facing configuration with the upstream template `timzen6/py-project-template` (read-only reference — the local sibling `../py-project-template` does not exist on this machine, so per the `/sync-template` fallback rule the template was cloned from GitHub `main` into a temp dir): consolidate `AGENTS.md`, align `opencode.json` + `.opencode/commands/`, remove the legacy Copilot files, and verify the CI `quality-gate` job name.

**Out of Scope:**
- Do NOT remove `src/dev_commands.py` or `pyperclip` (separate follow-up PR — issue #91).
- Do NOT change `.github/workflows/ci.yml` beyond verifying the job name (already `quality-gate`; action-version drift vs the template is out of scope).
- Do NOT touch untracked leftovers (`promt.md`, `REPO_AUDIT.md`, `.aider*`) or the historical review `docs/work/reviews/just-setup.md` (point-in-time note referencing the old copilot files).
- The template repo is never modified — it is only read.
- This plan file itself stays uncommitted (user decision) until implementation.

## 2. Affected Files

| Action | File | Notes |
| --- | --- | --- |
| Create | `AGENTS.md` | Template `AGENTS.md` **verbatim** (generic rules unchanged); fill the bottom `## Project-Specific Rules` section with depot-dashboard content (step 1), deleting the placeholder note |
| Modify | `opencode.json` | Replace with template `opencode.json`: `instructions: ["AGENTS.md"]`, add `model` / `small_model`, extend the read-only `bash` allowlist with `gh api repos/timzen6/py-project-template/*`, `uv run just check`, `uv run just test*`, `uv run pytest*`, `uv run ruff check*`, `uv run ruff format --check*`, `uv run mypy*` |
| Replace | `.opencode/commands/plan-feature.md` | Copy verbatim from template (self-contained; no longer delegates to `.github/prompts/`) |
| Replace | `.opencode/commands/implement-plan.md` | Copy verbatim from template |
| Create | `.opencode/commands/sync-template.md` | Copy verbatim from template |
| Delete | `.github/copilot-instructions.md` | Content consolidated into `AGENTS.md` |
| Delete | `.github/copilot-instructions.general.md` | Generic rules now covered verbatim by template `AGENTS.md` |
| Delete | `.github/prompts/plan-feature.prompt.md`, `.github/prompts/implement-plan.prompt.md` | Replaced by self-contained `.opencode/commands/*.md`; removes the empty `prompts/` dir |
| Verify only | `.github/workflows/ci.yml` | Job `quality-gate` already present; confirmed via `gh api repos/timzen6/depot-dashboard/rulesets` that the active `main-protection` ruleset (id 29380985, default branch) requires exactly the `quality-gate` check → **no change needed** |

## 3. Implementation Steps & Checkpoints

1. **Create `AGENTS.md`**: copy the template `AGENTS.md` verbatim, then replace the placeholder `## Project-Specific Rules` section with the existing depot-dashboard rules moved from `.github/copilot-instructions.md` plus finance/domain conventions from `README.md` / `docs/domain-model.md`:
   - **Project context:** local High-Conviction Portfolio Dashboard ("Quality Core"); overview/tech stack live in `README.md` — do not duplicate.
   - **Architecture:** `src/core/` domain models (source of truth), `src/etl/` extract→validate→load, `src/analysis/` pure financial math, `src/app/` Streamlit UI; `config/` YAML strategy definitions; `data/` local Parquet data lake (atomic writes).
   - **Streamlit MVC:** pages (`src/app/pages`) are minimal entry points with NO calculation logic; logic (`src/app/logic`) does data fetching/caching/processing; views (`src/app/views`) are pure UI rendering (Plotly, `st.*` widgets). Organization rule: simple feature → single file (e.g. `overview.py`); complex feature → subdirectory with `__init__.py` (e.g. `stock_detail/`).
   - **Finance conventions:** TTM coalescing engine for mixed-frequency fundamentals (annual + quarterly) with data-age staleness flags (>100 days); Pydantic models as strict validation / anti-corruption layer at ingestion (yfinance fields are unstable); `adjusted_close` is the primary price field for performance calcs; `FinancialMetric` enum maps raw API keys to internal standard names; config-driven factor strategies.
   - **Checkpoint:** pause here for user review of the `## Project-Specific Rules` section before continuing.
2. **Replace `opencode.json`** with the template file verbatim.
3. **Sync `.opencode/commands/`**: overwrite `plan-feature.md` and `implement-plan.md`, add `sync-template.md` — all copied verbatim from the template.
4. **Delete legacy Copilot files**: `git rm .github/copilot-instructions.md .github/copilot-instructions.general.md .github/prompts/plan-feature.prompt.md .github/prompts/implement-plan.prompt.md`.
5. **Verify CI job name**: `.github/workflows/ci.yml` already defines `jobs.quality-gate` and the `main-protection` ruleset requires check `quality-gate` — no edit.
6. **Check for dangling references**: `rg -n "copilot-instructions|\.github/prompts" .` should only hit the excluded leftovers (untracked `promt.md`, `REPO_AUDIT.md`, historical `docs/work/reviews/just-setup.md`).
7. **Commit & PR** (handled by `/implement-plan` on branch `chore/sync-template` per `/sync-template`; never commit to `main`): Conventional Commit e.g. `chore: sync agent config with py-project-template (AGENTS.md, opencode.json, commands)`, explicit `git add <file>` per file, push, open PR with `Closes #90`.

## 4. Verification

- `uv run just check` — ruff + ruff-format + mypy must pass (config/docs only, no Python changes).
- `uv run just test` (i.e. `uv run pytest`) — full test suite must pass.
- `python3 -m json.tool opencode.json > /dev/null` — `opencode.json` is valid JSON.
- `rg -n "copilot-instructions|\.github/prompts" .` — no dangling references outside the known leftovers listed in Out of Scope.
- Manual (OpenCode UI, after reload): `AGENTS.md` is loaded as the instructions file; slash commands `/plan-feature`, `/implement-plan`, `/sync-template` exist and are self-contained; `uv run just check` / `uv run just test` execute without permission prompts (bash allowlist).
- Manual (GitHub): the PR diff contains only the files listed in section 2; CI job `quality-gate` runs green on the PR.
