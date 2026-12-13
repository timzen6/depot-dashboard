# Documentation

## Areas

| Path | Purpose | Committed? |
| :--- | :--- | :--- |
| `structure.md`, `domain-model.md` | Living architecture & domain reference | ✅ Yes |
| `adr/decisions.md` | Architecture Decision Records (single file) | ✅ Yes |
| `knowledge/` | Learnings & technical deep dives | ✅ Yes |
| `work/plans/` | Active & backlog feature plans / WI specs | ✅ Yes (deleted before the implementing PR is opened) |
| `work/reviews/` | Temporary branch review notes | ✅ Yes |
| `work/ideas/` | Raw ideas & scratchpad | ⚠️ Manual only (never auto-staged) |
| `assets/` | Screenshots referenced by root `README.md` | ✅ Yes |

*Legend:* ✅ Committed by default · ⚠️ Not gitignored, but committed only manually by the user.

---

## Cross-References & Conventions

- **Completed WI reports** (e.g., `WI-01`) live in the top-level `reports/` folder.
- **Default LLM Context:** `README.md`, `domain-model.md`, `structure.md`, and `adr/decisions.md` are loaded by `devkit context` (configured via `context_docs` under `[tool.devkit]` in `pyproject.toml`).
- **Naming:** All Markdown files use `kebab-case` (e.g., `my-feature-plan.md`).
- **Plan lifecycle:** Feature plans in `work/plans/` are created via `/plan-feature` and executed via `/implement-plan`, which runs straight through to the PR. Plans are temporary: `/implement-plan` deletes the plan file before opening the PR (embedding the full plan in the PR body), so an approved PR can be squash-merged immediately. Promote lasting architectural decisions to `adr/decisions.md`.
- **Template drift reports:** `/sync-template` writes its Step 1 scan report to `work/reviews/template-drift-<YYYY-MM-DD>.md`; it is committed on the `chore/sync-template` branch together with the applied updates.
- **Ideas:** `work/ideas/` is a manual-only scratchpad — AI agents never stage or modify files there unless explicitly asked.
- **Single doc source:** Setup, stack, and layout are documented once in the root `README.md`; reference it instead of duplicating content here.
