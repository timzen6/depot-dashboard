# Documentation

## Areas

| Path | Purpose | Committed? |
| :--- | :--- | :--- |
| `structure.md`, `domain-model.md` | Living architecture & domain reference | ✅ Yes |
| `adr/decisions.md` | Architecture Decision Records (single file) | ✅ Yes |
| `knowledge/` | Learnings & technical deep dives | ✅ Yes |
| `work/plans/` | Active & backlog feature plans / WI specs | ✅ Yes (deleted before the implementing PR is opened) |
| `work/reviews/` | Temporary branch review notes; template sync reports are PR-only | ⚠️ Manual only |
| `work/ideas/` | Raw ideas & scratchpad | ⚠️ Manual only (never auto-staged) |
| `assets/` | Screenshots referenced by root `README.md` | ✅ Yes |

*Legend:* ✅ Committed by default · ⚠️ Not gitignored, but committed only manually by the user.

---

## Cross-References & Conventions

- **Completed WI reports** (e.g., `WI-01`) live in the top-level `reports/` folder.
- **Default LLM Context:** Root `README.md` and `adr/decisions.md` are loaded by `devkit context` (configured via `context_docs` under `[tool.devkit]` in `pyproject.toml`). `structure.md` and `domain-model.md` remain concise living references, not duplicated schema sources.
- **Naming:** All Markdown files use `kebab-case` (e.g., `my-feature-plan.md`).
- **Plan lifecycle:** Feature plans in `work/plans/` are created via `/plan-feature` and executed via `/implement-plan`: one feature per branch, working through the numbered steps in order and opening a draft PR after verification. Completed single-feature plans are deleted; multi-feature parent plans are preserved and updated with a focused child plan, checklist item, or status note instead of being deleted or marked wholly complete. Promote lasting architectural decisions to `adr/decisions.md`.
- **Template drift reports:** `/sync-template` presents the Step 1 scan report in the conversation, not as a committed file. Before opening the sync PR, it deletes any existing `work/reviews/template-drift-*.md` file and embeds the full report in the PR body inside a collapsible section.
- **Ideas:** `work/ideas/` is a manual-only scratchpad — AI agents never stage or modify files there unless explicitly asked.
- **Single doc source:** Setup, stack, and layout are documented once in the root `README.md`; reference it instead of duplicating content here.
