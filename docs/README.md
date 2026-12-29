# Documentation

## Areas

| Path | Purpose | Committed? |
| :--- | :--- | :--- |
| `structure.md`, `domain-model.md` | Living architecture & domain reference | ✅ Yes |
| `adr/decisions.md` | Architecture Decision Records (single file) | ✅ Yes |
| `knowledge/` | Learnings & technical deep dives | ✅ Yes |
| `work/plans/` | Active feature plans (transient working docs) | ✅ Yes (removed during final implementation cleanup) |
| `work/audits/` | Transient local codebase audit snapshots | ❌ No (gitignored) |
| `work/reviews/` | Temporary branch review notes; template sync reports are PR-only | ⚠️ Manual only |
| `work/ideas/` | Raw ideas & scratchpad | ⚠️ Manual only (never auto-staged) |
| `assets/` | Screenshots referenced by root `README.md` | ✅ Yes |

*Legend:* ✅ Committed by default · ⚠️ Not gitignored, but committed only manually by the user · ❌ Gitignored and local only.

---

## Cross-References & Conventions

- **Completed WI reports** (e.g., `WI-01`) live in the top-level `reports/` folder.
- **Default LLM Context:** Root `README.md` and `adr/decisions.md` are loaded by `devkit context` (configured via `context_docs` under `[tool.devkit]` in `pyproject.toml`). `structure.md` and `domain-model.md` remain concise living references, not duplicated schema sources.
- **Naming:** All Markdown files use `kebab-case` (e.g., `my-feature-plan.md`).
- **Plan lifecycle:** Feature plans in `work/plans/` are created via `/plan-feature` and implemented via `/implement-plan`. Small/medium work defaults to one feature on one branch with one draft PR. Larger work may be split into sequential, independently green PR slices within one plan file; implement one slice per branch and mark only that slice complete. Preserve the full plan in the implementing PR body. For single-PR plans, delete an untracked plan locally without a cleanup commit; if previously committed, delete and stage it before creating the final implementation commit so its deletion is included there. For multi-PR plans, preserve the parent and remaining unchecked slices until the final slice; delete an untracked parent locally, while a previously committed parent requires a dedicated docs commit. Preserve multi-feature coordination plans until all their features are complete. Promote lasting architectural decisions to `adr/decisions.md`.
- **Audit reports:** `/audit-codebase` writes dated local snapshots to `work/audits/`; these reports are gitignored and must not be committed by agents.
- **Template drift reports:** `/sync-template` presents the Step 1 scan report in the conversation, not as a committed file. Before opening the sync PR, it deletes any existing `work/reviews/template-drift-*.md` file and embeds the full report in the PR body inside a collapsible section.
- **Ideas:** `work/ideas/` is a manual-only scratchpad — AI agents never stage or modify files there unless explicitly asked.
- **Single doc source:** Setup, stack, and layout are documented once in the root `README.md`; reference it instead of duplicating content here.
