# Documentation

## Areas

| Path | Purpose | Committed? |
| :--- | :--- | :--- |
| `structure.md`, `domain-model.md` | Living architecture & domain reference | ✅ Yes |
| `adr/decisions.md` | Architecture Decision Records (single file) | ✅ Yes |
| `knowledge/` | Learnings & technical deep dives | ✅ Yes |
| `work/plans/` | Active & backlog feature plans / WI specs | ✅ Yes (deleted on PR merge) |
| `work/reviews/` | Temporary branch review notes | ✅ Yes |
| `work/ideas/` | Raw ideas & scratchpad | ⚠️ Manual only (never auto-staged) |
| `assets/` | Screenshots referenced by root `README.md` | ✅ Yes |

*Legend:* ✅ Committed by default · ⚠️ Not gitignored, but committed only manually by the user.

---

## Cross-References & Conventions

- **Completed WI reports** (e.g., `WI-01`) live in the top-level `reports/` folder.
- **Default LLM Context:** `README.md`, `domain-model.md`, `structure.md`, and `adr/decisions.md` are loaded by `devkit context` (configured via `context_docs` under `[tool.devkit]` in `pyproject.toml`).
- **Naming:** All Markdown files use `kebab-case` (e.g., `my-feature-plan.md`).
- **Plan Lifecycle:** Feature plans in `work/plans/` are temporary working documents. Delete the plan file in the final commit before merging the PR; promote lasting architectural decisions to `adr/decisions.md`.
