# Plan: Restructure `docs/`

**Date:** 2026-11-29
**Status:** Approved plan — not yet implemented
**Author:** planning session with OpenCode

---

## 1. Goal

Give `docs/` a proper, intentional structure instead of the current flat pile plus
ad-hoc subfolders. Define clear areas (ideas, in-progress tracking, WI definitions,
major documentation, ADRs, learnings, in-depth knowledge), decide what is committed
vs. local-only, and keep all existing references working.

---

## 2. Current state analysis

### 2.1 Layout

Flat files plus 3 subfolders (`assets/`, `development/`, `review/`), mixed naming
styles (`UPPER_SNAKE` vs `snake_case`), 4 items not tracked in git.

### 2.2 File inventory

| File | What it actually is | Tracked in git? |
|---|---|---|
| `ARCH_DECISIONS.md` | ADRs (001–004), single-file format | yes |
| `STRUCTURE.md` | Major doc: architecture & MVC structure | yes |
| `DOMAIN_MODEL.md` | Major doc: domain entities/enums reference | yes |
| `aider-setup.md` | Setup guide for AI tooling (flagged stale in `review/just-setup.md`) | yes |
| `STREAMLIT_APP.md` | Titled "WI-08" — effectively a WI spec for the app structure | yes |
| `streamlit_strategy.md` | Learnings ("captured so we don't start from zero") | yes |
| `polars_metrics_engine.md` | In-depth knowledge: deep dive on the Polars metrics engine | yes |
| `overview_grouped_positions_table.md` | WI definition / feasibility verdict for a feature | **no** (untracked) |
| `development/group-fix.md` | In-progress dev tracking (bug analysis, "fix not yet implemented") | **no** (untracked) |
| `review/just-setup.md` | Review output for a branch | **no** (untracked) |
| `assets/*.png` (6 files) | Screenshots referenced by `README.md` | yes |
| `.DS_Store` | Junk | **no** (untracked) |

### 2.3 External references that constrain the restructure

- `README.md` → `docs/assets/overview_charts.png`, `docs/assets/stock_screener_2.png`,
  `docs/assets/qc_structure.png` → **`docs/assets/` must stay at that exact path**
  (or `README.md` must be updated).
- `src/dev_commands.py:18` and `src/main.py` (~line 402) hardcode
  `docs/STRUCTURE.md` and `docs/ARCH_DECISIONS.md` as default LLM-context files for
  `qc dev context` → moving/renaming those two files requires a small code change.
- Internal doc cross-links:
  - `development/group-fix.md:72` → `docs/overview_grouped_positions_table.md:20`
  - `review/just-setup.md:12` → `docs/aider-setup.md` (stays valid — file doesn't move)
- WI convention already exists outside `docs/`: `reports/WI-01-provider-evaluation.md`
  (tracked), plus WI-02/03/06/08 referenced in `tests/`, `playground/`, `STREAMLIT_APP.md`.
- No other code references the moved docs (verified: `STREAMLIT_APP.md`,
  `DOMAIN_MODEL.md`, `streamlit_strategy.md`, `polars_metrics_engine.md` are
  unreferenced outside `.aider.chat.history.md`).

---

## 3. Requirements (rephrased)

1. `docs/` gets an intentional structure with distinct areas for:
   **ideas** (raw, uncommitted thoughts), **in-progress task tracking** (dev analyses,
   bug investigations, review outputs), **task/WI definitions** (specs & feasibility
   verdicts like WI-08 and the grouped-positions verdict), **major documentation**
   (structure, domain model, setup guides), **ADRs**, **learnings** (post-hoc "what
   worked"), and **in-depth knowledge** (deep dives like the Polars engine).
2. Areas may share a folder — not every area needs its own folder.
3. Selective commit policy: some areas stay local-only (deliberately gitignored),
   the rest is committed.
4. Don't break existing references (README assets, `dev_commands.py`/`main.py`
   defaults, internal doc links); clean up `.DS_Store`.
5. Add a `docs/README.md` index so the structure is discoverable.

---

## 4. Decisions (judgment calls, answered 2026-11-29)

| # | Question | Decision |
|---|---|---|
| 1 | Commit boundary — what stays local-only? | **Only `work/ideas/` is local-only** (plus `.DS_Store`). In-progress tracking, reviews and WI specs/verdicts are committed. The previously untracked files get `git add`ed. |
| 2 | Top-level `reports/` (WI-01 completed report)? | **Keep `reports/` as-is** and cross-link it from `docs/README.md`. `docs/work/` holds WI definitions; completed WI reports stay in `reports/`. |
| 3 | ADR layout? | **Single file** in `adr/` (only 4 ADRs today). |
| 4 | Naming + code refs? | **Normalize to kebab-case** and update the code references in `src/dev_commands.py` and `src/main.py`. |
| 5 | `STREAMLIT_APP.md` vs `STRUCTURE.md` overlap? | **Keep both in different areas**: `structure.md` = living architecture doc at root; `wi-08-streamlit-app.md` = WI-08 spec under `work/`. |
| 6 | Index file? | **Yes — add `docs/README.md`** with areas, commit policy, naming conventions. |

---

## 5. Target structure

```
docs/
├── README.md                                  # NEW: index of areas, commit policy, conventions
├── structure.md                               # ← STRUCTURE.md (renamed kebab-case)
├── domain-model.md                            # ← DOMAIN_MODEL.md (renamed)
├── aider-setup.md                             # unchanged (already kebab-case, stays at root)
├── assets/                                    # unchanged — pinned by README.md image links
├── adr/
│   └── decisions.md                           # ← ARCH_DECISIONS.md (single-file ADR format)
├── knowledge/                                 # learnings + in-depth knowledge combined
│   ├── streamlit-strategy.md                  # ← streamlit_strategy.md
│   └── polars-metrics-engine.md               # ← polars_metrics_engine.md
└── work/                                      # WI defs + in-progress tracking + ideas
    ├── wi-08-streamlit-app.md                 # ← STREAMLIT_APP.md
    ├── verdict-grouped-positions-table.md     # ← overview_grouped_positions_table.md
    ├── in-progress/
    │   ├── group-fix.md                       # ← development/group-fix.md
    │   └── reviews/
    │       └── just-setup.md                  # ← review/just-setup.md
    └── ideas/                                 # local-only, gitignored
```

**Area mapping:** major docs at root (`structure.md`, `domain-model.md`,
`aider-setup.md`) · ADRs in `adr/` · learnings + deep dives combined in `knowledge/` ·
WI specs, in-progress analyses, reviews and ideas combined under `work/` ·
`reports/` stays top-level for completed WI reports (e.g. WI-01), cross-linked from
`docs/README.md`.

**Commit policy:** everything is committed except `docs/work/ideas/` and
`.DS_Store` (both gitignored).

---

## 6. Implementation steps

### 6.1 File moves / renames

| From | To |
|---|---|
| `docs/STRUCTURE.md` | `docs/structure.md` |
| `docs/DOMAIN_MODEL.md` | `docs/domain-model.md` |
| `docs/ARCH_DECISIONS.md` | `docs/adr/decisions.md` |
| `docs/streamlit_strategy.md` | `docs/knowledge/streamlit-strategy.md` |
| `docs/polars_metrics_engine.md` | `docs/knowledge/polars-metrics-engine.md` |
| `docs/STREAMLIT_APP.md` | `docs/work/wi-08-streamlit-app.md` |
| `docs/overview_grouped_positions_table.md` | `docs/work/verdict-grouped-positions-table.md` |
| `docs/development/group-fix.md` | `docs/work/in-progress/group-fix.md` |
| `docs/review/just-setup.md` | `docs/work/in-progress/reviews/just-setup.md` |

Unchanged: `docs/aider-setup.md`, `docs/assets/*`, `docs/development/` (this plan file
lives there until the restructure; afterwards `development/` can be removed).

Use `git mv` for tracked files; plain `mv` + `git add` for the previously untracked ones.

### 6.2 Code reference updates (kebab-case renames)

1. `src/dev_commands.py:18`:
   ```python
   DEFAULT_CONTEXT_DOCS = ["README.md", "docs/structure.md", "docs/adr/decisions.md"]
   ```
2. `src/main.py` (~line 402), help text:
   ```
   (default: README.md docs/structure.md docs/adr/decisions.md)
   ```

### 6.3 Internal doc link updates

1. `docs/work/in-progress/group-fix.md:72`:
   `docs/overview_grouped_positions_table.md:20` → `docs/work/verdict-grouped-positions-table.md:20`
2. `docs/work/in-progress/reviews/just-setup.md:12` references `docs/aider-setup.md` —
   still valid, no change.

### 6.4 `.gitignore` additions

```gitignore
.DS_Store
docs/work/ideas/
```

### 6.5 New `docs/README.md`

See draft in section 7.

### 6.6 Git

`git add` the formerly untracked files now living under `docs/work/` so the
"everything except `ideas/` is committed" policy is deliberate, not accidental.

---

## 7. Draft content for `docs/README.md`

```markdown
# Documentation

## Areas

| Path | Purpose | Committed? |
|---|---|---|
| `structure.md`, `domain-model.md`, `aider-setup.md` | Major documentation: architecture, domain model, tooling setup | yes |
| `adr/decisions.md` | Architecture Decision Records (single file) | yes |
| `knowledge/` | Learnings + in-depth deep dives (Streamlit strategy, Polars metrics engine) | yes |
| `work/` | WI definitions/specs, in-progress analyses, reviews | yes |
| `work/ideas/` | Raw ideas, not yet committed to anything | **no** (gitignored) |
| `assets/` | Screenshots referenced by the top-level README | yes |

Completed WI reports (e.g. WI-01) live in the top-level `reports/` folder.

`structure.md` and `adr/decisions.md` are the default LLM context for `qc dev context`
(see `DEFAULT_CONTEXT_DOCS` in `src/dev_commands.py`).

## Conventions

- Markdown files use kebab-case names (`my-doc.md`).
- Keep docs next to where they are used; this folder is for cross-cutting docs only.
```

---

## 8. Notes & follow-ups

- `aider-setup.md` is flagged stale in `work/in-progress/reviews/just-setup.md`
  (references deleted Makefile; should be `just aider`) — fix separately, not part
  of this restructure.
- This plan file itself: keep in `docs/development/` for now; after the restructure
  it can move to `docs/work/in-progress/` (or be deleted once implemented).
- Verify after implementation: `qc dev context` still picks up the renamed default
  docs, and `README.md` images still render.
