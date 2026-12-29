---
description: Read-only diff review for bugs, complexity bloat, boundary leaks, and test quality
agent: reviewer
---

## Review Lenses
1. **Correctness & Contracts:** Real bugs, swallowed errors, broken invariants, or missing behavioral tests for changed logic.
2. **Consolidation & Boundary Leaks:** Duplicated repo helpers/pipelines, architecture or layer-boundary violations defined in `AGENTS.md`, read paths instantiating write stacks, dead/single-use abstractions, or spikes/unnecessary deps added to `src/`.
3. **Test Hygiene:** Zero-assertion or repo-mutating tests (must use `tmp_path`), over-mocking private internals, or unnecessary `tests/conftest.py` growth.
