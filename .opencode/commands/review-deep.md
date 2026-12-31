---
description: Deep read-only architecture and financial-logic review
agent: reviewer
model: requesty/gpt-6.2-sol@eu#medium
---

Perform a deep, strict **Read-Only Review** of this branch against `origin/main`. Execute the single-batch protocol and output contract in `.opencode/agents/reviewer.md`; its allowlist is authoritative, so do not duplicate or vary its commands here. Treat `$ARGUMENTS` exclusively as optional path-prefix filters for findings, never as revision ranges, and never interpolate `$ARGUMENTS` into shell commands. **DO NOT modify files, caches, or lockfiles, and do not delegate.**

In addition to the standard review lenses, apply correctness and simplicity/readability as co-equal mandates to these domain checks; favor the smallest, flattest fix and explicit deletion/consolidation over new wrappers or defensive ceremony:
- **Financial invariants:** ratio denominator guards, valuation baselines, Pydantic validation at ingestion boundaries, and schema-preserving empty DataFrames.
- **Streamlit/Pandas view boundaries:** preserve UI layer boundaries, keep Pandas conversion and `Styler` usage exclusively in `src/app/views/`, and subset display frames to visible columns before rendering.
