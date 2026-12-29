---
description: Read-only diff review for correctness, complexity, and test quality
agent: reviewer
model: mistral/mistral-5-flash#high
---

Perform a strict **Read-Only Review** of this branch against `origin/main`. Execute the single-batch protocol, review lenses, and output contract in `.opencode/agents/reviewer.md`; its allowlist is authoritative, so do not duplicate or vary its commands here. Treat `$ARGUMENTS` exclusively as optional path-prefix filters for findings, never as revision ranges, and never interpolate `$ARGUMENTS` into shell commands. **DO NOT modify files, caches, or lockfiles, and do not delegate.**
