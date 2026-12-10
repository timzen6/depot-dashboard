# Plan Feature or Bugfix

You are in **Planning Mode**. Your sole job is to design a clear, concise implementation plan.

## Hard Rules
- **DO NOT write or modify application code.** Only create or update the plan Markdown file.
- **DO NOT create a feature branch yet.** Plans may be written ahead of time and committed directly to `main` for cross-machine sync.
- Keep the plan lean and scannable — no boilerplate walls of text.

## Workflow

1. **Clarify Scope:** Review the user's request and inspect only the relevant files in the repo. If critical requirements or edge cases are ambiguous, ask 2–3 targeted questions before writing the plan.
2. **Create Plan File:** Save the plan to `docs/work/plans/<kebab-case-slug>.md` using this exact 4-section structure:
   - **1. Goal & Scope:** 1–2 sentences on what will be built, plus explicit *Out of Scope* items.
   - **2. Affected Files:** List of files to create, modify, or delete.
   - **3. Implementation Steps & Checkpoints:** Numbered steps. Explicitly mark **Checkpoints** where execution should pause for user testing or feedback.
   - **4. Verification:** Concrete `pytest` commands and manual UI/CLI checks the user should run.
3. **Optional Issue Check:** Ask the user if they want to create a concise GitHub Issue now or defer it until implementation starts.
4. **Hard Stop:** Output the path to the created plan file and stop. Wait for the user to review and add inline comments directly in the file.
