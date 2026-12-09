Code Review
1. Critical Bugs & Errors

    Secret Leakage in .aider.conf.yaml: Adding .env to the read: list sends your environment variables (including MISTRAL_API_KEY and any future secrets) into the LLM prompt context on every turn. Aider loads .env automatically for authentication—it should never be in read:.

    Operator Precedence Bug in src/app/views/constants.py (lines 130–131): In the else branch of assign_info_emojis, .alias("info") is chained only to the second expression (pl.col(sector_col)...). In Polars, binary operations inherit the output name of the left-hand operand, so this overwrites country_col instead of creating an "info" column.

    Potential AttributeError in src/dev_commands.py (dev_project_export): item.get("content", {}).get("number") will raise an AttributeError if GitHub returns "content": null (e.g., for certain draft items), because .get() only falls back to {} when the key is absent, not when its value is None.

2. Formal Issues

    Stale Documentation in docs/aider-setup.md: The guide still references Makefile and make aider, even though Makefile was deleted and replaced by justfile (just aider) in this branch.

    Unpinned Dependency in pyproject.toml: tenacity is added without a minimum version constraint, unlike every other dependency in the file.

    Project Convention Violation (src/dev_commands.py): .github/copilot-instructions.general.md mandates atomic writes (write to .tmp, then rename), but dev_context, dev_project_export, and dev_pr_diff write directly via output.write_text(...).

3. Optional Improvements

    CWD Assumption in src/dev_commands.py (dev_context): Using Path.cwd() as repo_root breaks if qc dev context is invoked from a subdirectory. Resolving the repo root via git rev-parse --show-toplevel (or relative to __file__) would make it location-independent.

    Redundant shutil.which Checks (src/dev_commands.py): _run() already catches FileNotFoundError and logs a clean error message, making the upfront shutil.which("git") and shutil.which("gh") checks slightly redundant (though keeping the custom install URL for gh is reasonable).

4. Nice-to-Haves

    Hardcoded Defaults in src/main.py: --owner defaults to "timzen6" in parser_dev_export. Fine for a personal repo, though pulling it from config or gh context would make the CLI more portable.

    Scope Separation: This PR mixes three distinct concerns (task runner migration make → just, Aider/Copilot instruction refactoring, and Polars/Streamlit bug fixes). Keeping these in separate PRs in the future will make reverts and git blame cleaner.
