set windows-shell := ["powershell.exe", "-NoLogo", "-Command"]

base_branch := env("BASE_BRANCH", "origin/main")

# Show available commands
default:
    @just --list

# Create and push from origin/main via devkit; export the name rather than interpolating it into shell source.
new-branch $name:
    {{ if os_family() == "windows" { "devkit new-branch \"$env:name\" --base origin/main" } else { "devkit new-branch \"$name\" --base origin/main" } }}

# Run pre-commit checks on all files
pc:
    uv run pre-commit run --all-files

# Run CI quality checks (lint, format, strict type-check)
check:
    uv run ruff check .
    uv run ruff format --check .
    uv run mypy --strict src

# Run the complete quality gate (alias for check + test)
verify: check test

# Run tests (e.g. just test -k foo)
test *args:
    uv run pytest -q --tb=short {{args}}

# Rebuild the saved golden reports without network calls
test-golden *args:
    uv run pytest -v -rs -m golden tests/test_extract_golden.py {{args}}

# Slice and extract the golden PDFs with the configured LLM provider
test-golden-live *args:
    uv run --extra extract pytest -v -rs -m golden_live tests/test_extract_golden.py {{args}}

# --- Project-specific recipes (do not backport to py-project-template) ---

# Update asset metadata (e.g. just meta --full)
meta *flags:
    uv run qc meta {{flags}}

# Run fundamentals ETL pipeline (e.g. just fundamentals --reset-ticker MTD)
fundamentals *flags:
    uv run qc fundamentals {{flags}}

# Audit fresh 20Y yfinance histories without modifying local data
audit-history *flags:
    uv run qc audit-history {{flags}}

# Slice raw annual reports into reviewable statement PDFs, then stop
slice-report *flags:
    uv run --extra extract qc slice-report {{flags}}

# Extract structured evidence from existing slices, then stop
extract-report *flags:
    uv run --extra extract qc extract-report {{flags}}

# Merge persisted evidence into the curated annual ledger offline
build-curated *flags:
    uv run qc build-curated {{flags}}

# Seed and rebuild the golden reports through curated JSON
prepare-golden:
    uv run --extra extract qc slice-report --golden
    uv run --extra extract qc extract-report --golden
    uv run qc build-curated --golden

# Promote reviewed fiscal years to verified=true
verify-curated *flags:
    uv run qc verify-curated {{flags}}

# Run metadata + ETL pipeline (e.g. just etl --full)
etl *flags:
    uv run qc meta {{flags}}
    uv run qc etl {{flags}}

# Create compressed data snapshots
snapshot:
    uv run qc snapshot

# Launch the Streamlit dashboard
app:
    uv run streamlit run src/app/00_Startpage.py

# Serve read-only local research tools over MCP stdio
mcp:
    uv run python -m src.mcp_server

# Inspect configured Parquet schemas without modifying local data
inspect-schema:
    uv run python -m src.inspection schema

# Summarize configured and observed currencies without modifying local data
inspect-currency:
    uv run python -m src.inspection currency

# Summarize portfolios and configured defaults without modifying local data
inspect-portfolio:
    uv run python -m src.inspection portfolio

# Bundle project docs into a Markdown payload and copy to clipboard (global devkit CLI)
get-context:
    devkit context

# Bundle agent instructions and OpenCode files into a Markdown payload (global devkit CLI)
agent-context:
    devkit context --files AGENTS.md opencode.jsonc .opencode/commands/* .opencode/skills/*/* pyproject.toml

# Export GitHub Project items to llm_inputs/project_items.json (global devkit CLI)
project-export:
    devkit project-export 1

# Run pre-commit, then generate a PR diff report against the base branch (global devkit CLI)
pr-diff branch=base_branch: pc
    devkit pr-diff --base {{branch}}
