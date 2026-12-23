# Project Structure

## Top-level responsibilities

- `src/core/`: Domain models, schemas, and shared infrastructure.
- `src/etl/`: Extract, validate, and load provider data into local Parquet storage.
- `src/analysis/`: Pure financial calculations and portfolio analytics.
- `src/app/`: Streamlit pages, UI logic, and rendering.
- `config/`: YAML-backed strategy, universe, portfolio, and application settings.
- `tests/`: Deterministic unit and Streamlit integration tests.

## Dependency direction

- `src/app/` coordinates `src/analysis/` and `src/core/`; new dependencies should point toward domain and analysis, not back into the UI.
- `src/analysis/` consumes domain definitions from `src/core/`.
- `src/etl/` owns provider I/O and validation before data reaches analytics; `config/` parameterizes these boundaries.
- `tests/` consumes public modules; production modules never depend on tests.
