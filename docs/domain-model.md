# Domain Model Architecture

Domain models are the anti-corruption boundary between unstable provider payloads and local analytics.
Pydantic validation happens at ingestion, before wide-format records reach Parquet storage.
Wide rows keep each report's related fields together, avoiding metric-name mappings and long-format joins.
Deriving the fundamentals schema from its Pydantic model keeps bulk storage aligned with validation.

Authoritative definitions—not duplicated here—live in:
- [Domain entities, enums, and Parquet schemas](../src/core/domain_models.py)
- [Valuation metrics, eligibility, and staleness rules](../src/analysis/valuation_baseline.py)
- [YAML-backed application settings](../src/config/settings.py)

Change code and its boundary tests first; update this overview only when the architectural rationale changes.
