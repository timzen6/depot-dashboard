# Analysis: Custom groups missing for transaction-only positions in transactional portfolios

**Status:** ✅ Implemented 2026-12-09 on branch `bug/86-custom-groups-transaction-only-positions` (issue #86). 39/39 tests, ruff + mypy green; real `qc_transact` config resolves all 20 tickers to groups (see §6).
**Date:** 2026-11-28 (analysis), 2026-12-09 (fix)

**Symptom:** In a `transactional` portfolio, a ticker that enters the portfolio only
via a `transactions:` entry (not via `positions:`) always shows up with custom
group `"N/A"` on the Overview page, even when `group:` is set on the transaction
in `config/portfolios.yaml` (see `qc_transact`: e.g. `MC.PA`, `RO.SW`, `8001.T`,
`AI.PA`, `SPGI`, `V`, `NOVO-B.CO`, `OR.PA`, `MBGL`).

---

## 1. Root cause — two layers, both missing code

### 1.1 Schema layer: `group` on transactions is silently discarded

`Transaction` (`src/core/domain_models.py:427-444`) has only
`date, ticker, type, shares, price, fee` — **no `group` field**.

Its config is `model_config = ConfigDict(frozen=True)` without `extra="forbid"`,
so pydantic's default `extra="ignore"` silently drops `group:` keys from YAML
transactions. No error, no warning.

Reproduction (project venv):

```python
PortfoliosConfig(**{"portfolios": {"qc_transact": {
    "type": "transactional", "start_date": "2025-01-01",
    "positions": [{"ticker": "MSFT", "shares": 5.0, "group": "Tech"}],
    "transactions": [{"date": "2025-12-03", "type": "buy",
                      "ticker": "MC.PA", "shares": 5.0, "group": "Luxury"}],
}}})
# -> tx.model_fields_set == ['date', 'shares', 'ticker', 'type']  (group gone)
# -> hasattr(tx, "group") == False
```

### 1.2 Engine layer: ticker→group map is built only from `positions`

`PortfolioEngine.calculate_portfolio_history` (`src/analysis/portfolio.py:41`):

```python
ticker_to_group = {pos.ticker: getattr(pos, "group", None) for pos in portfolio.positions}
```

Tickers that appear **only** in `transactions` are not in this map, so
`ticker_to_group.get(t, None)` → `None` → filled with `"N/A"`
(`src/analysis/portfolio.py:68-73`).

Reproduction (synthetic prices, `MSFT` in positions, `MC.PA` via transaction only):

```
Case A (group on transaction):  MC.PA -> "N/A",  MSFT -> "Tech"
```

Note: `Portfolio.tickers` (`src/config/models.py:60-63`) **does** union in
transaction tickers, so price data is fetched and the position is valued and shown
— only the group label is lost. That is why the bug looks like "the group setting
is ignored" rather than a missing position.

### 1.3 Downstream consumers

`group` is consumed only via the column injected at
`src/analysis/portfolio.py:68-73`:

- `src/app/pages/01_Overview.py:160` — stock breakdown chart (`group_column="group"`)
- `src/app/views/overview.py` — grouped positions table (`"group": "Custom Group"`,
  `aggregate_positions_by_group`), treemaps (`path=["asset_type", "group"]`,
  `path=["group", "asset_type", "ticker"]`), sunburst (`names="group"`)

So fixing the mapping in the engine fixes **all** consumers at once.
Documented in `docs/work/plans/verdict-grouped-positions-table.md:20` (group comes from
`Position.group` via the engine).

### 1.4 The plausible workaround is not a real workaround

Adding a shares-less position (`- ticker: MC.PA` + `group: Luxury`) under
`positions:` parses (the shares requirement in `Portfolio.model_post_init` only
applies to `absolute` portfolios), and in a test the engine's
`delta=None` initial event happened to survive null propagation — but this is
accidental:

- `_calculate_transactional` (`src/analysis/portfolio.py:186-194`) emits a phantom
  transaction event with `delta=None` at `start_date`.
- The Admin editor (`src/app/pages/09_Admin.py:148-154`) computes
  `shares * close_EUR` → null value; `update_position_share_count` treats
  `shares <= 0` as removal.

Not a supported path.

---

## 2. Edge case: same ticker, different groups in different transactions

**Question:** what if the same ticker carries different `group` values in
different transactions (e.g. buy `V` as `Finance` in January, buy more `V` as
`Core` in March)?

**Constraint from the downstream data model:** `group` is a single value **per
ticker**, not per transaction and not per date. The engine injects it as one
constant column per ticker row (`src/analysis/portfolio.py:68-73`), and every
consumer assumes one group per ticker: `df_latest` is one row per ticker
(`src/app/pages/01_Overview.py:113`), and the grouped tables / treemaps /
sunburst in `src/app/views/overview.py` group by that single column. Time-varying
groups are therefore **not representable** in the UI today.

Options considered:

| Option | Semantics | Assessment |
|---|---|---|
| **A. Deterministic per-ticker resolution + warning (recommended)** | `positions.group` wins if the ticker is in `positions:`; otherwise the **first** transaction with a `group` defines it (the "entry" group). Later transactions with a different group for the same ticker are ignored and logged as a warning. | Matches the downstream per-ticker model; deterministic; backwards compatible. Append-only transaction logs keep working. |
| B. Latest-transaction-wins | The group of the most recent dated transaction with a `group` wins. | Intuitive for re-grouping, but appending a transaction silently re-groups the entire history — bad for reproducibility. Not recommended as default. |
| C. Time-varying group (per ticker+date) | Propagate the group along the transaction timeline so `group` changes on the re-grouping date. | Feasible in the engine, but breaks the one-group-per-ticker assumption: `df_latest` would need a "current group" rule and historical group totals would shift at the re-grouping date. Out of scope unless explicitly requested. |
| D. Hard validation error on conflict | Portfolio fails to load when one ticker has conflicting groups. | Too aggressive for append-only logs: one new transaction with a different group breaks the whole portfolio. Warning + deterministic precedence is safer. |

**Recommendation: Option A.** Resolution rule: `positions.group` > first
`transactions.group` for that ticker. On conflict, `logger.warning` lists the
ticker, the kept group, and the ignored groups. In the current
`config/portfolios.yaml` all groups per ticker are consistent (checked
`qc_transact`), so this changes nothing for existing data.

---

## 3. Suggested fixes

### Fix A (recommended) — `group` as a first-class field on transactions

1. Add to `Transaction` (`src/core/domain_models.py`):
   ```python
   group: str | None = Field(default=None, description="Optional group/category for this transaction's ticker")
   ```
2. Merge transaction groups into the map in
   `PortfolioEngine.calculate_portfolio_history` (`src/analysis/portfolio.py:41`),
   applying the Option-A precedence from section 2 (position group wins, else first
   transaction group; conflicts logged as a warning):
   ```python
   ticker_to_group = {pos.ticker: pos.group for pos in portfolio.positions}
   for tx in portfolio.transactions:
       if tx.group is not None:
           kept = ticker_to_group.setdefault(tx.ticker, tx.group)
           if kept != tx.group:
               logger.warning(
                   f"Portfolio '{portfolio.name}': ticker '{tx.ticker}' has conflicting "
                   f"groups; keeping '{kept}', ignoring '{tx.group}'"
               )
   ```
   Rationale for precedence: downstream, `group` is a single per-ticker column on
   the daily history, so per-transaction granularity is not representable in the UI
   (see section 2).
3. Set `extra="forbid"` on `Transaction` (or at minimum log unknown keys) so future
   YAML typos fail loudly instead of being silently swallowed — this is what made
   the bug invisible in the first place.
4. Document `group` on transactions in `config/portfolios_example.yaml`.

### Fix B (complementary) — group-only positions in transactional portfolios

Explicitly allow `shares=None` positions as pure group assignments in
transactional portfolios and skip them in the initial-position loop:

```python
for pos in portfolio.positions:
    if pos.shares is None:  # group-only entry
        continue
    ...
```

This makes `- ticker: MC.PA, group: Luxury` under `positions:` a documented
alternative to setting the group on a transaction.

### Nice-to-haves

- Log a warning when a transactional portfolio resolves tickers to no group
  (currently they silently land in `"N/A"`).
- Tests (new file `tests/test_portfolio_engine.py` — no `PortfolioEngine` tests
  exist yet; `tests/test_wi02_core.py` / `test_wi03_pipeline.py` cover ETL only):
  - group on a transaction-only ticker → appears in engine history output;
  - position group overrides transaction group for the same ticker;
  - conflicting groups across transactions → deterministic resolution
    (first transaction group wins) + warning logged;
  - group-only position (Fix B) does not emit a phantom transaction event.

---

## 4. Files to change

| File | Change | Fix |
|---|---|---|
| `src/core/domain_models.py` | Add `group: str \| None = Field(default=None, ...)` to `Transaction` (~line 443); set `extra="forbid"` in its `model_config` so unknown YAML keys fail loudly instead of being silently dropped | A |
| `src/analysis/portfolio.py` | Line 41: build `ticker_to_group` from positions **and** transactions with Option-A precedence + conflict warning. Lines 186-194 (`_calculate_transactional`): skip `shares is None` positions so group-only entries emit no phantom event | A + B |
| `src/config/models.py` | Optional guard in `Portfolio.model_post_init`: warn when a transaction group conflicts with the position group of the same ticker | A |
| `config/portfolios_example.yaml` | Document `group:` on transaction entries with a comment | A |
| `tests/test_portfolio_engine.py` (new) | Engine tests listed in section 3 (Nice-to-haves) | A + B |
| `docs/work/plans/group-fix.md` | This document | — |

**Explicitly not touched:** `src/app/**` — the engine fix propagates through the
existing `group` column, no view/page changes needed. `src/core/admin_engine.py` /
`src/app/pages/09_Admin.py` — the Admin editor still edits shares only; editing
`group` from the UI stays out of scope (already noted in
`docs/work/plans/verdict-grouped-positions-table.md:124-126`).

---

## 5. Reproduction scripts

Both reproductions were run with the project venv
(`.venv/bin/python`) against synthetic price data; see section 1 for the key
snippets and outputs.

---

## 6. Implementation log (2026-12-09)

**Issue:** #86 (`[BUG] Custom groups missing for transaction-only positions in transactional portfolios`, label `bug`)
**Branch:** `bug/86-custom-groups-transaction-only-positions`

Decisions taken with the user before implementing: **Fix A + Fix B**, `extra="forbid"`
on `Transaction`, and both nice-to-haves (N/A warning + engine tests). Option A
precedence kept as recommended in §2.

| Step | Status | Notes |
|---|---|---|
| GitHub issue created, bug label | ✅ #86 | Project-board status "In progress" could not be set: the `gh` token lacks the `project` scope (`gh auth refresh -h github.com --scopes project` needs an interactive browser login). Issue comment posted instead. |
| Branch created | ✅ `bug/86-custom-groups-transaction-only-positions` | follows `bug/<issue>-...` convention |
| Plan reviewed | ✅ | Consumers confirmed: all UI group usage reads the engine-injected `group` column (`01_Overview.py`, `views/overview.py`); no `src/app/**` changes needed. No code constructs `Transaction(...)` directly, so the new field is backwards compatible. Current YAML configs have no unknown transaction keys, so `extra="forbid"` breaks nothing today. |
| `Transaction.group` field + `extra="forbid"` | ✅ `src/core/domain_models.py` | §3 Fix A step 1+3 |
| Engine ticker→group map from positions **and** transactions | ✅ `src/analysis/portfolio.py` (`_ticker_group_map`) | Option A precedence: position group wins, else first transaction group; conflicts → `logger.warning`; transactional tickers with no group → warning (they land in `"N/A"`) |
| Fix B: skip `shares=None` positions in `_transaction_events` | ✅ `src/analysis/portfolio.py` | group-only positions emit no phantom event |
| Load-time conflict warning in `Portfolio.model_post_init` | ✅ `src/config/models.py` | warns when a transaction group conflicts with the position group |
| Document `group:` on transactions | ✅ `config/portfolios_example.yaml` | new `transactional_example` portfolio incl. commented group-only position |
| Tests | ✅ `tests/test_portfolio_engine.py` (new, 8 tests) | tx-only ticker gets group; position group wins; conflicting tx groups → first wins + warning; ungrouped ticker → warning + `"N/A"`; group-only position → group set, no event; unknown tx key → `ValidationError`; config keeps `group`; load-time conflict warning |
| Quality gate | ✅ | `just test`: 39/39 passed; `just check`: ruff check/format + mypy strict green |
| Smoke test on real config | ✅ | `load_portfolios_config()` on `config/`: `qc_transact` — all 20 tickers resolve to a group (MC.PA→Luxury, RO.SW→Defensive, 8001.T→Industrial, AI.PA→Industrial, SPGI→Finance, V→Finance, NOVO-B.CO→Defensive, OR.PA→Luxury, MBGL→Tech, …), no ungrouped tickers; `group` now parses on transactions (was silently dropped before) |

Not done (out of scope, as in §4): `src/app/**` changes, Admin UI group editing.
