# Equal-Weight Index, Sectoral Valuation, Industry RS, and MCP Plan

- **Purpose:** Remediation and design plan for equal-weight universe/sector indices, sectoral index valuation, industry-level relative strength (RS), and read-only MCP hardening/exposure.
- **Audience:** Operator, developers, and AI agents working on features, valuation, ranking, or MCP.
- **Last verified:** 2026-12-24
- **Source of truth:** Proposed plan (non-authoritative until implemented); current runtime authority is `docs/SYSTEM_GUIDE.md` and the referenced source modules.

> This document is a **proposed plan** separating verified current behavior from planned changes. For current system architecture, pipeline order, and operating contracts, start at [`SYSTEM_GUIDE.md`](../SYSTEM_GUIDE.md). Related contracts: [`mcp_tools.md`](../reference/mcp_tools.md), [`ADR-0008`](../decisions/ADR-0008-read-only-mcp-interface.md), [`features.md`](../stages/features.md), [`database_schema.md`](../reference/database_schema.md), and [`storage_and_lineage.md`](../architecture/storage_and_lineage.md).

---

## 1. Executive Summary & Scope

This plan covers four connected workstreams identified during the 2026-12-24 review of the MCP interfaces and equal-weight / sectoral analytics:

1. **Workstream A — Equal-Weight Universe Index Consolidation & Math Fixes:** Eliminate drift and lookahead/corporate-action bias across the three existing equal-weight index implementations (`UNIV_TOP1000`, `UNIV_TOP1000_MCAP:equal_weight` / `UNIV_TOP1000_EW`, and `sector_rs.py`'s `ew_index.parquet`).
2. **Workstream B — Sectoral Index Valuation Alignment:** Resolve the parallel `valuation_cycle_features` schemas across `ohlcv.duckdb` and `fundamentals.duckdb`, fix negative-earnings P/E distortion, add sectoral price/return indices paired with valuation series, and add constituent/earnings coverage flags.
3. **Workstream C — Industry-Level Relative Strength (RS):** Standardize the 3-level sector/industry taxonomy (`system_sector` → `industry_group` → `industry`) and add point-in-time (PIT), adjusted-close, NSE-filtered Industry RS with minimum-constituent guards and persisted history.
4. **Workstream D — MCP Hardening & New Read-Only Surfaces:** Fix confirmed PIT/availability defects in existing MCP tools and expose `get_benchmark_index`, `get_sector_valuation`, and `get_industry_rs` under ADR-0008 invariants I1–I3.

### Phasing & Priority

| Phase | Workstream(s) | Scope | Risk / Rebuild Impact | Status |
| :--- | :--- | :--- | :--- | :--- |
| **Phase 1** | A + D (Fixes) | Adjusted close & max-gap/dedup fixes in `universe_index.py` / `build_universe_index.py`; $t-1$ membership/weights in `valuation_index.py`; `sector_rs.py` adjusted close + NSE filter; MCP PIT & `StoreUnavailableError` fixes. | Full offline rebuild of `UNIV_TOP1000`, valuation tables, and RS artifacts (back up `ohlcv.duckdb` first). | Implemented & Verified (`62a3d8d`) |
| **Phase 2** | A + B | Consolidate `valuation_cycle_features` ownership; fix `sector_valuation_daily.pe_ttm` + add `pe_ttm_profitable_only`; add sectoral EW/MCAP price index series and coverage flags; fix `benchmark_index.py` routing/docstring. | Schema migration/update on valuation tables; downstream UI/MCP read alignment. | Implemented & Verified (`62a3d8d`) |
| **Phase 3** | C | Shared 3-level taxonomy helper; PIT adjusted-close Industry RS (`industry_ew_index`, `industry_vs_universe_rs`, `industry_vs_sector_rs`, breadth, `stock_vs_industry_rs`) persisted as daily history. | New read-model/Parquet artifacts; no execution-path mutation. | Implemented & Verified (`a11c817`) |
| **Phase 4** | D (New Tools) | Add `get_benchmark_index`, `get_sector_valuation`, and `get_industry_rs` to MCP, plus `schema_catalog.py`, `--self-test` probes, and `docs/reference/mcp_tools.md`. | Read-only surface additions only. | Implemented & Verified (`e147102`) |

---

## 2. Workstream A: Equal-Weight Index Calculation Plan

### Current State (Verified Against Code)

Three separate equal-weight index implementations exist today with different universes, bases, and methodologies:

| Surface | Owning Modules & Storage | Universe & Rebalance | Price Basis | Base |
| :--- | :--- | :--- | :--- | :--- |
| `UNIV_TOP1000` | `ohlcv.duckdb:_index_catalog` (`_universe_membership`, `_universe_index_diagnostics`); `src/ai_trading_system/domains/features/universe_index.py`; `tools/build_universe_index.py` | Monthly PIT top-1000 by 365d median turnover (`NSE`) | **Raw `_catalog.close`** | 100 |
| `UNIV_TOP1000_MCAP:equal_weight` / `UNIV_TOP500_MCAP:equal_weight` (aliased `UNIV_TOP1000_EW`) | `ohlcv.duckdb:universe_index_daily`; `src/ai_trading_system/domains/features/valuation_index.py`; loaded via `src/ai_trading_system/domains/features/benchmark_index.py` | Daily top-500 / top-1000 by **same-day** market cap (`NSE`) | `COALESCE(adjusted_close, close)` | 1000 |
| `ew_index.parquet` & `sector_ew_index.parquet` | `src/ai_trading_system/domains/features/sector_rs.py` | Static latest-date top-800 by turnover (**no exchange filter**) | **Raw `_catalog.close`** | 100 |

#### Confirmed Defects

1. **Raw unadjusted `close` in `UNIV_TOP1000` and `sector_rs.py` (High):**
   - `universe_index.py:compute_index_bar` and `sector_rs.py:compute_all_symbols_rs` compute daily returns from `_catalog.close`. Because `_catalog.close` is unadjusted (unlike `_catalog_feature_source` in `src/ai_trading_system/domains/features/repository.py` and `valuation_index.py`), splits and bonuses introduce spurious `-50%` to `-90%` ex-date drops that permanently drag the cumulative indices downward.
2. **Contemporaneous selection and weighting lookahead in `valuation_index.py` (High):**
   - `refresh_valuation_index` ranks `market_cap_rank` using day `t` closing market cap, and `_build_universe_index` averages day `t` returns over the day `t` top-N members. Stocks surging into the top-N on day `t` have their gain included; stocks dropping out have their loss excluded.
   - `market_cap_weight` similarly weights day `t` returns by day `t` closing market cap instead of day `t-1` market cap.
3. **Survivorship bias and missing exchange filter in `sector_rs.py` (High):**
   - `load_liquidity_filtered_symbols` selects the top 800 symbols from the latest `MAX(timestamp)` window and applies that static list retroactively over the entire history.
   - Neither `load_liquidity_filtered_symbols` nor `compute_all_symbols_rs` filters `exchange = 'NSE'`, creating NSE+BSE symbol collision risk in `_build_close_matrix`.
4. **Unbounded prior-bar gap and duplicate-row sensitivity in `universe_index.py` (Medium):**
   - `compute_index_bar`'s `prior` CTE uses `FIRST(close ORDER BY timestamp DESC)` for `CAST(timestamp AS DATE) < ?` with no maximum gap bound (unlike `valuation_index.py`'s `MAX_RETURN_GAP_DAYS = 7`). A stock resuming after a long halt injects its entire multi-month return into one day's equal-weight average.
   - The `today` CTE does not deduplicate per `(symbol_id, date)`.
   - `eligible_symbols_for_lookback` uses `COUNT(*)` instead of `COUNT(DISTINCT CAST(timestamp AS DATE))`.
5. **Coverage and incremental chaining defects (Medium):**
   - `valuation_index.py:_build_universe_index` has no minimum valid-return coverage guard (`min_used_ratio`), and replacing a mid-history `[from_date, to_date]` slice leaves levels after `to_date` un-rechained.
   - `tools/build_universe_index.py` documents `--allow-gaps` as emitting `quality_flag='gap'` held-level bars, but the loop does not emit those bars. On incremental runs where `--from-date` precedes the latest stored bar, `prev_level` is seeded from `latest_index_level()` rather than the bar immediately before `from_date`.
6. **Contradictory benchmark routing docstring (Low):**
   - `benchmark_index.py` states that `_index_catalog` has no matching benchmark code and loads `universe_index_daily:UNIV_TOP1000_MCAP:equal_weight` as `UNIV_TOP1000_EW`, contradicting `universe_index.py` and `docs/SYSTEM_GUIDE.md` (which maintain `UNIV_TOP1000` in `_index_catalog`).

### Proposed Plan

1. **Designate one canonical liquidity benchmark:**
   - Standardize on `UNIV_TOP1000` (adjusted-close, monthly PIT top-1000 by 365d median turnover, NSE-only) in `ohlcv.duckdb:_index_catalog` as the authoritative liquidity equal-weight benchmark.
   - Keep `ohlcv.duckdb:universe_index_daily` explicitly scoped to market-cap-ranked valuation indices (`UNIV_TOP500_MCAP`, `UNIV_TOP1000_MCAP`).
   - Update `benchmark_index.py` documentation and consumer routing so pattern-lane calibration and optimizer/sector RS consumers cannot silently mix benchmarks (see Open Decisions).
2. **Switch return calculations to adjusted closes:**
   - Update `universe_index.py:compute_index_bar` and `sector_rs.py` price fetches to use `COALESCE(adjusted_close, close)` (matching `_catalog_feature_source` in `src/ai_trading_system/domains/features/repository.py`).
   - Keep raw `close * volume` for turnover ranking in `eligible_symbols_for_lookback` and liquidity filters, because rupee turnover is split-invariant.
3. **Harden `universe_index.py` bar construction:**
   - Add `MAX_RETURN_GAP_DAYS = 7` (calendar days) to the `prior` CTE join in `compute_index_bar` so long-halted stocks are excluded from single-day returns (and counted in `n_missing` / `used_ratio`).
   - Deduplicate `today` and `prior` per `(symbol_id, date)` (latest timestamp wins).
   - Replace `COUNT(*)` with `COUNT(DISTINCT CAST(timestamp AS DATE))` in `eligible_symbols_for_lookback`.
4. **Fix `valuation_index.py` lookahead and chaining:**
   - Compute day `t` membership (`universe_membership` used for return indices) and `market_cap_weight` weights from day `t-1` (lagged closing market cap) rather than day `t`.
   - Enforce a minimum valid-return coverage ratio (`min_used_ratio`) before compounding a daily bar; hold prior level and flag low coverage if breached.
   - When `_replace_range` repairs a mid-history slice `[from_date, to_date]`, re-chain `level` forward for all dates `> to_date` (or explicitly require rebuild-from-date).
5. **Fix `tools/build_universe_index.py`:**
   - Seed `prev_level` from the latest persisted bar strictly before `start` (`date < start`), not `latest_index_level()`.
   - Either implement explicit `quality_flag='gap'` held-level bar emission for `--allow-gaps` or remove the misleading flag description.
6. **Rebuild requirement:**
   - Moving `UNIV_TOP1000` and `sector_rs.py` to adjusted closes changes historical return levels. After implementation, back up live `ohlcv.duckdb` first, perform a full offline rebuild of `UNIV_TOP1000`, and regenerate downstream feature/RS artifacts.

---

## 3. Workstream B: Sectoral Index Valuation Plan

### Current State (Verified Against Code)

- **`ohlcv.duckdb:sector_valuation_daily`** (`src/ai_trading_system/domains/features/valuation_index.py:_build_sector_valuation`):
  - Per `(universe_id, date, sector_name)`, persists `constituent_count`, `positive_earnings_count`, `loss_making_count`, `total_market_cap_cr`, `total_ttm_profit_cr`, `pe_ttm`, `pe_median`, `pe_trimmed_avg`, `earnings_yield`, and `loss_mcap_pct`.
- **`ohlcv.duckdb:valuation_cycle_features`** (`src/ai_trading_system/domains/features/valuation_cycle.py`):
  - Computes rolling 3y/5y/10y P/E percentiles (`pe_pctile_3y`, `pe_pctile_5y`, `pe_pctile_10y`), z-scores (`pe_zscore_3y`, `pe_zscore_5y`, `pe_zscore_10y`), `pe_median_5y`, `pe_avg_5y`, `valuation_zone`, and `cycle_signal`.
  - Uses lowercase `entity_type IN ('universe', 'sector')` and composite `entity_id = universe_id || ':' || sector_name` (e.g., `UNIV_TOP1000_MCAP:IT`).
  - Consumed by `src/ai_trading_system/ui/execution_api/services/readmodels/market_breadth.py`.
- **Parallel / conflicting table — `fundamentals.duckdb:valuation_cycle_features`** (`src/ai_trading_system/domains/features/valuation_cycle_features.py` + `universe_valuation.py`):
  - Stores a different schema: `pe_200dma`, `pe_distance_from_200dma`, `pe_5y_median`, `pe_percentile_5y`, `pe_zscore_5y`, `valuation_zone`, `cycle_signal`.
  - Uses uppercase `entity_type = 'SECTOR'` and bare sector `entity_id`.
  - Consumed by MCP `get_sector_leadership` (`src/ai_trading_system/interfaces/mcp/tools/sector_leadership.py`).

#### Confirmed Defects & Gaps

1. **Dual `valuation_cycle_features` stores with divergent schemas and keys:** Two databases expose tables of the same name with different column names, `entity_type` casing, and `entity_id` formats, splitting UI and MCP consumers.
2. **Unbounded negative / extreme `pe_ttm`:** `_build_sector_valuation` computes `pe_ttm = total_mcap / total_profit if total_profit else None`, allowing negative or near-zero-denominator P/E values when `total_ttm_profit_cr <= 0` (unlike `stock_valuation_daily`, which masks `pe_ttm` when `ttm_net_profit_cr <= 0`).
3. **No separation of profitable-only vs full-sector P/E:** `loss_mcap_pct` flags loss-making drag, but there is no `pe_ttm_profitable_only` metric to separate earnings compression from a handful of large loss-makers.
4. **No sectoral price index paired with sectoral valuation:** `sector_valuation_daily` lacks `level_equal_weight`, `level_mcap_weight`, `return_1d_ew`, and `return_1d_mcap`. Comparing valuation de-rating against sector price performance currently requires joining separate latest-only `sector_ew_index.parquet` files built on a different universe and raw closes.
5. **Inherited day-`t` membership lookahead:** Sector aggregates inherit `valuation_index.py`'s contemporaneous day-`t` market-cap ranking.
6. **No minimum-constituent or earnings-coverage guard:** Small sectors or days with low earnings coverage still emit `valuation_zone` and `cycle_signal` without an explicit quality/sparsity flag.

### Proposed Plan

1. **Consolidate canonical `valuation_cycle_features` ownership:**
   - Select one authoritative store and schema for universe/sector valuation cycles (see Open Decisions: `ohlcv.duckdb` vs `fundamentals.duckdb`).
   - Standardize `entity_type` casing, `entity_id` format (`universe_id:sector_name` or separate `universe_id` + `sector_name` columns), and percentile/z-score column names across UI and MCP consumers.
   - Deprecate or explicitly re-label the non-canonical copy so two tables do not silently diverge under the same name.
2. **Fix sector P/E semantics:**
   - Set `sector_valuation_daily.pe_ttm = None` whenever `total_ttm_profit_cr <= 0`.
   - Add `pe_ttm_profitable_only` (sum of market cap of profitable constituents / sum of TTM net profit of profitable constituents) alongside `pe_median`, `pe_trimmed_avg`, and `loss_mcap_pct`.
3. **Pair sectoral valuation with sectoral price indices:**
   - Add a `sector_index_daily` table (or columns on `sector_valuation_daily`: `level_equal_weight`, `level_mcap_weight`, `return_1d_ew`, `return_1d_mcap`) using:
     - `COALESCE(adjusted_close, close)` for returns,
     - `t-1` membership and market-cap weights,
     - `MAX_RETURN_GAP_DAYS = 7`.
   - Chain levels forward on incremental updates and repairs consistently with `universe_index_daily`.
4. **Add explicit coverage and sparsity metadata:**
   - Persist `earnings_coverage_pct` (market cap share with valid TTM earnings) and `min_constituents_ok` / `quality_flag` (e.g., flag sectors with `< 5` constituents or `< 70%` earnings coverage) before assigning `valuation_zone` / `cycle_signal`.

---

## 4. Workstream C: Industry RS Plan

### Current State (Verified Against Code)

- **No industry-level RS exists today.** `sector_rs.py:load_all_symbols_with_sector` maps `symbols.sector -> sector_mapping.system_sector` (~15–20 coarse sectors only).
- **Inconsistent taxonomy aliasing across modules:**
  - `src/ai_trading_system/domains/features/feature_store.py` aliases `symbols.sector AS industry_group` and `symbols.industry AS industry`.
  - `src/ai_trading_system/domains/features/valuation_index.py` defines `COALESCE(s.industry, s.sector, '') AS industry_group`.
  - `src/ai_trading_system/domains/fundamentals/enrich_sector_dashboard.py` tries `("industry", "industry_group", "sector", "sector_name")` in order without enforcing a canonical level.

### Proposed Plan

1. **Create one canonical 3-level taxonomy helper:**
   - Backed by `master.db:symbols` + `sector_mapping`, expose a single read-only helper returning:
     - `system_sector` (Level 1 — macro sector, e.g., `IT`, `Capital Goods`),
     - `industry_group` (Level 2 — sub-sector / group, from `symbols.sector`),
     - `industry` (Level 3 — granular industry, from `symbols.industry`).
   - Replace ad-hoc aliasing in `feature_store.py`, `valuation_index.py`, and RS modules with this helper.
2. **Build PIT, adjusted-close, NSE-filtered Industry RS:**
   - Reuse the PIT liquidity universe (`UNIV_TOP1000` monthly membership from `_universe_membership` or matching adjusted-close NSE matrix) — never a static latest-date top-800 list.
   - Compute daily metrics per industry (using the taxonomy level chosen in Open Decisions) over the same adaptive lookbacks (`20`, `50`, `100` trading days):
     - `industry_ew_index`: equal-weight composite using `COALESCE(adjusted_close, close)` and `MAX_RETURN_GAP_DAYS = 7` (base 100).
     - `industry_vs_universe_rs`: industry EW return divided by canonical `UNIV_TOP1000` return, ranked cross-sectionally as a percentile.
     - `industry_vs_sector_rs`: industry EW return divided by its parent `system_sector` EW return — isolates sub-industry leadership inside broad sectors.
     - `industry_member_rs_breadth`: share of industry constituents outperforming the universe.
     - `industry_breadth_above_ma`: weighted share above 50DMA (`0.60`) and 200DMA (`0.40`).
     - `stock_vs_industry_rs`: individual stock composite RS minus its industry EW/breadth baseline.
   - Form a composite `industry_rs_final` mirroring sector RS weights (e.g., `0.50 * member_breadth + 0.30 * ew_vs_universe + 0.20 * breadth_above_ma`) while retaining `industry_vs_sector_rs` as a separate diagnostic signal so strong industries inside lagging sectors remain visible.
3. **Minimum constituent threshold & fallback:**
   - Require `constituent_count >= min_constituents` (default `5`, configurable) before emitting percentile ranks.
   - Mark smaller groups with `sparse_industry = TRUE` and expose `fallback_sector_rs` (parent `system_sector` RS) rather than letting 1–3 stock micro-industries dominate top/bottom percentiles.
4. **Persist PIT daily history (not latest-only CSV):**
   - Store daily history in Parquet under the feature store plus a queryable DuckDB read model (confirm exact owning DB per [`storage_and_lineage.md`](../architecture/storage_and_lineage.md)) so both MCP `as_of` queries and research backtests can consume historical industry RS without lookahead.

---

## 5. Workstream D: MCP Hardening & New Read-Only Surfaces Plan

### Current State (Verified Against Code)

- **Verified solid:**
  - Read-only enforcement: DuckDB opens `read_only=True` (`interfaces/mcp/context.py`, `interfaces/journal_mcp/context.py`); SQLite uses `file:...?mode=ro` URIs; Parquet scans use `:memory:` DuckDB.
  - Domain isolation: no execution, broker, or pipeline-orchestration imports in either MCP server.
  - SQL & path safety: user values are parameterized; dynamic identifiers come from constants/whitelists; Parquet paths are checked via `contained_path()`.
  - Tests: `tests/interfaces/mcp` and `tests/interfaces/journal_mcp` — **242 passed**.
- **Confirmed defects to fix:**
  1. **`governance.py:get_pipeline_run` (Medium — PIT leak):** When `as_of` is set, only `r.run_date <= cutoff` is filtered and `ended_at`/`status` redacted if `ended_at > cutoff`. The three correlated subqueries (`stage_attempt_count`, `artifact_count`, `dq_issue_count`) do not filter by `cutoff`, and `r.started_at` is not bounded by `cutoff`.
  2. **`envelope.py:envelope` (Medium — PIT guard gap):** `assert_not_future()` runs only when `isinstance(data, list)`. Structured `dict` responses (`get_backtest_result`, `get_fundamentals`, `explain_symbol`, `get_market_snapshot`, `get_candidate_status`, `get_opportunity_episode`) bypass the envelope's hard PIT check.
  3. **`performance.py:get_backtest_result` (Medium — PIT leak):** For an in-progress run (`completed_at IS NULL`) started before `as_of`, `strategy_iteration_result` rows are not filtered by `CAST(created_at AS DATE) <= cutoff`.
  4. **`sector_leadership.py:get_sector_leadership` (Medium — availability & contract):** Does not catch `StoreUnavailableError` around `ctx.fundamentals()`, so a missing `fundamentals.duckdb` fails the whole call instead of returning promoted sector artifacts with a note. Also accepts and echoes `exchange` without filtering artifacts or tables.
  5. **Minor edge cases (Low):**
     - `fundamentals.py:_growth_rows`: fails open (returns unfiltered rows) when `cutoff is not None` and `available_at` column is absent.
     - `governance.py:get_data_freshness`: silently omits the `fundamental_discovery` row when `fundamentals.duckdb` exists but `fundamental_thesis_projection` is missing.
     - `performance.py:get_market_winners`: requires only `observed_sessions >= 2`, allowing 2-bar stocks to rank alongside full-period stocks in long windows.
  6. **Missing benchmark/valuation/industry surfaces:** MCP currently exposes only persisted `benchmark_return_pct` / `benchmark_symbol` inside `get_backtest_result` and latest-only `get_sector_leadership`.

### Proposed Fixes (Phase 1)

1. `governance.py:get_pipeline_run`: filter `CAST(r.started_at AS DATE) <= cutoff` (or redact appropriately) and add `CAST(created_at AS DATE) <= cutoff` to `stage_attempt_count`, `artifact_count`, and `dq_issue_count` subqueries when `cutoff` is set.
2. `performance.py:get_backtest_result`: filter `strategy_iteration_result` by `CAST(created_at AS DATE) <= cutoff` when `cutoff` is set.
3. `envelope.py:envelope`: add an optional recursive/nested-list check or explicit per-tool `assert_not_future` helper calls for dict-returning tools (`get_backtest_result`, `get_fundamentals`, `explain_symbol`, `get_market_snapshot`, `get_candidate_status`, `get_opportunity_episode`).
4. `sector_leadership.py:get_sector_leadership`: wrap `ctx.fundamentals()` in `try/except StoreUnavailableError` (matching `get_fundamentals` and `get_data_freshness`), append an explanatory note when skipped, and document/enforce `exchange` handling.
5. Minor fixes: make `_growth_rows` fail closed (return `[]`) when `cutoff` is set without `available_at`; emit a `MISSING` row in `get_data_freshness` when `fundamental_thesis_projection` does not exist; add an optional `min_coverage_ratio` or `min_sessions` filter to `get_market_winners`.

### Proposed New Read-Only MCP Tools (Phase 4, ADR-0008 Invariants I1–I3)

| Tool | Store / Source | Key Fields | `as_of` Semantics |
| :--- | :--- | :--- | :--- |
| `get_benchmark_index` | `ohlcv.duckdb:_index_catalog` + `_universe_index_diagnostics` (`UNIV_TOP1000`); `universe_index_daily` (`equal_weight`, `market_cap_weight`) | `index_code` / `universe_id`, `index_type`, `date`, `level`, `daily_return`, `price_basis`, `n_members`, `n_used`, `used_ratio`, `quality_flag` | `EXACT` / `LATEST` / `NO_DATA_AS_OF`; `date_fields=("date",)` |
| `get_sector_valuation` | Canonical `sector_valuation_daily` + `valuation_cycle_features` (plus `sector_index_daily` once added) | `universe_id`, `sector_name`, `date`, `constituent_count`, `earnings_coverage_pct`, `loss_mcap_pct`, `pe_ttm`, `pe_ttm_profitable_only`, `pe_median`, `pe_trimmed_avg`, `pe_pctile_3y/5y/10y`, `pe_zscore_3y/5y/10y`, `valuation_zone`, `cycle_signal`, `level_equal_weight`, `return_1d_ew` | `EXACT` / `LATEST` / `NO_DATA_AS_OF`; `date_fields=("date",)` |
| `get_industry_rs` | Persisted Industry RS read model (Phase 3) | `date`, `system_sector`, `industry_group`, `industry`, `constituent_count`, `sparse_industry`, `industry_ew_index`, `industry_vs_universe_rs`, `industry_vs_sector_rs`, `industry_member_rs_breadth`, `industry_breadth_above_ma`, `industry_rs_final`, `fallback_sector_rs` | `EXACT` / `LATEST` / `NO_DATA_AS_OF`; `date_fields=("date",)` |

Each new tool must be wired into:
- `src/ai_trading_system/interfaces/mcp/schema_catalog.py` (column definitions, units, PIT rules),
- `src/ai_trading_system/interfaces/mcp/server.py` (tool registration + `--self-test` latest and historical probes), and
- `docs/reference/mcp_tools.md` (tool contract documentation).

---

## 6. Verification & Rollout Gates

1. **Targeted unit tests:**
   - Extend `tests/domains/features/test_universe_index.py`: split/bonus invariance (adjusted close), `MAX_RETURN_GAP_DAYS` halt exclusion, duplicate row handling, `COUNT(DISTINCT date)` eligibility, mid-history `prev_level` seeding, and `--allow-gaps` behavior.
   - Extend `tests/domains/features/test_valuation_features.py`: `t-1` membership and market-cap weighting (verify zero day-`t` lookahead), `min_used_ratio` hold, forward re-chaining after mid-range replace, `pe_ttm` masking when `total_ttm_profit_cr <= 0`, and `pe_ttm_profitable_only`.
   - Add `tests/domains/features/test_industry_rs.py`: canonical 3-level taxonomy mapping, NSE-only filtering, adjusted-close invariance, `industry_vs_sector_rs` math, and `sparse_industry` threshold/fallback.
   - Extend `tests/interfaces/mcp/`: PIT tests for `get_pipeline_run` subqueries, `get_backtest_result` in-progress runs, dict-payload `assert_not_future`, missing `fundamentals.duckdb` on `get_sector_leadership`, `_growth_rows` fail-closed, and new tool contracts.
2. **Copied-data real-data canary (`--local-publish`):**
   - Compare raw vs adjusted `UNIV_TOP1000` levels across known corporate-action dates.
   - Compare `t` vs `t-1` `universe_index_daily` returns and confirm removal of contemporaneous selection bias.
   - Inspect sector valuation coverage (`loss_mcap_pct`, `earnings_coverage_pct`, negative-P/E counts) and industry RS distribution (sparse vs active industries).
   - Run `PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.interfaces.mcp.server --self-test` against the canary copy.
3. **Documentation updates when code lands:**
   - Update `docs/SYSTEM_GUIDE.md`, `docs/stages/features.md`, `docs/reference/database_schema.md`, and `docs/reference/mcp_tools.md` in the same commit as runtime changes, and run `PYTHONPATH=src ./.venv/bin/python scripts/check_docs.py`.

---

## 7. Accepted Decisions (2026-12-24)

1. **`sector_rs.py` benchmark source — Accepted:** Consume persisted `UNIV_TOP1000` directly from `ohlcv.duckdb:_index_catalog` (once adjusted-close). Keep `ew_index.parquet` as a thin exported copy for downstream compatibility, falling back to on-the-fly computation only when `_index_catalog` has no `UNIV_TOP1000` rows (e.g., isolated tests).
2. **Canonical `valuation_cycle_features` store — Accepted:** Make `ohlcv.duckdb:valuation_cycle_features` the single canonical store (folding `pe_200dma` / `pe_distance_from_200dma` into it in Phase 2) and retire the duplicate table in `fundamentals.duckdb`.
3. **Industry RS granularity & threshold — Accepted:** Target Level 2 (`industry_group`) as the primary Industry RS layer with `min_constituents = 5`. Groups with fewer than 5 constituents are flagged `sparse_industry = TRUE` and fall back to their parent `system_sector` RS.
4. **`benchmark_index.py` (`UNIV_TOP1000_EW`) for pattern-lane calibration — Accepted:** Migrate `benchmark_index.py` to `UNIV_TOP1000` (`_index_catalog`, adjusted-close) in Phase 2 under a bumped calibration policy/manifest version so prior R0/R1 evidence remains reproducible. Keep `universe_index_daily` (`UNIV_TOP500_MCAP` / `UNIV_TOP1000_MCAP`) strictly for valuation and market-cap breadth analytics.
