# Stage: fundamentals

- **Purpose:** Optional enrichment of rank artifacts from the canonical Screener.in SQLite fundamentals store — adds tiering, watchlist bucketing, hard red-flag flags, and industry-level scores.
- **Audience:** Operator, developer, debugging
- **Last verified:** 2026-11-12
- **Source of truth:**
  - `src/ai_trading_system/pipeline/stages/fundamentals.py` (`FundamentalsStage`)
  - `src/ai_trading_system/domains/fundamentals/enrich_rank.py`
  - `src/ai_trading_system/domains/fundamentals/enrich_sector_dashboard.py`
  - `src/ai_trading_system/domains/fundamentals/{scoring,import_screener,trends,industry_scoring,industry_trends,industry_schema,schema,contracts}.py`
  - `src/ai_trading_system/pipeline/orchestrator.py` (gating, lines 271 / 578 / 775)

---

## Purpose

`fundamentals` is an **optional** stage that runs between `rank` and `candidates`. It enriches the rank attempt directory with a Screener.in scoring snapshot derived from `screener_financials.db`, builds a fundamentals-aware watchlist, and (when industry inputs are present) scores industry groups and enriches the sector dashboard.

This legacy enrichment remains separate from [`fundamental_discovery`](fundamental_discovery.md). The sync command now appends source-version receipts but performs no thesis classification or registry writes; the pipeline performs no external synchronization. The aggregate `hard_red_flag` remains relevant to legacy watchlist enrichment but is not a universal veto in the thesis-family classifier.

It does **not**:

- require live scraping during pipeline runs,
- modify `ranked_signals.csv` in place,
- block the pipeline if its snapshot is missing or stale — it short-circuits to a `skipped_missing_snapshot` summary.

## Entrypoints

- Stage wrapper: `src/ai_trading_system/pipeline/stages/fundamentals.py::FundamentalsStage.run` (no separate `service.py` exists for this stage; logic lives in the wrapper and the enrichment modules).
- CLI: `ai-trading-pipeline --enable-fundamentals` or auto-enabled when `data/fundamentals/fundamental_scores_latest.csv` or `data/fundamentals/screener_financials.db` is present.
- Screener SQLite sync / readmodel scripts: `ai-trading-fundamentals-sync` and `ai-trading-fundamentals-refresh-readmodels`.
- Legacy manual CSV import remains available via `python -m ai_trading_system.domains.fundamentals.import_screener …`.

## Input data

- `data/fundamentals/screener_financials.db` (canonical SQLite source; overridable via `--screener-financials-db-path` / param `screener_financials_db_path`).
- `$DATA_ROOT/fundamentals/exports/*_screener.xlsx` (standalone exports) and
  `*_consolidated_screener.xlsx` (consolidated exports) used by sync.
- `data/fundamentals/fundamental_scores_latest.csv` (generated compatibility readmodel; overridable via `--fundamental-scores-path` / param `fundamental_scores_path`).
- `data/fundamentals/fundamental_trends_latest.csv` (optional; default from `DEFAULT_TRENDS_PATH`).
- `data/fundamentals/industry_fundamental_scores_latest.csv` (optional).
- `data/fundamentals/industry_fundamental_trends_latest.csv` (optional).
- `data/fundamentals/catalyst_scores_latest.csv` (optional).
- Rank attempt directory: `data/pipeline_runs/<run_id>/rank/attempt_<n>/` — must contain `ranked_signals.csv` (`fundamentals.py:31`).
- `data/fundamentals.duckdb` is the canonical analytical fundamentals store for mirrored Screener facts, company growth features, insight tags, sector earnings leadership, and universe valuation-cycle readmodels.

Operator workflow for syncing Screener Excel exports into the canonical DB:

```bash
ai-trading-fundamentals-sync \
  --db-path "$DATA_ROOT/fundamentals/screener_financials.db" \
  --exports-dir "$DATA_ROOT/fundamentals/exports"

ai-trading-fundamentals-refresh-readmodels \
  --db-path /Volumes/MacData/Trading/data/fundamentals/screener_financials.db
```

## Output artifacts

Under `data/pipeline_runs/<run_id>/fundamentals/attempt_<n>/`:

| Artifact type | File | Notes |
|---|---|---|
| `fundamental_scores` | `fundamental_scores.csv` | Copy of the source snapshot (`fundamentals.py:81`). |
| `watchlist_candidates` | `watchlist_candidates.csv` | Output of `enrich_rank_artifacts`. Consumed by `candidates` stage. |
| `fundamental_summary` | `fundamental_summary.json` | Status, snapshot date, staleness, tier counts, bucket counts, hard red-flag count, warnings. |
| `industry_fundamental_scores` (optional) | `industry_fundamental_scores.csv` | Present only when industry input file exists. |
| `industry_fundamental_trends` (optional) | `industry_fundamental_trends.csv` | Present only when industry trends input file exists. |
| `sector_dashboard_enriched` (optional) | Written into the **rank** attempt dir as `sector_dashboard_enriched.csv` | `fundamentals.py:147`, registered as a `fundamentals` artifact. |
| `company_insight_tags` (optional) | `company_insight_tags.csv` | Derived turnaround / great-result / compounder tags from `fundamentals.duckdb`. |
| `sector_earnings_leadership` (optional) | `sector_earnings_leadership.csv` | Sector growth, breadth, margin, and insight-count leadership metrics. |
| `universe_valuation_daily` (optional) | `universe_valuation_daily.csv` | Universe PE, PE moving average/median bands, percentiles, and loss-market-cap context. |
| `valuation_cycle_features` (optional) | `valuation_cycle_features.csv` | Market-cycle signals derived from universe valuation history. |

Skip path: when the scores CSV is missing, the stage writes only `fundamental_summary.json` with `status="skipped_missing_snapshot"` (`fundamentals.py:44`–`68`).

## Main modules

- `pipeline/stages/fundamentals.py` — wrapper, resolves input paths, copies snapshots, calls enrichers, builds summary.
- `domains/fundamentals/enrich_rank.py::enrich_rank_artifacts` — joins scores + trends + (optional) industry + catalysts onto ranked symbols and produces watchlist buckets.
- `domains/fundamentals/enrich_sector_dashboard.py::enrich_sector_dashboard` — joins industry scores onto `sector_dashboard.csv`.
- `domains/fundamentals/scoring.py` — composite score, tier assignment, hard red-flag detection.
- `domains/fundamentals/screener_store.py` / `screener_sync.py` / `screener_readmodels.py` — SQLite storage, Excel sync, and generated score/trend readmodels.
- `domains/fundamentals/trends.py` — period-over-period deltas.
- `domains/fundamentals/import_screener.py` / `import_screener_industries.py` — manual CSV importers (normalize symbols, persist snapshots).
- `domains/fundamentals/{industry_scoring,industry_trends,industry_schema}.py` — industry-group scoring + labelling.

## Process flow

1. Resolve all input paths (`_resolve_scores_path` / `_resolve_trends_path` / `_resolve_catalysts_path` / `_resolve_industry_*`, `fundamentals.py:234`–`266`).
2. If `fundamental_scores` snapshot is missing, attempt to regenerate it from `screener_financials.db`; if still missing, write `fundamental_summary.json` with `status="skipped_missing_snapshot"` and return.
3. Read scores; compute `snapshot_date` (first non-null `screener_snapshot_date` / `snapshot_date`) and `stale_days = run_date − snapshot_date` (`fundamentals.py:276`–`293`).
4. Append warning if snapshot date is missing or `stale_days > fundamental_max_stale_days` (default **135**).
5. Copy `fundamental_scores.csv` into the attempt dir; call `enrich_rank_artifacts(...)` to produce `watchlist_candidates.csv` and `EnrichmentMetrics`.
6. Tier counts and hard-red-flag counts computed from the scores frame (`fundamentals.py:99`–`112`).
7. If industry scores file exists: copy it, register the artifact, then call `enrich_sector_dashboard` and write `sector_dashboard_enriched.csv` into the **rank** attempt dir.
8. If industry trends file exists: copy it and register the artifact.
9. Build `fundamental_summary.json` (status `completed`) with all counts, warnings, and statuses. Return `StageResult(artifacts=[watchlist, scores, *industry_artifacts, summary])`.

## DQ / trust gates

- **Snapshot freshness** — soft gate. Warns when `stale_days > fundamental_max_stale_days` (default 135 in `fundamentals.py:41`). Never fails the stage.
- **Snapshot presence** — soft gate. Missing snapshot results in `skipped_missing_snapshot` status; downstream stages must tolerate missing `watchlist_candidates`.
- **Hard red flags** — counted (not rejected) at this stage; downstream `candidates` stage routes flagged symbols into the `AVOID_RED_FLAG` group.
- Tier values produced by `scoring.py` (per legacy doc): `A`, `B`, `C`, `Reject`. Confirm in `domains/fundamentals/scoring.py` before quoting numerical thresholds.

## Failure modes

- Missing scores snapshot → soft skip with warning.
- Industry scores read error → recorded as `industry_status="error"`, warning appended, continues with non-industry path (`fundamentals.py:122`).
- `enrich_sector_dashboard` exception → warning appended, continues (`fundamentals.py:151`).
- `enrich_rank_artifacts` exception (e.g., malformed snapshot) → propagates and fails the stage.

## Retry behavior

- The stage has no internal task-level resumability; a retry re-runs the full enrichment.
- Because `enable_fundamentals` may be auto-derived from snapshot presence (`orchestrator.py:578`), a missing-snapshot retry will continue to emit a `skipped_missing_snapshot` summary until the operator imports a new CSV.
- Screener download sync is separately resumable by requested basis through
  `screener_sync_result`. HTTP 429 responses are never parsed and retry with a
  bounded backoff, honoring numeric `Retry-After` when supplied.
- Missing-current-results syncs force a fresh export only when the symbol is
  eligible. A valid export that still lacks the expected quarter starts a
  72-hour retry cooldown by default; use
  `--missing-results-retry-cooldown-hours` to change it or `0` to disable it.
  The cooldown is scoped to the exact requested basis and expected report date.
  A quarter header alone is insufficient: at least one storable finite numeric
  quarterly value is required. Empty or non-numeric quarter data is recorded
  as skipped and enters the same cooldown. Zero is a valid value. When no
  symbols are selected, the selection counts distinguish already-present,
  standalone-only and cooling-down symbols.
- The unified command defaults to `--statement-basis both`: it resumes the
  standalone and consolidated ledgers independently and refreshes resolved
  CSV score/trend readmodels and `fundamentals.duckdb` analytical readmodels
  (`company_growth_features`, `company_insight_tags`, `sector_earnings_leadership`,
  and valuation readmodels when OHLCV inputs exist) once after both passes;
  pass `--no-refresh-insight-readmodels` to skip the DuckDB refresh. A consolidated request that
  renders standalone remains a terminal standalone-only classification and is
  excluded from consolidated missing-results retries as well as ordinary sync.
- `screener_sync_batch` records whether missing-results mode was used, its
  expected report date and cooldown, and separate succeeded, skipped, and
  failed counts.
- A standalone-only company may omit the basis toggle. The downloader accepts
  that page only from the explicit standalone URL and only when statement
  period headers are rendered. A small explicit alias map resolves known
  exchange ticker renames without changing the mastered symbol stored in the
  fundamentals tables.

## Downstream consumers

- [`candidates`](./candidates.md) — reads `watchlist_candidates` to drive the fundamental bonus / `AVOID_RED_FLAG` / `FUNDAMENTAL_IMPROVER` grouping.
- `sector_dashboard_enriched.csv` is read by downstream sector views in the FastAPI UI and publish channels.
- `fundamental_summary.json` is surfaced by the FastAPI `fundamentals` router and reflected in `dashboard_payload.json` augmentation.

## Commands

```bash
# Unified first/backfill sync: resume standalone and consolidated, then refresh once.
ai-trading-fundamentals-sync --allow-download --throttle-sec 2

# Unified quarterly update: fetch only symbols missing the expected current quarter.
ai-trading-fundamentals-sync --allow-download --missing-current-results --throttle-sec 2

# Check skipped symbols sooner than the default 72-hour cooldown.
ai-trading-fundamentals-sync --allow-download --missing-current-results \
  --missing-results-retry-cooldown-hours 24

# Explicit physical-basis modes remain available for diagnosis or replay.
ai-trading-fundamentals-sync --statement-basis standalone

# Consolidated canary into isolated paths (credentials required).
ai-trading-fundamentals-sync --statement-basis consolidated --allow-download --force \
  --symbol RELIANCE --db-path /tmp/screener-canary/screener_financials.db \
  --exports-dir /tmp/screener-canary/exports

# Refresh only derived scoring/trend CSVs from SQLite.
ai-trading-fundamentals-refresh-readmodels

# Run the pipeline with fundamentals explicitly enabled.
ai-trading-pipeline --run-date <yyyy-mm-dd> --enable-fundamentals

# Manually enrich a specific rank attempt without running the stage wrapper.
python -m ai_trading_system.domains.fundamentals.enrich_rank \
  --rank-dir data/pipeline_runs/<run_id>/rank/attempt_1 \
  --fundamental-scores data/fundamentals/fundamental_scores_latest.csv \
  --run-id <run_id>
```

> **Status:** This stage is part of the canonical `ai-trading-pipeline` order but is registered as optional. The current orchestrator CLI enables it by default; explicit stage lists and daily-wrapper behavior depend on their current flags/defaults.

The active read policy is `preferred_available`. The
`screener_statement_basis_resolution`, `screener_financials_resolved`, and
`company_growth_features_resolved` views select exactly one basis per symbol.
Consolidated is selected only when its latest quarter is at least as current as
standalone and its history is deep enough for the active comparisons; otherwise
the symbol falls back to standalone. Scores, growth features, quarterly-result
scoring, insight tags, sector earnings views, valuation joins, validation, and
stage summaries use this resolved policy. Explicit standalone and consolidated
modes remain available for diagnostics and replay.

On a legacy analytical DuckDB, the derived `fundamental_period_facts` and
`company_growth_features` tables must first pass the backup-gated basis-key
migration. Schema initialization refuses to write both bases through a legacy
key, preventing partial cross-basis replacement.
