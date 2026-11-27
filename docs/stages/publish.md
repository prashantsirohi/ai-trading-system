# Stage: publish

- **Purpose:** Deliver pipeline artifacts to external channels (Google Sheets, Telegram, QuantStats, PDF) and write a local publish summary, with per-channel blocking semantics.
- **Audience:** Operator, developer, debugging
- **Last verified:** 2026-10-20
- **Source of truth:** [`src/ai_trading_system/pipeline/stages/publish.py`](../../src/ai_trading_system/pipeline/stages/publish.py), [`src/ai_trading_system/domains/publish/delivery_manager.py`](../../src/ai_trading_system/domains/publish/delivery_manager.py), [`src/ai_trading_system/domains/publish/channels/`](../../src/ai_trading_system/domains/publish/channels/)

---

## Purpose

Take rank/event/insight/narrative artifacts, attach 4-bucket watchlist, build channel datasets and a publish decision bundle, then dispatch each channel through `PublisherDeliveryManager` (which handles idempotency, dedup, retry, and delivery logging). Rank CSV/JSON artifacts remain the source of truth; Google Sheets is only an operator-facing summary workbook, not a warehouse.

## Entrypoints

- Stage wrapper: [`src/ai_trading_system/pipeline/stages/publish.py::PublishStage`](../../src/ai_trading_system/pipeline/stages/publish.py)
- Runs after `narrative`, before `perf_tracker` (`PIPELINE_ORDER` in [`pipeline/orchestrator.py:41`](../../src/ai_trading_system/pipeline/orchestrator.py))
- Test CLI: `ai-trading-publish-test` ([`pipeline/publish_test.py`](../../src/ai_trading_system/pipeline/publish_test.py))

Narrative Telegram and daily/weekly insight overlays require a `validation_report` artifact with `status=passed`. Missing or failed validation suppresses both, including artifacts from older narrative code that retained rejected text. Deterministic rank/event publishing remains independent.

## Input data

- **Required artifact:** `rank.ranked_signals` ([`publish.py:91`](../../src/ai_trading_system/pipeline/stages/publish.py))
- **Optional rank artifacts:** `breakout_scan`, `pattern_scan`, `sector_dashboard`, `dashboard_payload`, `watchlist_candidates`
- **Fundamentals fallback:** `watchlist_candidates`, `fundamental_summary`, `fundamental_scores` from `fundamentals` stage when not present. The fundamental watchlist remains a separate publish dataset and does not replace `rank.watchlist_candidates` in the daily decision banner or operator watchlist.
- **Fundamental discovery:** optional `fundamental_thesis_universe` and `fundamental_thesis_summary` from the shadow `fundamental_discovery` stage.
- **Shadow technical evidence:** optional `technical_evidence_labels` and `technical_evidence_cohorts` from `opportunities`. They are presentation-only inputs for the Google Sheets dashboard and retain independent `MET`, `NOT_MET`, `UNKNOWN`, and `NOT_APPLICABLE` states.
- **Final-review pilot:** optional `final_review_list` and `final_review_summary` from the same `opportunities` attempt, enabled only with `final_review_mode=shadow`. Only `complete` or `degraded` shadow summaries with matching decision-content hashes are eligible; a failed/missing/mismatched output leaves the last good tab untouched.
- **Events:** `market_events_snapshot`, `events_enrichment`, `events_summary`
- **Insight/narrative:** `narrative.telegram_summary`, `insight.event_confluence`, `narrative.daily_insight_json` / `weekly_insight_json`
- **Params:** `local_publish`, `publish_quantstats` (default `True`), `publish_weekly_pdf`, `quantstats_top_n`, `quantstats_min_overlap`, `quantstats_max_runs`, `quantstats_breadth_start_date`, `quantstats_required`, `bypass_dedupe_channels`. `smoke` is rejected ([`publish.py:74-75`](../../src/ai_trading_system/pipeline/stages/publish.py)).

## Output artifacts

Under `data/pipeline_runs/<run_id>/publish/attempt_<n>/`:

| Artifact | File |
|---|---|
| `publish_summary` | `publish_summary.json` (targets, watchlist bucket counts, failures, non_blocking_failures, fundamentals top adds) |
| `watchlist_buckets` | `watchlist_buckets.csv` (Phase-5 4-bucket taxonomy) |

External side effects (per channel role, see below):
- Google Sheets operator-summary writes, including `09_Final_Review_Pilot` when the same-run final-review artifacts pass their publication gate
- Telegram message
- QuantStats tearsheet HTML (under `data/pipeline_runs/.../publish/.../`)
- Weekly PDF (when enabled)

## Main modules

- [`domains/publish/delivery_manager.py::PublisherDeliveryManager`](../../src/ai_trading_system/domains/publish/delivery_manager.py) — retry (default `max_attempts=3`, exponential `base_delay_seconds * 2^i`), dedup via SHA-256 of `channel:content_hash[|events:...][|inputs:...]`, delivery log to registry. Channel-specific input hashes allow a changed shadow-evidence artifact to refresh only `google_sheets_dashboard`.
- [`domains/publish/publish_payloads.py`](../../src/ai_trading_system/domains/publish/publish_payloads.py) — `build_publish_datasets`, `build_publish_metadata`
- [`domains/publish/decision_bundle.py`](../../src/ai_trading_system/domains/publish/decision_bundle.py) — `build_publish_decision_bundle` (per-symbol decision rationale + telegram digest)
- [`domains/publish/watchlist_buckets.py`](../../src/ai_trading_system/domains/publish/watchlist_buckets.py) — `assign_watchlist_buckets`, `summarize_buckets`
- [`domains/publish/dashboard.py`](../../src/ai_trading_system/domains/publish/dashboard.py) — `publish_dashboard_payload`
- [`domains/publish/channels/google_sheets.py`](../../src/ai_trading_system/domains/publish/channels/google_sheets.py) — multiple sheet writers (dashboard, watchlist, publish log, stock scan, sector dashboard)
- [`domains/publish/channels/google_sheets_manager.py`](../../src/ai_trading_system/domains/publish/channels/google_sheets_manager.py) — OAuth client, env: `GOOGLE_SPREADSHEET_ID`, `GOOGLE_TOKEN_PATH`, `GOOGLE_SHEETS_CREDENTIALS` (legacy)
- [`domains/publish/channels/telegram.py`](../../src/ai_trading_system/domains/publish/channels/telegram.py) — `TelegramReporter`, env: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, optional `TELEGRAM_CONNECT_TIMEOUT_SECONDS`, `TELEGRAM_READ_TIMEOUT_SECONDS`, `TELEGRAM_WRITE_TIMEOUT_SECONDS`, `TELEGRAM_SEND_ATTEMPTS`
- [`domains/publish/channels/quantstats.py`](../../src/ai_trading_system/domains/publish/channels/quantstats.py) — `publish_dashboard_quantstats_tearsheet`
- [`domains/publish/channels/weekly_pdf/`](../../src/ai_trading_system/domains/publish/channels/weekly_pdf/) — weekly report generator
- [`domains/publish/channels/daily_gainers/`](../../src/ai_trading_system/domains/publish/channels/daily_gainers/) — standalone CLI `ai-trading-daily-gainers-report`
- [`domains/publish/channels/watchlist_digest.py`](../../src/ai_trading_system/domains/publish/channels/watchlist_digest.py) — markdown / Telegram watchlist rendering

## Channel roles

From [`publish.py:30-61`](../../src/ai_trading_system/pipeline/stages/publish.py). Verified strings:

| Role string | Blocking on failure? | Channels (default) |
|---|---|---|
| `publish_of_record` | yes | `quantstats_dashboard_tearsheet` |
| `publish_auxiliary` | yes (default for unknown channels) | none by default |
| `publish_optional` | **no** (recorded in `non_blocking_failures`) | Google Sheets operator tabs: dashboard, final-review pilot, watchlist, portfolio, fundamentals/raw archive if explicitly enabled, investigator, run log |
| `informational` | yes | `telegram_summary`, `weekly_pdf` |
| `diagnostic` | yes | `local_summary` (used only when `local_publish=true`) |

`NON_BLOCKING_ROLES = {"publish_optional"}` ([`publish.py:45`](../../src/ai_trading_system/pipeline/stages/publish.py)). Any channel whose role is `publish_optional` is treated as best-effort: failures are appended to `publish_summary.non_blocking_failures` but do not raise `PublishStageError`. Google Sheets channels are optional because full rank artifacts remain authoritative. All other roles, including `informational`, retain blocking semantics.

## Process flow

1. Reject `smoke=true`.
2. Require `rank.ranked_signals`. Build datasets via `build_publish_datasets`. Governed DuckDB rank and stage fields overlay the matching artifact rows, while artifact-only enrichment columns and full-universe `stock_scan` rows remain available to operator views. Rank and fundamentals both emit `watchlist_candidates`; publish resolves `rank.watchlist_candidates` for the daily banner, decision bundle, Telegram digest, and operator watchlist, and resolves `fundamentals.watchlist_candidates` separately for the fundamental lane and summary.
3. Attach event datasets (snapshot + enrichment + summary), insight datasets (telegram summary + confluence + latest insight), shadow technical-evidence labels/cohorts, and decision bundle.
4. Compute watchlist buckets; persist `watchlist_buckets.csv`; attach to datasets.
5. Select channel handlers in `_build_handlers`. `local_publish=true` overrides to a single `local_summary` channel. Google Sheets writes the compact operator workbook, including the visible `investigator` action queue, the visible `fundamental` lane, `07_Shadow_Setups`, `08_Shadow_Performance`, and hidden `_DATA_TECHNICAL_EVIDENCE`. When enabled for a daily shadow run, `09_Final_Review_Pilot` refreshes from the same run's ordered final-review artifact. Generated columns are replaced; operator fields are restored by `(exchange, symbol)` and inactive listing annotations are retained in hidden `_DATA_FINAL_REVIEW_OPERATOR_STATE`. The top panel records run ID/date/status. The shadow setup view keeps fundamental, weekly-gainer, near-high, SMA20, combined-entry, SMA20-break, weekly-stage, and market-stage fields separate. It never treats `UNKNOWN` as false and grants no admission or execution authority. `01_Daily_Report` includes a compact shadow-evidence count section. Its market-breadth snapshot labels the broad-NSE scope and smoothed metrics, shows each source date and age, and calls the min/max normalization `Range Position %` rather than a statistical percentile. Allowed exposure remains numeric with three-decimal allocation precision. The `TOP RANKED` section displays the first 25 ranked rows, using the full-universe `stock_scan` to extend beyond a smaller regime-aware shortlist without changing ranking or execution policy. `quantstats_dashboard_tearsheet` is enabled by default; `weekly_pdf` requires `publish_weekly_pdf=true` and bypasses delivery dedup.
   Daily-summary trust fields preserve meaningful zero values and map the trust contract's `active_quarantined_symbols` count. The 50DMA/200DMA summary fields accept regime breadth only when its source date exactly matches the report run date; stale regime values remain blank rather than being presented as current.
6. For each channel: `delivery_manager.deliver(...)` runs idempotency check, then up to `max_attempts=3` retries with exponential backoff, records every attempt in the delivery log, and returns one of `delivered` / `duplicate` / `failed`.
7. Build `publish_summary` metadata + fundamentals adds.
8. If any blocking-role channel failed → raise `PublishStageError` with concatenated messages.

## DQ / trust gates

- `publish_trust_status` carried into the decision bundle and surfaced in dashboards.
- `market_intel_status` ∈ `{missing, stale, degraded}` adds an `event_freshness_warning` to datasets.
- QuantStats failures with codes `insufficient_rank_history_for_tearsheet`, `pipeline_runs_dir_missing`, `quantstats_not_available` are treated as `skipped` (non-fatal) unless `quantstats_required=true` ([`publish.py:524-537`](../../src/ai_trading_system/pipeline/stages/publish.py)).

## Failure modes

- **Missing `rank.ranked_signals`:** stage aborts.
- **Smoke mode requested:** explicit `RuntimeError`.
- **Channel error (blocking role):** `PublishStageError` after retries exhausted.
- **Channel error (`publish_optional`):** recorded only.
- **Final-review pilot source unavailable/failed/hash mismatch:** the optional pilot channel is omitted and the existing Sheet values remain unchanged; `publish_summary.json` records the source gate status.
- **Final-review pilot sheet write/auth error:** recorded as a non-blocking Sheets delivery failure; the source CSV/summary remain authoritative.
- **Telegram precheck failure:** raised with `precheck=<kind>` detail; blocking (`informational` role).
- **Sheets auth expiry:** OAuth refresh handled by `google_sheets_manager`; persistent failure is recorded as a non-blocking publish failure.
- **EmptyDataError on CSV artifact with non-zero expected rows:** raises `PublishStageError` ([`publish.py:317-322`](../../src/ai_trading_system/pipeline/stages/publish.py)).

## Retry behavior

- Per-channel: 3 attempts inside `PublisherDeliveryManager.deliver`, exponential backoff `1 * 2^i` seconds (configurable on the manager).
- Per-stage: orchestrator-controlled re-runs create new `attempt_<n>` directories.
- Dedup: a successful delivery for a given `dedupe_key` (sha256 of channel + artifact content hash + sorted event hashes + any hashes registered for that channel) is replayed as `duplicate` and not resent. Opportunity technical-evidence hashes are registered only for `google_sheets_dashboard`. Override by adding the channel to `context.params["bypass_dedupe_channels"]` (the stage auto-adds `weekly_pdf` to that list).

## Downstream consumers

- [`perf_tracker`](perf_tracker.md): runs after publish; does not consume publish artifacts directly but uses the latest `rank.ranked_signals` that publish has already exposed.
- FastAPI `/api/publish/*` endpoints (if present) and operator UI read `publish_summary.json` and the delivery log table.

## Commands

```bash
# Full pipeline (publishes to all enabled channels)
ai-trading-pipeline

# Daily shadow pipeline (also refreshes 09_Final_Review_Pilot from this run)
./scripts/run_daily_shadow.sh

# Local-only run (skips external channels, writes watchlist_digest.md + local_summary)
ai-trading-pipeline --local-publish

# Publish-only smoke against an existing run
ai-trading-publish-test

# Bypass dedup for the dashboard channel on a re-run
ai-trading-pipeline --bypass-dedupe-channels google_sheets_dashboard

# Inspect publish summary
jq '.targets[] | {channel, status, delivery_role}' data/pipeline_runs/<run_id>/publish/attempt_1/publish_summary.json
```

## Daily operator review pilot

With `daily_review_mode=shadow`, publish consumes the three registered
`daily_review` artifacts from this run. The optional
`google_sheets_daily_review_pilot` channel creates/refreshes the front
`00_Daily_Review_Pilot` tab without selecting or sorting rows. The publication
gate checks byte/count/serialized hashes, attempt, run/session, shadow policy
and calendar `PASS`. Missing/failed packs preserve the last successful tab;
`publish_summary.daily_review` records the gate and delivery state. Local
publishing suppresses this external channel. Annotation preservation and full
hidden helper contracts are in [daily review](daily_review.md).

## Breakout and pattern review

The optional `google_sheets_breakout_pattern_review` channel writes the
generated columns A:K of `10_Breakout_Pattern_Review`. It combines every row
from the same-run uncapped `breakout_review_scan` and `pattern_lane_scan`;
pattern rows are ordered by their existing score and retain freshness and
evidence class. Breakout scores are the raw breakout-v2 evidence scores before
market-stage adjustment; suppression-only pattern rows are shown without a
numeric score, because no positive pattern score is defined for them. This is
a review surface, not an execution signal. It requires
completed scan statuses, same-run attempt paths, matching hashes and row counts,
and matching pattern session dates. Missing, failed, or invalid inputs leave the
previous sheet intact. If the tab has data beyond K, publication refuses to
reorder rows so manual annotations cannot silently attach to another symbol.
Local publishing does not write Sheets.

## Decision tab

The optional `google_sheets_decision` channel (`publish_optional`) refreshes
the front `00_Decision` tab from the same verified daily-review pack that gates
the pilot, plus the rank `dashboard_payload` summary. It is registered only
when `daily_review_ready` is true and runs after the pilot so it keeps tab
position 0. It re-ranks and scores nothing: sections keep daily-review
`priority` order, display caps are 10 Entry-review and 10 Investigate rows, and
lane agreement is a count of independent memberships. The verdict is `NO NEW
BUYS` when `new_buys_allowed` is false, `CAUTION` when data trust is not
`trusted`, the review is not `complete`, or market data is missing, else `GO`.
The tab is fully generated and holds no operator input; notes stay on
`00_Daily_Review_Pilot`. Its top summary also renders a read-only Data Sync
Freshness strip (`domains/publish/sync_freshness.py`) reporting OHLCV/delivery
lag, Screener symbols synced today / in 72-hour cooldown, `market_intel` event
age, and universe-refresh age. Its outcome-evidence section reads an optional
`reports/daily_review_outcomes/queue_scoreboard.csv` produced by
`python -m ai_trading_system.research.daily_review_outcomes`; when absent the
tab states that no queue is validated. Source:
`domains/publish/channels/decision.py`.
