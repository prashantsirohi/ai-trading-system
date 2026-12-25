# Publish Contracts

- **Purpose:** Catalog every publish channel: input artifact, external destination, blocking role, dedupe key, retry policy, and failure semantics.
- **Audience:** Operator, developer.
- **Last verified:** 2026-10-20
- **Source of truth:** `src/ai_trading_system/domains/publish/delivery_manager.py`, `src/ai_trading_system/pipeline/stages/publish.py`, `src/ai_trading_system/domains/publish/channels/{google_sheets,google_sheets_manager,telegram,quantstats,watchlist_digest}.py`, `src/ai_trading_system/domains/publish/channels/weekly_pdf/`, `src/ai_trading_system/domains/publish/channels/daily_gainers/`, `src/ai_trading_system/platform/utils/runtime_config.py`.

## Delivery manager and channel roles

`PublisherDeliveryManager` (`delivery_manager.py:12`) handles dedupe + retry for every channel. Roles are assigned in `PublishStage.CHANNEL_ROLES` (`publish.py:46-61`). Rank artifacts remain the source of truth; Google Sheets is an operator workbook only and should not be treated as the warehouse.

| Role string | Blocking? | Notes |
|---|---|---|
| `publish_of_record` | **Blocking** — failure raises `PublishStageError` | Primary non-Sheets publish outputs |
| `publish_auxiliary` | **Blocking** | Secondary outputs (`publish.py:34`) |
| `publish_optional` | Non-blocking — logged in `non_blocking_failures` (`publish.py:45`) | Best-effort live external IO and Google Sheets operator summaries (`publish.py:35-39`) |
| `informational` | **Blocking** | Notification channels (`publish.py:40`) |
| `diagnostic` | **Blocking** (but only fires in `local_publish` mode) | Local-only artifacts (`publish.py:41`) |

`NON_BLOCKING_ROLES = frozenset({"publish_optional"})` (`publish.py:45`). Only `publish_optional` bypasses the blocking gate; everything else, including `informational` and `diagnostic`, will raise `PublishStageError` on failure (`publish.py:155-178`).

## Dedupe key

`build_dedupe_key` (`delivery_manager.py:116-127`): `sha256(f"{channel}:{artifact.content_hash or artifact.uri}")`. When `artifact.metadata["event_hashes"]` is present (set by `publish.py:137`), the sorted, pipe-joined event hashes are folded into the seed so re-delivery of the same enriched-signal set is suppressed.

Dedupe is bypassed when the channel name is in `context.params["bypass_dedupe_channels"]` (`delivery_manager.py:37-38`). `weekly_pdf` is auto-added to that list because it has no external side effects (`publish.py:356-360`).

If a prior delivery succeeded under the same dedupe key, the channel is short-circuited with `status="duplicate"` and a delivery-log row recorded (`delivery_manager.py:39-61`).

## Retry policy

`PublisherDeliveryManager(__init__, delivery_manager.py:15-23)` defaults: `max_attempts=3`, `base_delay_seconds=1.0`, exponential backoff `sleep(base · 2^retry_index)` between attempts (`delivery_manager.py:112`). Each attempt logs `status="retrying"` (intermediate) or `status="failed"` (final) into the registry (`delivery_manager.py:89-113`).

Telegram has its own retry layer on top: `TELEGRAM_SEND_ATTEMPTS` (default `1`, floored at 1) controls per-call retries before the delivery manager retries (`runtime_config.py:62`, `telegram.py:46`).

## Channels

| Channel key | Module | Input artifact(s) | External destination | Role (blocking) | Dedupe key | Retry | Failure behavior |
|---|---|---|---|---|---|---|---|
| `google_sheets_dashboard` | `domains/publish/dashboard.py` | `sector_dashboard` / `sector_rotation` rank artifacts + operational breadth | Google Sheet `04_Sector_Leadership`, `05_Market_Breadth`; hides (never deletes) retired tabs | `publish_optional` (**non-blocking**) | sha256(channel + rank artifact hash + event_hashes) | 3 attempts, exponential backoff | Logged in `metadata["non_blocking_failures"]`; artifacts remain authoritative |
| `google_sheets_watchlist` | `channels/google_sheets.py::publish_watchlist_candidates` | `watchlist_candidates` + `decision_bundle` | Google Sheet `02_Watchlist_Current` | `publish_optional` (**non-blocking**) | sha256(channel + rank hash) | 3, expo | Logged in `metadata["non_blocking_failures"]` |
| `google_sheets_portfolio` | `pipeline/daily_pipeline.run_portfolio_analysis` | Live YF lookups + portfolio input rows | Google Sheet `03_Portfolio` | `publish_optional` (**non-blocking**) | sha256(channel + rank hash) | 3, expo | Logged in `metadata["non_blocking_failures"]`; stage continues |
| `google_sheets_today` | `domains/publish/channels/today.py` | `ranked_signals`, `dashboard_payload`, `execute.paper_book`, sync freshness, read-only registry lookup (no research artifacts) | Google Sheet `00_Today` (generated, first tab) | `publish_optional` (**non-blocking**) | sha256(channel + rank hash) | 3, expo | Logged in `metadata["non_blocking_failures"]`; prior tab untouched |
| `google_sheets_publish_log` | `channels/google_sheets.py::publish_run_log_sheet` | Completed channel delivery targets | Google Sheet `99_Run_Log` | `publish_optional` (**non-blocking**) | not delivery-managed; appended after channel deliveries | best effort | Logged in `metadata["non_blocking_failures"]` |
| `quantstats_dashboard_tearsheet` | `channels/quantstats.py::publish_dashboard_quantstats_tearsheet` (`publish.py:503-542`) | Historical rank artifacts under `pipeline_runs/`, latest rank/breakout/sector DFs | Local HTML/PDF tear sheet under reports dir | `publish_of_record` (**blocking**) | sha256(channel + rank hash) | 3, expo | Raises unless error is one of `{insufficient_rank_history_for_tearsheet, pipeline_runs_dir_missing, quantstats_not_available}` and `quantstats_required=False` (default) — then `status="skipped"` (`publish.py:524-537`) |
| `telegram_summary` | `channels/telegram.py::TelegramReporter.send_message` (`publish.py:554-593`) | `00_Today` page data: `ranked_signals`, `dashboard_payload`, `execute.paper_book`, sync freshness, registry lookup | Telegram chat (`TELEGRAM_CHAT_ID`) via Bot API | `informational` (**blocking**) | sha256(channel + rank hash + event_hashes) | Outer: 3 attempts; inner Telegram client: `TELEGRAM_SEND_ATTEMPTS` per call | Raises on final failure; precheck failure (DNS) reported in `last_health_check` |
| `weekly_pdf` | `channels/weekly_pdf/channel.py::publish_weekly_pdf` (`publish.py:544-552`) | Weekly intel + rank/breakout/sector/pattern history (`weekly_pdf/data_loader.py`) | Local HTML + optional PDF under `<attempt_dir>/weekly_pdf/` | `informational` (**blocking**) | bypasses dedupe (`publish.py:356-360`) | 3, expo | Raises on hard error; PDF-only failure recorded in `pdf_error` without raising (`channel.py:24-36`) |
| `local_summary` | `channels/watchlist_digest.py::render_watchlist_markdown` (`publish.py:363-380`) | `watchlist_candidates` | Local `watchlist_digest.md` under attempt dir | `diagnostic` (**blocking** when enabled) | sha256(channel + rank hash) | 3, expo | Only registered when `context.params["local_publish"]=True` (`publish.py:336-337`) |

### Pattern ranking (post-research standalone CLI)

`domains/publish/channels/pattern_ranking.py::main` runs non-blocking after the research leg in `scripts/run_daily_shadow.sh` (or standalone via `python -m ai_trading_system.domains.publish.channels.pattern_ranking`). It reads completed research artifacts (`pattern_lane_scan`, `weekly_stock_stage_universe`, optional `breakout_review_scan`, `stage1_scan`, `ranked_universe`) plus read-only `ohlcv.duckdb` bars to measure consolidation length, writes `pattern_ranking.csv`, `pattern_follow_through.csv`, and `pattern_ranking_summary.json` under `<pipeline_runs_dir>/<run_id>/pattern_ranking/attempt_1/`, and updates the visible `06_Pattern_Ranking` tab with Section 1 (today's fresh setups, capped at top 25, 1 row per symbol, primary bases + 3-week continuation patterns) and Section 2 (prior 10-session active follow-through). It never drives `core_v1` ranking or paper orders.

### Daily gainers (separate CLI)

`domains/publish/channels/daily_gainers/cli.py::main` runs standalone via the `ai-trading-daily-gainers-report` entry point (`pyproject.toml`). It does not register a `PublisherDeliveryManager` channel role and is not part of the publish stage. It writes HTML + (optional) PDF to `--output-dir` (default `reports/daily_gainers/`) using OHLCV from `data/ohlcv.duckdb` and optional OpenRouter LLM enrichment (`cli.py:32-50`).

### Watchlist digest module

`channels/watchlist_digest.py` exports `render_watchlist_markdown` and `render_watchlist_telegram`. It is consumed by `local_summary` (`publish.py:369-374`); it does not register its own channel.

## OAuth and authentication

### Google Sheets (`channels/google_sheets_manager.py`)

Authentication order in `_authenticate` (`google_sheets_manager.py:61-100`):

1. If `GOOGLE_TOKEN_PATH` exists, load OAuth user credentials. Refresh via `google.auth.transport.requests.Request` if expired with a refresh token; write the refreshed JSON back to the token path.
2. Otherwise, if `GOOGLE_SHEETS_CREDENTIALS` exists and the file declares `"type": "service_account"`, authenticate as a service account. Else fall through to the OAuth installed-app flow in `channels/oauth_flow.py`.

Scopes (`google_sheets_manager.py:28-31`): `https://www.googleapis.com/auth/spreadsheets`, `https://www.googleapis.com/auth/drive`.

The spreadsheet ID comes from `GOOGLE_SPREADSHEET_ID` (`google_sheets.py:20-25`, `runtime_config.py:79`). `domains/publish/channels/market_structure.py::main` also runs non-blocking from `scripts/run_daily_shadow.sh` and rewrites `07_Sectors` (sector valuation, returns and RS), `08_Industries_Top15` (top 15 industry groups by RS with all their universe members) and `10_Universe` (`UNIV_TOP1000` returns, universe PE, last 60 sessions). A tab whose source data is missing is skipped, not overwritten; `--local-publish` writes CSVs to `<data root>/market_structure/`.

The visible operator workbook is `00_Today`, `02_Watchlist_Current`, `03_Portfolio`, `04_Sector_Leadership`, `05_Market_Breadth`, `06_Pattern_Ranking`, `07_Sectors`, `08_Industries_Top15` and `10_Universe` (plus the user's own note tabs); every other tab the code wrote is hidden when dashboard publish runs. Nothing is deleted.

### Telegram (`channels/telegram.py`)

Uses `python-telegram-bot` (`telegram.py:17-23`). Config loaded via `TelegramRuntimeConfig.from_env` (`runtime_config.py:55-63`):

- `TELEGRAM_BOT_TOKEN` — bot token (required).
- `TELEGRAM_CHAT_ID` — destination chat (required).
- `TELEGRAM_CONNECT_TIMEOUT_SECONDS` — default `5.0`.
- `TELEGRAM_READ_TIMEOUT_SECONDS` — default `10.0`.
- `TELEGRAM_WRITE_TIMEOUT_SECONDS` — default `10.0`.
- `TELEGRAM_POOL_TIMEOUT_SECONDS` — default `2.0`.
- `TELEGRAM_SEND_ATTEMPTS` — default `1`, minimum `1`.
- `TELEGRAM_DNS_PRECHECK_ENABLED` — default true; performs `socket.getaddrinfo("api.telegram.org", 443)` before sending (`telegram.py:87-100`).

### QuantStats (`channels/quantstats.py`)

No external auth. Writes locally. Requires `quantstats` import to be available; otherwise the channel skips with error `quantstats_not_available` (and is non-fatal when `quantstats_required=False`). Uses `MPLCONFIGDIR` for the matplotlib cache (defaulting to `<repo>/logs/matplotlib`, `quantstats.py:21-24`).

### Weekly PDF (`channels/weekly_pdf/`)

No external auth. Pure local rendering; PDF generation requires the configured renderer to be installed (`pdf_error` returned without raising if missing).

## Delivery log

Every attempt (`delivered`, `retrying`, `failed`, `duplicate`) is recorded via `context.registry.record_delivery_log` (`delivery_manager.py:41-103`) with fields: `run_id`, `stage_name`, `channel`, `artifact_uri`, `artifact_hash`, `dedupe_key`, `attempt_number`, `status`, `external_message_id`, `external_report_id`, `error_message`, `metadata`. The publish stage summary persists targets, non-blocking failures, and (on hard failure) `failures` in `publish_summary.json` (`publish.py:164-178`).

## Consolidated daily review pilot

`google_sheets_breakout_pattern_review` is an optional, review-only channel.
It requires hash-verified same-run breakout-review and pattern-lane artifacts;
their hashes participate in its channel dedupe key. Invalid or unavailable
sources leave the prior tab untouched. The tab includes all source signal rows,
and its generated columns A:K carry the run session and evidence context.

`google_sheets_daily_review_pilot` has role `publish_optional`. Only verified
same-run, same-attempt list/changes/summary packs with current policy, matching
byte/count/serialized hashes, shadow status and calendar `PASS` can refresh
`00_Daily_Review_Pilot`. Invalid/missing packs omit this channel and preserve
the last successful tab. The publisher retains materialized row order and
exchange/symbol annotations; full hidden helpers are untruncated. Only this
channel's dedupe inputs include the daily-review pack hashes. See
[daily review](../stages/daily_review.md).
