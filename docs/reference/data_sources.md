# Data Sources

- **Purpose:** Catalogue every external data source the operational pipeline reads, with its role, endpoint, auth, and failure mode.
- **Audience:** Operator, developer.
- **Last verified:** 2026-10-02
- **Source of truth:** `src/ai_trading_system/domains/ingest/`, `src/ai_trading_system/domains/fundamentals/import_screener.py`, `src/ai_trading_system/domains/catalysts/collector.py`, `src/ai_trading_system/integrations/market_intel_client.py`.

> **Source-of-record order.** NSE bhavcopy is the source-of-record for OHLCV. Dhan is the fallback provider for prices and is also mandatory for live execution and (via the NSE MTO/security-wise scrapers in `domains/ingest/delivery.py`) for delivery data. yfinance is last-resort fill. The older "Dhan-first ingest" claim in legacy docs is **wrong** — confirm by reading `domains/ingest/service.py` before changing this ordering.

---

## Source: NSE bhavcopy (source-of-record)

- **Module:** `src/ai_trading_system/domains/ingest/providers/nse.py` (`NSECollector`)
- **Role:** source-of-record (OHLCV for NSE equities)
- **Endpoint or input:** URL candidates tried in order (`nse.py::_candidate_bhavcopy_urls`):
  - standard historical equity bhavcopy:
    `https://nsearchives.nseindia.com/content/historical/EQUITIES/<YYYY>/<MON>/cm<DDMONYYYY>bhav.csv.zip`
  - security-full fallback:
    `https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_<DDMMYYYY>.csv`
  - `https://www.nseindia.com/content/nsccl/CM<YYYYMMDD>bhav.csv.zip`
  - Plus historical OHLC via `https://www.nseindia.com/api/historical/cm/equity/<symbol>` (`nse.py:142`).
- **Auth:** None. Uses a browser-like `User-Agent` (`nse.py:50-55`); no API key.
- **Rate limits:** None enforced in code; relies on NSE's anonymous rate limits.
  Collector-owned canonical responses are cached as
  `data/raw/NSE_EQ/nse_canonical_<DDMONYYYY>.csv`. Legacy generic
  `nse_<DDMONYYYY>.csv` archives are not used as the collector cache because
  they may have been populated by a lower-priority report format.
- **Failure behavior:** Each URL returning 404 is skipped (`nse.py:78-79`); any other exception is caught and logged, returning an empty `DataFrame` (`nse.py:89-91`). Ingest stage downstream then escalates to Dhan / yfinance fallback per `IngestOrchestrationService`.
- **Used by stage(s):** `ingest`.

## Source: NSE Bhavcopy MCP (opt-in backup & validation)

- **Modules:** `src/ai_trading_system/domains/ingest/providers/nse_mcp.py` (`NSEMCPClient`) and `src/ai_trading_system/domains/ingest/nse_mcp_validator.py`.
- **Role:** read-only OHLCV cross-validation and **opt-in** backup fallback when official NSE bhavcopy archives are missing. Does **not** replace NSE bhavcopy as source-of-record.
- **Endpoint or input:** `https://mcp.nseindia.in/bhavcopy/cm/mcp` (override via `NSE_MCP_BHAVCOPY_URL`) using Streamable HTTP transport via the installed official `mcp` Python SDK.
- **Auth:** None (public endpoint, no API key).
- **Capabilities & limits:** ~5-year in-memory cache (`cache_from` / `cache_to`), max 50 symbols per `get_bulk_quote` batch (latest cached date only), per-symbol `get_stock_history` (max 3 months per chunk) for historical dates, corporate actions, and index snapshots. Does **not** expose delivery quantity/percentage (`deliveryQty` is returned as 0).
- **Failure behavior:** Raises `NSEMCPClientError` on tool error flags, empty/invalid JSON, or exhausted retries. In `daily_update_runner.py`, fallback is disabled by default unless `NSE_ALLOW_MCP_FALLBACK=1` (or `nse_allow_mcp_fallback=True`); fallback failures log a warning and leave missing dates for `yfinance` (if enabled) or quarantine.
- **Used by stage(s):** Standalone read-only CLI (`ai_trading_system.domains.ingest.nse_mcp_validator`); opt-in `ingest` fallback with `provider='nse_mcp'` and `validation_status='trusted_fallback'`.

## Source: NSE delivery (source-of-record for delivery data)

- **Module:** `src/ai_trading_system/domains/ingest/delivery.py` (`DeliveryCollector`)
- **Role:** source-of-record (delivery quantity / delivery % per symbol-day)
- **Endpoint or input:**
  - Primary `mto`: `https://nsearchives.nseindia.com/archives/equities/mto/MTO_<date_str>.DAT` (`delivery.py:30-32`)
  - Fallback `nse_securitywise`: NSE security-wise historical CSV endpoint (delegated to `NseHistoricalDeliveryScraper`, `delivery.py:68-72`)
- **Auth:** None. Session is primed with browser headers and a warm-up GET to `https://www.nseindia.com/` plus `Referer: https://www.nseindia.com/all-reports-derivatives` (`delivery.py:77-93`).
- **Rate limits:** None in code. Per-file retry: up to 3 attempts with `time.sleep(min(2**attempt, 5))` backoff; refreshes the NSE session on 401/403 (`delivery.py:95-118`).
- **Failure behavior:** 404 breaks the retry loop (date not available). Other request failures bubble up to the caller after retries. If `source="mto"` yields nothing for a date, the `fallback_source` (`nse_securitywise` by default) is tried.
- **Used by stage(s):** `ingest` (writes `ohlcv.duckdb::_delivery` and partitioned parquet under `feature_store/delivery/NSE/`).

## Source: NSE all-index close archive

- **Module:** `src/ai_trading_system/domains/ingest/index_ingest.py` (`IndexCollector`)
- **Role:** exact-session historical OHLC, volume and turnover for configured NSE indices.
- **Endpoint or input:** `https://nsearchives.nseindia.com/content/indices/ind_close_all_<DDMMYYYY>.csv`.
- **Auth:** None; requests use a browser-like `User-Agent`.
- **Failure behavior:** non-200, schema mismatch, or a report whose `Index Date` does not equal the requested date returns no rows. Historical gaps never use current index ticks; only today's requested session can use the live NSE index endpoint.
- **Used by stage(s):** daily index refresh and historical index backfill within `ingest`, writing `_index_catalog` with provider `nse_index_archive`.

## Source: Dhan (fallback OHLC + live execution)

- **Module:** `src/ai_trading_system/domains/ingest/providers/dhan.py` (`DhanCollector`); execution adapter `src/ai_trading_system/domains/execution/adapters/dhan.py`
- **Role:** fallback (intraday + EOD prices) and mandatory broker for live execution. **Live execution is gated off** — see `docs/reference/execution_policy.md`.
- **Endpoint or input:** REST base `https://api.dhan.co/v2` (`dhan.py:133`); `dhanhq` Python SDK for quote / historical calls.
- **Auth:** `DHAN_API_KEY`, `DHAN_CLIENT_ID`, `DHAN_ACCESS_TOKEN` (`dhan.py:124-126`). Token lifecycle in `domains/ingest/token_manager.py::DhanTokenManager`:
  - Reads `DHAN_ACCESS_TOKEN`, `DHAN_TOKEN_EXPIRY`, `DHAN_CLIENT_ID`, `DHAN_PIN`, `DHAN_API_KEY` from environment via `DhanRuntimeConfig.from_env()` (`token_manager.py:32-36`).
  - Renewal flow uses TOTP (`pyotp`) against `https://auth.dhan.co` (`token_manager.py:38-39`); gated by env flag `DHAN_ENABLE_RENEW_TOKEN` (`token_manager.py:40`).
  - Token validity probed via `GET https://api.dhan.co/v2/profile` returning 401/403 or Dhan error codes `DH-901` / `DH-905` (`token_manager.py:101-117`).
  - Renewed token is written back to `.env` (`token_manager.py:49-72`).
- **Rate limits (per the collector docstring at `dhan.py:88-91`):**
  - 5 requests/second
  - Up to 1000 instruments per bulk request, 1 req/sec for bulk
  - 1000 API calls/day
  - Enforced by `asyncio.Semaphore(max_concurrent)` (default 5, `dhan.py:106-138`) and per-batch sleep.
- **Failure behavior:** Client init failure flips `use_api = False` (`dhan.py:166-168`); subsequent calls degrade to no-op. Token expiry triggers automatic renewal if `DHAN_ENABLE_RENEW_TOKEN=1`, otherwise logs an error. **The collector no longer synthesizes OHLCV when Dhan is unavailable** (per docstring `dhan.py:93-95`) — it fails loudly so the orchestrator can fall through to yfinance or skip the symbol.
- **Used by stage(s):** `ingest` (fallback OHLC), `execute` (live adapter — currently dry-run only).

## Source: yfinance (last-resort OHLC)

- **Module:** `src/ai_trading_system/domains/ingest/providers/yfinance.py` (`YFinanceCollector`)
- **Role:** last-resort fallback (OHLCV when both NSE and Dhan fail or are unavailable in a given environment)
- **Endpoint or input:** `yfinance.download(...)` against Yahoo Finance. NSE symbols are translated to `<SYMBOL>.NS` (`yfinance.py:47`).
- **Auth:** None.
- **Rate limits:** None enforced by Yahoo; collector self-throttles with `delay_between_batches` (default 1.0s, `yfinance.py:29`) between batches of `batch_size` symbols (default 100). Batch download uses `threads=True, auto_adjust=True` (`yfinance.py:50-56`).
- **Failure behavior:** Exceptions in any batch are caught and logged at warning level; the batch returns empty and the loop continues (`yfinance.py:89-91`, `151-153`). Symbol list is read from local `data/masterdata.db` SQLite (`yfinance.py:35-42`) — note this hard-coded path bypasses `platform/db/paths.py`.
- **Used by stage(s):** `ingest` (last-resort).

## Source: Screener.in (fundamentals enrichment)

- **Modules:** `domains/fundamentals/screener_client.py`, `screener_sync.py`, and the legacy `import_screener.py` CSV importer.
- **Role:** separately scheduled fundamentals enrichment plus isolated J-curve screen discovery; no live request occurs during the normal pipeline.
- **Endpoint or input:** The authenticated Playwright client opens Screener company or screen pages and uses their export action. Company Excel workbooks feed the canonical SQLite sync. Manual CSV import remains supported. J-curve V1 freezes screen 317873 and reads the existing financial store without modifying it.
- **Auth:** `SCREENER_USERNAME` and `SCREENER_PASSWORD`; browser storage state is cached under the fundamentals cache. A provided screen export avoids a live login.
- **Rate limits:** Company sync is explicitly throttled and handles HTTP 429/`Retry-After`; screen V1 performs one bounded export acquisition.
- **Failure behavior:** Non-200 responses, login/query drift, malformed or empty exports, missing symbols, incomplete identity, and invalid basis history remain explicit failures or rejected seed rows. Missing CWIP is not converted to zero.
- **Used by stage(s):** Separate `ai-trading-fundamentals-sync` and `ai-trading-jcurve seed-screener` commands; the optional pipeline `fundamentals` stage consumes local readmodels only.

## Source: NSE corporate actions / market_intel (catalysts)

- **Module:** trading-system side: `src/ai_trading_system/integrations/market_intel_client.py`; the catalyst universe selector lives in `src/ai_trading_system/domains/catalysts/collector.py` (which itself does **not** scrape NSE — it only filters ranked/watchlist/breakout/trend frames to choose which symbols to enrich).
- **Role:** catalyst (corporate actions, news events, materiality enrichment for the `events` stage)
- **Endpoint or input:** Read-only DuckDB at `data/market_intel.duckdb` (override via env `AI_TRADING_MARKET_INTEL_DB`, `market_intel_client.py:32-48`). Writes are owned by the separately-running `market_intel` collector process; this side only reads.
- **Auth:** None (file access). Requires the `market_intel` Python package to be installed and the DB to exist (`market_intel_client.py:73-87`).
- **Rate limits:** N/A — local DB read. Cached `EventQueryService` is process-wide (`market_intel_client.py:35-37, 62-72`).
- **Failure behavior:**
  - Missing package → `ImportError` only when the service is first requested (lazy import, `market_intel_client.py:73-81`).
  - Missing DB file → `FileNotFoundError` with message "start the collector before expecting event snapshots" (`market_intel_client.py:83-87`).
  - Catalyst evidence CSVs in `domains/catalysts/collector.py::load_evidence_csvs` are best-effort: missing files, empty files, and `EmptyDataError` are silently skipped (`collector.py:50-57`).
- **Used by stage(s):** `events`, `insight`, `narrative` (downstream consumers of enriched event packets).

---

## Where each source lands

| Source | Primary table / file |
|---|---|
| NSE bhavcopy | `data/ohlcv.duckdb::ohlcv` |
| NSE delivery | `data/ohlcv.duckdb::_delivery`, `data/feature_store/delivery/NSE/data_*.parquet` |
| Dhan | `data/ohlcv.duckdb::ohlcv` (fallback rows) |
| yfinance | `data/ohlcv.duckdb::ohlcv` (last-resort rows) |
| Screener.in | `data/fundamentals/screener_financials.db` for Excel-sync ingestion; mirrored into `data/fundamentals.duckdb` for analytical readmodels such as `company_growth_features`, `company_insight_tags`, `sector_earnings_leadership`, and `universe_valuation_daily` |
| market_intel | `data/market_intel.duckdb` (read-only from trading system) |

For storage internals see `docs/architecture/storage_and_lineage.md`. For env-var reference see `docs/reference/environment_variables.md`.


## Operational universe discovery

`domains.ingest.universe_refresh` uses Screener screen 3553765's complete
CSV/XLSX export solely for current universe discovery and the INR 500 crore
threshold. It resolves listing identity and non-SME status against official
NSE `EQUITY_L.csv` and BSE active-equity records, then uses Dhan's public scrip
master for NSE security IDs and identity-checked BSE profiles for classification.
Active-list and classification requests use `curl-cffi` browser TLS against the
same official BSE endpoints. Active-list acquisition first visits the official
listing page, validates every row, and fails on denials or malformed responses;
there is no cached/unofficial identity fallback. HTTP failure diagnostics expose
status, content type and a response hash without storing bodies or cookies.
This does not change operational OHLCV source ownership. Existing repair and
onboarding writers retain official NSE/BSE bhavcopy validation and provenance.
See [ingest](../stages/ingest.md#monthly-universe-onboarding).
