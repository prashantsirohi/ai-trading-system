# Stage: execute

- **Purpose:** Advance the `core_v1` paper-trading book by one trading session and persist orders, fills, stops, drawdown, and artifacts.
- **Audience:** Operator, developer, debugging
- **Last verified:** 2026-12-19
- **Source of truth:** [`src/ai_trading_system/pipeline/stages/execute.py`](../../src/ai_trading_system/pipeline/stages/execute.py), [`src/ai_trading_system/domains/execution/paper_book.py`](../../src/ai_trading_system/domains/execution/paper_book.py), [`src/ai_trading_system/domains/execution/paper_engine.py`](../../src/ai_trading_system/domains/execution/paper_engine.py), [`config/risk_profiles/core_v1.yaml`](../../config/risk_profiles/core_v1.yaml)

---

## Live-trading disclaimer

**Paper trading is the only verified and reachable execution path.** `ExecuteStage` and `paper_book.py` never import or instantiate broker adapters (`DhanExecutionAdapter`, `PaperExecutionAdapter`, or `ExecutionService`). Live broker execution remains disabled.

## Purpose

Advance the isolated `core_v1` paper book through the shared pure session step (`paper_engine.step`), which is also used by `EngineBacktestRunner`. Exits and resting stops run every session; new entries respect trust, regime, pending-onboarding, and portfolio constraints.

## Entrypoints

- Stage wrapper: [`src/ai_trading_system/pipeline/stages/execute.py::ExecuteStage`](../../src/ai_trading_system/pipeline/stages/execute.py)
- Orchestrator order: core stage — runs after `rank`, before `publish` (`CORE_STAGES` in [`pipeline/orchestrator.py`](../../src/ai_trading_system/pipeline/orchestrator.py))
- Invoked by CLI: `ai-trading-pipeline`

## Input data

- **Rank artifacts:** `rank.ranked_signals` (entry shortlist), `rank.ranked_universe` (held-name exits and rank streaks), `rank.dashboard_payload` (data trust status, market regime, disagreement).
- **Risk profile:** [`config/risk_profiles/core_v1.yaml`](../../config/risk_profiles/core_v1.yaml), with regime limits overlaid via `apply_regime_limits` (keeping `core_v1`'s `2.5 * ATR` stop).
- **OHLCV and benchmark:** read-only DuckDB query on `_catalog`, `_catalog_quarantine`, and `universe_index_daily` in `context.db_path`.
- **Feature store fallback:** `sma_200` and `atr_14` parquet files for held names absent from the rank frames.
- **Historical ranks (missed sessions):** `rank_universe_history` in `control_plane.duckdb` via `universe_history(context.registry)`.
- **Prior book state:** `paper_book_session` in domain-scoped `execution.duckdb`.

## Output artifacts

Written under `$DATA_ROOT/pipeline_runs/<run_id>/execute/attempt_<n>/`:

| Artifact | File | Notes |
|---|---|---|
| `trade_actions` | `trade_actions.csv` | New pending orders generated at today's close |
| `execution_decisions` | `execution_decisions.csv` | Enter/skip/exit decisions with reasons |
| `executed_orders` | `executed_orders.csv` | Filled orders for the session |
| `executed_fills` | `executed_fills.csv` | Fills (including `SPLIT` adjustments and cutover closes) |
| `positions` | `positions.csv` | Open positions after mark-to-market |
| `paper_book` | `paper_book.json` | Full summary for `00_Today` and Telegram |
| `execute_summary` | `execute_summary.json` | Metadata, regime, trust, entry gate, processed sessions |

Persistent state is written to domain-scoped **`execution.duckdb`** (under `ensure_domain_layout(data_domain=...)`): `paper_book_session` plus `book_id`-tagged rows in `execution_order`, `execution_fill`, `execution_position_stop`, and `execution_drawdown`.

## Main modules

- [`domains/execution/paper_engine.py`](../../src/ai_trading_system/domains/execution/paper_engine.py) — pure in-memory `step(book, session, bars, candidates, exit_ranks, markets, config)` shared with `EngineBacktestRunner`
- [`domains/execution/paper_book.py`](../../src/ai_trading_system/domains/execution/paper_book.py) — loads/saves `core_v1` through `ExecutionStore`, handles cutover, missed sessions, split adjustments, and ledger serialization
- [`domains/execution/store.py::ExecutionStore`](../../src/ai_trading_system/domains/execution/store.py) — DuckDB persistence and `execution_batch_lock`
- [`domains/execution/service.py::ExecutionService`](../../src/ai_trading_system/domains/execution/service.py) — retained for idempotent manual/API service calls and trailing-stop helpers (not imported by `ExecuteStage`)
- [`domains/risk/`](../../src/ai_trading_system/domains/risk/) — `TradingRuleEngine`, entry/exit/sizing/stop policies, and `portfolio_constraints.py`

## Process flow

1. Read `ranked_signals`, `ranked_universe`, and `dashboard_payload` from the `rank` stage.
2. Exclude symbols pending universe onboarding from `ranked_signals` via `domains.ingest.onboarding_gate`.
3. Load `core_v1.yaml` and overlay regime limits (`max_concurrent_positions`, `max_stock_weight_pct`, `max_sector_exposure_pct`, `max_gross_exposure_pct`, `risk_per_trade_pct`) while preserving `core_v1`'s stop multiple.
4. Compute `entry_block_reason` (`rank_missing`, `data_trust_*`, `regime_unknown`, `raw_regime_override`). Blocked entries never disable stops or exits.
5. Acquire `store.execution_batch_lock()` on the domain-scoped `execution.duckdb`.
6. For each unprocessed trading session up to `run_date`:
   - Apply split adjustments (`adjustment_factor` ratio across sessions).
   - At open: fill pending SELLs (crediting cash), then fill pending BUYs in rank order (cancelling on missing bar or `gap_below_stop`, trimming quantity on fill limits).
   - Intraday: fill resting `hard_stop` when `low <= stop` at `min(open, stop)` minus costs.
   - At close: increment `bars_held` and rank/score streaks, then run `TradingRuleEngine.generate_order_intents` to queue next-session `PENDING` orders. Pending buys are included in the held-name lookup so entry-day close exits are evaluated even if the symbol drops off `ranked_signals`.
   - Mark to market: compute equity = cash + market value and drawdown against this book's all-time `peak_equity`.
7. On the first session of a new book, close legacy (`book_id IS NULL`) open positions with reason `book_cutover` at their last trusted close; legacy history stays stored but is excluded from `core_v1` cash, P&L, and drawdown.
8. Save session state and ledger rows atomically; re-running an already-processed `run_date` returns the stored summary unchanged.

## DQ / trust gates

- Untrusted (`blocked`, or `degraded` when `block_degraded_execution` is set) data blocks new entries unless `allow_untrusted_execution` is enabled; stops and exits continue on trusted bars.
- Unknown regime or active `execution_raw_regime_overrides_on_disagreement` blocks new entries.
- Portfolio limits enforced at both signal time and fill time: position count, single-stock weight, sector exposure, gross exposure, cash sufficiency, and cumulative portfolio heat (<= 8%).
- `data_domain` isolates storage so research runs never open the live `execution.duckdb`.
- Pending onboarding exclusion runs independently in `ExecuteStage` before `TodayRank`.

## Failure modes

- **Non-trading session:** returns the last stored summary without stepping the book.
- **Missing bar for a symbol:** pending BUYs expire after one session (`expired_no_bar`); pending SELLs stay carried until the name trades.
- **Missed pipeline sessions:** processes each missed session in order from stored prices with entries disabled; rank streaks advance only when stored `rank_universe_history` exists.

## Retry behavior

`paper_book.advance_book` checks `store.load_paper_session(BOOK_ID)` inside `execution_batch_lock()`. Re-running a session on or before the last processed date returns the stored summary without duplicating orders, fills, or equity snapshots.

## Downstream consumers

- [`publish` stage](publish.md): `00_Today` tab and Telegram summary read `execute.paper_book`.
- FastAPI execution console: queries `execution.duckdb` directly.

## Commands

```bash
# Run core pipeline including execute
ai-trading-pipeline

# Inspect core_v1 fills
duckdb "$DATA_ROOT/execution.duckdb" -c "SELECT symbol_id, side, quantity, price, filled_at FROM execution_fill WHERE book_id = 'core_v1' ORDER BY filled_at DESC LIMIT 20;"
```
