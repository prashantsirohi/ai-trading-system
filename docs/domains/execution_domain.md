# Execution Domain

- **Purpose:** Advance the `core_v1` paper-trading book using one rule engine shared with backtesting, persist ledger state, and enforce risk limits.
- **Audience:** Developer, operator.
- **Last verified:** 2026-12-19
- **Source of truth:** [`src/ai_trading_system/domains/execution/`](../../src/ai_trading_system/domains/execution/), [`src/ai_trading_system/domains/risk/`](../../src/ai_trading_system/domains/risk/), [`src/ai_trading_system/pipeline/stages/execute.py`](../../src/ai_trading_system/pipeline/stages/execute.py)

---

## Live-trading disclaimer

**Paper trading is the only verified and reachable execution path.** `ExecuteStage` and `paper_book.py` do not import broker adapters. `DhanExecutionAdapter` remains an unreachable dry-run scaffold.

## Responsibility

Maintain the `core_v1` paper book with next-open fills, same-day resting stops, split adjustments, cumulative peak drawdown, and `book_id` isolation. Risk limits run at both signal generation and open fill time.

## Package / module ownership

| Module | Role |
|---|---|
| `paper_engine.py` | Pure, in-memory session step shared by daily paper runs and `EngineBacktestRunner`. |
| `paper_book.py` | Daily `core_v1` runner: loads market/rank inputs, runs `step`, performs one-time legacy cutover, persists state. |
| `store.py::ExecutionStore` | DuckDB persistence (`execution_order`, `execution_fill`, `execution_position_stop`, `execution_drawdown`, `paper_book_session`) and `execution_batch_lock`. |
| `service.py::ExecutionService` | Retained idempotent order/stop helper and `compute_atr_position_size` (not imported by `ExecuteStage`). |
| `portfolio.py::PortfolioManager` | Fill-derived position state helper. |
| `models.py` | `OrderRecord`, `FillRecord`, `OrderIntent`, `TradeAction` dataclasses. |
| `adapters/paper.py::PaperExecutionAdapter` | Retained adapter for service tests. |
| `adapters/dhan.py::DhanExecutionAdapter` | Dry-run broker scaffold — raises unless `dry_run=True`. |
| `domains/risk/` | `TradingRuleEngine`, risk profile loader, entry/exit/stop/sizing policies, and portfolio constraints. |

## Public contracts

Stage artifacts under `$DATA_ROOT/pipeline_runs/<run_id>/execute/attempt_<n>/`:

| Artifact | Purpose |
|---|---|
| `trade_actions.csv` | New pending orders generated at close |
| `executed_orders.csv` | Filled orders for the session |
| `executed_fills.csv` | Session fills (including splits and cutover closes) |
| `execution_decisions.csv` | Enter/skip/exit decision audit rows |
| `positions.csv` | Open positions after mark-to-market |
| `paper_book.json` | Book summary for `00_Today` and Telegram |
| `execute_summary.json` | Stage metadata and entry gate status |

**DuckDB writes:** `execution_order`, `execution_fill`, `execution_trade_note`, `execution_position_stop`, `execution_drawdown`, `paper_book_session` in domain-scoped `execution.duckdb`.

## Storage ownership

- All tables in domain-scoped `execution.duckdb` — sole writer.
- Execute stage artifacts.

## Dependencies

- Reads rank artifacts (`ranked_signals`, `ranked_universe`, `dashboard_payload`), OHLCV/quarantine/benchmark tables, and optional feature-store parquets.
- Reads `config/risk_profiles/core_v1.yaml` and active regime profile limits.

## Extension points

- New risk rule: update `domains/risk/` and add a new risk profile YAML under `config/risk_profiles/`.
- Engine changes must preserve parity between `paper_book.advance_book` and `EngineBacktestRunner` (guarded by `tests/integration/test_backtest_paper_parity.py`).

## Known gaps

- Live broker integration is disabled and not production-certified.
- Backtest and paper parity covers `core_v1`; older backtest baselines before `paper-engine-v1` are not comparable due to next-open fills.

## See also

- [`docs/stages/execute.md`](../stages/execute.md)
- [`docs/reference/execution_policy.md`](../reference/execution_policy.md)
