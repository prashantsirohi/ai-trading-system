"""End-to-end parity: ``EngineBacktestRunner`` and ``paper_book.advance_book`` produce the same book.

Covers next-open entry fills, a same-day gap-down stop filling at the open, a
``close_below_200dma`` exit filling at the next open, and a
``rank_deterioration_streak`` exit (with held names outside the entry shortlist).
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from ai_trading_system.domains.execution import ExecutionStore, paper_book
from ai_trading_system.domains.execution.paper_book import TodayRank
from ai_trading_system.domains.risk import load_profile
from ai_trading_system.research.backtesting.engine_runner import EngineBacktestRunner

D = [date(2026, 7, 1) + timedelta(days=i) for i in range(8)]


def _row(
    sym: str,
    rank_pos: int,
    o: float,
    h: float,
    low: float,
    c: float,
    sma_200: float = 80.0,
    atr_14: float = 4.0,
    sector: str = "TECH",
    stage2: bool = True,
) -> dict:
    return {
        "symbol_id": sym,
        "exchange": "NSE",
        "rank_position": rank_pos,
        "eligible_rank": True,
        "open": o,
        "high": h,
        "low": low,
        "close": c,
        "composite_score": 100.0 - min(rank_pos, 99),
        "is_stage2_uptrend": stage2,
        "sector_name": sector,
        "sector_strength_score": 1.0,
        "sma_200": sma_200,
        "atr_14": atr_14,
    }


def _make_ohlcv_db(path: Path, ranked_by_date: dict[date, pd.DataFrame]) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(str(path))
    conn.execute(
        """CREATE TABLE _catalog (
            symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP,
            open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
            validation_status VARCHAR, adjustment_factor DOUBLE
        )"""
    )
    conn.execute(
        "CREATE TABLE _catalog_quarantine (symbol_id VARCHAR, exchange VARCHAR, trade_date DATE, status VARCHAR)"
    )
    conn.execute(
        "CREATE TABLE universe_index_daily (universe_id VARCHAR, index_type VARCHAR, date DATE, level DOUBLE)"
    )
    for d, df in sorted(ranked_by_date.items()):
        for r in df.to_dict("records"):
            conn.execute(
                "INSERT INTO _catalog VALUES (?,?,?,?,?,?,?,?,?)",
                [r["symbol_id"], r["exchange"], d, r["open"], r["high"], r["low"], r["close"], "trusted_primary", 1.0],
            )
    conn.execute("INSERT INTO universe_index_daily VALUES ('UNIV_TOP1000_MCAP','equal_weight',?,?)", [D[0], 100.0])
    return conn


def test_backtest_and_paper_book_match_fills_positions_and_equity(tmp_path: Path) -> None:
    config = load_profile("core_v1", strict=True)
    # Three names exercise every exit path in one sequence:
    # - GAP:  enters D1 open 100 (stop = 100 - 2.5*4 = 90), gaps down D2 open 85 -> hard_stop @ 85
    # - DMA:  enters D1 open 100, closes below sma_200=98 on D2 (c=95) -> close_below_200dma @ D3 open 94
    # - RNK:  enters D1 open 100, falls to rank 55 (> max_hold_rank=50) on D2, D3, D4 -> rank_deterioration_streak @ D5 open 106
    def filler_rows(start: int, count: int) -> list[dict]:
        return [
            _row(f"PAD{i}", start + i, 50.0, 50.0, 50.0, 50.0, sma_200=40.0, sector=f"S{i}", stage2=False)
            for i in range(count)
        ]

    ranked_by_date = {
        D[0]: pd.DataFrame([
            _row("GAP", 1, 100.0, 101.0, 99.0, 100.0, sector="FIN"),
            _row("DMA", 2, 100.0, 101.0, 99.0, 100.0, sma_200=90.0, sector="IND"),
            _row("RNK", 3, 100.0, 101.0, 99.0, 100.0, sma_200=80.0, sector="HLTH"),
        ]),
        D[1]: pd.DataFrame([
            _row("GAP", 1, 100.0, 102.0, 99.0, 101.0, sector="FIN"),
            _row("DMA", 2, 100.0, 101.0, 99.0, 100.5, sma_200=98.0, sector="IND"),
            _row("RNK", 3, 100.0, 102.0, 99.0, 101.0, sma_200=80.0, sector="HLTH"),
        ]),
        D[2]: pd.DataFrame([
            # GAP opens at 85 <= stop 90 -> fills hard_stop at 85 (minus costs)
            _row("GAP", 1, 85.0, 86.0, 84.0, 85.5, sma_200=90.0, sector="FIN", stage2=False),
            # DMA closes at 95 < sma_200=98 -> queues close_below_200dma for D3 open
            _row("DMA", 2, 100.0, 100.5, 94.5, 95.0, sma_200=98.0, sector="IND", stage2=False),
            # RNK slips to rank 55 (streak = 1)
            *filler_rows(3, 52),
            _row("RNK", 55, 101.0, 103.0, 100.5, 102.0, sma_200=80.0, sector="HLTH", stage2=False),
        ]),
        D[3]: pd.DataFrame([
            *filler_rows(1, 54),
            # DMA fills exit at open 94
            _row("DMA", 56, 94.0, 95.0, 93.0, 94.0, sma_200=98.0, sector="IND", stage2=False),
            # RNK still at rank 55 (streak = 2)
            _row("RNK", 55, 102.0, 104.0, 101.0, 103.0, sma_200=80.0, sector="HLTH", stage2=False),
        ]),
        D[4]: pd.DataFrame([
            *filler_rows(1, 54),
            # RNK still at rank 55 (streak = 3 -> queues rank_deterioration_streak for D5 open)
            _row("RNK", 55, 103.0, 105.0, 102.0, 104.0, sma_200=80.0, sector="HLTH", stage2=False),
        ]),
        D[5]: pd.DataFrame([
            *filler_rows(1, 54),
            # RNK fills exit at open 106
            _row("RNK", 55, 106.0, 107.0, 105.0, 106.5, sma_200=80.0, sector="HLTH", stage2=False),
        ]),
    }

    # --- A. Backtest path (EngineBacktestRunner)
    bt_runner = EngineBacktestRunner(
        risk_config=config,
        starting_equity=paper_book.STARTING_CAPITAL,
        commission_bps=config.cost_bps_per_side,
        slippage_bps=0.0,
    )
    # Feed only top-20 shortlist as candidates to mirror paper trading's ranked_signals vs ranked_universe split.
    candidates_by_date = {d: df[df["rank_position"] <= 20].copy() for d, df in ranked_by_date.items()}
    bt_result = bt_runner.run(ranked_by_date, candidates_by_date=candidates_by_date)
    bt_by_sym = {t.symbol_id: t for t in bt_result.trades}
    assert set(bt_by_sym) == {"GAP", "DMA", "RNK"}
    assert bt_by_sym["GAP"].exit_reason == "hard_stop"
    assert bt_by_sym["DMA"].exit_reason == "close_below_200dma"
    assert bt_by_sym["RNK"].exit_reason == "rank_deterioration_streak"

    # --- B. Paper trading path (paper_book.advance_book)
    store = ExecutionStore(tmp_path, db_path=tmp_path / "execution.duckdb")
    conn = _make_ohlcv_db(tmp_path / "ohlcv.duckdb", ranked_by_date)
    try:
        paper_fills: list[dict] = []
        last_summary = None
        for d in sorted(ranked_by_date):
            uni = ranked_by_date[d]
            sig = uni[uni["rank_position"] <= 20].copy()
            with store.execution_batch_lock():
                last_summary = paper_book.advance_book(
                    store,
                    conn,
                    feature_store_dir=tmp_path / "features",
                    run_id=f"parity-{d}",
                    run_date=d,
                    config=config,
                    today=TodayRank(sig, uni, "bull", True, None),
                )
            paper_fills.extend(last_summary["paper_book"]["fills"])
    finally:
        conn.close()

    # Every trade's entry/exit date, quantity, price, and reason must match exactly.
    paper_buys = {f["symbol"]: f for f in paper_fills if f["side"] == "BUY"}
    paper_sells = {f["symbol"]: f for f in paper_fills if f["side"] == "SELL"}
    assert set(paper_buys) == set(paper_sells) == {"GAP", "DMA", "RNK"}
    for sym in ("GAP", "DMA", "RNK"):
        t = bt_by_sym[sym]
        b = paper_buys[sym]
        s = paper_sells[sym]
        assert b["session"] == t.entry_date.isoformat()
        assert b["shares"] == t.shares
        assert b["price"] == pytest.approx(t.entry_price, rel=1e-9, abs=1e-9)
        assert s["session"] == t.exit_date.isoformat()
        assert s["shares"] == t.shares
        assert s["price"] == pytest.approx(t.exit_price, rel=1e-9, abs=1e-9)
        assert s["reason"] == t.exit_reason
        assert s["pnl"] == pytest.approx(t.pnl, rel=1e-9, abs=1e-9)

    # All positions are closed, so final equity matches directly.
    assert last_summary["paper_book"]["positions"] == []
    assert last_summary["paper_book"]["equity"] == pytest.approx(
        bt_result.equity_curve[-1]["equity"], rel=1e-9, abs=1e-9
    )
    # Gap-down stop filled off the open (85), not the stop line (90).
    expected_gap_exit = 85.0 * (1.0 - config.cost_bps_per_side / 10_000.0)
    assert paper_sells["GAP"]["price"] == pytest.approx(expected_gap_exit, rel=1e-9, abs=1e-9)
