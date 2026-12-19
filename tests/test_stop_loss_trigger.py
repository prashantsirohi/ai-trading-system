from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd

from ai_trading_system.domains.execution import ExecutionService, ExecutionStore, PaperExecutionAdapter, paper_book
from ai_trading_system.domains.execution.models import OrderIntent
from ai_trading_system.domains.execution.paper_book import TodayRank
from ai_trading_system.domains.risk import load_profile


def test_paper_book_stop_trigger_exits_and_deactivates_stop(tmp_path: Path) -> None:
    d1, d2, d3 = (date(2026, 6, 1) + timedelta(days=i) for i in range(3))
    store = ExecutionStore(tmp_path, db_path=tmp_path / "execution.duckdb")
    db_path = tmp_path / "ohlcv.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE _catalog (symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, validation_status VARCHAR, adjustment_factor DOUBLE)"
    )
    conn.execute("CREATE TABLE _catalog_quarantine (symbol_id VARCHAR, exchange VARCHAR, trade_date DATE, status VARCHAR)")
    conn.execute("CREATE TABLE universe_index_daily (universe_id VARCHAR, index_type VARCHAR, date DATE, level DOUBLE)")
    conn.execute("INSERT INTO _catalog VALUES ('TESTSTOCK','NSE',?,100,101,99,100,'trusted_primary',1.0)", [d1])
    conn.execute("INSERT INTO _catalog VALUES ('TESTSTOCK','NSE',?,100,101,99,100,'trusted_primary',1.0)", [d2])
    conn.execute("INSERT INTO _catalog VALUES ('TESTSTOCK','NSE',?,94,95,88,89,'trusted_primary',1.0)", [d3])

    cfg = load_profile("core_v1", strict=True)
    sig = pd.DataFrame([
        {"symbol_id": "TESTSTOCK", "exchange": "NSE", "rank_position": 1, "eligible_rank": True,
         "close": 100.0, "composite_score": 90.0, "is_stage2_uptrend": True, "sector_name": "TECH",
         "atr_14": 4.0, "sma_200": 90.0}
    ])
    try:
        for d in (d1, d2, d3):
            paper_book.advance_book(
                store, conn, feature_store_dir=tmp_path / "features", run_id=f"r-{d}", run_date=d,
                config=cfg, today=TodayRank(sig, sig, "bull", True, None),
            )
            if d == d2:
                active = store.get_position_stop("NSE:TESTSTOCK")
                assert active is not None and active["status"] == "ACTIVE"
    finally:
        conn.close()

    stop_record = store.get_position_stop("NSE:TESTSTOCK")
    assert stop_record is not None
    assert stop_record["status"] == "INACTIVE"


def test_trailing_stop_raises_with_price_and_never_moves_down(tmp_path) -> None:
    store = ExecutionStore(tmp_path)
    service = ExecutionService(store, PaperExecutionAdapter(slippage_bps=0))

    service.submit_order(
        OrderIntent(symbol_id="TRENDING", exchange="NSE", quantity=10, side="BUY"),
        market_price=100.0,
    )
    store.upsert_position_stop(
        position_key="NSE:TRENDING",
        symbol_id="TRENDING",
        exchange="NSE",
        quantity=10,
        entry_price=100.0,
        stop_price=95.0,
        atr_multiplier=2.0,
        status="ACTIVE",
    )

    raised = service.maintain_trailing_stops(
        current_prices={"TRENDING": 110.0},
        atr_by_symbol={"TRENDING": 3.0},
        open_symbols={"TRENDING"},
    )
    stop_after_raise = store.get_position_stop("NSE:TRENDING")

    assert raised["updated_count"] == 1
    assert stop_after_raise is not None
    assert stop_after_raise["stop_price"] == 104.0

    unchanged = service.maintain_trailing_stops(
        current_prices={"TRENDING": 101.0},
        atr_by_symbol={"TRENDING": 4.0},
        open_symbols={"TRENDING"},
    )
    stop_after_pullback = store.get_position_stop("NSE:TRENDING")

    assert unchanged["updated_count"] == 0
    assert stop_after_pullback is not None
    assert stop_after_pullback["stop_price"] == 104.0
