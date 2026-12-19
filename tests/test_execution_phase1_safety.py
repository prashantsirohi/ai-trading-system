from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
import uuid

from datetime import date, timedelta

import duckdb
import pandas as pd
import pytest

from ai_trading_system.domains.execution import (
    ExecutionService,
    ExecutionStore,
    PaperExecutionAdapter,
    PortfolioManager,
    paper_book,
)
from ai_trading_system.domains.execution.paper_book import TodayRank
from ai_trading_system.domains.risk import load_profile
from ai_trading_system.domains.execution.models import FillRecord, OrderIntent, OrderRecord, utcnow


class _FixedRiskManager:
    def compute_position_size(self, symbol_id: str, **_: object) -> dict:
        return {"symbol_id": symbol_id, "shares": 10, "risk_amount": 100.0}


class _DeferredFillAdapter:
    broker_name = "deferred-test"

    def place_order(self, intent: OrderIntent, *, market_price: float | None = None):
        now = utcnow()
        return (
            OrderRecord(
                order_id=str(uuid.uuid4()),
                broker=self.broker_name,
                symbol_id=intent.symbol_id,
                quantity=intent.quantity,
                side=intent.side,
                exchange=intent.exchange,
                order_type=intent.order_type,
                product_type=intent.product_type,
                validity=intent.validity,
                status="OPEN",
                submitted_at=now,
                updated_at=now,
                correlation_id=intent.correlation_id,
                requested_price=intent.requested_price,
                filled_quantity=0,
                metadata=dict(intent.metadata),
            ),
            [],
        )

    def refresh_order(self, order: OrderRecord, *, market_price: float | None = None):
        remaining = order.quantity - order.filled_quantity
        fill_quantity = min(4, remaining) if order.filled_quantity == 0 else remaining
        fill = FillRecord(
            fill_id=str(uuid.uuid4()),
            order_id=order.order_id,
            broker=self.broker_name,
            symbol_id=order.symbol_id,
            quantity=fill_quantity,
            price=float(market_price or order.requested_price or 0.0),
            filled_at=utcnow(),
            side=order.side,
            exchange=order.exchange,
        )
        total = order.filled_quantity + fill_quantity
        status = "FILLED" if total == order.quantity else "PARTIALLY_FILLED"
        return replace(order, status=status, filled_quantity=total, updated_at=utcnow()), [fill]

    def cancel_order(self, order: OrderRecord) -> OrderRecord:
        return replace(order, status="CANCELLED", updated_at=utcnow())


class _UnknownOutcomeAdapter(PaperExecutionAdapter):
    def __init__(self):
        super().__init__(slippage_bps=0)
        self.dispatch_count = 0

    def place_order(self, intent: OrderIntent, *, market_price: float | None = None):
        self.dispatch_count += 1
        super().place_order(intent, market_price=market_price)
        raise RuntimeError("connection lost after broker accepted order")


def test_unknown_submission_is_not_redispatched_and_can_be_reconciled(tmp_path: Path) -> None:
    store = ExecutionStore(tmp_path)
    adapter = _UnknownOutcomeAdapter()
    service = ExecutionService(store, adapter)
    intent = OrderIntent(
        symbol_id="SAFE",
        quantity=10,
        correlation_id="run-1:SAFE:entry",
    )

    with pytest.raises(RuntimeError, match="connection lost"):
        service.submit_order(intent, market_price=100.0)

    retry = service.submit_order(intent, market_price=100.0)
    reconciled = service.reconcile_submission("run-1:SAFE:entry")

    assert retry["status"] == "RECONCILIATION_REQUIRED"
    assert adapter.dispatch_count == 1
    assert reconciled["status"] == "FILLED"
    assert reconciled["reconciled"] is True
    assert len(store.list_orders()) == 1
    assert len(store.list_fills()) == 1


def test_concurrent_identical_submissions_dispatch_once(tmp_path: Path) -> None:
    store = ExecutionStore(tmp_path)
    service = ExecutionService(store, PaperExecutionAdapter(slippage_bps=0))
    intent = OrderIntent(
        symbol_id="SAFE",
        quantity=10,
        correlation_id="run-1:SAFE:concurrent-entry",
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                lambda _: service.submit_order(intent, market_price=100.0),
                range(2),
            )
        )

    assert {result["order"]["order_id"] for result in results} == {
        store.list_orders()[0]["order_id"]
    }
    assert len(store.list_orders()) == 1
    assert len(store.list_fills()) == 1


def test_stop_lifecycle_follows_confirmed_partial_buy_fills(tmp_path: Path) -> None:
    store = ExecutionStore(tmp_path)
    service = ExecutionService(store, _DeferredFillAdapter())
    submitted = service.execute_signal(
        {
            "symbol_id": "SAFE",
            "quantity": 10,
            "atr_14": 5.0,
            "atr_multiple": 2.0,
        },
        price=100.0,
    )

    assert submitted["status"] == "OPEN"
    assert store.get_position_stop("NSE:SAFE") is None

    partial = service.refresh_order(submitted["order"]["order_id"], market_price=100.0)
    partial_stop = store.get_position_stop("NSE:SAFE")
    assert partial["status"] == "PARTIALLY_FILLED"
    assert partial_stop["quantity"] == 4
    assert partial_stop["stop_price"] == 90.0

    completed = service.refresh_order(submitted["order"]["order_id"], market_price=101.0)
    completed_stop = store.get_position_stop("NSE:SAFE")
    assert completed["status"] == "FILLED"
    assert completed_stop["quantity"] == 10


def test_partial_sell_keeps_stop_active_for_remaining_position(tmp_path: Path) -> None:
    store = ExecutionStore(tmp_path)
    buy_service = ExecutionService(store, PaperExecutionAdapter(slippage_bps=0))
    buy_service.execute_signal(
        {"symbol_id": "SAFE", "quantity": 10, "atr_14": 5.0},
        price=100.0,
    )
    sell_service = ExecutionService(store, _DeferredFillAdapter())
    submitted = sell_service.submit_order(
        OrderIntent(symbol_id="SAFE", quantity=10, side="SELL", requested_price=100.0),
    )

    assert store.get_position_stop("NSE:SAFE")["status"] == "ACTIVE"
    partial = sell_service.refresh_order(submitted["order"]["order_id"], market_price=100.0)
    partial_stop = store.get_position_stop("NSE:SAFE")
    assert partial["status"] == "PARTIALLY_FILLED"
    assert partial_stop["status"] == "ACTIVE"
    assert partial_stop["quantity"] == 6

    sell_service.refresh_order(submitted["order"]["order_id"], market_price=100.0)
    assert store.get_position_stop("NSE:SAFE")["status"] == "INACTIVE"


def test_cancel_after_partial_buy_preserves_stop_for_filled_quantity(tmp_path: Path) -> None:
    store = ExecutionStore(tmp_path)
    service = ExecutionService(store, _DeferredFillAdapter())
    submitted = service.execute_signal(
        {"symbol_id": "SAFE", "quantity": 10, "atr_14": 5.0},
        price=100.0,
    )
    service.refresh_order(submitted["order"]["order_id"], market_price=100.0)

    cancelled = service.cancel_order(submitted["order"]["order_id"])
    stop = store.get_position_stop("NSE:SAFE")

    assert cancelled["status"] == "CANCELLED"
    assert stop["status"] == "ACTIVE"
    assert stop["quantity"] == 4


def test_concurrent_batches_share_one_heat_boundary(tmp_path: Path) -> None:
    d1, d2 = date(2026, 6, 1), date(2026, 6, 2)
    store = ExecutionStore(tmp_path, db_path=tmp_path / "execution.duckdb")
    db_path = tmp_path / "ohlcv.duckdb"
    seed = duckdb.connect(str(db_path))
    seed.execute(
        "CREATE TABLE _catalog (symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, validation_status VARCHAR, adjustment_factor DOUBLE)"
    )
    seed.execute("CREATE TABLE _catalog_quarantine (symbol_id VARCHAR, exchange VARCHAR, trade_date DATE, status VARCHAR)")
    seed.execute("CREATE TABLE universe_index_daily (universe_id VARCHAR, index_type VARCHAR, date DATE, level DOUBLE)")
    for d in (d1, d2):
        for sym in ("AAA", "BBB"):
            seed.execute("INSERT INTO _catalog VALUES (?,'NSE',?,100,101,99,100,'trusted_primary',1.0)", [sym, d])
    seed.close()

    from dataclasses import replace

    base_cfg = load_profile("core_v1", strict=True)
    cfg = replace(
        base_cfg,
        sizing=replace(base_cfg.sizing, risk_per_trade_pct=1.0, max_position_pct=100.0),
        constraints=replace(
            base_cfg.constraints,
            max_concurrent_positions=5,
            max_stock_weight_pct=100.0,
            max_sector_exposure_pct=100.0,
            max_gross_exposure_pct=100.0,
            max_portfolio_heat_pct=1.5,
        ),
    )

    def _frame(symbols: list[str]) -> pd.DataFrame:
        return pd.DataFrame([
            {"symbol_id": s, "exchange": "NSE", "rank_position": i, "eligible_rank": True,
             "close": 100.0, "composite_score": 90.0 - i, "is_stage2_uptrend": True,
             "sector_name": f"S{i}", "atr_14": 4.0, "sma_200": 90.0}
            for i, s in enumerate(symbols, 1)
        ])

    def run_day(day: date, symbols: list[str]) -> dict:
        conn = duckdb.connect(str(db_path), read_only=True)
        try:
            with store.execution_batch_lock():
                return paper_book.advance_book(
                    store, conn, feature_store_dir=tmp_path / "features", run_id=f"r-{day}-{len(symbols)}",
                    run_date=day, config=cfg, today=TodayRank(_frame(symbols), _frame(symbols), "bull", True, None),
                )
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda syms: run_day(d1, syms), [["AAA"], ["AAA", "BBB"]]))
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda syms: run_day(d2, syms), [["AAA"], ["AAA", "BBB"]]))

    final = results[0]["paper_book"]
    assert final["heat_pct"] <= 1.5 + 1e-9
    assert len(final["positions"]) == 1
