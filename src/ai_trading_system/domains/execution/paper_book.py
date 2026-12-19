"""The daily ``core_v1`` paper book: gather one session's inputs, run ``paper_engine.step``, save.

Paper only. Nothing here reaches a broker: the book is a JSON state in ``paper_book_session``
plus ledger rows (orders, fills, stops, drawdown) written in the same transaction.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Callable, Mapping

import duckdb
import pandas as pd

from ai_trading_system.domains.execution.models import FillRecord, OrderRecord
from ai_trading_system.domains.execution.paper_engine import Bar, Book, StepResult, step
from ai_trading_system.domains.execution.store import ExecutionStore
from ai_trading_system.domains.ingest.trust import QUARANTINE_OPEN_STATUSES, TRUSTED_BAR_STATUSES
from ai_trading_system.domains.risk import RiskPolicyConfig, TradingRuleEngine
from ai_trading_system.domains.risk.adapters import candidate_from_row, market_from_row, portfolio_snapshot

BOOK_ID = "core_v1"
STARTING_CAPITAL = 1_000_000.0
EXCHANGE = "NSE"
_BENCHMARK = ("UNIV_TOP1000_MCAP", "equal_weight")  # the stored UNIV_TOP1000_EW index

_TRUSTED = ", ".join(repr(x) for x in TRUSTED_BAR_STATUSES)
_OPEN = ", ".join(repr(x) for x in QUARANTINE_OPEN_STATUSES)


@dataclass(frozen=True)
class TodayRank:
    """The run's own rank outputs and the entry gate decided from them."""

    signals: pd.DataFrame | None  # ranked_signals; None = today's rank is missing
    universe: pd.DataFrame | None  # ranked_universe
    regime: str | None
    allow_entries: bool
    blocked_reason: str | None


def entry_block_reason(
    *, signals: pd.DataFrame | None, trust_status: str, regime_known: bool, params: Mapping[str, Any],
    disagreement: Mapping[str, Any],
) -> str | None:
    """Why fresh entries are off today (exits and stops always run), or None."""
    if signals is None:
        return "rank_missing"
    blocked_states = {"blocked", "degraded"} if params.get("block_degraded_execution") else {"blocked"}
    if trust_status in blocked_states and not params.get("allow_untrusted_execution"):
        return f"data_trust_{trust_status}"
    if not regime_known:
        return "regime_unknown"
    if params.get("execution_raw_regime_overrides_on_disagreement") and disagreement.get("dangerous"):
        return "raw_regime_override"
    return None


def universe_history(registry: Any) -> Callable[[date], pd.DataFrame | None]:
    """Stored ``rank_universe_history`` of one date, from the control plane (latest model version)."""

    def read(session: date) -> pd.DataFrame | None:
        if registry is None:
            return None
        try:
            with registry._reader() as conn:  # noqa: SLF001 — same access the rank stage uses
                frame = conn.execute(
                    """
                    WITH latest AS (
                        SELECT universe_id, rank_model_version FROM rank_universe_history
                        WHERE trade_date = ? ORDER BY updated_at DESC LIMIT 1)
                    SELECT h.symbol_id, h.exchange, h.rank_position, h.rank_eligible,
                           h.composite_score, h.composite_score_adjusted
                    FROM rank_universe_history h JOIN latest USING (universe_id, rank_model_version)
                    WHERE h.trade_date = ?
                    ORDER BY h.rank_position
                    """,
                    [session, session],
                ).fetchdf()
        except duckdb.Error:
            return None
        return frame if not frame.empty else None

    return read


# ---------------------------------------------------------------- market data


def _has_table(conn: duckdb.DuckDBPyConnection, name: str) -> bool:
    return bool(
        conn.execute("SELECT 1 FROM information_schema.tables WHERE table_name = ?", [name]).fetchone()
    )


def _sessions(conn: duckdb.DuckDBPyConnection, after: date, upto: date) -> list[date]:
    """Trading sessions (dates with a trusted bar) in (after, upto]."""
    rows = conn.execute(
        f"""
        SELECT DISTINCT CAST(timestamp AS DATE) FROM _catalog
        WHERE validation_status IN ({_TRUSTED}) AND CAST(timestamp AS DATE) > ? AND CAST(timestamp AS DATE) <= ?
        ORDER BY 1
        """,
        [after, upto],
    ).fetchall()
    return [r[0] for r in rows]


def _previous_session(conn: duckdb.DuckDBPyConnection, session: date) -> date | None:
    return conn.execute(
        "SELECT MAX(CAST(timestamp AS DATE)) FROM _catalog WHERE CAST(timestamp AS DATE) < ?", [session]
    ).fetchone()[0]


def _quarantined(conn: duckdb.DuckDBPyConnection, alias: str = "c") -> str:
    if not _has_table(conn, "_catalog_quarantine"):
        return "TRUE"
    return f"""NOT EXISTS (
        SELECT 1 FROM _catalog_quarantine q
        WHERE q.symbol_id = {alias}.symbol_id AND q.exchange = {alias}.exchange
          AND q.trade_date = CAST({alias}.timestamp AS DATE) AND q.status IN ({_OPEN}))"""


def _load_bars(
    conn: duckdb.DuckDBPyConnection, session: date, previous: date | None
) -> tuple[dict[str, Bar], dict[str, float]]:
    """Trusted raw bars of ``session`` and their adjustment factors.

    ``adjustment_factor`` multiplies the raw price of its own session to get today's adjusted
    basis (0.2 on the sessions before a 1:5 split, 1.0 after). The price ratio across a split is
    therefore ``factor(previous) / factor(session)``, both read from the same snapshot (1:2 -> 0.5).
    """
    rows = conn.execute(
        f"""
        SELECT c.symbol_id, c.open, c.high, c.low, c.close, c.adjustment_factor, p.adjustment_factor
        FROM _catalog c
        LEFT JOIN _catalog p ON p.symbol_id = c.symbol_id AND p.exchange = c.exchange
             AND CAST(p.timestamp AS DATE) = ?
        WHERE c.exchange = ? AND CAST(c.timestamp AS DATE) = ?
          AND c.validation_status IN ({_TRUSTED}) AND {_quarantined(conn)}
          AND c.open > 0 AND c.high > 0 AND c.low > 0 AND c.close > 0
        """,
        [previous, EXCHANGE, session],
    ).fetchall()
    bars: dict[str, Bar] = {}
    factors: dict[str, float] = {}
    for symbol, o, h, l, c, factor, prev_factor in rows:
        ratio = prev_factor / factor if factor and prev_factor else 1.0
        bars[symbol] = Bar(o, h, l, c, 1.0 if abs(ratio - 1.0) < 1e-9 else ratio)
        factors[symbol] = factor or 1.0
    return bars, factors


def _feature_rows(
    feature_dir: Path, symbols: list[str], session: date, factors: Mapping[str, float]
) -> dict[str, dict[str, float]]:
    """sma_200 and ATR of names the rank frames lack, on the raw basis of ``session``."""
    out: dict[str, dict[str, float]] = {}
    conn = duckdb.connect()
    try:
        for symbol in symbols:
            for feature, column in (("sma", "sma_200"), ("atr", "atr_14")):
                path = feature_dir / feature / EXCHANGE / f"{symbol}.parquet"
                if "/" in symbol or not path.exists():
                    continue
                row = conn.execute(
                    f"SELECT {column} FROM read_parquet(?) WHERE CAST(timestamp AS DATE) = ?",
                    [str(path), session],
                ).fetchone()
                if row and row[0] is not None:
                    out.setdefault(symbol, {})[column] = row[0] / factors.get(symbol, 1.0)
    finally:
        conn.close()
    return out


def _index_level(conn: duckdb.DuckDBPyConnection, on: date) -> float | None:
    if not _has_table(conn, "universe_index_daily"):
        return None
    row = conn.execute(
        "SELECT level FROM universe_index_daily WHERE universe_id = ? AND index_type = ? AND date <= ? "
        "ORDER BY date DESC LIMIT 1",
        [*_BENCHMARK, on],
    ).fetchone()
    return float(row[0]) if row and row[0] else None


# ---------------------------------------------------------------- rank frames


def _truthy(value: Any) -> bool:
    return str(value).strip().lower() not in {"false", "0", "0.0", "no", "n"}


def _prepare(frame: pd.DataFrame | None) -> pd.DataFrame | None:
    """NSE rows with ``rank_position`` 1..N in the frame's own order."""
    if frame is None:
        return None
    frame = frame.copy()
    if "rank_position" not in frame.columns:
        frame["rank_position"] = range(1, len(frame) + 1)
    if "exchange" in frame.columns:
        frame = frame[frame["exchange"].fillna(EXCHANGE).astype(str).str.upper() == EXCHANGE]
    return frame.sort_values("rank_position", kind="stable")


def _exit_ranks(universe: pd.DataFrame | None) -> dict[str, int] | None:
    """Position of each symbol among the eligible rows of the full ranking."""
    if universe is None or universe.empty:
        return None
    flag = next((c for c in ("eligible_rank", "rank_eligible") if c in universe.columns), None)
    eligible = universe if flag is None else universe[universe[flag].fillna(True).map(_truthy)]
    return {str(sym): i for i, sym in enumerate(eligible["symbol_id"], start=1)}


def _rows(frame: pd.DataFrame | None) -> dict[str, dict]:
    if frame is None or frame.empty:
        return {}
    return {str(r["symbol_id"]): r for r in frame.to_dict("records") if r.get("symbol_id")}


# ---------------------------------------------------------------- ledger records


def _stamp(session: date, i: int) -> datetime:
    return datetime.combine(session, time(9, 15)) + timedelta(seconds=i)


def _ledger(before: Book, result: StepResult, session: date, run_id: str) -> tuple[list[OrderRecord], list[FillRecord]]:
    """One order and one fill per engine fill; a split is a share-count change at unchanged cost.

    Legacy readers net BUY minus everything else, so a split becomes a BUY of the extra shares at
    price 0 (average cost falls to the new basis) or a SELL of the removed shares at entry cost.
    """
    orders: list[OrderRecord] = []
    fills: list[FillRecord] = []
    for i, f in enumerate(result.fills):
        side, qty, price = f.side, f.shares, f.price
        if f.side == "SPLIT":
            side, qty, price = ("BUY", f.shares, 0.0) if f.shares > 0 else (
                "SELL", -f.shares, before.positions[(f.exchange, f.symbol)].entry_price)
        if qty <= 0:
            continue
        at = _stamp(session, i)
        order_id = f"{BOOK_ID}:{session}:{i}:{f.symbol}:{f.side}"
        meta = {"book_id": BOOK_ID, "run_id": run_id, "session": session.isoformat(), "reason": f.reason,
                "engine_side": f.side, "pnl": f.pnl, "cost": f.cost}
        orders.append(OrderRecord(
            order_id=order_id, broker="paper", symbol_id=f.symbol, quantity=qty, side=side, exchange=f.exchange,
            order_type="MARKET", product_type="DELIVERY", validity="DAY", status="FILLED", submitted_at=at,
            updated_at=at, correlation_id=order_id, requested_price=price, avg_fill_price=price,
            stop_price=f.stop_price, filled_quantity=qty, metadata=meta,
        ))
        fills.append(FillRecord(
            fill_id=f"{order_id}:fill", order_id=order_id, broker="paper", symbol_id=f.symbol, quantity=qty,
            price=price, filled_at=at, side=side, exchange=f.exchange, metadata=meta,
        ))
    for c in result.cancelled:
        o = c.order
        at = _stamp(session, 0)
        order_id = f"{BOOK_ID}:{session}:cancel:{o.symbol}:{o.side}"
        orders.append(OrderRecord(
            order_id=order_id, broker="paper", symbol_id=o.symbol, quantity=o.shares, side=o.side,
            exchange=o.exchange, order_type="MARKET", product_type="DELIVERY", validity="DAY",
            status="CANCELLED", submitted_at=at, updated_at=at, correlation_id=order_id,
            metadata={"book_id": BOOK_ID, "run_id": run_id, "reason": c.reason},
        ))
    return orders, fills


def _cutover(
    store: ExecutionStore, conn: duckdb.DuckDBPyConnection, run_date: date, run_id: str
) -> tuple[list[OrderRecord], list[FillRecord]]:
    """Close every position of the legacy (book-less) ledger at its last trusted close."""
    legacy = store.list_legacy_open_positions()
    if not legacy:
        return [], []
    closes = {
        (ex, sym): (close, day)
        for sym, ex, close, day in conn.execute(
            f"""
            SELECT c.symbol_id, c.exchange, c.close, CAST(c.timestamp AS DATE) FROM _catalog c
            WHERE c.symbol_id IN (SELECT UNNEST(?)) AND CAST(c.timestamp AS DATE) <= ?
              AND c.validation_status IN ({_TRUSTED}) AND {_quarantined(conn)} AND c.close > 0
            QUALIFY ROW_NUMBER() OVER (PARTITION BY c.symbol_id, c.exchange ORDER BY c.timestamp DESC) = 1
            """,
            [[p["symbol_id"] for p in legacy], run_date],
        ).fetchall()
    }
    orders: list[OrderRecord] = []
    fills: list[FillRecord] = []
    for p in legacy:
        close, day = closes.get((p["exchange"], p["symbol_id"]), (p["last_price"], run_date))
        at = datetime.combine(day, time(15, 30))
        order_id = f"{BOOK_ID}:cutover:{p['exchange']}:{p['symbol_id']}"
        meta = {"run_id": run_id, "reason": "book_cutover", "price_source": "trusted_close" if (p["exchange"], p["symbol_id"]) in closes else "last_fill"}
        orders.append(OrderRecord(
            order_id=order_id, broker="paper", symbol_id=p["symbol_id"], quantity=p["quantity"], side="SELL",
            exchange=p["exchange"], order_type="MARKET", product_type="DELIVERY", validity="DAY", status="FILLED",
            submitted_at=at, updated_at=at, correlation_id=order_id, requested_price=close, avg_fill_price=close,
            filled_quantity=p["quantity"], metadata=meta,
        ))
        fills.append(FillRecord(
            fill_id=f"{order_id}:fill", order_id=order_id, broker="paper", symbol_id=p["symbol_id"],
            quantity=p["quantity"], price=close, filled_at=at, side="SELL", exchange=p["exchange"], metadata=meta,
        ))
    return orders, fills


# ---------------------------------------------------------------- payload


def _pct(x: float | None) -> float | None:
    return None if x is None else round(x, 4)


def _payload(
    *, result: StepResult, session: date, run_id: str, start_session: date,
    market_return_pct: float | None, regime: str | None, allow_entries: bool, blocked_reason: str | None,
    processed: list[date], fills: list, cancelled: list, exit_ranks: Mapping[str, int] | None,
    decisions: list[dict], orders: list[OrderRecord], ledger_fills: list[FillRecord],
) -> dict[str, Any]:
    book = result.book
    pending_sell = {(o.exchange, o.symbol): o.reason for o in book.pending if o.side == "SELL"}
    return_pct = (result.equity / STARTING_CAPITAL - 1.0) * 100.0
    positions = []
    for key, p in book.positions.items():
        last = book.last_prices.get(key, p.entry_price)
        positions.append({
            "symbol": p.symbol_id, "exchange": p.exchange, "sector": p.sector, "shares": p.shares,
            "entry_date": p.entry_date.isoformat(), "entry_price": p.entry_price, "stop_price": p.stop_price,
            "last_price": last, "pnl": (last - p.entry_price) * p.shares,
            "pnl_pct": (last / p.entry_price - 1.0) * 100.0 if p.entry_price else None,
            "rank_position": exit_ranks.get(p.symbol_id) if exit_ranks else None,
            "bars_held": p.bars_held, "pending_sell_reason": pending_sell.get(key),
        })
    pending = [
        {"symbol": o.symbol, "exchange": o.exchange, "side": o.side, "shares": o.shares, "reason": o.reason,
         "signal_date": o.signal_date.isoformat(), "signal_close": o.signal_close,
         "planned_stop": o.signal_close - o.stop_distance if o.side == "BUY" else None,
         "rank_position": o.rank or None}
        for o in book.pending
    ]
    paper_book = {
        "book_id": BOOK_ID, "session": session.isoformat(), "start_session": start_session.isoformat(),
        "starting_capital": STARTING_CAPITAL, "cash": book.cash, "equity": result.equity,
        "return_pct": _pct(return_pct), "market_return_pct": _pct(market_return_pct),
        "vs_market_pct": None if market_return_pct is None else _pct(return_pct - market_return_pct),
        "drawdown_pct": _pct(result.drawdown_pct), "gross_exposure_pct": _pct(result.gross_exposure),
        "heat_pct": _pct(result.heat), "regime": regime, "entries_allowed": allow_entries,
        "entries_blocked_reason": blocked_reason, "sessions_processed": [d.isoformat() for d in processed],
        "positions": positions, "pending_orders": pending,
        "fills": [{"symbol": f.symbol, "exchange": f.exchange, "side": f.side, "shares": f.shares,
                   "price": f.price, "session": f.session.isoformat(), "reason": f.reason, "pnl": f.pnl}
                  for f in fills],
        "cancelled": [{"symbol": c.order.symbol, "exchange": c.order.exchange, "reason": c.reason}
                      for c in cancelled],
    }
    return {
        "paper_book": paper_book,
        "trade_actions": [
            {"action": o.side, "symbol_id": o.symbol, "exchange": o.exchange, "side": o.side,
             "quantity": o.shares, "requested_price": o.signal_close, "strategy_mode": BOOK_ID, "reason": o.reason}
            for o in result.new_pending
        ],
        "executed_orders": [o.to_dict() for o in orders if o.status == "FILLED"],
        "executed_fills": [f.to_dict() for f in ledger_fills],
        "execution_decisions": decisions,
        "positions": [
            {"symbol_id": p["symbol"], "exchange": p["exchange"], "quantity": p["shares"],
             "avg_entry_price": p["entry_price"], "last_fill_price": p["entry_price"],
             "stop_price": p["stop_price"], "last_price": p["last_price"], "sector": p["sector"]}
            for p in positions
        ],
    }


def _decisions(
    *, candidates, markets, bars, result: StepResult, config: RiskPolicyConfig, session: date, run_id: str,
    allow_entries: bool, blocked_reason: str | None,
) -> list[dict]:
    """One row per ranked candidate (enter or skip, with reasons) plus one per new exit order."""
    entering = {o.symbol for o in result.new_pending if o.side == "BUY"}
    portfolio = portfolio_snapshot(
        positions=result.book.positions.values(), equity=result.equity, cash=result.book.cash
    )
    engine = TradingRuleEngine(config)
    rows = []
    for c in candidates:
        if c.symbol_id in entering:
            action, reasons = "enter", ["entry_confirmed"]
        elif not allow_entries:
            action, reasons = "skip", [f"entries_blocked:{blocked_reason}"]
        elif c.symbol_id not in bars:
            action, reasons = "skip", ["no_trusted_bar"]
        elif (c.exchange, c.symbol_id) in result.book.positions:
            action, reasons = "skip", ["already_held"]
        else:
            decision = engine.evaluate_entry(c, markets[c.symbol_id], portfolio)
            action = "skip"
            reasons = list(decision.reasons) if not decision.should_enter else ["not_sized_or_blocked_by_limits"]
        rows.append(_decision_row(session, run_id, c.symbol_id, c.exchange, action, reasons))
    rows += [
        _decision_row(session, run_id, o.symbol, o.exchange, "exit", [o.reason])
        for o in result.new_pending if o.side == "SELL"
    ]
    return rows


def _decision_row(session: date, run_id: str, symbol: str, exchange: str, action: str, reasons: list[str]) -> dict:
    return {
        "decision_id": f"{BOOK_ID}:{session}:{symbol}", "submission_scope": run_id, "symbol_id": symbol,
        "exchange": exchange, "planned_action": action,
        "execution_status": "planned" if action != "skip" else "skipped", "reason_code": ";".join(reasons),
        "correlation_id": f"{BOOK_ID}:{session}:{symbol}:{action}", "order_id": None,
        "decided_at": session.isoformat(),
    }


# ---------------------------------------------------------------- the daily run


def advance_book(
    store: ExecutionStore,
    conn: duckdb.DuckDBPyConnection,
    *,
    feature_store_dir: Path,
    run_id: str,
    run_date: date,
    config: RiskPolicyConfig,
    today: TodayRank,
    history: Callable[[date], pd.DataFrame | None] = lambda _d: None,
) -> dict[str, Any] | None:
    """Process every session after the book's last one, up to ``run_date``; return its summary.

    The caller holds ``store.execution_batch_lock()``. ``conn`` is a read-only ohlcv connection.
    Returns the stored summary untouched when ``run_date`` was already processed, the last summary
    when ``run_date`` is not a trading session, and None when there is nothing to return.
    """
    stored = store.load_paper_session(BOOK_ID)
    if stored is not None and stored["session"] >= run_date:
        return (store.load_paper_session(BOOK_ID, run_date) or stored)["summary"]
    # A new book starts on the run's own session; it does not back-fill history.
    sessions = _sessions(conn, stored["session"] if stored else run_date - timedelta(days=1), run_date)
    if not sessions or sessions[-1] != run_date:
        return stored["summary"] if stored else None
    book = Book.from_dict(stored["state"]) if stored else Book.new(STARTING_CAPITAL)
    start_session = (
        date.fromisoformat(stored["summary"]["paper_book"]["start_session"]) if stored else run_date
    )
    start_level = _index_level(conn, start_session)

    processed: list[date] = []
    run_fills: list = []
    run_cancelled: list = []
    summary: dict[str, Any] | None = None
    for session in sessions:
        is_today = session == run_date
        bars, factors = _load_bars(conn, session, _previous_session(conn, session))
        if is_today:
            signals, universe = _prepare(today.signals), _prepare(today.universe)
            allow, reason = today.allow_entries, today.blocked_reason
        else:  # a missed session: no entries, ranks only from the stored history
            signals, universe = None, _prepare(history(session))
            allow, reason = False, "missed_session"
        sig_rows, uni_rows = _rows(signals), _rows(universe)
        ranked = [c for c in (candidate_from_row(r) for r in sig_rows.values()) if c.rank > 0]
        candidates = [c for c in ranked if c.symbol_id in bars]
        maybe_held = {sym for (_, sym) in book.positions} | {o.symbol for o in book.pending if o.side == "BUY"}
        held = [sym for sym in sorted(maybe_held) if sym in bars]
        extra = _feature_rows(
            feature_store_dir, [s for s in held if s not in uni_rows and s not in sig_rows], session, factors
        )
        markets = {c.symbol_id: market_from_row(sig_rows[c.symbol_id], as_of=session) for c in candidates}
        for sym in held:
            row = uni_rows.get(sym) or sig_rows.get(sym) or {
                "symbol_id": sym, "exchange": EXCHANGE, "close": bars[sym].close, **extra.get(sym, {})}
            markets[sym] = market_from_row(row, as_of=session)
        scores = {
            sym: candidate_from_row(uni_rows.get(sym) or sig_rows[sym]).composite_score
            for sym in held if sym in uni_rows or sym in sig_rows
        }
        exit_ranks = _exit_ranks(universe)

        result = step(book, session, bars, candidates, exit_ranks, markets, config,
                      allow_entries=allow, scores=scores)
        orders, fills = _ledger(book, result, session, run_id)
        processed.append(session)
        run_fills += result.fills
        run_cancelled += result.cancelled
        level = _index_level(conn, session)
        market_return = (level / start_level - 1.0) * 100.0 if level and start_level else None
        decisions = (
            _decisions(candidates=ranked, markets=markets, bars=bars, result=result, config=config,
                       session=session, run_id=run_id, allow_entries=allow, blocked_reason=reason)
            if is_today else []
        )
        cut_orders, cut_fills = _cutover(store, conn, run_date, run_id) if stored is None else ([], [])
        summary = _payload(
            result=result, session=session, run_id=run_id, start_session=start_session,
            market_return_pct=market_return, regime=today.regime if is_today else None,
            allow_entries=allow, blocked_reason=reason, processed=list(processed), fills=run_fills,
            cancelled=run_cancelled, exit_ranks=exit_ranks, decisions=decisions,
            orders=cut_orders + orders, ledger_fills=cut_fills + fills,
        )
        stops = [
            {"position_key": f"{p.exchange}:{p.symbol_id}", "symbol_id": p.symbol_id, "exchange": p.exchange,
             "quantity": p.shares, "entry_price": p.entry_price, "stop_price": p.stop_price,
             "atr_multiplier": config.stop.atr_multiple,
             "metadata": {"book_id": BOOK_ID, "entry_date": p.entry_date.isoformat(), "stop_method": p.stop_method}}
            for p in result.book.positions.values() if p.stop_price is not None
        ]
        store.save_paper_session(
            book_id=BOOK_ID, session=session, run_id=run_id, state=result.book.to_dict(), summary=summary,
            orders=orders, fills=fills, stops=stops,
            closed_stop_keys=[f"{ex}:{sym}" for (ex, sym) in book.positions if (ex, sym) not in result.book.positions],
            drawdown={"portfolio_value": result.equity, "peak_value": result.book.peak_equity,
                      "portfolio_heat": result.heat / 100.0},
            cutover_orders=cut_orders, cutover_fills=cut_fills,
        )
        book = result.book
    return summary
