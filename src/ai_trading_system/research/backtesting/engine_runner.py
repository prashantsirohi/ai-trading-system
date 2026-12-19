"""Per-bar engine-driven backtest.

Consumes the same data shape paper trading sees (one ranked DataFrame per date)
and drives the shared pure session step (``domains.execution.paper_engine.step``):
orders fill at the next bar's open, stops rest intraday. Records full trade rows with ``entry_reason``, ``exit_reason``, ``stop_price``,
``rank_at_entry``, ``rank_at_exit``, ``score_at_entry``, ``score_at_exit``, etc.

Intentionally does **not** import from ``rank_backtester.py`` — that legacy module
is retained for back-compat and the engine path is the new single source of truth
shared with paper trading.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from datetime import date
from typing import Mapping

import pandas as pd

from ai_trading_system.domains.execution.paper_engine import Bar, Book, step
from ai_trading_system.domains.risk import RiskPolicyConfig
from ai_trading_system.domains.risk.adapters import (
    candidate_from_row,
    market_from_row,
    rank_from_row,
)

ENGINE_VERSION = "paper-engine-v1"


@dataclass
class BacktestTrade:
    """One round-trip trade with full provenance."""

    symbol_id: str
    exchange: str
    entry_date: date
    entry_price: float
    entry_reason: str
    stop_price: float | None
    stop_method: str | None
    rank_at_entry: int | None
    score_at_entry: float | None
    sector: str
    shares: int
    exit_date: date | None = None
    exit_price: float | None = None
    exit_reason: str | None = None
    rank_at_exit: int | None = None
    score_at_exit: float | None = None
    dma_exit_line: float | None = None
    bars_held: int = 0
    pnl: float | None = None
    pnl_pct: float | None = None


@dataclass
class BacktestResult:
    trades: list[BacktestTrade] = field(default_factory=list)
    equity_curve: list[dict] = field(default_factory=list)
    config_name: str = ""
    engine_version: str = ENGINE_VERSION

    def to_trades_df(self) -> pd.DataFrame:
        if not self.trades:
            return pd.DataFrame()
        return pd.DataFrame([asdict(t) for t in self.trades])

    def to_equity_df(self) -> pd.DataFrame:
        if not self.equity_curve:
            return pd.DataFrame()
        return pd.DataFrame(self.equity_curve)


class EngineBacktestRunner:
    """Walk per-date ranked snapshots through the shared paper engine.

    Inputs
    ------
    ranked_by_date : dict[date, pd.DataFrame]
        One ranked DataFrame per trading day, best rank first, with
        ``rank_position`` (1-based) plus symbol_id, exchange, close,
        composite_score, is_stage2_uptrend, sector_name, sma_*, atr_14, ...
        ``open``/``high``/``low`` are used when present, else the close.
    bars_by_date : optional dict[date, dict[symbol, Bar]]
        Explicit bars (e.g. to carry ``split_ratio``); they override the row values.
    candidates_by_date : optional dict[date, pd.DataFrame]
        Entry shortlist per date (e.g. a regime-filtered frame). Bars, markets,
        exit ranks and scores always come from the full ``ranked_by_date`` frame,
        so held names that leave the shortlist can still be sold.
    risk_config : RiskPolicyConfig
        Same config object paper trading uses. ``commission_bps + slippage_bps``
        replace its ``cost_bps_per_side``.
    """

    def __init__(
        self,
        *,
        risk_config: RiskPolicyConfig,
        starting_equity: float = 1_000_000.0,
        commission_bps: float = 10.0,
        slippage_bps: float = 20.0,
        risk_config_by_date: Mapping[date, RiskPolicyConfig] | None = None,
    ):
        self.cost_bps = float(commission_bps) + float(slippage_bps)
        self.risk_config = replace(risk_config, cost_bps_per_side=self.cost_bps)
        self.starting_equity = float(starting_equity)
        self.commission_bps = float(commission_bps)
        self.slippage_bps = float(slippage_bps)
        self.risk_config_by_date = {
            d: replace(c, cost_bps_per_side=self.cost_bps)
            for d, c in (risk_config_by_date or {}).items()
        }

    def run(
        self,
        ranked_by_date: Mapping[date, pd.DataFrame],
        bars_by_date: Mapping[date, Mapping[str, Bar]] | None = None,
        candidates_by_date: Mapping[date, pd.DataFrame] | None = None,
    ) -> BacktestResult:
        result = BacktestResult(config_name=self.risk_config.name)
        if not ranked_by_date:
            return result

        book = Book.new(self.starting_equity)
        open_trades: dict[tuple[str, str], BacktestTrade] = {}
        dates = sorted(ranked_by_date)
        index_of = {d: i for i, d in enumerate(dates)}
        equity = self.starting_equity

        for bar_date in dates:
            config = self.risk_config_by_date.get(bar_date, self.risk_config)
            ranked = ranked_by_date[bar_date]
            rows = ranked.to_dict(orient="records") if ranked is not None and not ranked.empty else []
            rows = [r for r in rows if r.get("symbol_id")]
            row_by_symbol = {str(r["symbol_id"]): r for r in rows}
            bars = {sid: _bar_from_row(r) for sid, r in row_by_symbol.items()}
            bars.update((bars_by_date or {}).get(bar_date, {}))
            markets = {sid: market_from_row(r, as_of=bar_date) for sid, r in row_by_symbol.items()}
            ranks = {sid: rank_from_row(r) for sid, r in row_by_symbol.items()}
            if candidates_by_date is None:
                cand_rows = rows
            else:
                shortlist = candidates_by_date.get(bar_date)
                cand_rows = [] if shortlist is None or shortlist.empty else shortlist.to_dict(orient="records")

            out = step(
                book,
                bar_date,
                bars,
                [candidate_from_row(r) for r in cand_rows],
                {sid: rk for sid, rk in ranks.items() if rk > 0},
                markets,
                config,
                scores={sid: candidate_from_row(r).composite_score for sid, r in row_by_symbol.items()},
            )
            exit_orders = {(o.exchange, o.symbol): o for o in book.pending if o.side == "SELL"}
            entry_orders = {(o.exchange, o.symbol): o for o in book.pending if o.side == "BUY"}
            for fill in out.fills:
                key = (fill.exchange, fill.symbol)
                if fill.side == "BUY":
                    order = entry_orders[key]
                    open_trades[key] = BacktestTrade(
                        symbol_id=fill.symbol,
                        exchange=fill.exchange,
                        entry_date=bar_date,
                        entry_price=fill.price,
                        entry_reason=fill.reason,
                        stop_price=fill.stop_price,
                        stop_method=order.metadata.get("stop_method"),
                        rank_at_entry=order.rank,
                        score_at_entry=order.score,
                        sector=order.sector,
                        shares=fill.shares,
                    )
                elif fill.side == "SELL":
                    trade = open_trades.pop(key)
                    order = exit_orders.get(key)
                    row = row_by_symbol.get(fill.symbol)
                    trade.exit_date = bar_date
                    trade.exit_price = fill.price
                    trade.exit_reason = fill.reason
                    trade.bars_held = index_of[bar_date] - index_of[trade.entry_date]
                    trade.dma_exit_line = (
                        order.metadata.get("stop_line") if order is not None else trade.stop_price
                    )
                    trade.rank_at_exit = (rank_from_row(row) or None) if row is not None else None
                    trade.score_at_exit = float(row.get("composite_score") or 0.0) if row is not None else None
                    trade.pnl = fill.pnl
                    if trade.entry_price > 0:
                        trade.pnl_pct = trade.pnl / (trade.entry_price * trade.shares)
                    result.trades.append(trade)
                else:  # SPLIT: the position now carries the new share count / basis
                    pos = out.book.positions.get(key)
                    trade = open_trades[key]
                    if pos is None:
                        del open_trades[key]
                        continue
                    trade.shares, trade.entry_price, trade.stop_price = pos.shares, pos.entry_price, pos.stop_price

            book = out.book
            equity = out.equity
            result.equity_curve.append(
                {"date": bar_date, "equity": equity, "open_positions": len(book.positions)}
            )

        # ---- mark still-open trades to market at the last close, paying the exit cost.
        last = dates[-1]
        for key, trade in open_trades.items():
            close = book.last_prices[key]
            trade.exit_date = last
            trade.exit_price = close * (1.0 - self.cost_bps / 10_000.0)
            trade.exit_reason = "backtest_end"
            trade.bars_held = index_of[last] - index_of[trade.entry_date]
            trade.pnl = (trade.exit_price - trade.entry_price) * trade.shares
            trade.pnl_pct = trade.pnl / (trade.entry_price * trade.shares) if trade.entry_price > 0 else 0.0
            equity -= (close - trade.exit_price) * trade.shares
            result.trades.append(trade)

        if result.equity_curve:
            result.equity_curve[-1]["equity"] = equity

        return result


def _bar_from_row(row: Mapping) -> Bar:
    close = float(row.get("close") or 0.0)

    def price(key: str) -> float:
        value = row.get(key)
        return close if value is None or value != value else float(value)

    return Bar(open=price("open"), high=price("high"), low=price("low"), close=close)
