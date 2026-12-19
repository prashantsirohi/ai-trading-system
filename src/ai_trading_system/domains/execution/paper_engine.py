"""Pure, in-memory paper-trading session step.

One call to :func:`step` advances a :class:`Book` by one trading session. It is
shared by the daily paper run and ``EngineBacktestRunner``. No database, files,
clocks or environment: everything comes in as arguments, a new book comes out.

Order inside a session
  0. split adjustment of held and pending names
  1. open: pending SELLs fill, then pending BUYs (rank order) fill at the open
  2. intraday: any position whose low reaches its stop is sold
  3. close: bars_held / streaks update, the rule engine emits next-session orders
  4. mark to market: equity, peak, drawdown

Costs are applied to the fill price (``cost_bps_per_side``), so ``entry_price``
and realised P&L already include them.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field, replace
from datetime import date
from typing import Any, Literal, Mapping, Sequence

from ai_trading_system.domains.risk import (
    CandidateSignal,
    MarketSnapshot,
    PortfolioSnapshot,
    PositionSnapshot,
    RiskPolicyConfig,
    TradingRuleEngine,
)
from ai_trading_system.domains.risk.portfolio_constraints import max_fill_shares, open_heat

Key = tuple[str, str]  # (exchange, symbol)


@dataclass(frozen=True)
class Bar:
    open: float
    high: float
    low: float
    close: float
    split_ratio: float = 1.0  # new price basis / old basis (1:2 split -> 0.5)


@dataclass(frozen=True)
class PendingOrder:
    symbol: str
    exchange: str
    side: Literal["BUY", "SELL"]
    shares: int
    reason: str
    signal_date: date
    signal_close: float
    stop_distance: float  # signal_close - initial stop; BUYs always have > 0
    sector: str
    rank: int
    score: float
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {**asdict(self), "signal_date": self.signal_date.isoformat()}

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "PendingOrder":
        return cls(**{**d, "signal_date": date.fromisoformat(d["signal_date"])})


@dataclass(frozen=True)
class Fill:
    """A fill. ``side`` SPLIT records a share change (shares = delta, price = new-basis open)."""

    symbol: str
    exchange: str
    side: Literal["BUY", "SELL", "SPLIT"]
    shares: int
    price: float
    session: date
    reason: str
    cost: float  # money paid versus the raw open/stop price
    pnl: float | None = None  # realised, SELL only, net of entry and exit costs
    stop_price: float | None = None  # BUY only: the initial stop set at the fill

    def to_dict(self) -> dict[str, Any]:
        return {**asdict(self), "session": self.session.isoformat()}

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "Fill":
        return cls(**{**d, "session": date.fromisoformat(d["session"])})


@dataclass(frozen=True)
class CancelledOrder:
    order: PendingOrder
    reason: str


def _position_to_dict(p: PositionSnapshot) -> dict[str, Any]:
    return {**asdict(p), "entry_date": p.entry_date.isoformat()}


def _position_from_dict(d: Mapping[str, Any]) -> PositionSnapshot:
    return PositionSnapshot(**{**d, "entry_date": date.fromisoformat(d["entry_date"])})


@dataclass(frozen=True)
class Book:
    """Paper account state. Treat as immutable: ``step`` returns a new one."""

    cash: float
    positions: dict[Key, PositionSnapshot] = field(default_factory=dict)
    pending: tuple[PendingOrder, ...] = ()
    peak_equity: float = 0.0
    last_session: date | None = None
    last_prices: dict[Key, float] = field(default_factory=dict)

    @classmethod
    def new(cls, cash: float) -> "Book":
        return cls(cash=float(cash), peak_equity=float(cash))

    def to_dict(self) -> dict[str, Any]:
        return {
            "cash": self.cash,
            "positions": [_position_to_dict(p) for p in self.positions.values()],
            "pending": [o.to_dict() for o in self.pending],
            "peak_equity": self.peak_equity,
            "last_session": self.last_session.isoformat() if self.last_session else None,
            "last_prices": [[ex, sym, px] for (ex, sym), px in self.last_prices.items()],
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> "Book":
        positions = [_position_from_dict(p) for p in d["positions"]]
        return cls(
            cash=d["cash"],
            positions={(p.exchange, p.symbol_id): p for p in positions},
            pending=tuple(PendingOrder.from_dict(o) for o in d["pending"]),
            peak_equity=d["peak_equity"],
            last_session=date.fromisoformat(d["last_session"]) if d["last_session"] else None,
            last_prices={(ex, sym): px for ex, sym, px in d["last_prices"]},
        )


@dataclass(frozen=True)
class StepResult:
    book: Book
    fills: tuple[Fill, ...]
    cancelled: tuple[CancelledOrder, ...]
    new_pending: tuple[PendingOrder, ...]
    equity: float
    drawdown_pct: float  # percent below peak equity, <= 0
    gross_exposure: float  # percent of equity invested
    heat: float  # percent of equity lost if every stop is hit


def _floor(x: float) -> int:
    return max(math.floor(x + 1e-9), 0)


class _Session:
    """Mutable working state of one step; never touches the caller's book."""

    def __init__(self, book: Book, session: date, config: RiskPolicyConfig):
        self.session = session
        self.config = config
        self.bps = config.cost_bps_per_side / 10_000.0
        self.cash = book.cash
        self.positions = dict(book.positions)
        self.marks = dict(book.last_prices)
        self.fills: list[Fill] = []
        self.cancelled: list[CancelledOrder] = []

    def equity(self) -> float:
        return self.cash + sum(p.shares * self.marks.get(k, p.entry_price) for k, p in self.positions.items())

    def portfolio(self) -> PortfolioSnapshot:
        equity = self.equity()
        sectors: dict[str, float] = {}
        for k, p in self.positions.items():
            value = p.shares * self.marks.get(k, p.entry_price)
            sectors[p.sector] = sectors.get(p.sector, 0.0) + (value / equity if equity > 0 else 0.0)
        return PortfolioSnapshot(
            cash=self.cash,
            equity=equity,
            positions=tuple(self.positions.values()),
            sector_exposure=sectors,
        )

    def sell(self, key: Key, ref_price: float, reason: str) -> None:
        pos = self.positions.pop(key)
        self.marks.pop(key, None)
        price = ref_price * (1.0 - self.bps)
        self.cash += pos.shares * price
        self.fills.append(
            Fill(
                symbol=key[1], exchange=key[0], side="SELL", shares=pos.shares, price=price,
                session=self.session, reason=reason, cost=pos.shares * (ref_price - price),
                pnl=(price - pos.entry_price) * pos.shares,
            )
        )


def _split(w: _Session, pending: list[PendingOrder], bars: Mapping[str, Bar]) -> list[PendingOrder]:
    """Step 0: restate shares and prices on the new basis; fractions are paid out as cash."""
    for key, pos in list(w.positions.items()):
        bar = bars.get(key[1])
        if bar is None or bar.split_ratio == 1.0:
            continue
        ratio = bar.split_ratio
        exact = pos.shares / ratio
        shares = _floor(exact)
        w.cash += (exact - shares) * bar.open
        if shares == 0:
            del w.positions[key]
            w.marks.pop(key, None)
        else:
            w.positions[key] = replace(
                pos,
                shares=shares,
                entry_price=pos.entry_price * ratio,
                stop_price=None if pos.stop_price is None else pos.stop_price * ratio,
            )
        w.fills.append(
            Fill(key[1], key[0], "SPLIT", shares - pos.shares, bar.open, w.session, "split_adjustment", 0.0)
        )
    out = []
    for o in pending:
        bar = bars.get(o.symbol)
        if bar is not None and bar.split_ratio != 1.0:
            o = replace(
                o,
                shares=_floor(o.shares / bar.split_ratio),
                signal_close=o.signal_close * bar.split_ratio,
                stop_distance=o.stop_distance * bar.split_ratio,
            )
        out.append(o)
    return out


def step(
    book: Book,
    session: date,
    bars: Mapping[str, Bar],
    candidates: Sequence[CandidateSignal],
    exit_ranks: Mapping[str, int] | None,
    markets: Mapping[str, MarketSnapshot],
    config: RiskPolicyConfig,
    allow_entries: bool = True,
    scores: Mapping[str, float] | None = None,
) -> StepResult:
    """Advance ``book`` by one session.

    bars, markets: keyed by symbol. candidates: today's shortlist with 1-based ranks.
    exit_ranks: symbol -> position in the full eligible ranking, or ``None`` when
    there is no ranking this session (streaks stay unchanged). With a ranking, a
    held symbol missing from it counts as beyond ``max_hold_rank``.
    scores: symbol -> composite score for the score streak (held names may be
    outside the shortlist); defaults to the candidates' scores.
    """
    if book.last_session is not None and session <= book.last_session:
        raise ValueError(f"session {session} is not after last session {book.last_session}")

    w = _Session(book, session, config)
    pending = _split(w, list(book.pending), bars)

    # ---- 1. Open: sells first (credit cash), then buys in rank order.
    carried: list[PendingOrder] = []
    for o in pending:
        if o.side != "SELL":
            continue
        key = (o.exchange, o.symbol)
        bar = bars.get(o.symbol)
        if bar is None:
            carried.append(o)  # a sell waits until the name trades
        elif key not in w.positions:
            w.cancelled.append(CancelledOrder(o, "no_position"))
        else:
            w.sell(key, bar.open, o.reason)

    for key in w.positions:
        if (bar := bars.get(key[1])) is not None:
            w.marks[key] = bar.open

    for o in sorted((o for o in pending if o.side == "BUY"), key=lambda o: o.rank):
        bar = bars.get(o.symbol)
        if bar is None:
            w.cancelled.append(CancelledOrder(o, "expired_no_bar"))  # buys last one session
            continue
        if o.stop_distance <= 0:
            w.cancelled.append(CancelledOrder(o, "no_stop"))
            continue
        if bar.open <= o.signal_close - o.stop_distance:
            w.cancelled.append(CancelledOrder(o, "gap_below_stop"))
            continue
        price = bar.open * (1.0 + w.bps)
        stop = price - o.stop_distance
        shares = min(o.shares, max_fill_shares(price, stop, o.sector, w.portfolio(), config))
        if shares <= 0:
            w.cancelled.append(CancelledOrder(o, "limit_at_fill"))
            continue
        key = (o.exchange, o.symbol)
        w.cash -= shares * price
        w.positions[key] = PositionSnapshot(
            symbol_id=o.symbol, exchange=o.exchange, entry_date=session, entry_price=price,
            shares=shares, sector=o.sector, stop_price=stop,
            stop_method=o.metadata.get("stop_method"), rank_at_entry=o.rank, score_at_entry=o.score,
        )
        w.marks[key] = bar.open
        w.fills.append(
            Fill(o.symbol, o.exchange, "BUY", shares, price, session, o.reason, shares * (price - bar.open),
                 stop_price=stop)
        )

    # ---- 2. During the day: resting stops, including positions bought this morning.
    for key, pos in list(w.positions.items()):
        bar = bars.get(key[1])
        if bar is not None and pos.stop_price is not None and bar.low <= pos.stop_price:
            w.sell(key, min(bar.open, pos.stop_price), "hard_stop")

    # ---- 3. Close.
    for key in w.positions:
        if (bar := bars.get(key[1])) is not None:
            w.marks[key] = bar.close
    by_symbol = {c.symbol_id: c for c in candidates}
    score_of = {c.symbol_id: c.composite_score for c in candidates}
    score_of.update(scores or {})
    for key, pos in list(w.positions.items()):
        rank_streak, score_streak = pos.rank_above_threshold_streak, pos.score_below_threshold_streak
        if exit_ranks is not None:
            rank = exit_ranks.get(key[1])
            beyond = rank is None or rank > config.exit.max_hold_rank
            rank_streak = rank_streak + 1 if beyond else 0
        score = score_of.get(key[1])
        if score is not None:  # no score, no update
            below = score < config.exit.min_hold_score
            score_streak = score_streak + 1 if below else 0
        w.positions[key] = replace(
            pos,
            bars_held=pos.bars_held + 1,
            rank_above_threshold_streak=rank_streak,
            score_below_threshold_streak=score_streak,
        )

    intents = TradingRuleEngine(config).generate_order_intents(candidates, markets, w.portfolio())
    pending_sell = {(o.exchange, o.symbol) for o in carried}
    new_orders: list[PendingOrder] = []
    for intent in intents:
        key = (intent.exchange, intent.symbol_id)
        market = markets[intent.symbol_id]
        cand = by_symbol.get(intent.symbol_id)
        stop_distance = 0.0
        if intent.side == "SELL":
            if key in pending_sell:
                continue
            sector = w.positions[key].sector
        else:
            if not allow_entries or key in w.positions:
                continue
            sector = str(intent.metadata.get("sector") or "")
            initial_stop = intent.metadata.get("initial_stop")
            stop_distance = market.close - initial_stop if initial_stop is not None else 0.0
            if stop_distance <= 0:
                continue
        new_orders.append(
            PendingOrder(
                symbol=intent.symbol_id, exchange=intent.exchange, side=intent.side,
                shares=intent.quantity, reason=intent.reason, signal_date=session,
                signal_close=market.close, stop_distance=stop_distance, sector=sector,
                rank=cand.rank if cand else 0,
                score=cand.composite_score if cand else 0.0,
                metadata=dict(intent.metadata),
            )
        )

    # ---- 4. Mark to market.
    equity = w.equity()
    peak = max(book.peak_equity, equity)
    invested = equity - w.cash
    new_book = Book(
        cash=w.cash,
        positions=w.positions,
        pending=tuple(carried) + tuple(new_orders),
        peak_equity=peak,
        last_session=session,
        last_prices={k: w.marks[k] for k in w.positions if k in w.marks},
    )
    return StepResult(
        book=new_book,
        fills=tuple(w.fills),
        cancelled=tuple(w.cancelled),
        new_pending=tuple(new_orders),
        equity=equity,
        drawdown_pct=(equity / peak - 1.0) * 100.0 if peak > 0 else 0.0,
        gross_exposure=invested / equity * 100.0 if equity > 0 else 0.0,
        heat=open_heat(w.positions.values()) / equity * 100.0 if equity > 0 else 0.0,
    )
