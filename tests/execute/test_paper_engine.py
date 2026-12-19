"""Pure paper-engine session step: one test per rule / edge case."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, timedelta

import pandas as pd
import pytest

from ai_trading_system.domains.execution.paper_engine import Bar, Book, PendingOrder, step
from ai_trading_system.domains.risk import (
    CandidateSignal,
    MarketSnapshot,
    PositionSnapshot,
    RiskPolicyConfig,
)
from ai_trading_system.domains.risk.adapters import candidate_from_row, market_from_row
from ai_trading_system.domains.risk.config import (
    ConstraintsConfig,
    EntryConfig,
    ExitConfig,
    SizingConfig,
    StopConfig,
)
from ai_trading_system.research.backtesting import EngineBacktestRunner

D0 = date(2026, 3, 2)


def day(n: int) -> date:
    return D0 + timedelta(days=n)


def config(**constraints) -> RiskPolicyConfig:
    """Equal-weight 100k slots on 1M, stop = 2 ATR, only the rank exit enabled."""
    limits = {
        "max_concurrent_positions": 10,
        "max_stock_weight_pct": 100.0,
        "max_sector_exposure_pct": 100.0,
    }
    limits.update(constraints)
    return RiskPolicyConfig(
        name="t",
        entry=EntryConfig(require_sector_positive=False, min_volume_ratio=0),
        stop=StopConfig(atr_multiple=2.0),
        exit=ExitConfig(
            emergency_exit_below_sma200=False,
            dma_exit_window=None,
            exit_on_score_deterioration=False,
            time_stop_days=None,
        ),
        sizing=SizingConfig(method="equal_weight"),
        constraints=ConstraintsConfig(**limits),
    )


def bar(o, h=None, low=None, c=None, ratio=1.0) -> Bar:
    c = o if c is None else c
    return Bar(o, max(o, c) if h is None else h, min(o, c) if low is None else low, c, ratio)


def market(sym="AAA", close=100.0, atr=2.0) -> MarketSnapshot:
    return MarketSnapshot(sym, "NSE", D0, close, atr, sma_200=close * 0.5)


def cand(sym="AAA", rank=1, score=80.0, sector="TECH") -> CandidateSignal:
    return CandidateSignal(sym, "NSE", rank, score, True, sector, 1.0)


def pos(sym="AAA", price=100.0, shares=1000, stop=96.0, sector="TECH", **kw) -> PositionSnapshot:
    return PositionSnapshot(sym, "NSE", D0, price, shares, sector, stop_price=stop, **kw)


def book_with(cash, *positions, pending=()) -> Book:
    return Book(
        cash=cash,
        positions={("NSE", p.symbol_id): p for p in positions},
        pending=tuple(pending),
        peak_equity=cash + sum(p.entry_price * p.shares for p in positions),
        last_session=D0,
        last_prices={("NSE", p.symbol_id): p.entry_price for p in positions},
    )


def buy_order(sym="AAA", shares=1000, close=100.0, stop_distance=4.0, rank=1, sector="TECH") -> PendingOrder:
    return PendingOrder(
        sym, "NSE", "BUY", shares, "entry_confirmed", D0, close, stop_distance, sector, rank, 80.0, {}
    )


def sell_order(sym="AAA", shares=1000, reason="rank_deterioration_streak") -> PendingOrder:
    return PendingOrder(sym, "NSE", "SELL", shares, reason, D0, 100.0, 0.0, "TECH", 0, 0.0, {})


def go(book, n, bars=None, cands=(), ranks=None, markets=None, cfg=None, allow=True):
    return step(book, day(n), bars or {}, list(cands), ranks, markets or {}, cfg or config(), allow)


def only(items, side=None):
    items = [i for i in items if side is None or i.side == side]
    assert len(items) == 1, items
    return items[0]


# ---------------------------------------------------------------- order timing

def test_signal_fills_at_next_open_with_atr_stop():
    r1 = go(Book.new(1_000_000), 1, {"AAA": bar(100)}, [cand()], {"AAA": 1}, {"AAA": market()})
    order = only(r1.new_pending)
    assert (order.side, order.shares, order.signal_close, order.stop_distance) == ("BUY", 1000, 100.0, 4.0)
    assert r1.fills == ()

    r2 = go(r1.book, 2, {"AAA": bar(101, 103, 100, 102)})
    fill = only(r2.fills)
    assert (fill.side, fill.price, fill.shares, fill.session) == ("BUY", 101.0, 1000, day(2))
    p = r2.book.positions[("NSE", "AAA")]
    assert p.entry_price == 101.0 and p.stop_price == 97.0  # open - 2 * signal-day ATR
    assert r2.book.pending == ()


def test_costs_move_fill_prices_and_stop():
    cfg = replace(config(), cost_bps_per_side=15.0)
    r = go(book_with(1_000_000, pending=[buy_order()]), 1, {"AAA": bar(100, 101, 99, 100)}, cfg=cfg)
    p = r.book.positions[("NSE", "AAA")]
    assert p.entry_price == pytest.approx(100.15)
    assert p.stop_price == pytest.approx(100.15 - 4.0)  # raw fill incl. slippage
    assert only(r.fills).cost == pytest.approx(1000 * 0.15)

    held = book_with(1_000_000, pos(price=100.15), pending=[sell_order()])
    sold = go(held, 1, {"AAA": bar(110, 111, 109, 110)}, cfg=cfg)
    s = only(sold.fills)
    assert s.price == pytest.approx(110 * (1 - 0.0015))
    assert s.pnl == pytest.approx((s.price - 100.15) * 1000)


def test_sells_fill_before_buys_and_free_cash():
    held = pos("OLD", price=100.0, shares=1000, stop=90.0)
    b = book_with(0.0, held, pending=[sell_order("OLD"), buy_order("NEW", shares=1000)])
    r = go(b, 1, {"OLD": bar(100), "NEW": bar(100)})
    assert [f.side for f in r.fills] == ["SELL", "BUY"]
    assert ("NSE", "OLD") not in r.book.positions and ("NSE", "NEW") in r.book.positions


def test_gap_down_stop_fills_at_open():
    b = book_with(900_000, pos(stop=96.0))
    r = go(b, 1, {"AAA": bar(90, 91, 88, 89)}, markets={"AAA": market(close=89)})
    f = only(r.fills)
    assert (f.reason, f.price) == ("hard_stop", 90.0)
    assert f.pnl == (90.0 - 100.0) * 1000


def test_intraday_stop_fills_at_stop_price():
    b = book_with(900_000, pos(stop=96.0))
    r = go(b, 1, {"AAA": bar(99, 100, 95, 98)}, markets={"AAA": market(close=98)})
    assert only(r.fills).price == 96.0


def test_same_day_stop_on_a_position_opened_this_morning():
    b = book_with(1_000_000, pending=[buy_order()])
    r = go(b, 1, {"AAA": bar(100, 101, 95, 99)})
    buy, sell = r.fills
    assert (buy.side, buy.price) == ("BUY", 100.0)
    assert (sell.side, sell.reason, sell.price) == ("SELL", "hard_stop", 96.0)
    assert r.book.positions == {}


def test_gap_below_stop_cancels_the_buy():
    b = book_with(1_000_000, pending=[buy_order()])
    r = go(b, 1, {"AAA": bar(96, 97, 95, 96)})  # open <= 100 - 2*2
    assert r.fills == () and r.book.positions == {}
    assert [(c.order.symbol, c.reason) for c in r.cancelled] == [("AAA", "gap_below_stop")]


def test_gap_up_trims_shares_to_the_weight_limit():
    b = book_with(1_000_000, pending=[buy_order(shares=1000)])
    r = go(b, 1, {"AAA": bar(150, 151, 149, 150)}, cfg=config(max_stock_weight_pct=12.0))
    assert only(r.fills).shares == 800  # 12% of 1M at 150


def test_buy_expires_but_sell_persists_without_a_bar():
    held = pos("OLD", stop=50.0)
    b = book_with(0.0, held, pending=[sell_order("OLD"), buy_order("NEW")])
    r = go(b, 1, {})
    assert [(c.order.symbol, c.reason) for c in r.cancelled] == [("NEW", "expired_no_bar")]
    assert [(o.side, o.symbol) for o in r.book.pending] == [("SELL", "OLD")]
    assert r.fills == ()
    r2 = go(r.book, 2, {"OLD": bar(105, 106, 104, 105)})
    assert only(r2.fills).price == 105.0 and r2.book.pending == ()


# ---------------------------------------------------------------- splits

def test_split_does_not_trigger_stop_and_preserves_value():
    b = book_with(900_000, pos(price=100.0, shares=1000, stop=96.0))
    r = go(b, 1, {"AAA": bar(50.5, 51, 49.5, 50.0, ratio=0.5)}, markets={"AAA": market(close=50)})
    p = r.book.positions[("NSE", "AAA")]
    assert (p.shares, p.entry_price, p.stop_price) == (2000, 50.0, 48.0)
    split = only(r.fills)
    assert (split.side, split.reason, split.shares) == ("SPLIT", "split_adjustment", 1000)
    assert r.equity == pytest.approx(1_000_000.0)  # 2000 * 50 + 900k cash


def test_reverse_split_floors_shares_and_credits_the_fraction():
    b = book_with(0.0, pos(price=10.0, shares=1001, stop=8.0))
    r = go(b, 1, {"AAA": bar(20.0, 21, 19, 20.0, ratio=2.0)})
    assert r.book.positions[("NSE", "AAA")].shares == 500
    assert r.book.cash == pytest.approx(0.5 * 20.0)


def test_split_adjusts_pending_orders():
    b = book_with(1_000_000, pending=[buy_order(shares=1000, close=100.0, stop_distance=4.0)])
    r = go(b, 1, {"AAA": bar(50, 51, 49, 50, ratio=0.5)})
    fill = [f for f in r.fills if f.side == "BUY"][0]
    assert fill.shares == 2000  # gap check and stop use the rebased 50 / 2.0
    assert r.book.positions[("NSE", "AAA")].stop_price == 50 - 4.0 * 0.5


# ---------------------------------------------------------------- rank / score streaks

def streak_run(ranks_by_session):
    held = pos(stop=10.0)
    book = book_with(900_000, held)
    out = []
    for n, ranks in enumerate(ranks_by_session, start=1):
        r = go(book, n, {"AAA": bar(100)}, ranks=ranks, markets={"AAA": market()})
        book = r.book
        out.append(r)
    return out


def test_rank_streak_exits_on_third_session_beyond_threshold():
    results = streak_run([{"AAA": 60}] * 3)
    assert [r.book.positions[("NSE", "AAA")].rank_above_threshold_streak for r in results] == [1, 2, 3]
    assert results[1].new_pending == ()
    assert only(results[2].new_pending).reason == "rank_deterioration_streak"


def test_rank_streak_resets_when_back_inside_and_missing_counts_as_beyond():
    results = streak_run([{"AAA": 60}, {"AAA": 40}, {}, {"AAA": 1}])
    streaks = [r.book.positions[("NSE", "AAA")].rank_above_threshold_streak for r in results]
    assert streaks == [1, 0, 1, 0]


def test_streak_unchanged_without_a_ranking():
    results = streak_run([{"AAA": 60}, None, None, {"AAA": 60}])
    streaks = [r.book.positions[("NSE", "AAA")].rank_above_threshold_streak for r in results]
    assert streaks == [1, 1, 1, 2]
    assert [r.book.positions[("NSE", "AAA")].bars_held for r in results] == [1, 2, 3, 4]


# ---------------------------------------------------------------- portfolio limits

def fill_shares(book, cfg) -> int:
    r = go(book, 1, {"AAA": bar(100), "OLD": bar(100)}, cfg=cfg)
    buys = [f for f in r.fills if f.side == "BUY"]
    return buys[0].shares if buys else 0


def order_book(cash, *held, shares=1000):
    return book_with(cash, *held, pending=[buy_order(shares=shares)])


def test_each_limit_blocks_a_buy_on_its_own():
    old = pos("OLD", price=100.0, shares=2000, stop=100.0)  # 200k, zero risk
    old_other_sector = replace(old, sector="BANK")
    cases = {
        "cash": (order_book(50_000), config(max_stock_weight_pct=200.0), 500),
        "weight": (order_book(1_000_000), config(max_stock_weight_pct=5.0), 500),
        "sector": (order_book(800_000, old), config(max_sector_exposure_pct=25.0), 500),
        "gross": (order_book(800_000, old_other_sector), config(max_gross_exposure_pct=25.0), 500),
        "heat": (order_book(1_000_000), config(max_portfolio_heat_pct=0.2), 500),  # 2000 / 4 per share
    }
    for name, (book, cfg, expected) in cases.items():
        assert fill_shares(book, cfg) == expected, name

    blocked = order_book(800_000, old)
    assert fill_shares(blocked, config(max_concurrent_positions=1)) == 0  # count
    r = go(blocked, 1, {"AAA": bar(100), "OLD": bar(100)}, cfg=config(max_concurrent_positions=1))
    assert [c.reason for c in r.cancelled] == ["limit_at_fill"]


def test_missing_rank_is_rejected_and_max_entry_rank_applies():
    m = {"AAA": market()}
    assert go(Book.new(1e6), 1, {"AAA": bar(100)}, [cand(rank=0)], {}, m).new_pending == ()
    cfg = replace(config(), entry=replace(config().entry, max_entry_rank=20))
    assert go(Book.new(1e6), 1, {"AAA": bar(100)}, [cand(rank=21)], {}, m, cfg).new_pending == ()
    assert len(go(Book.new(1e6), 1, {"AAA": bar(100)}, [cand(rank=20)], {}, m, cfg).new_pending) == 1


def test_risk_per_trade_040_risks_040_percent_of_equity():
    cfg = replace(
        config(),
        stop=StopConfig(atr_multiple=2.5),
        sizing=SizingConfig(method="atr_risk", risk_per_trade_pct=0.40),
    )
    r = go(Book.new(1_000_000), 1, {"AAA": bar(100)}, [cand()], {}, {"AAA": market()}, cfg)
    order = only(r.new_pending)
    assert order.shares * 2.5 * 2.0 == pytest.approx(0.0040 * 1_000_000)


def test_atr_pct_is_percentage_points():
    row = {"symbol_id": "AAA", "close": 200.0, "atr_pct": 2.5, "date": D0}
    assert market_from_row(row).atr_14 == pytest.approx(5.0)
    assert market_from_row({**row, "atr_14": 3.0}).atr_14 == 3.0


def test_rank_position_not_eligible_rank_flag():
    assert candidate_from_row({"symbol_id": "A", "eligible_rank": True, "rank_position": 7}).rank == 7
    assert candidate_from_row({"symbol_id": "A", "eligible_rank": True}).rank == 0


# ---------------------------------------------------------------- stop distance from the intent

def stop_cfg(**stop):
    return replace(config(), stop=StopConfig(**stop))


def test_percent_stop_without_atr_uses_the_percent_distance():
    cfg = stop_cfg(method="percent", stop_pct=0.05)
    mk = MarketSnapshot("AAA", "NSE", D0, 100.0, 0.0, sma_200=50.0)
    r1 = go(Book.new(1_000_000), 1, {"AAA": bar(100)}, [cand()], {}, {"AAA": mk}, cfg)
    assert only(r1.new_pending).stop_distance == pytest.approx(5.0)
    r2 = go(r1.book, 2, {"AAA": bar(100, 101, 99, 100)}, cfg=cfg)
    assert r2.book.positions[("NSE", "AAA")].stop_price == pytest.approx(95.0)  # not sold at once
    assert [f.side for f in r2.fills] == ["BUY"]


def test_hybrid_stop_uses_the_tighter_of_swing_low_and_atr():
    cfg = stop_cfg(method="hybrid", hybrid_atr_multiple=2.5)
    mk = MarketSnapshot("AAA", "NSE", D0, 100.0, 2.0, sma_200=50.0, swing_low_20=97.0)
    r1 = go(Book.new(1_000_000), 1, {"AAA": bar(100)}, [cand()], {}, {"AAA": mk}, cfg)
    assert only(r1.new_pending).stop_distance == pytest.approx(3.0)  # max(97, 100 - 5)
    r2 = go(r1.book, 2, {"AAA": bar(100, 101, 99, 100)}, cfg=cfg)
    assert r2.book.positions[("NSE", "AAA")].stop_price == pytest.approx(97.0)


def test_buy_with_no_positive_stop_distance_is_never_created():
    cfg = stop_cfg(method="percent", stop_pct=0.0)
    r = go(Book.new(1_000_000), 1, {"AAA": bar(100)}, [cand()], {}, {"AAA": market()}, cfg)
    assert r.new_pending == ()
    r2 = go(book_with(1e6, pending=[buy_order(stop_distance=0.0)]), 1, {"AAA": bar(100)})
    assert [c.reason for c in r2.cancelled] == ["no_stop"]


def test_gap_check_uses_the_stop_distance():
    b = book_with(1_000_000, pending=[buy_order(stop_distance=10.0)])
    r = go(b, 1, {"AAA": bar(90, 91, 89, 90)})  # 90 <= 100 - 10
    assert [c.reason for c in r.cancelled] == ["gap_below_stop"]


def test_score_streak_uses_scores_mapping_for_held_name_outside_the_shortlist():
    cfg = replace(config(), exit=replace(config().exit, exit_on_score_deterioration=True, min_hold_score=60.0))
    book = book_with(900_000, pos(stop=10.0))
    results = []
    for n in (1, 2, 3):
        r = go(book, n, {"AAA": bar(100)}, [], {"AAA": 1}, {"AAA": market()}, cfg)
        results.append(r)
        book = r.book
    r = step(book_with(900_000, pos(stop=10.0)), day(1), {"AAA": bar(100)}, [], {"AAA": 1}, {"AAA": market()}, cfg,
             scores={"AAA": 50.0})
    assert r.book.positions[("NSE", "AAA")].score_below_threshold_streak == 1
    assert results[-1].book.positions[("NSE", "AAA")].score_below_threshold_streak == 0  # no score known
    book = book_with(900_000, pos(stop=10.0))
    for n in (1, 2, 3):
        out = step(book, day(n), {"AAA": bar(100)}, [], {"AAA": 1}, {"AAA": market()}, cfg, scores={"AAA": 50.0})
        book = out.book
    assert only(out.new_pending).reason == "score_deterioration_streak"


# ---------------------------------------------------------------- allow_entries, duplicates

def test_allow_entries_false_still_exits_but_never_buys():
    b = book_with(900_000, pos(stop=96.0))
    r = go(b, 1, {"AAA": bar(99, 100, 95, 98), "BBB": bar(100)}, [cand("BBB", rank=1)], {"AAA": 1, "BBB": 2},
           {"AAA": market(close=98), "BBB": market("BBB")}, allow=False)
    assert only(r.fills).reason == "hard_stop"
    assert r.new_pending == ()
    r_on = go(b, 1, {"AAA": bar(99, 100, 95, 98), "BBB": bar(100)}, [cand("BBB", rank=1)], {"AAA": 1, "BBB": 2},
              {"AAA": market(close=98), "BBB": market("BBB")}, allow=True)
    assert [o.symbol for o in r_on.new_pending] == ["BBB"]


def test_no_duplicate_sell_and_no_buy_for_held_name():
    held = pos(stop=10.0, rank_above_threshold_streak=5)
    b = book_with(900_000, held, pending=[sell_order()])
    r = go(b, 1, {}, [cand("AAA")], {"AAA": 99}, {"AAA": market()})  # no bar: sell stays pending
    assert r.new_pending == ()
    assert [o.side for o in r.book.pending] == ["SELL"]


# ---------------------------------------------------------------- session ordering, JSON, accounting

def test_session_must_advance():
    b = go(Book.new(1e6), 5).book
    for n in (5, 4):
        with pytest.raises(ValueError):
            go(b, n)


def test_input_book_is_not_mutated():
    b = book_with(1_000_000, pending=[buy_order()])
    before = json.dumps(b.to_dict(), sort_keys=True)
    go(b, 1, {"AAA": bar(100)})
    assert json.dumps(b.to_dict(), sort_keys=True) == before


def scenario(book, sessions, cfg):
    """Entries, a rank exit, a stop-out and a split over 8 sessions."""
    prices = {
        1: {"AAA": bar(100), "BBB": bar(50)},
        2: {"AAA": bar(101, 103, 100, 102), "BBB": bar(50, 52, 49, 51)},
        3: {"AAA": bar(102, 104, 101, 103), "BBB": bar(51, 52, 50, 51)},
        4: {"AAA": bar(103, 104, 101, 102), "BBB": bar(51, 51, 40, 41)},  # BBB stopped
        5: {"AAA": bar(51.0, 52, 50, 51.5, ratio=0.5), "BBB": bar(41)},
        6: {"AAA": bar(52, 53, 51, 52), "BBB": bar(41)},
        7: {"AAA": bar(52, 53, 51, 52), "BBB": bar(41)},
        8: {"AAA": bar(52, 53, 51, 52), "BBB": bar(41)},
    }
    results = []
    for n in sessions:
        closes = {s: b.close for s, b in prices[n].items()}
        mk = {s: market(s, c) for s, c in closes.items()}
        cs = [cand("AAA", 1), cand("BBB", 2)] if n <= 2 else []
        ranks = {"AAA": 1 if n < 5 else 80, "BBB": 2}
        r = step(book, day(n), prices[n], cs, ranks, mk, cfg, True)
        book = r.book
        results.append(r)
    return results


def test_json_round_trip_resumed_midway_matches_straight_run():
    cfg = replace(config(), cost_bps_per_side=10.0)
    straight = scenario(Book.new(1_000_000), range(1, 9), cfg)
    first = scenario(Book.new(1_000_000), range(1, 5), cfg)
    resumed_book = Book.from_dict(json.loads(json.dumps(first[-1].book.to_dict())))
    assert resumed_book == first[-1].book
    resumed = first + scenario(resumed_book, range(5, 9), cfg)
    assert [r.equity for r in resumed] == [r.equity for r in straight]
    assert [r.fills for r in resumed] == [r.fills for r in straight]
    assert resumed[-1].book == straight[-1].book
    assert any(f.side == "SPLIT" for r in straight for f in r.fills)
    assert any(f.reason == "hard_stop" for r in straight for f in r.fills)


def test_equity_is_cash_plus_realised_plus_unrealised_less_costs_by_hand():
    cfg = replace(config(), cost_bps_per_side=100.0)  # 1% so the arithmetic is visible
    r1 = go(Book.new(1_000_000), 1, {"AAA": bar(100)}, [cand()], {}, {"AAA": market()}, cfg)
    r2 = go(r1.book, 2, {"AAA": bar(100, 101, 99, 110)}, cfg=cfg)
    # 1000 shares bought at 100 * 1.01 = 101; marked at 110.
    assert r2.equity == pytest.approx(1_000_000 + (110 - 101) * 1000)
    assert r2.book.cash == pytest.approx(1_000_000 - 101_000)
    # Rank exit signalled on day 2, sold at day-3 open 120 less 1% = 118.8.
    held_book = replace(r2.book, pending=(sell_order(),))
    r3 = go(held_book, 3, {"AAA": bar(120, 121, 119, 120)}, cfg=cfg)
    sell = only(r3.fills)
    assert sell.pnl == pytest.approx((118.8 - 101.0) * 1000)
    gross_move = (120 - 100) * 1000
    buy_cost, sell_cost = 1000 * 1.0, 1000 * 1.2
    assert r3.equity == pytest.approx(1_000_000 + gross_move - buy_cost - sell_cost)
    assert r3.equity == pytest.approx(1_000_000 + sell.pnl)


def test_drawdown_is_negative_after_a_fall_and_zero_at_peak():
    r1 = go(book_with(900_000, pos()), 1, {"AAA": bar(110, 111, 109, 110)}, markets={"AAA": market(close=110)})
    assert r1.drawdown_pct == 0.0
    r2 = go(r1.book, 2, {"AAA": bar(99, 100, 98, 99)}, markets={"AAA": market(close=99)})
    assert r2.drawdown_pct == pytest.approx((999_000 / 1_010_000 - 1) * 100)
    assert r2.drawdown_pct < 0


def test_gross_exposure_and_heat_are_percent_of_equity():
    r = go(book_with(900_000, pos(stop=96.0)), 1, {"AAA": bar(100)}, markets={"AAA": market()})
    assert r.gross_exposure == pytest.approx(10.0)
    assert r.heat == pytest.approx(0.4)  # 4 * 1000 / 1M


# ---------------------------------------------------------------- parity with the backtest runner

def _rows(n):
    base = {
        "AAA": [100, 101, 103, 102, 90, 91, 92, 93],
        "BBB": [50, 51, 52, 53, 54, 55, 56, 57],
    }
    rows = []
    for s, ranks in (("AAA", 1), ("BBB", 2)):
        c = base[s][n]
        rows.append(
            {
                "symbol_id": s, "exchange": "NSE", "open": c * 0.998, "high": c * 1.01, "low": c * 0.985,
                "close": float(c), "composite_score": 80.0, "rank_position": ranks, "is_stage2_uptrend": True,
                "sector_name": "TECH" if s == "AAA" else "BANK", "sector_strength_score": 1.0,
                "sma_200": c * 0.5, "atr_14": 2.0,
            }
        )
    return pd.DataFrame(rows)


def test_direct_step_matches_engine_backtest_runner():
    cfg = config()
    ranked = {day(i): _rows(i) for i in range(8)}
    result = EngineBacktestRunner(
        risk_config=cfg, starting_equity=1_000_000.0, commission_bps=5.0, slippage_bps=10.0
    ).run(ranked)

    direct_cfg = replace(cfg, cost_bps_per_side=15.0)
    book, equities, buys, sells = Book.new(1_000_000.0), [], [], []
    for d, frame in ranked.items():
        rows = frame.to_dict("records")
        bars = {r["symbol_id"]: Bar(r["open"], r["high"], r["low"], r["close"]) for r in rows}
        out = step(
            book, d, bars, [candidate_from_row(r) for r in rows],
            {r["symbol_id"]: r["rank_position"] for r in rows},
            {r["symbol_id"]: market_from_row(r, as_of=d) for r in rows}, direct_cfg,
        )
        book = out.book
        equities.append(out.equity)
        buys += [f for f in out.fills if f.side == "BUY"]
        sells += [f for f in out.fills if f.side == "SELL"]

    assert [e["equity"] for e in result.equity_curve[:-1]] == pytest.approx(equities[:-1])
    assert any(t.exit_reason == "hard_stop" for t in result.trades)
    closed = [t for t in result.trades if t.exit_reason != "backtest_end"]
    assert sorted((t.symbol_id, t.entry_date, t.entry_price, t.shares) for t in result.trades) == sorted(
        (f.symbol, f.session, f.price, f.shares) for f in buys
    )
    assert sorted((t.symbol_id, t.exit_price) for t in closed) == sorted((f.symbol, f.price) for f in sells)
    assert result.engine_version == "paper-engine-v1"
    # Final mark-to-market only deducts the exit cost of the still-open trades.
    open_cost = sum(
        (book.last_prices[("NSE", t.symbol_id)] - t.exit_price) * t.shares
        for t in result.trades
        if t.exit_reason == "backtest_end"
    )
    assert result.equity_curve[-1]["equity"] == pytest.approx(equities[-1] - open_cost)
