"""The daily ``core_v1`` paper book: persistence, cutover, replay of missed sessions, gates, artifacts."""

from __future__ import annotations

import ast
import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from ai_trading_system.domains.execution import ExecutionStore, PortfolioManager
from ai_trading_system.domains.execution import paper_book
from ai_trading_system.domains.execution.models import FillRecord, OrderRecord
from ai_trading_system.domains.execution.paper_engine import Book
from ai_trading_system.pipeline.contracts import StageArtifact, StageContext
from ai_trading_system.pipeline.stages import ExecuteStage
from ai_trading_system.platform.db.paths import ensure_domain_layout

REPO = Path(__file__).resolve().parents[2]
D1, D2, D3, D4, D5 = (date(2026, 6, 1) + timedelta(days=i) for i in range(5))  # Mon..Fri
BOOK = paper_book.BOOK_ID


class World:
    """A temp project: ohlcv catalog, feature store, regime profile and per-day rank artifacts."""

    def __init__(self, tmp_path: Path, domain: str = "operational"):
        self.tmp = tmp_path
        self.root = tmp_path / "proj"
        (self.root / "config").mkdir(parents=True)
        shutil.copy(
            REPO / "config/strategies/regime/profile_C_cash_only.yaml",
            self.root / "config/active_regime_profile.yaml",
        )
        self.domain = domain
        self.paths = ensure_domain_layout(project_root=self.root, data_domain=domain)
        conn = duckdb.connect(str(self.paths.ohlcv_db_path))
        conn.execute(
            """CREATE TABLE _catalog (symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP, open DOUBLE,
               high DOUBLE, low DOUBLE, close DOUBLE, validation_status VARCHAR, adjustment_factor DOUBLE)"""
        )
        conn.execute(
            """CREATE TABLE _catalog_quarantine (symbol_id VARCHAR, exchange VARCHAR, trade_date DATE,
               status VARCHAR)"""
        )
        conn.execute(
            """CREATE TABLE universe_index_daily (universe_id VARCHAR, index_type VARCHAR, date DATE,
               level DOUBLE)"""
        )
        conn.close()
        self.store = ExecutionStore(self.root, db_path=self.paths.root_dir / "execution.duckdb")

    # ---- inputs
    def bar(self, sym, day, o, h=None, low=None, c=None, factor=1.0, status="trusted_primary", ex="NSE"):
        c = o if c is None else c
        h = max(o, c) if h is None else h
        low = min(o, c) if low is None else low
        conn = duckdb.connect(str(self.paths.ohlcv_db_path))
        conn.execute(
            "INSERT INTO _catalog VALUES (?,?,?,?,?,?,?,?,?)", [sym, ex, day, o, h, low, c, status, factor]
        )
        conn.close()

    def sql(self, statement, params=()):
        conn = duckdb.connect(str(self.paths.ohlcv_db_path))
        conn.execute(statement, list(params))
        conn.close()

    def index(self, day, level):
        self.sql("INSERT INTO universe_index_daily VALUES ('UNIV_TOP1000_MCAP','equal_weight',?,?)", [day, level])

    def sma_feature(self, sym, day, sma_200, atr_14):
        for feature, col, val in (("sma", "sma_200", sma_200), ("atr", "atr_14", atr_14)):
            d = self.paths.feature_store_dir / feature / "NSE"
            d.mkdir(parents=True, exist_ok=True)
            c = duckdb.connect()
            c.execute(f"CREATE TABLE t AS SELECT ?::TIMESTAMP AS timestamp, ?::DOUBLE AS {col}", [day, val])
            c.execute(f"COPY t TO '{d / (sym + '.parquet')}' (FORMAT PARQUET)")
            c.close()

    def rank(self, day, signals=(), universe=None, regime="neutral", trust="trusted", no_signals=False, tag=""):
        """Write the rank artifacts of ``day``; signals rows: (symbol, close, atr, sma_200, stage2=True)."""
        out = self.tmp / f"rank-{day}{tag}"
        out.mkdir(exist_ok=True)

        def row(i, s):
            sym, close, atr, sma = s[:4]
            return {"symbol_id": sym, "exchange": "NSE", "rank_position": i, "close": close,
                    "composite_score": 90.0 - i, "is_stage2_uptrend": True, "sector_name": f"SEC{i}",
                    "atr_14": atr, "sma_200": sma, "eligible_rank": True}

        arts = {}
        if not no_signals:
            pd.DataFrame([row(i, s) for i, s in enumerate(signals, 1)]).to_csv(out / "ranked_signals.csv", index=False)
            uni = [row(i, s) for i, s in enumerate(universe if universe is not None else signals, 1)]
            pd.DataFrame(uni).to_csv(out / "ranked_universe.csv", index=False)
        profile = {"regime": regime}
        (out / "dashboard_payload.json").write_text(json.dumps({
            "summary": {"data_trust_status": trust}, "market_regime": profile, "regime_profile": {},
        }))
        for name in ("ranked_signals", "ranked_universe", "dashboard_payload"):
            ext = "json" if name == "dashboard_payload" else "csv"
            if (out / f"{name}.{ext}").exists():
                arts[name] = StageArtifact.from_file(name, out / f"{name}.{ext}")
        return {"rank": arts}

    def run(self, day, artifacts=None, run_id=None, **params):
        ctx = StageContext(
            project_root=self.root, db_path=self.paths.ohlcv_db_path, run_id=run_id or f"run-{day}",
            run_date=day.isoformat(), stage_name="execute", attempt_number=1,
            params={"data_domain": self.domain, **params},
            artifacts=artifacts if artifacts is not None else self.rank(day),
        )
        return ExecuteStage().run(ctx), ctx

    # ---- reads
    def sessions(self):
        c = duckdb.connect(str(self.store.db_path), read_only=True)
        try:
            return [r[0] for r in c.execute("SELECT session FROM paper_book_session ORDER BY 1").fetchall()]
        finally:
            c.close()

    def state(self, day=None):
        return Book.from_dict(self.store.load_paper_session(BOOK, day)["state"])

    def book_json(self, ctx):
        return json.loads((ctx.output_dir() / "paper_book.json").read_text())

    def counts(self):
        c = duckdb.connect(str(self.store.db_path), read_only=True)
        try:
            return {t: c.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                    for t in ("paper_book_session", "execution_order", "execution_fill", "execution_drawdown")}
        finally:
            c.close()


@pytest.fixture
def world(tmp_path):
    return World(tmp_path)


def buy_setup(w: World, price=100.0, atr=4.0, sma=90.0, sym="AAA"):
    """D1 close signal for ``sym``: stop = price - 2.5*atr; risk 0.40% of 1M -> 4000/(2.5*atr) shares."""
    w.bar(sym, D1, price)
    return w.rank(D1, [(sym, price, atr, sma)])


def test_first_run_cutover_closes_legacy_and_starts_fresh(world):
    w = world
    # legacy ledger: 10 LEG bought at 50 (open) plus one fully closed round trip; one active legacy stop
    w.store.upsert_order(_order("leg-b", "LEG", "BUY", 10))
    w.store.append_fills([_fill("leg-b", "LEG", "BUY", 10, 50.0)])
    w.store.upsert_position_stop(position_key="NSE:LEG", symbol_id="LEG", exchange="NSE", quantity=10,
                                 entry_price=50.0, stop_price=45.0, atr_multiplier=2.0)
    w.bar("LEG", D1, 60.0)
    w.bar("AAA", D1, 100.0)

    _, ctx = w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))

    assert w.store.list_legacy_open_positions() == []
    cut = [f for f in w.store.list_fills() if f["metadata"].get("reason") == "book_cutover"]
    assert [(f["symbol_id"], f["side"], f["quantity"], f["price"]) for f in cut] == [("LEG", "SELL", 10, 60.0)]
    assert w.store.list_active_stops() == []  # the legacy stop is off, AAA is not bought yet
    book = w.book_json(ctx)
    assert (book["cash"], book["equity"], book["return_pct"], book["start_session"]) == (
        1_000_000.0, 1_000_000.0, 0.0, D1.isoformat())
    assert all(f["reason"] != "book_cutover" for f in book["fills"])  # legacy P&L is not the book's
    # the cutover fills are in the daily artifacts but carry no book_id
    c = duckdb.connect(str(w.store.db_path), read_only=True)
    assert c.execute("SELECT count(*) FROM execution_fill WHERE book_id IS NULL").fetchone()[0] == 2
    c.close()


def test_next_open_fill_over_two_runs_and_equity_from_fills(world):
    w = world
    w.bar("AAA", D1, 100.0)
    _, ctx1 = w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    pending = w.book_json(ctx1)["pending_orders"]
    # 0.40 means 0.40 %: 4000 risked over a stop distance of 2.5 * 4 = 10 -> 400 shares
    assert [(o["symbol"], o["side"], o["shares"], o["planned_stop"]) for o in pending] == [("AAA", "BUY", 400, 90.0)]
    assert w.counts()["execution_fill"] == 0

    w.bar("AAA", D2, 101.0, 106.0, 100.0, 105.0)
    w.index(D1, 1000.0)
    w.index(D2, 1010.0)
    _, ctx2 = w.run(D2, w.rank(D2, [("AAA", 105.0, 4.0, 90.0)]))

    price = 101.0 * 1.0015
    book = w.book_json(ctx2)
    assert [(f["side"], f["shares"], round(f["price"], 6)) for f in book["fills"]] == [("BUY", 400, round(price, 6))]
    ledger = [f for f in w.store.list_fills() if f["side"] == "BUY"]
    assert len(ledger) == 1 and ledger[0]["quantity"] == 400
    # equity recomputed from the ledger fills alone
    cash = 1_000_000.0 - sum(f["quantity"] * f["price"] for f in ledger)
    assert book["cash"] == pytest.approx(cash)
    assert book["equity"] == pytest.approx(cash + 400 * 105.0)
    assert book["return_pct"] == pytest.approx((book["equity"] / 1_000_000 - 1) * 100, abs=1e-3)
    assert book["market_return_pct"] == pytest.approx(1.0)
    assert book["vs_market_pct"] == pytest.approx(book["return_pct"] - 1.0, abs=1e-3)
    (pos,) = book["positions"]
    assert (pos["shares"], pos["entry_date"], pos["last_price"]) == (400, D2.isoformat(), 105.0)
    assert pos["stop_price"] == pytest.approx(price - 10.0)
    # position and stop rows for the legacy readers
    assert PortfolioManager(w.store).open_positions()["AAA"].quantity == 400
    (stop,) = w.store.list_active_stops()
    assert (stop["position_key"], stop["quantity"]) == ("NSE:AAA", 400)


def test_rerun_of_processed_session_writes_nothing(world):
    w = world
    buy_setup(w)
    w.bar("AAA", D2, 101.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))
    before = w.counts()
    first = w.store.load_paper_session(BOOK)

    _, ctx = w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)], tag="b"), run_id="another-run")
    assert w.counts() == before
    assert w.store.load_paper_session(BOOK)["run_id"] == first["run_id"] == f"run-{D2}"
    assert w.book_json(ctx)["session"] == D2.isoformat()  # artifacts still come out of the stored summary
    # an older, already processed date also returns without writing
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]), run_id="late")
    assert w.counts() == before


def test_crash_inside_the_transaction_keeps_the_previous_session(world, monkeypatch):
    w = world
    buy_setup(w)
    w.bar("AAA", D2, 101.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    before, state = w.counts(), w.store.load_paper_session(BOOK)

    def boom(*a, **k):
        raise RuntimeError("disk full")

    monkeypatch.setattr(ExecutionStore, "_append_fill_on_connection", staticmethod(boom))
    with pytest.raises(RuntimeError, match="disk full"):
        w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))
    assert w.counts() == before
    assert w.store.load_paper_session(BOOK) == state
    assert w.store.list_active_stops() == []

    monkeypatch.undo()
    w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))  # the retry works on the intact book
    assert w.sessions() == [D1, D2]


def test_missed_sessions_are_replayed_in_order_with_a_stop_hit_in_the_gap(world):
    w = world
    buy_setup(w)  # D1 signal, stop 90
    w.bar("AAA", D2, 101.0)
    w.bar("AAA", D3, 100.0, 100.0, 85.0, 88.0)  # breaches the stop in a session with no pipeline run
    w.bar("AAA", D4, 89.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))

    _, ctx = w.run(D4, w.rank(D4, [], universe=[("AAA", 89.0, 4.0, 90.0)]))

    assert w.sessions() == [D1, D2, D3, D4]
    book = w.book_json(ctx)
    assert book["sessions_processed"] == [D3.isoformat(), D4.isoformat()]
    (sell,) = [f for f in book["fills"] if f["side"] == "SELL"]
    assert (sell["session"], sell["reason"]) == (D3.isoformat(), "hard_stop")
    assert book["positions"] == []
    assert w.state(D3).positions == {}
    # no entry is ever created for a missed session
    assert w.store.load_paper_session(BOOK, D3)["summary"]["paper_book"]["entries_blocked_reason"] == "missed_session"


def test_rank_streak_is_unchanged_without_ranks(world):
    w = world
    buy_setup(w)
    w.bar("AAA", D2, 101.0)
    w.bar("AAA", D3, 101.0)
    w.bar("AAA", D4, 101.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    # D2: the full ranking exists and AAA is outside the top 50 -> streak 1
    others = [(f"X{i}", 50.0, 1.0, 40.0) for i in range(60)]
    w.run(D2, w.rank(D2, [], universe=others + [("AAA", 101.0, 4.0, 90.0)]))
    assert w.state(D2).positions[("NSE", "AAA")].rank_above_threshold_streak == 1
    # D3 is missed (no stored history) and D4 has ranks again: the gap neither resets nor counts
    w.run(D4, w.rank(D4, [], universe=others + [("AAA", 101.0, 4.0, 90.0)]))
    assert w.state(D3).positions[("NSE", "AAA")].rank_above_threshold_streak == 1
    assert w.state(D4).positions[("NSE", "AAA")].rank_above_threshold_streak == 2


def test_split_on_a_held_name_restates_the_book_and_the_ledger(world):
    w = world
    w.bar("AAA", D1, 100.0, factor=0.5)
    w.bar("AAA", D2, 101.0, factor=0.5)  # a 1:2 split follows: the sessions before it carry factor 0.5
    w.bar("AAA", D3, 50.0, 52.0, 49.0, 51.0, factor=1.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))
    old = w.state(D2).positions[("NSE", "AAA")]

    _, ctx = w.run(D3, w.rank(D3, [], universe=[("AAA", 51.0, 2.0, 40.0)]))

    pos = w.state(D3).positions[("NSE", "AAA")]
    assert pos.shares == 800
    assert pos.entry_price == pytest.approx(old.entry_price * 0.5)
    assert pos.stop_price == pytest.approx(old.stop_price * 0.5)
    book = w.book_json(ctx)
    assert book["equity"] == pytest.approx(book["cash"] + 800 * 51.0)
    # legacy readers: the net quantity and the average cost stay right across the split
    held = PortfolioManager(w.store).open_positions()["AAA"]
    assert held.quantity == 800
    assert held.avg_entry_price == pytest.approx(old.entry_price * 0.5, rel=1e-3)
    (cycle,) = [c for c in w.store.list_position_cycles() if c.symbol_id == "AAA"]
    assert cycle.active and cycle.net_quantity == 800 and cycle.average_price == pytest.approx(pos.entry_price, rel=1e-3)
    assert w.store.list_position_snapshot()[0]["net_quantity"] == 800
    (stop,) = w.store.list_active_stops()
    assert (stop["quantity"], stop["stop_price"]) == (800, pytest.approx(pos.stop_price))


def test_reverse_split_removes_shares_without_a_loss_in_the_ledger(world):
    w = world
    w.bar("AAA", D1, 100.0, factor=5.0)
    w.bar("AAA", D2, 101.0, factor=5.0)  # 5:1 consolidation
    w.bar("AAA", D3, 505.0, 510.0, 500.0, 505.0, factor=1.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))
    w.run(D3, w.rank(D3, [], universe=[("AAA", 505.0, 20.0, 400.0)]))
    assert w.state(D3).positions[("NSE", "AAA")].shares == 80
    assert PortfolioManager(w.store).open_positions()["AAA"].quantity == 80


def test_untrusted_and_quarantined_bars_count_as_no_bar(world):
    w = world
    w.bar("AAA", D1, 100.0, status="research_backfill")  # candidate without a trusted bar
    w.bar("BBB", D1, 100.0)
    w.bar("CCC", D1, 100.0)
    w.sql("INSERT INTO _catalog_quarantine VALUES ('CCC','NSE',?, 'observed')", [D1])
    _, ctx = w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0), ("BBB", 100.0, 4.0, 90.0), ("CCC", 100.0, 4.0, 90.0)]))
    book = w.book_json(ctx)
    assert [o["symbol"] for o in book["pending_orders"]] == ["BBB"]
    decisions = pd.read_csv(ctx.output_dir() / "execution_decisions.csv").set_index("symbol_id")
    assert decisions.loc["AAA", "planned_action"] == "skip" and decisions.loc["AAA", "reason_code"] == "no_trusted_bar"
    assert decisions.loc["CCC", "reason_code"] == "no_trusted_bar"
    assert decisions.loc["BBB", "planned_action"] == "enter"

    # a held name whose D3 bar is untrusted cannot be stopped out on it
    w.bar("BBB", D2, 100.0)
    w.run(D2, w.rank(D2, [("BBB", 100.0, 4.0, 90.0)]))
    w.bar("BBB", D3, 80.0, 80.0, 70.0, 75.0, status="research_backfill")
    w.bar("ZZZ", D3, 10.0)  # keeps D3 a session
    w.run(D3, w.rank(D3, [], universe=[("BBB", 75.0, 4.0, 90.0)]))
    assert ("NSE", "BBB") in w.state(D3).positions


@pytest.mark.parametrize(
    "kwargs,reason",
    [({"trust": "blocked"}, "data_trust_blocked"), ({"regime": "mystery"}, "regime_unknown"),
     ({"no_signals": True}, "rank_missing")],
)
def test_blocked_gates_stop_entries_but_not_exits(world, kwargs, reason):
    w = world
    buy_setup(w)
    w.bar("AAA", D2, 101.0)
    w.bar("BBB", D3, 100.0)
    w.bar("AAA", D3, 100.0, 100.0, 80.0, 85.0)  # stop breached
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))

    result, ctx = w.run(D3, w.rank(D3, [("BBB", 100.0, 4.0, 90.0)], **kwargs))

    book = w.book_json(ctx)
    assert (book["entries_allowed"], book["entries_blocked_reason"]) == (False, reason)
    assert result.metadata["entries_blocked_reason"] == reason
    assert book["pending_orders"] == []  # BBB not queued
    assert [f["reason"] for f in book["fills"] if f["side"] == "SELL"] == ["hard_stop"]


def test_untrusted_execution_override_keeps_entries_open(world):
    w = world
    w.bar("AAA", D1, 100.0)
    _, ctx = w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)], trust="blocked"), allow_untrusted_execution=True)
    assert w.book_json(ctx)["entries_allowed"] is True


def test_held_name_missing_from_the_ranks_still_exits_on_stop_and_200dma(world):
    w = world
    buy_setup(w)
    w.bar("AAA", D2, 101.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))

    # D3: not in either rank frame; sma_200 and ATR come from the feature store; close below the 200-DMA
    w.bar("AAA", D3, 100.0, 101.0, 98.0, 99.0)
    w.bar("BBB", D3, 50.0)
    w.sma_feature("AAA", D3, sma_200=120.0, atr_14=4.0)
    _, ctx = w.run(D3, w.rank(D3, [("BBB", 50.0, 1.0, 40.0)]))
    (pos,) = w.book_json(ctx)["positions"]
    assert pos["pending_sell_reason"] == "close_below_200dma"
    w.bar("AAA", D4, 97.0)
    w.bar("BBB", D4, 50.0)
    _, ctx4 = w.run(D4, w.rank(D4, [("BBB", 50.0, 1.0, 40.0)]))
    assert [f["reason"] for f in w.book_json(ctx4)["fills"] if f["side"] == "SELL"] == ["close_below_200dma"]


def test_held_name_missing_from_the_ranks_and_features_is_still_stopped(world):
    w = world
    buy_setup(w)
    w.bar("AAA", D2, 101.0)
    w.bar("AAA", D3, 100.0, 100.0, 85.0, 88.0)
    w.bar("BBB", D3, 50.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    w.run(D2, w.rank(D2, [("AAA", 101.0, 4.0, 90.0)]))
    _, ctx = w.run(D3, w.rank(D3, [("BBB", 50.0, 1.0, 40.0)]))
    assert [f["reason"] for f in w.book_json(ctx)["fills"] if f["side"] == "SELL"] == ["hard_stop"]


def test_legacy_fills_do_not_change_book_equity_or_peak(world):
    w = world
    w.bar("AAA", D1, 100.0)
    w.bar("AAA", D2, 100.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    # a late legacy trade, large and profitable, lands in the old ledger
    w.store.upsert_order(_order("leg-b", "LEG", "BUY", 5000))
    w.store.append_fills([_fill("leg-b", "LEG", "BUY", 5000, 10.0), _fill("leg-b", "LEG", "SELL", 5000, 99.0, "s")])
    _, ctx = w.run(D2, w.rank(D2, [("AAA", 100.0, 4.0, 90.0)]))
    state = w.state(D2)
    assert state.peak_equity == 1_000_000.0  # the legacy P&L of 445k never reaches the peak
    assert w.book_json(ctx)["equity"] == pytest.approx(1_000_000.0, abs=1000)


def test_research_domain_never_opens_the_operational_store(tmp_path, monkeypatch):
    w = World(tmp_path, domain="research")
    operational = (w.root / "data" / "execution.duckdb").resolve()
    opened: list[str] = []
    real = duckdb.connect

    def spy(path=":memory:", *a, **k):
        opened.append(str(Path(path).resolve()) if path != ":memory:" else path)
        return real(path, *a, **k)

    monkeypatch.setattr(duckdb, "connect", spy)
    w.bar("AAA", D1, 100.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    assert str(operational) not in opened
    assert str(w.root / "data" / "research" / "execution.duckdb") in opened
    assert not operational.exists()


def test_artifact_shapes(world):
    w = world
    w.bar("AAA", D1, 100.0)
    w.bar("BBB", D1, 100.0)
    result, ctx = w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0), ("BBB", 100.0, 4.0, 200.0)]))
    types = {a.artifact_type for a in result.artifacts}
    assert types == {"trade_actions", "executed_orders", "execution_decisions", "executed_fills", "positions",
                     "paper_book", "execute_summary"}
    for kind, cols in ExecuteStage.EMPTY_COLUMNS.items():
        assert list(pd.read_csv(ctx.output_dir() / f"{kind}.csv").columns)[: len(cols)] == cols or \
            set(cols) <= set(pd.read_csv(ctx.output_dir() / f"{kind}.csv").columns)
    book = w.book_json(ctx)
    assert set(book) == {
        "book_id", "session", "start_session", "starting_capital", "cash", "equity", "return_pct",
        "market_return_pct", "vs_market_pct", "drawdown_pct", "gross_exposure_pct", "heat_pct", "regime",
        "entries_allowed", "entries_blocked_reason", "sessions_processed", "positions", "pending_orders",
        "fills", "cancelled"}
    assert (book["book_id"], book["regime"], book["market_return_pct"], book["vs_market_pct"]) == (
        BOOK, "neutral", None, None)
    assert set(book["pending_orders"][0]) == {
        "symbol", "exchange", "side", "shares", "reason", "signal_date", "signal_close", "planned_stop",
        "rank_position"}
    decisions = pd.read_csv(ctx.output_dir() / "execution_decisions.csv").set_index("symbol_id")
    assert decisions.loc["AAA", "planned_action"] == "enter"
    assert decisions.loc["BBB", "planned_action"] == "skip" and "below_sma200" in decisions.loc["BBB", "reason_code"]
    assert pd.read_csv(ctx.output_dir() / "trade_actions.csv")["symbol_id"].tolist() == ["AAA"]


def test_position_and_fill_shapes_after_a_fill(world):
    w = world
    buy_setup(w)
    w.bar("AAA", D2, 101.0, 106.0, 100.0, 105.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    _, ctx = w.run(D2, w.rank(D2, [("AAA", 105.0, 4.0, 90.0)], universe=[("AAA", 105.0, 4.0, 90.0)]))
    book = w.book_json(ctx)
    assert set(book["positions"][0]) == {
        "symbol", "exchange", "sector", "shares", "entry_date", "entry_price", "stop_price", "last_price",
        "pnl", "pnl_pct", "rank_position", "bars_held", "pending_sell_reason"}
    assert set(book["fills"][0]) == {"symbol", "exchange", "side", "shares", "price", "session", "reason", "pnl"}
    assert book["positions"][0]["rank_position"] == 1
    positions = pd.read_csv(ctx.output_dir() / "positions.csv")
    assert positions.loc[0, "quantity"] == 400 and positions.loc[0, "symbol_id"] == "AAA"


def test_not_a_trading_session_returns_the_last_summary_without_stepping(world):
    w = world
    buy_setup(w)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    before = w.counts()
    sat = D1 + timedelta(days=5)  # no bars that day
    _, ctx = w.run(sat, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    assert w.counts() == before
    assert w.book_json(ctx)["session"] == D1.isoformat()


def test_no_broker_path_is_reachable(world, monkeypatch):
    from ai_trading_system.domains.execution import adapters, service

    def forbidden(*a, **k):
        raise AssertionError("broker/legacy engine touched")

    for cls in (adapters.PaperExecutionAdapter, adapters.DhanExecutionAdapter, service.ExecutionService):
        monkeypatch.setattr(cls, "__init__", forbidden)
    w = world
    w.bar("AAA", D1, 100.0)
    w.run(D1, w.rank(D1, [("AAA", 100.0, 4.0, 90.0)]))
    for module in ("pipeline/stages/execute.py", "domains/execution/paper_book.py"):
        tree = ast.parse((REPO / "src/ai_trading_system" / module).read_text())
        imported = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module}
        assert not {m for m in imported if m.startswith("ai_trading_system.domains.execution.") and m.rsplit(".", 1)[1] in {
            "adapters", "autotrader", "service", "policies", "candidate_builder", "entry_policy", "exit_policy"}}


def test_new_columns_added_to_an_existing_database_keep_old_rows(tmp_path):
    db = tmp_path / "old.duckdb"
    seed = ExecutionStore(tmp_path, db_path=tmp_path / "seed.duckdb")
    seed.upsert_order(_order("o1", "OLD", "BUY", 1))
    seed.append_fills([_fill("o1", "OLD", "BUY", 1, 5.0)])
    shutil.copy(seed.db_path, db)
    c = duckdb.connect(str(db))
    c.execute("ALTER TABLE execution_order DROP COLUMN book_id")
    c.execute("ALTER TABLE execution_fill DROP COLUMN book_id")
    c.execute("DROP TABLE paper_book_session")
    c.close()
    store = ExecutionStore(tmp_path, db_path=db)  # re-initialising migrates in place
    assert [f["symbol_id"] for f in store.list_fills()] == ["OLD"]
    assert store.list_legacy_open_positions()[0]["quantity"] == 1
    assert store.load_paper_session(BOOK) is None


def test_pending_onboarding_symbol_is_excluded_from_new_entries(world):
    w = world
    buy_setup(w, sym="NEWCO")
    buy_setup(w, sym="HEALTHY")
    state_path = w.root / "data" / "stage_store" / "universe_refresh" / "state.json"
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps({"pending": {"NEWCO": {"exchange": "NSE"}}}))
    w.run(D1, w.rank(D1, [("NEWCO", 100.0, 4.0, 90.0), ("HEALTHY", 100.0, 4.0, 90.0)]))
    w.bar("NEWCO", D2, 100.0)
    w.bar("HEALTHY", D2, 100.0)
    _, ctx = w.run(D2, w.rank(D2, [("NEWCO", 100.0, 4.0, 90.0), ("HEALTHY", 100.0, 4.0, 90.0)]))
    symbols = {p["symbol"] for p in w.book_json(ctx)["positions"]}
    assert "NEWCO" not in symbols
    assert "HEALTHY" in symbols


# ---- helpers
def _order(order_id, sym, side, qty):
    from datetime import datetime

    now = datetime(2026, 1, 1, 10, 0)
    return OrderRecord(order_id=order_id, broker="paper", symbol_id=sym, quantity=qty, side=side, exchange="NSE",
                       order_type="MARKET", product_type="INTRADAY", validity="DAY", status="FILLED",
                       submitted_at=now, updated_at=now, filled_quantity=qty)


def _fill(order_id, sym, side, qty, price, suffix=""):
    from datetime import datetime

    return FillRecord(fill_id=f"{order_id}-f{suffix}", order_id=order_id, broker="paper", symbol_id=sym,
                      quantity=qty, price=price, filled_at=datetime(2026, 1, 1, 10, 0, 1 if suffix else 0),
                      side=side, exchange="NSE")
