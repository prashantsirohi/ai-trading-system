"""Regime limits and shortlist/universe separation in the new ExecuteStage."""

from __future__ import annotations

import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd

from ai_trading_system.pipeline.contracts import StageArtifact, StageContext
from ai_trading_system.pipeline.stages.execute import ExecuteStage
from ai_trading_system.platform.db.paths import ensure_domain_layout

REPO = Path(__file__).resolve().parents[1]
D1, D2 = date(2026, 6, 1), date(2026, 6, 2)


def _world(tmp_path: Path):
    root = tmp_path / "proj"
    (root / "config").mkdir(parents=True)
    shutil.copy(
        REPO / "config/strategies/regime/profile_C_cash_only.yaml",
        root / "config/active_regime_profile.yaml",
    )
    paths = ensure_domain_layout(project_root=root, data_domain="operational")
    conn = duckdb.connect(str(paths.ohlcv_db_path))
    conn.execute(
        "CREATE TABLE _catalog (symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, validation_status VARCHAR, adjustment_factor DOUBLE)"
    )
    conn.execute("CREATE TABLE _catalog_quarantine (symbol_id VARCHAR, exchange VARCHAR, trade_date DATE, status VARCHAR)")
    conn.execute("CREATE TABLE universe_index_daily (universe_id VARCHAR, index_type VARCHAR, date DATE, level DOUBLE)")
    conn.close()
    return root, paths.ohlcv_db_path


def _add_bar(db_path: Path, sym: str, day: date, close: float) -> None:
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "INSERT INTO _catalog VALUES (?,'NSE',?,?,?,?,?,'trusted_primary',1.0)",
        [sym, day, close, close + 1, close - 1, close],
    )
    conn.close()


def _run(root: Path, db_path: Path, tmp_path: Path, day: date, sig: list[dict], uni: list[dict], regime: str):
    rdir = tmp_path / f"rank-{day}"
    rdir.mkdir(exist_ok=True)
    pd.DataFrame(sig).to_csv(rdir / "ranked_signals.csv", index=False)
    pd.DataFrame(uni).to_csv(rdir / "ranked_universe.csv", index=False)
    (rdir / "dashboard_payload.json").write_text(json.dumps({
        "summary": {"data_trust_status": "trusted"},
        "market_regime": {"regime": regime},
        "regime_profile": {},
    }))
    ctx = StageContext(
        project_root=root, db_path=db_path, run_id=f"r-{day}", run_date=day.isoformat(),
        stage_name="execute", attempt_number=1, params={"data_domain": "operational"},
        artifacts={"rank": {
            "ranked_signals": StageArtifact.from_file("ranked_signals", rdir / "ranked_signals.csv"),
            "ranked_universe": StageArtifact.from_file("ranked_universe", rdir / "ranked_universe.csv"),
            "dashboard_payload": StageArtifact.from_file("dashboard_payload", rdir / "dashboard_payload.json"),
        }},
    )
    res = ExecuteStage().run(ctx)
    return res, json.loads((ctx.output_dir() / "paper_book.json").read_text())


def _row(sym: str, rank: int, close: float = 100.0, sma200: float = 90.0) -> dict:
    return {
        "symbol_id": sym, "exchange": "NSE", "rank_position": rank, "eligible_rank": True,
        "close": close, "composite_score": 90.0 - rank, "is_stage2_uptrend": True,
        "sector_name": f"SEC{rank}", "atr_14": 4.0, "sma_200": sma200,
    }


def test_execute_uses_ranked_universe_for_held_exits_not_entries(tmp_path: Path) -> None:
    root, db = _world(tmp_path)
    for d in (D1, D2, D2 + timedelta(days=1)):
        for s in ("HELD", "FULL_ONLY"):
            _add_bar(db, s, d, 100.0)
    # D1: only HELD is in ranked_signals; FULL_ONLY is only in ranked_universe.
    _, b1 = _run(root, db, tmp_path, D1, [_row("HELD", 1)], [_row("HELD", 1), _row("FULL_ONLY", 2)], "bull")
    assert [o["symbol"] for o in b1["pending_orders"] if o["side"] == "BUY"] == ["HELD"]
    # D2: HELD fills at open, falls out of shortlist, and closes below sma_200 in ranked_universe.
    _, b2 = _run(
        root, db, tmp_path, D2,
        [_row("FULL_ONLY", 2)],
        [_row("FULL_ONLY", 2), _row("HELD", 25, close=100.0, sma200=120.0)],
        "bull",
    )
    assert [p["symbol"] for p in b2["positions"]] == ["HELD"]
    assert b2["positions"][0]["pending_sell_reason"] == "close_below_200dma"
    sell_syms = [o["symbol"] for o in b2["pending_orders"] if o["side"] == "SELL"]
    assert sell_syms == ["HELD"]


def test_execute_honors_risk_off_zero_positions(tmp_path: Path) -> None:
    root, db = _world(tmp_path)
    _add_bar(db, "AAA", D1, 100.0)
    _, b1 = _run(root, db, tmp_path, D1, [_row("AAA", 1)], [_row("AAA", 1)], "risk_off")
    assert b1["pending_orders"] == []
    assert b1["positions"] == []
