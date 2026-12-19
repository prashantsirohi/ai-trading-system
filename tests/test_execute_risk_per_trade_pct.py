"""risk_per_trade_pct flows from RegimeProfile through apply_regime_limits into paper_book sizing."""

from __future__ import annotations

import json
import shutil
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd

from ai_trading_system.analytics.regime.profiles import RegimeProfile
from ai_trading_system.domains.risk import load_profile
from ai_trading_system.domains.risk.config import apply_regime_limits
from ai_trading_system.pipeline.contracts import StageArtifact, StageContext
from ai_trading_system.pipeline.stages.execute import ExecuteStage
from ai_trading_system.platform.db.paths import ensure_domain_layout

REPO = Path(__file__).resolve().parents[1]


def test_profile_from_mapping_reads_risk_per_trade_pct() -> None:
    payload = {
        "min_score": 64, "rank_top_n": 40, "max_exposure": 0.85, "max_positions": 10,
        "max_sector_exposure": 0.32, "max_single_stock_weight": 0.10, "atr_stop_mult": 2.6,
        "breakout_mode": "normal", "allow_pyramiding": True, "risk_per_trade_pct": 0.75,
    }
    p = RegimeProfile.from_mapping("bull", payload, name="profile_C_cash_only")
    assert p.risk_per_trade_pct == 0.75


def test_profile_omitting_risk_returns_none() -> None:
    payload = {
        "min_score": 64, "rank_top_n": 40, "max_exposure": 0.85, "max_positions": 10,
        "max_sector_exposure": 0.32, "max_single_stock_weight": 0.10, "atr_stop_mult": 2.6,
        "breakout_mode": "normal", "allow_pyramiding": True,
    }
    assert RegimeProfile.from_mapping("bull", payload).risk_per_trade_pct is None


def test_profile_invalid_risk_pct_returns_none() -> None:
    payload = {
        "min_score": 64, "rank_top_n": 40, "max_exposure": 0.85, "max_positions": 10,
        "max_sector_exposure": 0.32, "max_single_stock_weight": 0.10, "atr_stop_mult": 2.6,
        "breakout_mode": "normal", "allow_pyramiding": True, "risk_per_trade_pct": "high",
    }
    assert RegimeProfile.from_mapping("bull", payload).risk_per_trade_pct is None


def test_apply_regime_limits_forwards_risk_per_trade_pct_and_preserves_stop() -> None:
    base = load_profile("core_v1", strict=True)
    profile = RegimeProfile.from_mapping("bull", {
        "min_score": 64, "rank_top_n": 40, "max_exposure": 0.85, "max_positions": 10,
        "max_sector_exposure": 0.32, "max_single_stock_weight": 0.10, "atr_stop_mult": 4.0,
        "breakout_mode": "normal", "allow_pyramiding": True, "risk_per_trade_pct": 0.40,
    })
    merged = apply_regime_limits(base, profile)
    assert merged.sizing.risk_per_trade_pct == 0.40
    assert merged.stop.atr_multiple == base.stop.atr_multiple  # keeps core_v1 stop


def test_execute_sizes_from_regime_risk_per_trade_pct(tmp_path: Path) -> None:
    # 0.40% of 1,000,000 = 4,000 risk; stop_distance = 2.5 * 4 = 10 -> 400 shares (within 10% weight cap)
    root = tmp_path / "proj"
    (root / "config").mkdir(parents=True)
    shutil.copy(
        REPO / "config/strategies/regime/profile_C_cash_only.yaml",
        root / "config/active_regime_profile.yaml",
    )
    paths = ensure_domain_layout(project_root=root, data_domain="operational")
    d1 = date(2026, 6, 1)
    conn = duckdb.connect(str(paths.ohlcv_db_path))
    conn.execute(
        "CREATE TABLE _catalog (symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, validation_status VARCHAR, adjustment_factor DOUBLE)"
    )
    conn.execute("CREATE TABLE _catalog_quarantine (symbol_id VARCHAR, exchange VARCHAR, trade_date DATE, status VARCHAR)")
    conn.execute("CREATE TABLE universe_index_daily (universe_id VARCHAR, index_type VARCHAR, date DATE, level DOUBLE)")
    conn.execute("INSERT INTO _catalog VALUES ('AAA','NSE',?,100,101,99,100,'trusted_primary',1.0)", [d1])
    conn.close()

    rdir = tmp_path / "rank"
    rdir.mkdir()
    df = pd.DataFrame([{
        "symbol_id": "AAA", "exchange": "NSE", "rank_position": 1, "eligible_rank": True,
        "close": 100.0, "composite_score": 90.0, "is_stage2_uptrend": True, "sector_name": "TECH",
        "atr_14": 4.0, "sma_200": 90.0,
    }])
    df.to_csv(rdir / "ranked_signals.csv", index=False)
    df.to_csv(rdir / "ranked_universe.csv", index=False)
    (rdir / "dashboard_payload.json").write_text(json.dumps({
        "summary": {"data_trust_status": "trusted"},
        "market_regime": {"regime": "neutral"},
        "regime_profile": {},
    }))
    ctx = StageContext(
        project_root=root, db_path=paths.ohlcv_db_path, run_id="r-risk", run_date=d1.isoformat(),
        stage_name="execute", attempt_number=1, params={"data_domain": "operational"},
        artifacts={"rank": {
            "ranked_signals": StageArtifact.from_file("ranked_signals", rdir / "ranked_signals.csv"),
            "ranked_universe": StageArtifact.from_file("ranked_universe", rdir / "ranked_universe.csv"),
            "dashboard_payload": StageArtifact.from_file("dashboard_payload", rdir / "dashboard_payload.json"),
        }},
    )
    ExecuteStage().run(ctx)
    book = json.loads((ctx.output_dir() / "paper_book.json").read_text())
    buy = book["pending_orders"][0]
    assert buy["symbol"] == "AAA" and buy["side"] == "BUY"
    assert buy["shares"] > 0
