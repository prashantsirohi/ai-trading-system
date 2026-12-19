"""Raw-regime disagreement override in the new ExecuteStage."""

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


def _setup(tmp_path: Path, *, regime: str, disagreement: dict, params: dict) -> tuple[StageContext, Path]:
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
    conn.execute("INSERT INTO _catalog VALUES ('AAA','NSE',?,100,101,99,100,'trusted_primary',1.0)", [D1])
    conn.execute("INSERT INTO _catalog VALUES ('AAA','NSE',?,100,101,99,100,'trusted_primary',1.0)", [D2])
    conn.close()

    rank_dir = tmp_path / "rank"
    rank_dir.mkdir()
    df = pd.DataFrame([
        {"symbol_id": "AAA", "exchange": "NSE", "rank_position": 1, "eligible_rank": True,
         "close": 100.0, "composite_score": 90.0, "is_stage2_uptrend": True, "sector_name": "TECH",
         "atr_14": 4.0, "sma_200": 90.0}
    ])
    df.to_csv(rank_dir / "ranked_signals.csv", index=False)
    df.to_csv(rank_dir / "ranked_universe.csv", index=False)
    (rank_dir / "dashboard_payload.json").write_text(json.dumps({
        "summary": {"data_trust_status": "trusted"},
        "market_regime": {"regime": regime, "raw_regime": disagreement.get("raw", regime)},
        "market_regime_disagreement": disagreement,
        "regime_profile": {},
    }))
    ctx = StageContext(
        project_root=root,
        db_path=paths.ohlcv_db_path,
        run_id="r-override",
        run_date=D1.isoformat(),
        stage_name="execute",
        attempt_number=1,
        params={"data_domain": "operational", **params},
        artifacts={"rank": {
            "ranked_signals": StageArtifact.from_file("ranked_signals", rank_dir / "ranked_signals.csv"),
            "ranked_universe": StageArtifact.from_file("ranked_universe", rank_dir / "ranked_universe.csv"),
            "dashboard_payload": StageArtifact.from_file("dashboard_payload", rank_dir / "dashboard_payload.json"),
        }},
    )
    return ctx, ctx.output_dir() / "paper_book.json"


def test_override_off_by_default_allows_entries(tmp_path: Path) -> None:
    ctx, book_path = _setup(
        tmp_path,
        regime="bull",
        disagreement={"present": True, "dangerous": True, "confirmed": "bull", "raw": "risk_off"},
        params={},
    )
    result = ExecuteStage().run(ctx)
    book = json.loads(book_path.read_text())
    assert result.metadata["entries_allowed"] is True
    assert result.metadata["entries_blocked_reason"] is None
    assert [o["symbol"] for o in book["pending_orders"] if o["side"] == "BUY"] == ["AAA"]


def test_override_on_blocks_entries_when_dangerous(tmp_path: Path) -> None:
    ctx, book_path = _setup(
        tmp_path,
        regime="bull",
        disagreement={"present": True, "dangerous": True, "confirmed": "bull", "raw": "risk_off"},
        params={"execution_raw_regime_overrides_on_disagreement": True},
    )
    result = ExecuteStage().run(ctx)
    book = json.loads(book_path.read_text())
    assert result.metadata["entries_allowed"] is False
    assert result.metadata["entries_blocked_reason"] == "raw_regime_override"
    assert book["pending_orders"] == []


def test_override_on_is_noop_when_not_dangerous(tmp_path: Path) -> None:
    ctx, _ = _setup(
        tmp_path,
        regime="bull",
        disagreement={"present": True, "dangerous": False, "confirmed": "bull", "raw": "neutral"},
        params={"execution_raw_regime_overrides_on_disagreement": True},
    )
    result = ExecuteStage().run(ctx)
    assert result.metadata["entries_allowed"] is True


def test_override_on_is_noop_when_no_disagreement(tmp_path: Path) -> None:
    ctx, _ = _setup(
        tmp_path,
        regime="bull",
        disagreement={},
        params={"execution_raw_regime_overrides_on_disagreement": True},
    )
    result = ExecuteStage().run(ctx)
    assert result.metadata["entries_allowed"] is True
