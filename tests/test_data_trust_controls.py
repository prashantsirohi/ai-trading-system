from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd

from ai_trading_system.analytics.registry import RegistryStore
from ai_trading_system.pipeline.contracts import StageArtifact, StageContext
from ai_trading_system.pipeline.stages.execute import ExecuteStage
from ai_trading_system.pipeline.stages.publish import PublishStage


def _seed_empty_ohlcv(db_path: Path, day: str) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE _catalog (symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, validation_status VARCHAR, adjustment_factor DOUBLE)"
    )
    conn.execute("CREATE TABLE _catalog_quarantine (symbol_id VARCHAR, exchange VARCHAR, trade_date DATE, status VARCHAR)")
    conn.execute("CREATE TABLE universe_index_daily (universe_id VARCHAR, index_type VARCHAR, date DATE, level DOUBLE)")
    conn.execute("INSERT INTO _catalog VALUES ('AAA','NSE',?,100,101,99,100,'trusted_primary',1.0)", [date.fromisoformat(day)])
    conn.close()


def test_execute_stage_blocks_entries_when_rank_payload_is_blocked(tmp_path: Path) -> None:
    registry = RegistryStore(tmp_path)
    db_path = tmp_path / "data" / "operational" / "ohlcv.duckdb"
    _seed_empty_ohlcv(db_path, "2026-04-08")
    context = StageContext(
        project_root=tmp_path,
        db_path=db_path,
        run_id="pipeline-2026-04-08-trust",
        run_date="2026-04-08",
        stage_name="execute",
        attempt_number=1,
        registry=registry,
        params={"data_domain": "operational"},
    )
    rank_dir = tmp_path / "data" / "operational" / "pipeline_runs" / context.run_id / "rank" / "attempt_1"
    rank_dir.mkdir(parents=True, exist_ok=True)

    ranked_path = rank_dir / "ranked_signals.csv"
    pd.DataFrame([{"symbol_id": "AAA", "exchange": "NSE", "rank_position": 1, "close": 100.0,
                   "composite_score": 90.0, "is_stage2_uptrend": True, "atr_14": 4.0, "sma_200": 90.0}]).to_csv(ranked_path, index=False)
    dashboard_path = rank_dir / "dashboard_payload.json"
    dashboard_path.write_text(
        json.dumps(
            {
                "summary": {
                    "data_trust_status": "blocked",
                    "run_date": context.run_date,
                }
            }
        ),
        encoding="utf-8",
    )
    context.artifacts = {
        "rank": {
            "ranked_signals": StageArtifact.from_file("ranked_signals", ranked_path, row_count=1, attempt_number=1),
            "dashboard_payload": StageArtifact.from_file("dashboard_payload", dashboard_path, row_count=1, attempt_number=1),
        }
    }

    result = ExecuteStage().run(context)
    assert result.metadata["entries_allowed"] is False
    assert result.metadata["entries_blocked_reason"] == "data_trust_blocked"
    book = json.loads((context.output_dir() / "paper_book.json").read_text())
    assert book["pending_orders"] == []


def test_execute_stage_blocks_degraded_trust_when_strict_mode_enabled(tmp_path: Path) -> None:
    registry = RegistryStore(tmp_path)
    db_path = tmp_path / "data" / "operational" / "ohlcv.duckdb"
    _seed_empty_ohlcv(db_path, "2026-04-08")
    context = StageContext(
        project_root=tmp_path,
        db_path=db_path,
        run_id="pipeline-2026-04-08-trust-strict",
        run_date="2026-04-08",
        stage_name="execute",
        attempt_number=1,
        registry=registry,
        params={"data_domain": "operational", "block_degraded_execution": True},
    )
    rank_dir = tmp_path / "data" / "operational" / "pipeline_runs" / context.run_id / "rank" / "attempt_1"
    rank_dir.mkdir(parents=True, exist_ok=True)

    ranked_path = rank_dir / "ranked_signals.csv"
    pd.DataFrame([{"symbol_id": "AAA", "exchange": "NSE", "rank_position": 1, "close": 100.0,
                   "composite_score": 90.0, "is_stage2_uptrend": True, "atr_14": 4.0, "sma_200": 90.0}]).to_csv(ranked_path, index=False)
    dashboard_path = rank_dir / "dashboard_payload.json"
    dashboard_path.write_text(
        json.dumps(
            {
                "summary": {
                    "data_trust_status": "degraded",
                    "run_date": context.run_date,
                }
            }
        ),
        encoding="utf-8",
    )
    context.artifacts = {
        "rank": {
            "ranked_signals": StageArtifact.from_file("ranked_signals", ranked_path, row_count=1, attempt_number=1),
            "dashboard_payload": StageArtifact.from_file("dashboard_payload", dashboard_path, row_count=1, attempt_number=1),
        }
    }

    result = ExecuteStage().run(context)
    assert result.metadata["entries_allowed"] is False
    assert result.metadata["entries_blocked_reason"] == "data_trust_degraded"
    book = json.loads((context.output_dir() / "paper_book.json").read_text())
    assert book["pending_orders"] == []


def test_publish_tearsheet_includes_trust_banner(tmp_path: Path) -> None:
    registry = RegistryStore(tmp_path)
    context = StageContext(
        project_root=tmp_path,
        db_path=tmp_path / "data" / "operational" / "ohlcv.duckdb",
        run_id="pipeline-2026-04-08-publish",
        run_date="2026-04-08",
        stage_name="publish",
        attempt_number=1,
        registry=registry,
        params={"data_domain": "operational"},
    )
    stage = PublishStage()
    message = stage._build_telegram_tearsheet(
        context,
        {
            "dashboard_payload": {
                "summary": {
                    "run_date": context.run_date,
                    "data_trust_status": "degraded",
                    "latest_trade_date": "2026-04-08",
                    "latest_validated_date": "2026-04-07",
                },
                "data_trust": {
                    "status": "degraded",
                    "latest_trade_date": "2026-04-08",
                    "latest_validated_date": "2026-04-07",
                    "active_quarantined_dates": ["2026-04-06"],
                    "fallback_ratio_latest": 0.12,
                },
            },
            "ranked_signals": pd.DataFrame([{"symbol_id": "AAA", "sector": "Tech", "composite_score": 90.0, "close": 100.0, "rel_strength_score": 88.0}]),
            "breakout_scan": pd.DataFrame(),
            "sector_dashboard": pd.DataFrame([{"Sector": "Tech", "RS": 0.9, "Momentum": 0.2, "Quadrant": "Leading", "RS_rank": 1}]),
        },
    )

    assert "Data trust: <b>degraded</b>" in message
    assert "Latest trade: <b>2026-04-08</b>" in message
    assert "Latest validated: <b>2026-04-07</b>" in message
    assert "Trust notes: Quarantined: 2026-04-06 | Fallback ratio: 12.0%" in message
