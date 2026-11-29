from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from ai_trading_system.domains.publish.sync_freshness import (
    collect_sync_freshness,
    format_sync_freshness_strip,
)


def _setup_repo(tmp_path: Path) -> tuple[Path, Path]:
    repo = tmp_path / "repo"
    (repo / "src" / "ai_trading_system").mkdir(parents=True)
    (repo / "pyproject.toml").write_text("[project]\nname='ai-trading-system'\n", encoding="utf-8")
    data_root = tmp_path / "data"
    (data_root / "fundamentals").mkdir(parents=True)
    (data_root / "stage_store" / "universe_refresh").mkdir(parents=True)
    return repo, data_root


def test_collect_sync_freshness_reads_all_stores(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _setup_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))

    with duckdb.connect(str(data_root / "ohlcv.duckdb")) as conn:
        conn.execute("CREATE TABLE _catalog (symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP)")
        conn.execute("INSERT INTO _catalog VALUES ('RELIANCE', 'NSE', TIMESTAMP '2026-11-27 15:30:00')")
        conn.execute("CREATE TABLE _delivery (symbol_id VARCHAR, exchange VARCHAR, timestamp DATE)")
        conn.execute("INSERT INTO _delivery VALUES ('RELIANCE', 'NSE', DATE '2026-11-27')")

    now_utc = datetime(2026, 11, 27, 13, 30, tzinfo=timezone.utc)  # 19:00 IST
    with sqlite3.connect(data_root / "fundamentals" / "screener_financials.db") as conn:
        conn.execute(
            """
            CREATE TABLE screener_sync_batch (
                sync_batch_id TEXT PRIMARY KEY,
                missing_current_results INTEGER,
                expected_report_date DATE
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE screener_sync_result (
                sync_batch_id TEXT,
                symbol TEXT,
                status TEXT,
                created_at TIMESTAMP
            )
            """
        )
        conn.execute("INSERT INTO screener_sync_batch VALUES ('b1', 1, '2026-09-30')")
        conn.executemany(
            "INSERT INTO screener_sync_result VALUES (?, ?, ?, ?)",
            [
                ("b1", "RELIANCE", "succeeded", (now_utc - timedelta(hours=1)).isoformat()),
                ("b1", "TCS", "succeeded", (now_utc - timedelta(hours=2)).isoformat()),
                ("b1", "INFY", "skipped", (now_utc - timedelta(hours=12)).isoformat()),
            ],
        )

    mi_db = data_root / "market_intel.duckdb"
    with duckdb.connect(str(mi_db)) as conn:
        conn.execute("CREATE TABLE scheduler_state (last_heartbeat TIMESTAMP, last_cycle_at TIMESTAMP)")
        hb = (now_utc - timedelta(hours=2)).replace(tzinfo=None)
        conn.execute("INSERT INTO scheduler_state VALUES (?, ?)", [hb, hb])

    (data_root / "stage_store" / "universe_refresh" / "state.json").write_text(
        json.dumps({"pending": {}, "last_success": "2026-11-16"}), encoding="utf-8"
    )

    metrics = collect_sync_freshness(
        project_root=repo,
        run_date="2026-11-27",
        now=now_utc,
        market_intel_db_path=mi_db,
    )

    assert metrics["ohlcv_label"] == "0d"
    assert metrics["delivery_label"] == "0d"
    assert metrics["screener_synced_today"] == 2
    assert metrics["screener_cooldown"] == 1
    assert metrics["events_label"] == "2h ago"
    assert metrics["universe_label"] == "11d ago"
    assert (
        metrics["strip"]
        == "OHLCV: 0d | Delivery: 0d | Screener Synced Today: 2 (Cooldown: 1) | Events: 2h ago | Universe Refresh: 11d ago"
    )


def test_collect_sync_freshness_handles_missing_stores(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _setup_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))

    metrics = collect_sync_freshness(
        project_root=repo,
        run_date="2026-11-27",
        market_intel_db_path=data_root / "missing_mi.duckdb",
    )
    assert metrics["ohlcv_label"] == "n/a"
    assert metrics["delivery_label"] == "n/a"
    assert metrics["screener_synced_today"] == 0
    assert metrics["screener_cooldown"] == 0
    assert metrics["events_label"] == "missing"
    assert metrics["universe_label"] == "never"
    assert format_sync_freshness_strip(metrics) == metrics["strip"]
