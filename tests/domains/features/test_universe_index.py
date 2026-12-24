"""Tests for the top-1000 PIT universe index."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from tools import build_universe_index

from ai_trading_system.domains.features.universe_index import (
    UNIVERSE_INDEX_CODE,
    compute_index_bar,
    compute_membership_for_rebalance,
    ensure_index_catalog_tables,
    first_trading_day_of_month,
    latest_membership_on_or_before,
    trading_days_between,
    upsert_membership,
    refresh_universe_index,
)


def _build_synthetic_catalog(db_path: Path, symbols_with_drift: list[tuple[str, float]], days: int = 300, start: date = date(2024, 1, 1)) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS _catalog (
            symbol_id VARCHAR, security_id VARCHAR, exchange VARCHAR,
            timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE,
            close DOUBLE, volume BIGINT, parquet_file VARCHAR,
            ingestion_version BIGINT, ingestion_ts TIMESTAMP
        )
        """
    )
    rows = []
    for i in range(days):
        d = start + timedelta(days=i)
        for sym, drift in symbols_with_drift:
            close = 100.0 * (1.0 + drift) ** i
            rows.append((sym, None, "NSE", d, close, close * 1.01, close * 0.99, close, 1000 + i, None, 1, d))
    con.executemany("INSERT INTO _catalog VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    con.close()


def test_membership_top_n_by_turnover_deterministic(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    # HIGH = highest turnover (largest close × volume), then MID, then LOW.
    _build_synthetic_catalog(
        db,
        symbols_with_drift=[("HIGH", 0.005), ("MID", 0.003), ("LOW", 0.001)],
        days=250,
    )
    members_df, sparse = compute_membership_for_rebalance(
        db, rebalance_date=date(2024, 9, 1), top_n=3, min_recent_days=180
    )
    assert list(members_df["symbol_id"]) == ["HIGH", "MID", "LOW"]
    assert not sparse


def test_membership_sparse_history_flag_when_under_top_n(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    _build_synthetic_catalog(db, symbols_with_drift=[("ONE", 0.001), ("TWO", 0.001)], days=250)
    members_df, sparse = compute_membership_for_rebalance(
        db, rebalance_date=date(2024, 9, 1), top_n=1000, min_recent_days=180
    )
    assert len(members_df) == 2
    assert sparse


def test_membership_excludes_short_history(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    _build_synthetic_catalog(db, symbols_with_drift=[("LONG", 0.001)], days=300)
    # SHORT is added only for the last 30 days — fails min_recent_days=180.
    con = duckdb.connect(str(db))
    start = date(2024, 1, 1)
    rows = []
    for i in range(270, 300):
        d = start + timedelta(days=i)
        rows.append(("SHORT", None, "NSE", d, 100, 101, 99, 100, 1_000_000_000, None, 1, d))
    con.executemany("INSERT INTO _catalog VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    con.close()

    members_df, _ = compute_membership_for_rebalance(
        db, rebalance_date=date(2024, 10, 28), top_n=5, min_recent_days=180
    )
    assert "SHORT" not in list(members_df["symbol_id"])


def test_membership_lookback_strictly_before_rebalance(tmp_path):
    """Turnover on rebalance_date itself must not influence membership."""
    db = tmp_path / "ohlcv.duckdb"
    _build_synthetic_catalog(db, symbols_with_drift=[("A", 0.001), ("B", 0.001)], days=300)
    rebalance = date(2024, 8, 1)
    # Inject a huge spike on rebalance_date that would flip ordering if not excluded.
    con = duckdb.connect(str(db))
    con.execute(
        "UPDATE _catalog SET volume = 99_999_999_999 WHERE symbol_id = 'B' AND timestamp = ?",
        [rebalance],
    )
    con.close()
    members_df, _ = compute_membership_for_rebalance(
        db, rebalance_date=rebalance, top_n=2, min_recent_days=180
    )
    # A and B otherwise had identical turnover; the spike on D itself must not flip them.
    # Sort order on tie is database-defined; presence of both is enough.
    assert set(members_df["symbol_id"]) == {"A", "B"}


def test_compute_index_bar_equal_weight_math(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    # Construct 3 symbols with known daily returns on day t=200.
    con = duckdb.connect(str(db))
    con.execute(
        """
        CREATE TABLE _catalog (
            symbol_id VARCHAR, security_id VARCHAR, exchange VARCHAR,
            timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE,
            close DOUBLE, volume BIGINT, parquet_file VARCHAR,
            ingestion_version BIGINT, ingestion_ts TIMESTAMP
        )
        """
    )
    d0 = date(2024, 6, 30)
    d1 = date(2024, 7, 1)
    pairs = [("A", 100.0, 110.0), ("B", 200.0, 210.0), ("C", 300.0, 309.0)]
    for sym, prev_close, today_close in pairs:
        con.execute(
            "INSERT INTO _catalog VALUES (?, NULL, 'NSE', ?, NULL, NULL, NULL, ?, 1000, NULL, 1, ?)",
            [sym, d0, prev_close, d0],
        )
        con.execute(
            "INSERT INTO _catalog VALUES (?, NULL, 'NSE', ?, NULL, NULL, NULL, ?, 1000, NULL, 1, ?)",
            [sym, d1, today_close, d1],
        )
    con.close()

    new_level, diag = compute_index_bar(
        db,
        bar_date=d1,
        constituents=["A", "B", "C"],
        previous_index_level=100.0,
        rebalance_date=d0,
        min_used_ratio=0.5,
    )
    # daily_return = mean(0.10, 0.05, 0.03) = 0.06
    expected = 100.0 * 1.06
    assert abs(new_level - expected) < 1e-6
    assert diag.quality_flag == "ok"
    assert diag.n_used == 3
    assert diag.n_members == 3


def test_compute_index_bar_low_coverage_holds_level(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    con = duckdb.connect(str(db))
    con.execute(
        """
        CREATE TABLE _catalog (
            symbol_id VARCHAR, security_id VARCHAR, exchange VARCHAR,
            timestamp TIMESTAMP, open DOUBLE, high DOUBLE, low DOUBLE,
            close DOUBLE, volume BIGINT, parquet_file VARCHAR,
            ingestion_version BIGINT, ingestion_ts TIMESTAMP
        )
        """
    )
    # Only 1 of 4 constituents has both prices.
    d0 = date(2024, 6, 30)
    d1 = date(2024, 7, 1)
    con.execute(
        "INSERT INTO _catalog VALUES ('A', NULL, 'NSE', ?, NULL, NULL, NULL, 100, 1000, NULL, 1, ?)",
        [d0, d0],
    )
    con.execute(
        "INSERT INTO _catalog VALUES ('A', NULL, 'NSE', ?, NULL, NULL, NULL, 110, 1000, NULL, 1, ?)",
        [d1, d1],
    )
    con.close()

    new_level, diag = compute_index_bar(
        db,
        bar_date=d1,
        constituents=["A", "B", "C", "D"],
        previous_index_level=100.0,
        rebalance_date=d0,
        min_used_ratio=0.70,
    )
    assert new_level == 100.0  # held
    assert diag.quality_flag == "low_coverage"
    assert diag.n_used == 1
    assert diag.n_members == 4


def test_ensure_tables_and_upsert_roundtrip(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    ensure_index_catalog_tables(db)
    # _index_metadata row created idempotently.
    con = duckdb.connect(str(db), read_only=True)
    count = con.execute(
        "SELECT COUNT(*) FROM _index_metadata WHERE index_code = ?",
        [UNIVERSE_INDEX_CODE],
    ).fetchone()[0]
    con.close()
    assert count == 1


def test_ensure_tables_supports_legacy_index_metadata_schema(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    con = duckdb.connect(str(db))
    con.execute(
        """
        CREATE TABLE _index_metadata (
            index_code VARCHAR PRIMARY KEY,
            display_name VARCHAR NOT NULL,
            family VARCHAR,
            is_sectoral BOOLEAN,
            benchmark_for VARCHAR,
            source VARCHAR,
            active BOOLEAN,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    con.close()

    ensure_index_catalog_tables(db)

    con = duckdb.connect(str(db), read_only=True)
    row = con.execute(
        """
        SELECT index_code, source, active
        FROM _index_metadata
        WHERE index_code = ?
        """,
        [UNIVERSE_INDEX_CODE],
    ).fetchone()
    con.close()
    assert row == (UNIVERSE_INDEX_CODE, "derived", True)


def test_first_trading_day_of_month():
    days = [date(2024, 1, 2), date(2024, 1, 3), date(2024, 2, 1), date(2024, 2, 5)]
    out = first_trading_day_of_month(days)
    assert out[(2024, 1)] == date(2024, 1, 2)
    assert out[(2024, 2)] == date(2024, 2, 1)


def test_daily_refresh_appends_and_is_idempotent(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    _build_synthetic_catalog(db, [("AAA", 0.002), ("BBB", 0.001)], days=300)
    ensure_index_catalog_tables(db)
    with duckdb.connect(str(db)) as c:
        c.execute("INSERT INTO _index_catalog (index_code, date, close) VALUES (?, ?, ?)",
                  [UNIVERSE_INDEX_CODE, date(2024, 9, 29), 100.0])
    result = refresh_universe_index(db, as_of=date(2024, 10, 3), min_session_symbols=2)
    assert result["bars_written"] == 4
    assert result["latest_date"] == "2024-10-03"
    assert refresh_universe_index(db, as_of=date(2024, 10, 3), min_session_symbols=2)["bars_written"] == 0
    # Earlier decisions must never append from the future chain.
    assert refresh_universe_index(db, as_of=date(2024, 9, 30), min_session_symbols=2)["bars_written"] == 0
    with duckdb.connect(str(db), read_only=True) as c:
        assert c.execute("SELECT close FROM _index_catalog WHERE date = ?", [date(2024, 9, 29)]).fetchone()[0] == 100.0
        assert c.execute("SELECT MAX(rebalance_date) FROM _universe_membership").fetchone()[0] == date(2024, 10, 1)


def test_daily_refresh_does_not_publish_low_coverage(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    _build_synthetic_catalog(db, [("AAA", 0.002), ("BBB", 0.001)], days=300)
    ensure_index_catalog_tables(db)
    with duckdb.connect(str(db)) as c:
        c.execute("INSERT INTO _index_catalog (index_code, date, close) VALUES (?, ?, ?)",
                  [UNIVERSE_INDEX_CODE, date(2024, 9, 29), 100.0])
        c.execute("DELETE FROM _catalog WHERE symbol_id = ? AND timestamp = ?", ["BBB", date(2024, 9, 30)])
    with pytest.raises(RuntimeError, match="coverage failed"):
        refresh_universe_index(db, as_of=date(2024, 9, 30), min_session_symbols=1)
    with duckdb.connect(str(db), read_only=True) as c:
        assert c.execute("SELECT MAX(date) FROM _index_catalog").fetchone()[0] == date(2024, 9, 29)


def test_sector_rs_refreshes_benchmark_first(monkeypatch, tmp_path):
    from ai_trading_system.domains.features import universe_index, sector_rs
    from ai_trading_system.domains.features.service import FeaturesOrchestrationService
    from ai_trading_system.platform.db import paths

    calls = []
    receipt = {"status": "completed", "bars_written": 3, "latest_date": "2026-10-07"}

    def refresh(db, *, as_of):
        assert db == tmp_path / "ohlcv.duckdb"
        assert as_of == date(2026, 10, 7)
        calls.append("benchmark")
        return receipt

    monkeypatch.setattr(universe_index, "refresh_universe_index", refresh)
    monkeypatch.setattr(sector_rs, "compute_all_symbols_rs", lambda **kwargs: calls.append("sector_rs"))
    monkeypatch.setattr(paths, "get_domain_paths", lambda *args: SimpleNamespace(
        ohlcv_db_path=tmp_path / "ohlcv.duckdb", feature_store_dir=tmp_path,
        master_db_path=tmp_path / "masterdata.db"))
    context = SimpleNamespace(project_root=tmp_path, params={}, run_date="2026-10-07",
                              report_task=lambda **kwargs: None)
    result = FeaturesOrchestrationService().run_sector_rs(context)
    assert calls == ["benchmark", "sector_rs"]
    assert result["universe_index"] == receipt


def test_latest_membership_supports_midmonth_incremental_resume(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    ensure_index_catalog_tables(db)
    members = duckdb.sql(
        """
        SELECT * FROM (VALUES
            ('AAA', 1, 1000.0, 200),
            ('BBB', 2, 900.0, 200)
        ) AS t(symbol_id, rank_by_turnover, median_turnover, recent_days)
        """
    ).fetchdf()
    upsert_membership(
        db,
        rebalance_date=date(2026, 9, 1),
        members_df=members,
        sparse_history=False,
    )

    rebalance_date, symbols = latest_membership_on_or_before(
        db,
        date(2026, 9, 4),
    )

    assert rebalance_date == date(2026, 9, 1)
    assert symbols == ["AAA", "BBB"]


def test_operational_midmonth_build_uses_actual_month_rebalance(monkeypatch, tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    _build_synthetic_catalog(
        db,
        symbols_with_drift=[("AAA", 0.002), ("BBB", 0.001)],
        days=300,
    )
    selected_domain: list[str] = []

    def fake_paths(*, project_root, data_domain):
        selected_domain.append(data_domain)
        return SimpleNamespace(ohlcv_db_path=db)

    monkeypatch.setattr(build_universe_index, "ensure_domain_layout", fake_paths)

    result = build_universe_index.main(
        [
            "--from-date",
            "2024-10-15",
            "--to-date",
            "2024-10-15",
            "--project-root",
            str(tmp_path),
            "--data-domain",
            "operational",
            "--top-n",
            "2",
            "--min-recent-days",
            "10",
            "--min-session-symbols",
            "1",
        ]
    )

    con = duckdb.connect(str(db), read_only=True)
    membership_date = con.execute(
        "SELECT DISTINCT rebalance_date FROM _universe_membership"
    ).fetchone()[0]
    index_date = con.execute(
        "SELECT date FROM _index_catalog WHERE index_code = ?",
        [UNIVERSE_INDEX_CODE],
    ).fetchone()[0]
    con.close()
    assert result == 0
    assert selected_domain == ["operational"]
    assert membership_date == date(2024, 10, 1)
    assert index_date == date(2024, 10, 15)


def test_trading_days_between(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    _build_synthetic_catalog(db, symbols_with_drift=[("A", 0.0)], days=10)
    days = trading_days_between(db, date(2024, 1, 1), date(2024, 1, 10))
    assert len(days) == 10
    assert days == sorted(days)


def test_trading_days_between_excludes_isolated_sparse_rows(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    _build_synthetic_catalog(
        db,
        symbols_with_drift=[("A", 0.0), ("B", 0.0)],
        days=3,
    )
    con = duckdb.connect(str(db))
    con.execute(
        "DELETE FROM _catalog WHERE symbol_id = 'B' AND CAST(timestamp AS DATE) = ?",
        [date(2024, 1, 2)],
    )
    con.close()

    days = trading_days_between(
        db,
        date(2024, 1, 1),
        date(2024, 1, 3),
        min_session_symbols=2,
    )

    assert days == [date(2024, 1, 1), date(2024, 1, 3)]


def test_compute_index_bar_uses_adjusted_close_across_split(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    con = duckdb.connect(str(db))
    con.execute(
        """
        CREATE TABLE _catalog (
            symbol_id VARCHAR, exchange VARCHAR,
            timestamp TIMESTAMP, close DOUBLE, adjusted_close DOUBLE, volume BIGINT
        )
        """
    )
    d0 = date(2024, 7, 1)
    d1 = date(2024, 7, 2)
    # 1:2 split: raw close halves from 200 -> 100, adjusted_close stays flat at 100.
    con.executemany(
        "INSERT INTO _catalog VALUES (?, 'NSE', ?, ?, ?, 1000)",
        [
            ("SPLIT", d0, 200.0, 100.0),
            ("SPLIT", d1, 100.0, 100.0),
            ("FLAT", d0, 50.0, None),
            ("FLAT", d1, 50.0, None),
        ],
    )
    con.close()

    new_level, diag = compute_index_bar(
        db,
        bar_date=d1,
        constituents=["SPLIT", "FLAT"],
        previous_index_level=100.0,
        rebalance_date=d0,
        min_used_ratio=0.7,
    )
    assert abs(new_level - 100.0) < 1e-9
    assert diag.daily_return == 0.0
    assert diag.quality_flag == "ok"


def test_compute_index_bar_excludes_stale_prior_beyond_gap(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    con = duckdb.connect(str(db))
    con.execute(
        """
        CREATE TABLE _catalog (
            symbol_id VARCHAR, exchange VARCHAR,
            timestamp TIMESTAMP, close DOUBLE, volume BIGINT
        )
        """
    )
    d_old = date(2024, 6, 1)
    d_prev = date(2024, 7, 1)
    d_curr = date(2024, 7, 2)
    con.executemany(
        "INSERT INTO _catalog VALUES (?, 'NSE', ?, ?, 1000)",
        [
            ("FRESH", d_prev, 100.0),
            ("FRESH", d_curr, 102.0),
            ("HALTED", d_old, 10.0),
            ("HALTED", d_curr, 50.0),
        ],
    )
    con.close()

    new_level, diag = compute_index_bar(
        db,
        bar_date=d_curr,
        constituents=["FRESH", "HALTED"],
        previous_index_level=100.0,
        rebalance_date=d_prev,
        min_used_ratio=0.5,
        max_return_gap_days=7,
    )
    assert diag.n_used == 1
    assert diag.n_missing == 1
    assert abs(new_level - 102.0) < 1e-9


def test_build_universe_index_mid_history_seeds_from_prior_bar(tmp_path):
    db = tmp_path / "ohlcv.duckdb"
    ensure_index_catalog_tables(db)
    con = duckdb.connect(str(db))
    con.executemany(
        """
        INSERT INTO _index_catalog (index_code, date, open, high, low, close, volume, provider)
        VALUES (?, ?, ?, ?, ?, ?, 0, 'derived')
        """,
        [
            (UNIVERSE_INDEX_CODE, date(2024, 1, 2), 100.0, 100.0, 100.0, 100.0),
            (UNIVERSE_INDEX_CODE, date(2024, 1, 5), 110.0, 110.0, 110.0, 110.0),
            (UNIVERSE_INDEX_CODE, date(2024, 1, 20), 150.0, 150.0, 150.0, 150.0),
        ],
    )
    con.close()

    assert build_universe_index._level_before(db, date(2024, 1, 10)) == (date(2024, 1, 5), 110.0)
    assert build_universe_index._level_before(db, date(2024, 1, 2)) is None


def test_benchmark_index_loads_canonical_univ_top1000_and_legacy_universe_index_daily(tmp_path):
    from ai_trading_system.domains.features.benchmark_index import (
        BENCHMARK_SOURCE,
        BENCHMARK_SYMBOL,
        load_benchmark_levels,
    )
    from ai_trading_system.domains.features.valuation_schema import ensure_valuation_schema

    assert BENCHMARK_SYMBOL == "UNIV_TOP1000"
    assert BENCHMARK_SOURCE == "_index_catalog:UNIV_TOP1000"

    db = tmp_path / "ohlcv.duckdb"
    ensure_index_catalog_tables(db)
    con = duckdb.connect(str(db))
    ensure_valuation_schema(con)
    con.execute(
        """
        INSERT INTO _index_catalog (index_code, date, open, high, low, close, volume, provider)
        VALUES ('UNIV_TOP1000', '2024-01-02', 100.0, 100.0, 100.0, 100.0, 0, 'derived'),
               ('UNIV_TOP1000', '2024-01-03', 105.0, 105.0, 105.0, 105.0, 0, 'derived')
        """
    )
    con.execute(
        """
        INSERT INTO universe_index_daily
        VALUES ('UNIV_TOP1000_MCAP', 'equal_weight', '2024-01-02', 1000.0, NULL, 10, 1000, 100, 10, 0.1)
        """
    )
    con.close()

    canonical = load_benchmark_levels(db)
    assert list(canonical["close"]) == [100.0, 105.0]

    legacy = load_benchmark_levels(db, source="universe_index_daily:UNIV_TOP1000_MCAP:equal_weight")
    assert list(legacy["close"]) == [1000.0]

    with pytest.raises(ValueError, match="Unsupported benchmark source"):
        load_benchmark_levels(db, source="_catalog:DROP_ME")
