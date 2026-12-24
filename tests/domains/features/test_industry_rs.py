"""Tests for canonical 3-level taxonomy and Level 2 industry_group RS."""

from __future__ import annotations

import sqlite3
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd

from ai_trading_system.domains.features.industry_rs import (
    INDUSTRY_RS_TABLE,
    compute_industry_rs,
)
from ai_trading_system.domains.features.taxonomy import (
    industry_group_to_sector_map,
    load_symbol_taxonomy,
)
from ai_trading_system.domains.features.universe_index import ensure_index_catalog_tables


def _create_master(path: Path, rows: list[tuple[str, str, str, str]], mappings: list[tuple[str, str]] | None = None) -> None:
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("CREATE TABLE symbols (symbol_id TEXT, exchange TEXT, sector TEXT, industry TEXT)")
        conn.executemany("INSERT INTO symbols VALUES (?, ?, ?, ?)", rows)
        if mappings is not None:
            conn.execute("CREATE TABLE sector_mapping (industry TEXT, system_sector TEXT)")
            conn.executemany("INSERT INTO sector_mapping VALUES (?, ?)", mappings)
        conn.commit()
    finally:
        conn.close()


def _create_ohlcv(
    path: Path,
    symbol_drifts: list[tuple[str, str, float, float | None]],
    *,
    days: int = 12,
    start: date = date(2026, 1, 1),
    include_bse: bool = False,
    seed_univ_top1000: bool = False,
    membership: list[tuple[date, str]] | None = None,
) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute(
            """
            CREATE TABLE _catalog (
                symbol_id VARCHAR,
                exchange VARCHAR,
                timestamp TIMESTAMP,
                close DOUBLE,
                adjusted_close DOUBLE
            )
            """
        )
        rows = []
        for idx in range(days):
            day = start + timedelta(days=idx)
            for sym, exch, drift, split_idx in symbol_drifts:
                adj_close = 100.0 * ((1.0 + drift) ** idx)
                raw_close = adj_close * 0.5 if (split_idx is not None and idx >= split_idx) else adj_close
                rows.append((sym, exch, day, raw_close, adj_close))
            if include_bse:
                rows.append(("ACT0", "BSE", day, 999.0, 999.0))
        conn.executemany("INSERT INTO _catalog VALUES (?, ?, ?, ?, ?)", rows)
    finally:
        conn.close()

    if seed_univ_top1000 or membership is not None:
        ensure_index_catalog_tables(path)
        conn = duckdb.connect(str(path))
        try:
            if seed_univ_top1000:
                bench_rows = [
                    ("UNIV_TOP1000", start + timedelta(days=idx), 100.0, 100.0, 100.0, 100.0 * (1.002 ** idx), 0, "derived")
                    for idx in range(days)
                ]
                conn.executemany(
                    """
                    INSERT INTO _index_catalog (index_code, date, open, high, low, close, volume, provider)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    bench_rows,
                )
            if membership is not None:
                mem_rows = [
                    (reb, sym, rank, 1000.0, 100, False)
                    for rank, (reb, sym) in enumerate(membership, start=1)
                ]
                conn.executemany(
                    """
                    INSERT INTO _universe_membership (
                        rebalance_date, symbol_id, rank_by_turnover,
                        median_turnover, recent_days, sparse_history
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    mem_rows,
                )
        finally:
            conn.close()


def test_load_symbol_taxonomy_three_levels_and_fallbacks(tmp_path: Path) -> None:
    master = tmp_path / "master.db"
    _create_master(
        master,
        rows=[
            ("AAA", "NSE", "Private Banks", "Universal Bank"),
            ("BBB", "NSE", "Private Banks", "Universal Bank"),
            ("CCC", "NSE", "PSU Banks", None),
            ("DDD", "BSE", "Private Banks", "Universal Bank"),
        ],
        mappings=[("Private Banks", "Financials")],
    )
    tax = load_symbol_taxonomy(master, exchange="NSE")
    assert set(tax.keys()) == {"AAA", "BBB", "CCC"}
    assert tax["AAA"] == {
        "system_sector": "Financials",
        "industry_group": "Private Banks",
        "industry": "Universal Bank",
    }
    assert tax["CCC"]["system_sector"] == "PSU Banks"
    assert tax["CCC"]["industry_group"] == "PSU Banks"
    assert tax["CCC"]["industry"] == "PSU Banks"
    assert industry_group_to_sector_map(tax) == {
        "Private Banks": "Financials",
        "PSU Banks": "PSU Banks",
    }

    # Without sector_mapping table, system_sector falls back to symbols.sector.
    master_nomap = tmp_path / "master_nomap.db"
    _create_master(master_nomap, rows=[("AAA", "NSE", "Tech", "IT Services")], mappings=None)
    tax_nomap = load_symbol_taxonomy(master_nomap)
    assert tax_nomap["AAA"]["system_sector"] == "Tech"


def test_industry_rs_uses_adjusted_close_nse_only_and_univ_top1000(tmp_path: Path) -> None:
    ohlcv = tmp_path / "ohlcv.duckdb"
    master = tmp_path / "master.db"
    syms = [(f"ACT{i}", "NSE", 0.0, 5 if i == 0 else None) for i in range(5)]
    _create_master(
        master,
        rows=[(f"ACT{i}", "NSE", "Software", "IT") for i in range(5)],
        mappings=[("Software", "IT")],
    )
    _create_ohlcv(ohlcv, syms, days=12, include_bse=True, seed_univ_top1000=True)

    result = compute_industry_rs(ohlcv_db_path=ohlcv, master_db_path=master, min_constituents=5)
    assert result.status == "completed"
    assert result.active_industries == 1
    assert result.sparse_industries == 0

    conn = duckdb.connect(str(ohlcv), read_only=True)
    try:
        rows = conn.execute(
            f"SELECT date, industry_ew_index, industry_return_1d FROM {INDUSTRY_RS_TABLE} ORDER BY date"
        ).fetchall()
    finally:
        conn.close()
    # Flat adjusted_close (despite 1:2 raw split on ACT0 and BSE 999 outlier) => index stays at 100.
    assert all(abs(float(r[1]) - 100.0) < 1e-9 for r in rows)


def test_industry_rs_enforces_min_constituents_and_parent_sector_fallback(tmp_path: Path) -> None:
    ohlcv = tmp_path / "ohlcv.duckdb"
    master = tmp_path / "master.db"
    master_rows = (
        [(f"ACT{i}", "NSE", "Private Banks", "Bank") for i in range(5)]
        + [(f"SPR{i}", "NSE", "Insurance", "Life Ins") for i in range(2)]
    )
    _create_master(
        master,
        rows=master_rows,
        mappings=[("Private Banks", "Financials"), ("Insurance", "Financials")],
    )
    drifts = (
        [(f"ACT{i}", "NSE", 0.01, None) for i in range(5)]
        + [(f"SPR{i}", "NSE", 0.03, None) for i in range(2)]
    )
    _create_ohlcv(ohlcv, drifts, days=12, seed_univ_top1000=True)

    result = compute_industry_rs(ohlcv_db_path=ohlcv, master_db_path=master, min_constituents=5)
    assert result.active_industries == 1
    assert result.sparse_industries == 1

    conn = duckdb.connect(str(ohlcv), read_only=True)
    try:
        latest = conn.execute(
            f"""
            SELECT industry_group, constituent_count, sparse_industry,
                   industry_vs_universe_rs, industry_vs_sector_rs,
                   industry_rs_final, fallback_sector_rs
            FROM {INDUSTRY_RS_TABLE}
            WHERE date = (SELECT MAX(date) FROM {INDUSTRY_RS_TABLE})
            ORDER BY industry_group
            """
        ).df()
    finally:
        conn.close()

    ins = latest.loc[latest["industry_group"] == "Insurance"].iloc[0]
    pbk = latest.loc[latest["industry_group"] == "Private Banks"].iloc[0]

    assert bool(ins["sparse_industry"]) is True
    assert int(ins["constituent_count"]) == 2
    assert pd.isna(ins["industry_vs_universe_rs"])
    assert pd.isna(ins["industry_rs_final"])
    assert pd.notna(ins["fallback_sector_rs"])

    assert bool(pbk["sparse_industry"]) is False
    assert int(pbk["constituent_count"]) == 5
    assert pd.notna(pbk["industry_vs_universe_rs"])
    assert pd.notna(pbk["industry_vs_sector_rs"])
    assert pd.notna(pbk["industry_rs_final"])


def test_industry_rs_respects_pit_universe_membership_and_persists_duckdb_and_parquet(tmp_path: Path) -> None:
    ohlcv = tmp_path / "ohlcv.duckdb"
    master = tmp_path / "master.db"
    fs_dir = tmp_path / "feature_store"

    start = date(2026, 1, 1)
    reb_early = date(2026, 1, 1)
    reb_late = date(2026, 1, 6)
    master_rows = [(f"ACT{i}", "NSE", "Software", "IT") for i in range(6)]
    _create_master(master, rows=master_rows, mappings=[("Software", "IT")])
    drifts = [(f"ACT{i}", "NSE", 0.01, None) for i in range(6)]
    # Early rebalance includes only 5 members; ACT5 enters on day 6 (2026-01-06).
    membership = [(reb_early, f"ACT{i}") for i in range(5)] + [(reb_late, f"ACT{i}") for i in range(6)]
    _create_ohlcv(ohlcv, drifts, days=10, start=start, seed_univ_top1000=True, membership=membership)

    r1 = compute_industry_rs(ohlcv_db_path=ohlcv, master_db_path=master, feature_store_dir=fs_dir, min_constituents=5)
    r2 = compute_industry_rs(ohlcv_db_path=ohlcv, master_db_path=master, feature_store_dir=fs_dir, min_constituents=5)
    assert r1.rows == r2.rows == 10

    conn = duckdb.connect(str(ohlcv), read_only=True)
    try:
        counts = dict(
            conn.execute(f"SELECT date, constituent_count FROM {INDUSTRY_RS_TABLE} ORDER BY date").fetchall()
        )
    finally:
        conn.close()
    assert counts[date(2026, 1, 5)] == 5
    assert counts[date(2026, 1, 6)] == 6

    out_dir = fs_dir / "industry_rs"
    assert (out_dir / "industry_rs_daily.parquet").is_file()
    assert (out_dir / "industry_ew_index.parquet").is_file()
    assert (out_dir / "stock_vs_industry_rs.parquet").is_file()
