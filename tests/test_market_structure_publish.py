from __future__ import annotations

import sqlite3

import duckdb

from ai_trading_system.domains.publish.channels import market_structure as ms


def test_industry_tab_ranks_top_n_and_lists_universe_members(tmp_path) -> None:
    ohlcv = tmp_path / "ohlcv.duckdb"
    master = tmp_path / "masterdata.db"
    with sqlite3.connect(master) as conn:
        conn.execute("CREATE TABLE symbols (symbol_id TEXT, exchange TEXT, sector TEXT, industry TEXT)")
        conn.executemany(
            "INSERT INTO symbols VALUES (?, 'NSE', ?, 'x')",
            [("AAA", "Gas"), ("BBB", "Gas"), ("OUT", "Gas"), ("CCC", "Food")],
        )
    conn = duckdb.connect(str(ohlcv))
    conn.execute(
        """CREATE TABLE industry_rs_daily (date DATE, industry_group TEXT, system_sector TEXT,
           constituent_count INTEGER, sparse_industry BOOLEAN, industry_rs_final DOUBLE,
           industry_member_rs_breadth DOUBLE, industry_breadth_above_ma DOUBLE,
           industry_vs_sector_rs DOUBLE)"""
    )
    conn.execute(
        """INSERT INTO industry_rs_daily VALUES
           ('2026-05-02', 'Gas', 'Energy', 5, FALSE, 0.9, 0.6, 0.5, 0.01),
           ('2026-05-02', 'Food', 'FMCG', 5, FALSE, 0.4, 0.4, 0.3, 0.02)"""
    )
    conn.execute("CREATE TABLE _universe_membership (rebalance_date DATE, symbol_id TEXT)")
    conn.execute("INSERT INTO _universe_membership VALUES ('2026-05-01','AAA'), ('2026-05-01','BBB'), ('2026-05-01','CCC')")
    conn.execute("CREATE TABLE _catalog (symbol_id TEXT, exchange TEXT, timestamp TIMESTAMP, close DOUBLE, adjusted_close DOUBLE)")
    for symbol, last in (("AAA", 55.0), ("BBB", 45.0), ("OUT", 90.0), ("CCC", 50.0)):
        conn.execute("INSERT INTO _catalog VALUES (?, 'NSE', '2026-05-01', 100, 50), (?, 'NSE', '2026-05-02', ?, NULL)", [symbol, symbol, last])
    conn.close()

    title, [(_, summary), (_, stocks)] = ms.build_industry_tab(ohlcv, master, tmp_path, top_n=1)

    assert "2026-05-02" in title
    assert summary["Industry"].tolist() == ["Gas"]
    assert sorted(stocks["Symbol"]) == ["AAA", "BBB"]  # OUT is not a universe member
    assert stocks.set_index("Symbol").loc["AAA", "1D %"] == 10.0  # adjusted prior close


def test_unbuilt_data_skips_tabs(tmp_path) -> None:
    empty = tmp_path / "ohlcv.duckdb"
    duckdb.connect(str(empty)).close()
    assert ms.build_sector_tab(empty) is None
    assert ms.build_industry_tab(empty, tmp_path / "masterdata.db", tmp_path) is None
    assert ms.build_universe_tab(empty, tmp_path / "fundamentals.duckdb") is None
