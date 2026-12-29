from __future__ import annotations

import sqlite3
from types import SimpleNamespace

import duckdb
import pandas as pd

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
    assert ms.build_sector_tab(empty, tmp_path / "masterdata.db") is None
    assert ms.build_industry_tab(empty, tmp_path / "masterdata.db", tmp_path) is None
    assert ms.build_universe_tab(empty, tmp_path / "fundamentals.duckdb") is None


def test_sector_tab_carries_rotation_and_chart_replaces_the_old_one(tmp_path, monkeypatch) -> None:
    ohlcv = tmp_path / "ohlcv.duckdb"
    conn = duckdb.connect(str(ohlcv))
    conn.execute(
        """CREATE TABLE sector_valuation_daily (universe_id TEXT, sector_name TEXT, date DATE,
           constituent_count INTEGER, total_market_cap_cr DOUBLE, total_ttm_profit_cr DOUBLE, pe_ttm DOUBLE,
           pe_median DOUBLE, loss_mcap_pct DOUBLE, quality_flag TEXT)"""
    )
    conn.execute(
        "INSERT INTO sector_valuation_daily VALUES ('UNIV_TOP1000_MCAP','Gas','2026-05-02',2,100,5,20,18,0,'OK')"
    )
    conn.close()
    monkeypatch.setattr(ms, "compute_latest_sector_rotation", lambda **_: pd.DataFrame({
        "rotation_group_name": ["Gas", "Tobacco"], "quadrant": ["Leading", "Lagging"],
        "rs_ratio": [104.0, 90.0], "rs_momentum": [101.0, 95.0], "alpha_20d": [0.02, -0.05],
    }))

    title, sections = ms.build_sector_tab(ohlcv, tmp_path / "masterdata.db")
    frame = sections[0][1].set_index("Sector")

    assert [name for name, _ in sections] == ["SECTOR VALUATION AND STRENGTH", "QUADRANT GUIDE"]
    assert frame.loc["Gas", "Quadrant"] == "Leading" and frame.loc["Gas", "Alpha 20D %"] == 2.0
    assert frame.loc["Tobacco", "Quadrant"] == "Lagging"  # known to rotation only, not dropped

    sent: list[dict] = []
    manager = SimpleNamespace(
        get_worksheet=lambda name: SimpleNamespace(id=7, row_count=10, col_count=20, resize=lambda **_: None),
        _execute_with_backoff=lambda call, is_write: call(),
        fetch_sheet_metadata=lambda: {"sheets": [{"properties": {"sheetId": 7}, "charts": [{"chartId": 3}]}]},
        batch_update=lambda body: sent.extend(body["requests"]),
    )
    ms._add_rotation_chart(manager, title, sections)

    assert sent[0] == {"deleteEmbeddedObject": {"objectId": 3}}
    spec = sent[1]["addChart"]["chart"]["spec"]["basicChart"]
    x = spec["domains"][0]["domain"]["sourceRange"]["sources"][0]
    grid = ms.build_grid(title, sections)[0]
    assert grid[x["startRowIndex"]][x["startColumnIndex"]] == "RS Ratio"
    assert x["endRowIndex"] - x["startRowIndex"] == 3  # header + two sectors
