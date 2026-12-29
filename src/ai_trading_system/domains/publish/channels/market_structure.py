"""``07_Sectors``, ``08_Industries_Top15`` and ``10_Universe`` Google Sheet tabs.

Read-only over ``ohlcv.duckdb``, ``fundamentals.duckdb``, ``masterdata.db`` and the
industry RS feature-store Parquet. Observational: does not drive ranking or orders.
A tab whose source data has not been built is skipped, never overwritten empty.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from ai_trading_system.analytics.sector_rotation.compute import compute_latest_sector_rotation
from ai_trading_system.domains.features.taxonomy import load_symbol_taxonomy
from ai_trading_system.domains.features.universe_valuation import with_cycle_fields
from ai_trading_system.domains.publish.channels.google_sheets import OPERATOR_TAB_ORDER
from ai_trading_system.domains.publish.channels.google_sheets_manager import GoogleSheetsManager
from ai_trading_system.platform.db.paths import get_domain_paths
from ai_trading_system.platform.utils.env import load_project_env

SECTOR_SHEET = "07_Sectors"
INDUSTRY_SHEET = "08_Industries_Top15"
UNIVERSE_SHEET = "10_Universe"
TOP_INDUSTRIES = 15
VALUATION_UNIVERSE = "UNIV_TOP1000_MCAP"
RETURN_WINDOWS = {"1D %": 1, "1W %": 5, "1M %": 21, "3M %": 63, "1Y %": 252}
HISTORY_SESSIONS = 60

CHART_ROWS = 24
QUADRANT_GUIDE = pd.DataFrame(
    [
        ("Leading", "Above 100", "Above 100", "Leadership with positive momentum"),
        ("Weakening", "Above 100", "Below 100", "Leadership losing momentum"),
        ("Improving", "Below 100", "Above 100", "Early rotation candidate"),
        ("Lagging", "Below 100", "Below 100", "Avoid until strength improves"),
    ],
    columns=["Quadrant", "Relative Strength", "Momentum", "Operator Read"],
)

Section = tuple[str, pd.DataFrame]


def _query(db_path: Path, sql: str, params: list[Any] | None = None) -> pd.DataFrame:
    """Read-only query; an unbuilt database or table yields an empty frame."""
    if not db_path.exists():
        return pd.DataFrame()
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        return conn.execute(sql, params or []).df()
    except duckdb.CatalogException:
        return pd.DataFrame()
    finally:
        conn.close()


def _returns(levels: pd.Series, windows: dict[str, int] = RETURN_WINDOWS) -> dict[str, float | None]:
    """Percent change over N sessions of an ascending level series."""
    out: dict[str, float | None] = {}
    for label, sessions in windows.items():
        value = None
        if len(levels) > sessions:
            now, then = levels.iloc[-1], levels.iloc[-1 - sessions]
            if pd.notna(now) and pd.notna(then) and then != 0:
                value = round((now / then - 1.0) * 100.0, 2)
        out[label] = value
    return out


def _date(value: Any) -> str:
    return "" if value is None or pd.isna(value) else str(value)[:10]


def _sector_rotation(ohlcv_db: Path, master_db: Path, as_of: Any) -> pd.DataFrame:
    latest = compute_latest_sector_rotation(ohlcv_db_path=ohlcv_db, master_db_path=master_db, run_date=_date(as_of))
    return pd.DataFrame(
        {
            "Sector": latest["rotation_group_name"],
            "Quadrant": latest["quadrant"],
            "RS Ratio": pd.to_numeric(latest["rs_ratio"]).round(2),
            "RS Momentum": pd.to_numeric(latest["rs_momentum"]).round(2),
            "Alpha 20D %": (pd.to_numeric(latest["alpha_20d"]) * 100.0).round(2),
        }
    )


def build_sector_tab(ohlcv_db: Path, master_db: Path) -> tuple[str, list[Section]] | None:
    valuation = _query(
        ohlcv_db,
        "SELECT * FROM sector_valuation_daily WHERE universe_id = ? ORDER BY sector_name, date",
        [VALUATION_UNIVERSE],
    )
    if valuation.empty:
        return None
    as_of = valuation["date"].max()
    cycle = _query(
        ohlcv_db,
        "SELECT * FROM valuation_cycle_features WHERE entity_type = 'sector' AND date = ?",
        [as_of],
    )
    cycle_by_id = {row["entity_id"]: row for row in cycle.to_dict("records")}
    rs = _query(
        ohlcv_db,
        """SELECT system_sector, MAX(fallback_sector_rs) AS rs FROM industry_rs_daily
           WHERE date = (SELECT MAX(date) FROM industry_rs_daily WHERE date <= ?)
           GROUP BY system_sector
           HAVING SUM(constituent_count) > 0""",
        [as_of],
    )
    rs_by_sector = dict(zip(rs.get("system_sector", []), rs.get("rs", [])))

    rows = []
    for sector, history in valuation.groupby("sector_name", sort=True):
        latest = history.iloc[-1].to_dict()
        if latest["date"] != as_of:
            continue
        band = cycle_by_id.get(f"{VALUATION_UNIVERSE}:{sector}", {})
        profit = latest.get("total_ttm_profit_cr")
        levels = history["level_equal_weight"] if "level_equal_weight" in history else pd.Series(dtype=float)
        strength = rs_by_sector.get(sector)
        returns = _returns(levels)
        rows.append(
            {
                "Sector": sector,
                "Sector RS": None if strength is None or pd.isna(strength) else round(strength * 100.0, 1),
                "Stocks": latest.get("constituent_count"),
                "Mcap Cr": round(latest.get("total_market_cap_cr") or 0.0),
                "PE": latest.get("pe_ttm") if profit is not None and profit > 0 else None,
                "PE Median": latest.get("pe_median"),
                "PE 5Y Avg": band.get("pe_avg_5y"),
                "PE 5Y %ile": band.get("pe_pctile_5y"),
                "Zone": band.get("valuation_zone"),
                "Loss Mcap %": (latest.get("loss_mcap_pct") or 0.0) * 100.0,
                "1D %": returns["1D %"],
                "1M %": returns["1M %"],
                "3M %": returns["3M %"],
                "Data Flag": latest.get("quality_flag"),
            }
        )
    frame = pd.DataFrame(rows)
    rotation = _sector_rotation(ohlcv_db, master_db, as_of)
    if not rotation.empty:
        # Outer join: a sector known to only one source still gets a row.
        frame = frame.merge(rotation, on="Sector", how="outer")
        lead = ["Sector", "Sector RS", *rotation.columns[1:]]
        frame = frame[lead + [column for column in frame.columns if column not in lead]]
        frame["Stocks"] = frame["Stocks"].astype("Int64")
    frame = frame.sort_values(["Sector RS", "Mcap Cr"], ascending=False, na_position="last")
    title = f"Sectors — {_date(as_of)} — {VALUATION_UNIVERSE}"
    sections = [("SECTOR VALUATION AND STRENGTH", frame)]
    if not rotation.empty:
        sections.append(("QUADRANT GUIDE", QUADRANT_GUIDE))
    return title, sections


def build_industry_tab(
    ohlcv_db: Path,
    master_db: Path,
    feature_store_dir: Path,
    *,
    top_n: int = TOP_INDUSTRIES,
) -> tuple[str, list[Section]] | None:
    industries = _query(
        ohlcv_db,
        """SELECT * FROM industry_rs_daily
           WHERE date = (SELECT MAX(date) FROM industry_rs_daily)
             AND NOT sparse_industry AND industry_rs_final IS NOT NULL
           ORDER BY industry_rs_final DESC, industry_group LIMIT ?""",
        [top_n],
    )
    if industries.empty:
        return None
    as_of = industries["date"].iloc[0]

    members = _query(
        ohlcv_db,
        """SELECT UPPER(symbol_id) AS symbol FROM _universe_membership
           WHERE rebalance_date = (
               SELECT MAX(rebalance_date) FROM _universe_membership WHERE rebalance_date <= ?)""",
        [as_of],
    )
    taxonomy = load_symbol_taxonomy(master_db, exchange="NSE")
    group_of = {
        symbol: taxonomy[symbol]["industry_group"]
        for symbol in members.get("symbol", [])
        if symbol in taxonomy and taxonomy[symbol]["industry_group"] in set(industries["industry_group"])
    }
    prices = _query(
        ohlcv_db,
        """SELECT UPPER(symbol_id) AS symbol, CAST(timestamp AS DATE) AS date,
                  COALESCE(adjusted_close, close) AS close
           FROM _catalog
           WHERE exchange = 'NSE' AND UPPER(symbol_id) = ANY(?)
             AND CAST(timestamp AS DATE) BETWEEN CAST(? AS DATE) - INTERVAL 500 DAY AND CAST(? AS DATE)
           QUALIFY ROW_NUMBER() OVER (
               PARTITION BY UPPER(symbol_id), CAST(timestamp AS DATE) ORDER BY timestamp DESC) = 1
           ORDER BY symbol, date""",
        [sorted(group_of), as_of, as_of],
    )

    rs_path = feature_store_dir / "industry_rs" / "stock_vs_industry_rs.parquet"
    stock_rs: dict[str, float] = {}
    if rs_path.exists():
        wide = pd.read_parquet(rs_path)
        wide = wide.loc[pd.to_datetime(wide.index) <= pd.Timestamp(as_of)]
        if not wide.empty:
            stock_rs = wide.iloc[-1].dropna().to_dict()

    stocks = []
    for symbol, history in prices.groupby("symbol", sort=True) if not prices.empty else []:
        returns = _returns(history["close"])
        relative = stock_rs.get(symbol)
        stocks.append(
            {
                "Industry": group_of[symbol],
                "Symbol": symbol,
                "Close": round(history["close"].iloc[-1], 2),
                "1D %": returns["1D %"],
                "1M %": returns["1M %"],
                "3M %": returns["3M %"],
                "RS vs Industry": None if relative is None else round(relative * 100.0, 1),
            }
        )

    summary = pd.DataFrame(
        {
            "Rank": range(1, len(industries) + 1),
            "Industry": industries["industry_group"],
            "Sector": industries["system_sector"],
            "RS Score": (industries["industry_rs_final"] * 100.0).round(1),
            "Stocks": industries["constituent_count"],
            "Breadth RS": (industries["industry_member_rs_breadth"] * 100.0).round(1),
            "Breadth MA": (industries["industry_breadth_above_ma"] * 100.0).round(1),
            "vs Sector %": (industries["industry_vs_sector_rs"] * 100.0).round(2),
        }
    )
    detail = pd.DataFrame(stocks)
    if not detail.empty:
        rank_of = dict(zip(summary["Industry"], summary["Rank"]))
        detail.insert(0, "Rank", detail["Industry"].map(rank_of))
        detail = detail.sort_values(
            ["Rank", "RS vs Industry", "3M %"], ascending=[True, False, False], na_position="last"
        )
    title = f"Top {len(summary)} industries by RS — {_date(as_of)}"
    return title, [("INDUSTRY RANKING", summary), ("STOCKS BY INDUSTRY", detail)]


def build_universe_tab(ohlcv_db: Path, fundamentals_db: Path) -> tuple[str, list[Section]] | None:
    index = _query(
        ohlcv_db,
        "SELECT date, close FROM _index_catalog WHERE index_code = 'UNIV_TOP1000' ORDER BY date",
    )
    valuation = _query(
        fundamentals_db,
        "SELECT * FROM universe_valuation_daily ORDER BY universe_id, date",
    )
    if index.empty and valuation.empty:
        return None

    sections: list[Section] = []
    if not index.empty:
        snapshot = {"Index": "UNIV_TOP1000 (equal weight)", "Date": _date(index["date"].iloc[-1]),
                    "Level": round(index["close"].iloc[-1], 2), **_returns(index["close"])}
        sections.append(("UNIVERSE INDEX", pd.DataFrame([snapshot])))
    if not valuation.empty:
        latest = with_cycle_fields(valuation.groupby("universe_id", sort=True).tail(1))
        sections.append(
            (
                "UNIVERSE VALUATION",
                pd.DataFrame(
                    {
                        "Universe": latest["universe_id"],
                        "Date": latest["date"].map(_date),
                        "PE": latest["pe_ttm"],
                        "PE 200DMA": latest.get("pe_200dma"),
                        "PE 5Y Median": latest.get("pe_5y_median"),
                        "PE 5Y %ile": latest.get("pe_percentile_5y"),
                        "Zone": latest.get("valuation_zone"),
                        "Signal": latest.get("cycle_signal"),
                        "Loss Mcap %": latest["loss_mcap_pct"] * 100.0,
                    }
                ),
            )
        )
    if not index.empty:
        history = index.tail(HISTORY_SESSIONS).copy()
        history["Date"] = history["date"].map(_date)
        pe_by_date = {}
        if not valuation.empty:
            own = valuation.loc[valuation["universe_id"] == VALUATION_UNIVERSE]
            pe_by_date = dict(zip(own["date"].map(_date), own["pe_ttm"]))
        history["Level"] = history["close"].round(2)
        history[f"PE ({VALUATION_UNIVERSE})"] = history["Date"].map(pe_by_date)
        sections.append(
            (
                f"LAST {HISTORY_SESSIONS} SESSIONS",
                history[["Date", "Level", f"PE ({VALUATION_UNIVERSE})"]].iloc[::-1],
            )
        )
    dates = [_date(frame["date"].max()) for frame in (index, valuation) if not frame.empty]
    return f"Universe — {max(dates)}", sections


def build_grid(title: str, sections: list[Section]) -> tuple[list[list[Any]], list[int], list[int]]:
    """Stack titled tables into one grid; return it with section and header row indexes."""
    grid: list[list[Any]] = [[title]]
    section_rows: list[int] = []
    header_rows: list[int] = []
    for name, frame in sections:
        grid.append([])
        section_rows.append(len(grid))
        grid.append([name])
        header_rows.append(len(grid))
        grid.append(list(frame.columns))
        for row in frame.astype(object).itertuples(index=False, name=None):
            grid.append([_cell(value) for value in row])
    width = max(len(row) for row in grid)
    return [row + [""] * (width - len(row)) for row in grid], section_rows, header_rows


def _cell(value: Any) -> Any:
    if value is None or pd.isna(value):
        return ""
    if hasattr(value, "item"):
        value = value.item()
    return round(value, 2) if isinstance(value, float) else value


def _publish_tab(manager: GoogleSheetsManager, name: str, title: str, sections: list[Section]) -> int:
    grid, section_rows, header_rows = build_grid(title, sections)
    rows, cols = len(grid) + 10, len(grid[0])
    sheet = manager.get_or_create_sheet(name, rows=rows, cols=cols)
    if sheet is None:
        raise RuntimeError(f"Could not open/create sheet {name}: {manager.last_error}")
    manager._execute_with_backoff(
        lambda: sheet.resize(rows=max(sheet.row_count, rows), cols=max(sheet.col_count, cols)),
        is_write=True,
    )
    manager._execute_with_backoff(lambda: sheet.clear(), is_write=True)
    sheet_id = int(sheet.id)
    # Reset formats before writing: Sheets applies date formats on entry.
    manager.batch_update({"requests": [
        {"repeatCell": {"range": {"sheetId": sheet_id}, "cell": {}, "fields": "userEnteredFormat"}},
    ]})
    manager.update_worksheet_values(sheet, grid, range_name="A1")

    def paint(row: int, color: float) -> dict[str, Any]:
        return {
            "repeatCell": {
                "range": {"sheetId": sheet_id, "startRowIndex": row, "endRowIndex": row + 1,
                          "startColumnIndex": 0, "endColumnIndex": cols},
                "cell": {"userEnteredFormat": {
                    "backgroundColor": {"red": color, "green": color, "blue": color},
                    "textFormat": {"bold": True},
                }},
                "fields": "userEnteredFormat(backgroundColor,textFormat)",
            }
        }

    requests: list[dict[str, Any]] = [
        {"updateSheetProperties": {
            "properties": {"sheetId": sheet_id, "gridProperties": {"frozenRowCount": 1}},
            "fields": "gridProperties.frozenRowCount",
        }},
        paint(0, 0.80),
        *(paint(row, 0.86) for row in section_rows),
        *(paint(row, 0.94) for row in header_rows),
    ]
    manager.batch_update({"requests": requests})
    return len(grid)


def _add_rotation_chart(manager: GoogleSheetsManager, title: str, sections: list[Section]) -> None:
    """Replace the tab's charts with an RS Ratio vs RS Momentum scatter below the tables."""
    frame = sections[0][1]
    if "RS Ratio" not in frame.columns:
        return
    grid, _, header_rows = build_grid(title, sections)
    sheet = manager.get_worksheet(SECTOR_SHEET)
    sheet_id = int(sheet.id)
    manager._execute_with_backoff(
        lambda: sheet.resize(rows=max(sheet.row_count, len(grid) + CHART_ROWS), cols=sheet.col_count),
        is_write=True,
    )

    def source(column: str) -> dict[str, Any]:
        index = list(frame.columns).index(column)
        return {"sourceRange": {"sources": [{
            "sheetId": sheet_id,
            "startRowIndex": header_rows[0], "endRowIndex": header_rows[0] + 1 + len(frame),
            "startColumnIndex": index, "endColumnIndex": index + 1,
        }]}}

    requests: list[dict[str, Any]] = [
        {"deleteEmbeddedObject": {"objectId": chart["chartId"]}}
        for tab in manager.fetch_sheet_metadata().get("sheets", [])
        if tab.get("properties", {}).get("sheetId") == sheet_id
        for chart in tab.get("charts", [])
    ]
    requests.append({"addChart": {"chart": {
        "spec": {
            "title": "Sector Rotation: Relative Strength vs Momentum",
            "basicChart": {
                "chartType": "SCATTER",
                "legendPosition": "NO_LEGEND",
                "headerCount": 1,
                "axis": [
                    {"position": "BOTTOM_AXIS", "title": "RS Ratio"},
                    {"position": "LEFT_AXIS", "title": "RS Momentum"},
                ],
                "domains": [{"domain": source("RS Ratio")}],
                "series": [{"series": source("RS Momentum"), "targetAxis": "LEFT_AXIS"}],
            },
        },
        "position": {"overlayPosition": {
            "anchorCell": {"sheetId": sheet_id, "rowIndex": len(grid) + 1, "columnIndex": 0},
            "widthPixels": 900, "heightPixels": 430,
        }},
    }}})
    manager.batch_update({"requests": requests})


def run(
    *,
    local_publish: bool = False,
    project_root: Path | str | None = None,
    data_domain: str = "operational",
) -> dict[str, Any]:
    paths = get_domain_paths(project_root=project_root, data_domain=data_domain)
    tabs = {
        SECTOR_SHEET: build_sector_tab(paths.ohlcv_db_path, paths.master_db_path),
        INDUSTRY_SHEET: build_industry_tab(paths.ohlcv_db_path, paths.master_db_path, paths.feature_store_dir),
        UNIVERSE_SHEET: build_universe_tab(paths.ohlcv_db_path, paths.root_dir / "fundamentals.duckdb"),
    }
    built = {name: tab for name, tab in tabs.items() if tab is not None}
    result: dict[str, Any] = {"skipped_no_data": sorted(set(tabs) - set(built)), "rows": {}}

    if local_publish:
        out_dir = paths.root_dir / "market_structure"
        out_dir.mkdir(parents=True, exist_ok=True)
        for name, (title, sections) in built.items():
            grid = build_grid(title, sections)[0]
            pd.DataFrame(grid).to_csv(out_dir / f"{name}.csv", index=False, header=False)
            result["rows"][name] = len(grid)
        result["csv_dir"] = str(out_dir)
        return result

    manager = GoogleSheetsManager()
    if not manager.open_spreadsheet():
        raise RuntimeError(f"Could not authenticate workbook: {manager.last_error}")
    for name, (title, sections) in built.items():
        result["rows"][name] = _publish_tab(manager, name, title, sections)
        if name == SECTOR_SHEET:
            _add_rotation_chart(manager, title, sections)
    manager.reorder_worksheets(OPERATOR_TAB_ORDER)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish sector, industry and universe tabs")
    parser.add_argument("--local-publish", action="store_true", help="Write CSVs, do not touch Google Sheets")
    parser.add_argument("--project-root", default=None)
    parser.add_argument("--data-domain", default="operational")
    args = parser.parse_args(argv)
    load_project_env(args.project_root or Path.cwd())
    result = run(local_publish=args.local_publish, project_root=args.project_root, data_domain=args.data_domain)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
