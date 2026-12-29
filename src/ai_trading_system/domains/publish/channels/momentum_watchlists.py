"""``11_Momentum_Watch`` Google Sheet tab: three watchlists from the latest close.

buy         liquid NSE stocks within 15% of the 52-week high, by 6-month return.
coming up   outside the 6-month top 30, but top 30 on close / close 106 sessions ago, which is where
            the 6-month rank will be in 20 sessions if the price does not move.
turnaround  weekly Stage 1 with the close within 5% of the 120-session high, by 3-month return.

Queries only. Observational: does not drive ranking or orders. With no price data the tab is
skipped, never overwritten empty.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd

from ai_trading_system.domains.publish.channels.google_sheets import OPERATOR_TAB_ORDER
from ai_trading_system.domains.publish.channels.google_sheets_manager import GoogleSheetsManager
from ai_trading_system.domains.publish.channels.market_structure import Section, _publish_tab, build_grid
from ai_trading_system.platform.db.paths import get_domain_paths
from ai_trading_system.platform.utils.env import load_project_env

SHEET = "11_Momentum_Watch"
MIN_TRADED_VALUE = 1e7  # Rs 1 crore, 20-session median
MIN_SYMBOLS_PER_DATE = 500  # a few stored dates hold only one or two symbols
BUY_ROWS = 30
SLOTS = 20


def load_prices(ohlcv_db: Path, as_of: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Close and traded value by date and symbol, with unadjusted corporate actions (>25% days) removed."""
    with duckdb.connect(str(ohlcv_db), read_only=True) as conn:
        raw = conn.execute(
            """SELECT symbol_id AS s, CAST(timestamp + INTERVAL '5 hours 30 minutes' AS DATE) AS d,
                      adjusted_close AS c, close * volume AS tv
               FROM _catalog
               WHERE exchange = 'NSE' AND NOT COALESCE(is_benchmark, FALSE) AND adjusted_close > 0
                 AND CAST(timestamp + INTERVAL '5 hours 30 minutes' AS DATE)
                     BETWEEN CAST(? AS DATE) - INTERVAL 560 DAY AND CAST(? AS DATE)
               ORDER BY s, timestamp""",
            [as_of, as_of],
        ).df()
    raw = raw.drop_duplicates(["s", "d"], keep="last")
    raw = raw[raw.groupby("d").s.transform("size") >= MIN_SYMBOLS_PER_DATE]
    move = raw.c / raw.groupby("s").c.shift() - 1
    factor = pd.Series(np.where(move.abs() > 0.25, 1 + move, 1.0), index=raw.index)
    later = factor[::-1].groupby(raw.s[::-1]).cumprod()[::-1] / factor  # factors after each row
    raw = raw.assign(c=raw.c * later, d=pd.to_datetime(raw.d))
    return raw.pivot(index="d", columns="s", values="c"), raw.pivot(index="d", columns="s", values="tv")


def load_stages(control_plane_db: Path, day: date) -> pd.Series:
    """Latest weekly stage per NSE symbol recorded in the 10 days up to ``day``."""
    empty = pd.Series(dtype=object)
    if not control_plane_db.exists():
        return empty
    # Same connection configuration as the pipeline registry, which DuckDB requires within one process.
    conn = duckdb.connect(str(control_plane_db))
    try:
        frame = conn.execute(
            """SELECT symbol_id, effective_stage FROM weekly_stock_stage_history
               WHERE exchange = 'NSE'
                 AND CAST(as_of AS DATE) BETWEEN CAST(? AS DATE) - INTERVAL 10 DAY AND CAST(? AS DATE)
               QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol_id ORDER BY as_of DESC, created_at DESC) = 1""",
            [day, day],
        ).df()
    except duckdb.CatalogException:
        return empty
    finally:
        conn.close()
    return frame.set_index("symbol_id")["effective_stage"]


def liquid_mask(close: pd.DataFrame, traded: pd.DataFrame) -> pd.Series:
    return (traded.rolling(20).median().iloc[-1] >= MIN_TRADED_VALUE) & close.iloc[-1].notna()


def build_lists(close: pd.DataFrame, traded: pd.DataFrame, stages: pd.Series) -> dict[str, pd.DataFrame]:
    last = close.iloc[-1]
    liquid = liquid_mask(close, traded)

    def change(sessions: int) -> pd.Series:
        if len(close) <= sessions:
            return pd.Series(dtype=float)
        return (last / close.iloc[-1 - sessions] - 1)[liquid].dropna()

    six, three = change(126), change(63)
    rank6 = six.rank(ascending=False)
    projected = change(106).rank(ascending=False)
    table = pd.DataFrame(
        {
            "Close": last,
            "6M %": 100 * six,
            "6M Rank": rank6,
            "3M %": 100 * three,
            "Below 52W High %": 100 * (1 - last / close.tail(252).max()),
            "Traded Cr": traded.tail(20).median() / 1e7,
        }
    )
    table = table[liquid.reindex(table.index, fill_value=False)]
    near = table["Below 52W High %"] <= 15

    buy = table[near & table["6M Rank"].notna()].nsmallest(BUY_ROWS, "6M Rank")
    coming = table[near & (table["6M Rank"] > BUY_ROWS) & (projected.reindex(table.index) <= BUY_ROWS)]
    coming = coming.assign(**{"Projected Rank": projected.reindex(coming.index)}).sort_values("Projected Rank")

    base = (stages.reindex(table.index) == "stage_1_basing") & (
        last >= 0.95 * close.tail(120).max()
    ).reindex(table.index)
    turnaround = table[base].assign(**{"150DMA": close.tail(150).mean().reindex(table.index)[base]})
    turnaround = turnaround.sort_values("3M %", ascending=False)

    lists = {}
    for name, frame in (("buy", buy), ("coming_up", coming), ("turnaround", turnaround)):
        frame = frame.round(1).rename_axis("Symbol").reset_index()
        for column in ("6M Rank", "Projected Rank"):
            if column in frame:
                frame[column] = frame[column].astype("Int64")
        frame.insert(0, "#", range(1, len(frame) + 1))
        lists[name] = frame
    return lists


def build_tab(ohlcv_db: Path, control_plane_db: Path, as_of: date) -> tuple[str, list[Section]] | None:
    if not ohlcv_db.exists():
        return None
    close, traded = load_prices(ohlcv_db, as_of)
    if close.empty:
        return None
    day = close.index[-1].date()
    stages = load_stages(control_plane_db, day)
    lists = build_lists(close, traded, stages)

    liquid = liquid_mask(close, traded)
    breadth = []
    for sessions in (50, 200):
        enough = close.tail(sessions).count() >= int(sessions * 0.8)
        above = (close.iloc[-1] > close.tail(sessions).mean())[enough & liquid]
        breadth.append(f"above {sessions}DMA {100 * above.mean():.0f}%")

    turnaround_note = "" if len(stages) else " (no weekly stages for this date)"
    title = f"Momentum watchlists — close of {day} — {', '.join(breadth)}"
    return title, [
        (f"BUY — 6-month leaders within 15% of high. Hold up to {SLOTS}; sell on a close 25% below "
         "the highest close since buying", lists["buy"]),
        ("COMING UP — likely to enter the 6-month top 30 within 20 sessions. Watch only", lists["coming_up"]),
        (f"TURNAROUND — weekly Stage 1 near its 120-day high. Track only{turnaround_note}", lists["turnaround"]),
    ]


def run(
    *,
    as_of: str | date | None = None,
    local_publish: bool = False,
    project_root: Path | str | None = None,
    data_domain: str = "operational",
) -> dict[str, Any]:
    paths = get_domain_paths(project_root=project_root, data_domain=data_domain)
    day = pd.Timestamp(as_of or date.today()).date()
    tab = build_tab(paths.ohlcv_db_path, paths.root_dir / "control_plane.duckdb", day)
    if tab is None:
        return {"report_id": SHEET, "skipped": "no price data"}
    title, sections = tab
    result: dict[str, Any] = {"report_id": SHEET, "title": title, "rows": [len(frame) for _, frame in sections]}

    if local_publish:
        out_dir = paths.root_dir / "momentum_watchlists"
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / f"{SHEET}.csv"
        pd.DataFrame(build_grid(title, sections)[0]).to_csv(path, index=False, header=False)
        return {**result, "csv": str(path)}

    manager = GoogleSheetsManager()
    if not manager.open_spreadsheet():
        raise RuntimeError(f"Could not authenticate workbook: {manager.last_error}")
    _publish_tab(manager, SHEET, title, sections)
    manager.reorder_worksheets(OPERATOR_TAB_ORDER)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish the momentum watchlists tab")
    parser.add_argument("--as-of", default=None, help="YYYY-MM-DD, default today")
    parser.add_argument("--local-publish", action="store_true", help="Write a CSV, do not touch Google Sheets")
    parser.add_argument("--project-root", default=None)
    parser.add_argument("--data-domain", default="operational")
    args = parser.parse_args(argv)
    load_project_env(args.project_root or Path.cwd())
    result = run(as_of=args.as_of, local_publish=args.local_publish, project_root=args.project_root,
                 data_domain=args.data_domain)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
