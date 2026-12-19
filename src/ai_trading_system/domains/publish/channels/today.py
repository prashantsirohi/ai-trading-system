"""``00_Today``: the one page to read each evening, plus its Telegram short form.

Presentation only. Inputs are rank artifacts, the execute artifact
``paper_book``, the sync-freshness strip and a read-only registry lookup. It
never reads research output (daily review, insight, narrative, events,
decision bundle), so it publishes whether or not research has run. Everything
on the page is PAPER trading: a practice book, not the user's real portfolio.
"""

from __future__ import annotations

from datetime import date, timedelta
from html import escape
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

from ai_trading_system.domains.publish.channels.google_sheets_manager import (
    GoogleSheetsManager,
)

SHEET = "00_Today"
COLUMNS = 10
NAMES_CAP = 15
TELEGRAM_NAMES = 5
TELEGRAM_POSITIONS = 8
RISK_PROFILE = Path(__file__).resolve().parents[5] / "config" / "risk_profiles" / "core_v1.yaml"
NO_BOOK = "Paper book unavailable: the execute stage did not produce paper_book.json for this run."


def load_stop_atr_multiple(path: Path = RISK_PROFILE) -> float | None:
    """ATR multiple of the paper-trading stop, read from the risk profile."""
    try:
        return float(yaml.safe_load(path.read_text(encoding="utf-8"))["stop"]["atr_multiple"])
    except Exception:
        return None


def core_status_so_far(registry: Any, run_id: str) -> str:
    """Plain-words status of the core stages that ran before publish."""
    try:
        expected = (registry.get_run(run_id).get("metadata") or {}).get("expected_core_stages") or []
        latest = registry.latest_stage_status_map(run_id)
    except Exception:
        return "unknown"
    earlier = [name for name in expected if name != "publish"]
    if not earlier:
        return "unknown"
    open_ = [n for n in earlier if (latest.get(n) or {}).get("status") not in {"completed", "skipped"}]
    if open_:
        return f"not complete: {', '.join(open_)}"
    return f"all {len(earlier)} earlier core stages completed"


def last_research_run(registry: Any, run_date: str, data_domain: str = "operational", days: int = 14) -> dict[str, str] | None:
    """Newest session (within ``days``) whose research stages all completed."""
    try:
        start = date.fromisoformat(str(run_date)[:10])
        for back in range(days + 1):
            session = (start - timedelta(days=back)).isoformat()
            for run in registry.session_runs(run_date=session, data_domain=data_domain):
                if run.get("research") == "completed":
                    return {"run_date": session, "run_id": str(run["run_id"])}
    except Exception:
        return None
    return None


def _num(value: Any, digits: int = 2):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return ""
    if pd.isna(number):
        return ""
    return round(number, digits) if digits else int(round(number))


def _rank_key(row: dict) -> float:
    rank = _num(row.get("rank_position"))
    return float("inf") if rank == "" else rank


def _book_rows(book: dict) -> list[list[Any]]:
    allowed = book.get("entries_allowed")
    if allowed is None:
        entries = "Unknown"
    elif allowed:
        entries = "Allowed"
    else:
        entries = f"Blocked: {book.get('entries_blocked_reason') or 'no reason given'}"
    return [
        ["Book session", book.get("session") or ""],
        ["Equity", _num(book.get("equity"), 0)],
        ["Return %", _num(book.get("return_pct"), 1)],
        ["Market return %", _num(book.get("market_return_pct"), 1)],
        ["Difference vs market %", _num(book.get("vs_market_pct"), 1)],
        ["Drawdown %", _num(book.get("drawdown_pct"), 1)],
        ["Exposure %", _num(book.get("gross_exposure_pct"), 1)],
        ["Heat %", _num(book.get("heat_pct"), 1)],
        ["New paper entries", entries],
    ]


def _position_rows(book: dict) -> list[list[Any]]:
    sell_reasons = {
        (o.get("symbol"), o.get("exchange")): o.get("reason")
        for o in book.get("pending_orders") or []
        if str(o.get("side")).upper() == "SELL"
    }
    pending, holds = [], []
    for p in sorted(book.get("positions") or [], key=_rank_key):
        reason = p.get("pending_sell_reason") or sell_reasons.get((p.get("symbol"), p.get("exchange")))
        row = [
            p.get("symbol"), p.get("sector") or "", _num(p.get("shares"), 0), _num(p.get("entry_price")),
            _num(p.get("last_price")), _num(p.get("pnl_pct"), 1), _num(p.get("stop_price")),
            _num(p.get("rank_position"), 0), _num(p.get("bars_held"), 0),
            f"Paper sell pending: {reason}" if reason else "Hold",
        ]
        (pending if reason else holds).append(row)
    return pending + holds


def _name_rows(ranked: pd.DataFrame, book: dict | None, atr_multiple: float | None) -> list[list[Any]]:
    if ranked is None or ranked.empty or "rank_position" not in ranked.columns:
        return []
    frame = ranked.assign(_rank=pd.to_numeric(ranked["rank_position"], errors="coerce")).dropna(subset=["_rank"])
    orders = {
        (o.get("symbol"), o.get("exchange")): f"Paper {str(o.get('side')).upper()} {_num(o.get('shares'), 0)} sh"
        for o in (book or {}).get("pending_orders") or []
    }
    rows = []
    for r in frame.sort_values("_rank", kind="stable").head(NAMES_CAP).to_dict("records"):
        close, atr_pct = _num(r.get("close")), _num(r.get("atr_pct"), 6)
        stop = round(close - atr_multiple * atr_pct / 100 * close, 2) if atr_multiple and close != "" and atr_pct != "" else ""
        stage = r.get("weekly_stage_label")
        stage = stage if isinstance(stage, str) and stage else r.get("stage2_label")
        rows.append([
            r.get("symbol_id"), stage if isinstance(stage, str) else "", r.get("sector_name") if isinstance(r.get("sector_name"), str) else "",
            int(r["_rank"]), close, stop, orders.get((r.get("symbol_id"), r.get("exchange")), ""),
        ])
    return rows


def build_today_page(
    *,
    run_date: str,
    ranked: pd.DataFrame,
    payload: dict | None,
    paper_book: dict | None,
    sync_freshness: dict | None,
    core_status: str,
    last_research: dict[str, str] | None,
    atr_multiple: float | None,
) -> dict[str, Any]:
    """Everything both the sheet and Telegram show, as plain data."""
    payload = payload or {}
    market = payload.get("summary") or {}
    trust = market.get("data_trust_status") or (payload.get("data_trust") or {}).get("status") or "unknown"
    data_date = market.get("latest_trade_date") or (payload.get("data_trust") or {}).get("latest_trade_date") or run_date
    regime = (paper_book or {}).get("regime") or market.get("regime_phase_label") or market.get("market_regime") or "unknown"
    research = f"{last_research['run_date']} (run {last_research['run_id']})" if last_research else "none yet"
    return {
        "run_date": run_date,
        "health": [
            ["Data date", data_date], ["Data trust", trust], ["Core status so far", core_status],
            ["Regime", regime], ["Last completed research run", research],
        ],
        "sync_strip": (sync_freshness or {}).get("strip"),
        "book": _book_rows(paper_book) if paper_book else None,
        "positions": _position_rows(paper_book) if paper_book else None,
        "names": _name_rows(ranked, paper_book, atr_multiple),
    }


def _section(grid: list, marks: dict, title: str, headers: list | None, rows: list, empty: str) -> int:
    """Append a titled block; return the grid index of its first data row."""
    grid.append([])
    marks["sections"].append(len(grid))
    grid.append([title])
    if not rows:
        grid.append([empty])
        return len(grid) - 1
    if headers:
        marks["headers"].append(len(grid))
        grid.append(headers)
    first = len(grid)
    grid.extend(rows)
    return first


def build_today_grid(page: dict[str, Any]) -> tuple[list[list[Any]], dict[str, list]]:
    """Return (grid, marks); ``marks`` holds row indexes for formatting."""
    marks: dict[str, list] = {"sections": [], "headers": [], "percent": []}  # percent: (row, col0, col1)
    grid: list[list[Any]] = [[f"00 Today — {page['run_date']} — PAPER trading: a practice book, not your real portfolio"]]
    _section(grid, marks, "1. HEALTH", None, page["health"] + ([["Sync Freshness", page["sync_strip"]]] if page["sync_strip"] else []), "")
    book_row = _section(grid, marks, "2. PAPER BOOK", None, page["book"] or [], NO_BOOK)
    marks["percent"] += [(book_row + i, 1, 2) for i, (label, _) in enumerate(page["book"] or []) if label.endswith("%")]
    first = _section(
        grid, marks, "3. PAPER POSITIONS — pending exits first, then holds by rank",
        ["Symbol", "Sector", "Shares", "Entry", "Last", "P&L %", "Stop", "Rank", "Days held", "Status"],
        page["positions"] or [], "Paper positions unavailable." if page["positions"] is None else "No paper positions.",
    )
    marks["percent"] += [(first + i, 5, 6) for i in range(len(page["positions"] or []))]
    _section(
        grid, marks, f"4. TOP RANKED NAMES — first {NAMES_CAP} by rank (research list, not instructions)",
        ["Symbol", "Stage", "Sector", "Rank", "Close", "Stop level", "Paper order"],
        page["names"], "No ranked names in this run.",
    )
    return grid, marks


def _rgb(c):
    return {"red": c[0], "green": c[1], "blue": c[2]}


def format_requests(sheet_id: int, marks: dict[str, list]) -> list[dict]:
    def rng(r0, r1, c1=COLUMNS):
        return {"sheetId": sheet_id, "startRowIndex": r0, "endRowIndex": r1, "startColumnIndex": 0, "endColumnIndex": c1}

    def fmt(r0, r1, fill, bold=True, white=False, size=None):
        text = {"bold": bold, "foregroundColor": _rgb((1, 1, 1) if white else (0, 0, 0))}
        if size:
            text["fontSize"] = size
        return {"repeatCell": {
            "range": rng(r0, r1),
            "cell": {"userEnteredFormat": {"backgroundColor": _rgb(fill), "textFormat": text}},
            "fields": "userEnteredFormat(backgroundColor,textFormat)"}}

    requests = [
        {"updateDimensionProperties": {"range": {"sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": 0, "endIndex": COLUMNS},
                                       "properties": {"pixelSize": 150}, "fields": "pixelSize"}},
        {"updateSheetProperties": {"properties": {"sheetId": sheet_id, "index": 0, "gridProperties": {"frozenRowCount": 1}},
                                   "fields": "index,gridProperties.frozenRowCount"}},
        fmt(0, 1, (0.10, 0.20, 0.30), white=True, size=12),
    ]
    requests += [fmt(r, r + 1, (0.10, 0.20, 0.30), white=True) for r in marks["sections"]]
    requests += [fmt(r, r + 1, (0.88, 0.90, 0.93)) for r in marks["headers"]]
    requests += [
        {"repeatCell": {
            "range": {"sheetId": sheet_id, "startRowIndex": r, "endRowIndex": r + 1, "startColumnIndex": c0, "endColumnIndex": c1},
            "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": "0.0"}}},
            "fields": "userEnteredFormat.numberFormat"}}
        for r, c0, c1 in marks["percent"]
    ]
    return requests


def publish_today(page: dict[str, Any]) -> dict[str, Any]:
    grid, marks = build_today_grid(page)
    manager = GoogleSheetsManager()
    if not manager.open_spreadsheet():
        raise RuntimeError("Could not authenticate today workbook")
    sheet = manager.get_or_create_sheet(SHEET, rows=max(80, len(grid) + 5), cols=COLUMNS)
    if sheet is None:
        raise RuntimeError("Could not open today tab")
    if sheet.row_count < len(grid) + 5 or sheet.col_count < COLUMNS:
        manager._execute_with_backoff(
            lambda: sheet.resize(rows=max(sheet.row_count, len(grid) + 5), cols=max(sheet.col_count, COLUMNS)),
            is_write=True,
        )
    # The tab is fully generated and holds no operator input, so a clean rewrite is safe.
    manager._execute_with_backoff(lambda: sheet.clear(), is_write=True)
    padded = [list(r) + [""] * (COLUMNS - len(r)) for r in grid]
    manager.update_worksheet_values(sheet, padded, range_name=f"A1:J{len(padded)}")
    manager.batch_update({"requests": format_requests(int(sheet.id), marks)})
    return {"report_id": "today", "rows_written": len(padded), **manager.quota_metadata()}


def _pct(value: Any, signed: bool = False) -> str:
    return "n/a" if value == "" else f"{value:+.1f}%" if signed else f"{value:.1f}%"


def render_today_telegram(page: dict[str, Any]) -> str:
    """Short form of sections 1-3 plus the top names, HTML-escaped."""
    e = lambda value: escape(str(value))  # noqa: E731
    health = dict(page["health"])
    lines = [
        f"<b>Paper trading — Today</b> | {e(page['run_date'])}",
        f"Data {e(health['Data date'])} | trust {e(health['Data trust'])} | regime {e(health['Regime'])}",
        f"Core: {e(health['Core status so far'])}",
        f"Last research run: {e(health['Last completed research run'])}",
    ]
    if page["sync_strip"]:
        lines.append(e(page["sync_strip"]))
    lines.append("")
    if page["book"] is None:
        lines.append(f"<b>Paper book</b>: {e(NO_BOOK)}")
    else:
        b = {label: value for label, value in page["book"]}
        equity = "n/a" if b["Equity"] == "" else f"{b['Equity']:,.0f}"
        lines += [
            f"<b>Paper book</b> equity {equity} | return {_pct(b['Return %'], True)} | market {_pct(b['Market return %'], True)}"
            f" | difference {_pct(b['Difference vs market %'], True)}",
            f"Drawdown {_pct(b['Drawdown %'])} | exposure {_pct(b['Exposure %'])} | heat {_pct(b['Heat %'])}",
            f"New paper entries: {e(b['New paper entries'])}",
        ]
        positions = page["positions"]
        pending = [p for p in positions if p[9] != "Hold"]
        holds = [p for p in positions if p[9] == "Hold"]
        lines.append(f"<b>Paper positions</b>: {len(positions)} ({len(pending)} exit pending)")
        shown = (pending + holds)[:TELEGRAM_POSITIONS]
        for p in shown:
            pnl = _pct(p[5], True)
            lines.append(f"{e(p[0])} {pnl} stop {p[6]}" + (f" — {e(p[9])}" if p[9] != "Hold" else ""))
        if len(positions) > len(shown):
            lines.append(f"+{len(positions) - len(shown)} more on the 00_Today tab")
    lines.append("")
    lines.append(f"<b>Top {TELEGRAM_NAMES} ranked names</b> (research list)")
    lines += [f"{n[3]}. {e(n[0])} {e(n[1])} close {n[4]} stop level {n[5]}" for n in page["names"][:TELEGRAM_NAMES]] or ["No ranked names."]
    return "\n".join(lines)
