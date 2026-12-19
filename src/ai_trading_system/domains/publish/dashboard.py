"""Dashboard payload delivery adapters."""

from __future__ import annotations

from datetime import datetime
import re
from pathlib import Path
from typing import Any, Callable, Dict, Iterable

import pandas as pd

from ai_trading_system.domains.publish.channels.google_sheets import GoogleSheetsManager, OPERATOR_TAB_ORDER
from ai_trading_system.domains.publish.decision_bundle import (
    PublishDecisionBundle,
    build_publish_decision_bundle,
)
from ai_trading_system.platform.logging.logger import logger
from ai_trading_system.ui.execution_api.services.readmodels.market_breadth import (
    load_operational_breadth_frame,
)

DAILY_REPORT_SHEET = "01_Daily_Report"
DIAGNOSTICS_SHEET = "Diagnostics"
MODEL_FEEDBACK_SHEET = "Model_Feedback"
SECTOR_LEADERSHIP_SHEET = "04_Sector_Leadership"
INDUSTRY_ROTATION_SHEET = "industry rotation"
MARKET_BREADTH_SHEET = "05_Market_Breadth"
INVESTIGATOR_SHEET = "06_Investigator"
INVESTIGATOR_ACTION_QUEUE_SHEET = "investigator"
FUNDAMENTAL_LANE_SHEET = "fundamental"
SHADOW_SETUPS_SHEET = "07_Shadow_Setups"
SHADOW_PERFORMANCE_SHEET = "08_Shadow_Performance"
FINAL_3Q_GATE_SHEET = "Final 3Q Gate"
INVESTIGATOR_PERFORMANCE_SHEET = "Investigator Performance"
STAGE1_CURRENT_SHEET = "Stage1 Current"
STAGE1_CHANGES_SHEET = "Stage1 Changes"
STAGE1_ACTION_QUEUE_SHEET = "Stage1 Action Queue"
STAGE1_EXITS_SHEET = "Stage1 Exits"
DATA_SECTOR_HISTORY_SHEET = "_DATA_SECTOR_HISTORY"
VISIBLE_SHEET_MAX_ROWS = 60
VISIBLE_SHEET_MAX_COLS = 14
DATA_SECTOR_HISTORY_MAX_ROWS = 500
RETIRED_OPERATOR_TABS = [
    "00_Decision",
    DAILY_REPORT_SHEET,
    DIAGNOSTICS_SHEET,
    MODEL_FEEDBACK_SHEET,
    INDUSTRY_ROTATION_SHEET,
    INVESTIGATOR_ACTION_QUEUE_SHEET,
    FUNDAMENTAL_LANE_SHEET,
    SHADOW_SETUPS_SHEET,
    SHADOW_PERFORMANCE_SHEET,
    STAGE1_ACTION_QUEUE_SHEET,
    STAGE1_CURRENT_SHEET,
    STAGE1_CHANGES_SHEET,
    STAGE1_EXITS_SHEET,
    FINAL_3Q_GATE_SHEET,
    INVESTIGATOR_PERFORMANCE_SHEET,
    INVESTIGATOR_SHEET,
    "DATA",
    "FILTER",
    "DAILY_GAINER",
    "SECTOR",
    "Stock Scan",
    "Sector Dashboard",
    "Portfolio Analysis",
    "Fundamental Watchlist",
    "Watchlist Current",
    "Publish_Log",
    "VALUATION_DASHBOARD",
    "99_Run_Log",
]
_DATE_TAB = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _frame(records: Iterable[Dict[str, Any]]) -> pd.DataFrame:
    rows = list(records)
    return pd.DataFrame(rows) if rows else pd.DataFrame()










def _to_numeric(df: pd.DataFrame, columns: list[str], places: int) -> pd.DataFrame:
    out = df.copy()
    for col in columns:
        if col in out.columns:
            out.loc[:, col] = pd.to_numeric(out[col], errors="coerce").round(places)
    return out




def _sheet_cell(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    if pd.isna(value):
        return ""
    if isinstance(value, (int, float)):
        return value
    return str(value)


def _stage1_rows(bundle: dict[str, Any] | None, key: str) -> pd.DataFrame:
    part = (bundle or {}).get(key, {})
    rows = part.get("rows", []) if isinstance(part, dict) else []
    return pd.DataFrame([row for row in rows if isinstance(row, dict)])


def _stage1_series(frame: pd.DataFrame, *names: str) -> pd.Series:
    for name in names:
        if name in frame.columns:
            return frame[name]
    return pd.Series("", index=frame.index, dtype="object")


def _stage1_audit(frame: pd.DataFrame, bundle: dict[str, Any] | None, run_id: str | None) -> dict[str, Any]:
    summary = (bundle or {}).get("summary", {}) if isinstance(bundle, dict) else {}
    first = frame.iloc[0] if not frame.empty else pd.Series(dtype=object)
    return {
        "Pipeline Run ID": run_id or first.get("run_id", ""),
        "Trade Date": summary.get("as_of") or first.get("trade_date", ""),
        "Published At": first.get("updated_at") or first.get("created_at", ""),
        "Stage-1 Model Version": first.get("stage1_model_version", ""),
        "Stage-1 Config Hash": first.get("stage1_config_hash", ""),
        "Lifecycle Model Version": first.get("stage1_lifecycle_model_version", ""),
    }


def _with_stage1_audit(out: pd.DataFrame, source: pd.DataFrame, bundle: dict[str, Any] | None, run_id: str | None) -> pd.DataFrame:
    audit = _stage1_audit(source, bundle, run_id)
    for column, value in audit.items():
        out.loc[:, column] = value
    return out


def _stage1_current_frame(bundle: dict[str, Any] | None, run_id: str | None) -> pd.DataFrame:
    source = _stage1_rows(bundle, "current")
    columns = ["Priority", "Symbol", "Lifecycle", "Substate", "Operator Status", "Operator Action",
               "Stage-1 Score", "Score Δ5D", "Score Δ20D", "Emerging Score", "Emerging Rank",
               "Rank Improvement 20D", "Pattern", "Pattern Promotion", "Golden Cross", "MA Gap %",
               "MA Gap Δ20D", "Pivot Distance %", "RS Acceleration", "Accumulation", "Sector Rotation",
               "Days in State", "First Seen", "Last Transition", "Operator Reason"]
    if source.empty:
        return pd.DataFrame(columns=columns + list(_stage1_audit(source, bundle, run_id)))
    out = pd.DataFrame({
        "Priority": _stage1_series(source, "operator_priority"), "Symbol": _stage1_series(source, "symbol_id"),
        "Lifecycle": _stage1_series(source, "stage1_lifecycle_state"), "Substate": _stage1_series(source, "stage1_substate"),
        "Operator Status": _stage1_series(source, "operator_status"), "Operator Action": _stage1_series(source, "operator_action"),
        "Stage-1 Score": _stage1_series(source, "stage1_maturity_score"), "Score Δ5D": _stage1_series(source, "stage1_score_delta_5d"),
        "Score Δ20D": _stage1_series(source, "stage1_score_delta_20d"), "Emerging Score": _stage1_series(source, "stage1_emerging_score"),
        "Emerging Rank": _stage1_series(source, "stage1_emerging_rank"), "Rank Improvement 20D": _stage1_series(source, "emerging_rank_improvement_20d"),
        "Pattern": _stage1_series(source, "pattern_state", "pattern_family"), "Pattern Promotion": _stage1_series(source, "pattern_promotion_state"),
        "Golden Cross": _stage1_series(source, "golden_cross_status"), "MA Gap %": _stage1_series(source, "sma50_sma200_gap_pct"),
        "MA Gap Δ20D": _stage1_series(source, "sma50_sma200_gap_delta_20d"), "Pivot Distance %": _stage1_series(source, "distance_to_pivot_pct"),
        "RS Acceleration": _stage1_series(source, "stage1_rs_acceleration_score", "stage1_emerging_rs_acceleration_score"),
        "Accumulation": _stage1_series(source, "stage1_accumulation_score", "stage1_emerging_accumulation_score"),
        "Sector Rotation": _stage1_series(source, "stage1_sector_rotation_score", "sector_support_score"),
        "Days in State": _stage1_series(source, "stage1_days_in_lifecycle_state"), "First Seen": _stage1_series(source, "stage1_first_seen_date"),
        "Last Transition": _stage1_series(source, "stage1_last_transition_date"), "Operator Reason": _stage1_series(source, "operator_reason"),
    })
    return _with_stage1_audit(out, source, bundle, run_id)


def _stage1_action_queue_frame(bundle: dict[str, Any] | None, run_id: str | None) -> pd.DataFrame:
    source = _stage1_rows(bundle, "current")
    if not source.empty and "operator_queue_eligible" in source:
        source = source.loc[source["operator_queue_eligible"].astype(str).str.lower().isin({"true", "1", "yes"})].copy()
    current_bundle = dict(bundle or {})
    current_bundle["current"] = {"rows": source.to_dict(orient="records")}
    full = _stage1_current_frame(current_bundle, run_id)
    wanted = ["Priority", "Symbol", "Operator Status", "Lifecycle", "Stage-1 Score", "Emerging Rank",
              "Pattern Promotion", "Golden Cross", "Pivot Distance %", "Score Δ5D", "RS Acceleration",
              "Accumulation", "Operator Action", "Operator Reason", *list(_stage1_audit(source, bundle, run_id))]
    return full.reindex(columns=wanted)


def _stage1_changes_frame(bundle: dict[str, Any] | None, run_id: str | None) -> pd.DataFrame:
    source = _stage1_rows(bundle, "transitions")
    columns = ["Date", "Symbol", "Previous Lifecycle", "New Lifecycle", "Previous Substate", "New Substate",
               "Score Before", "Score After", "Score Change", "Rank Before", "Rank After", "Rank Improvement",
               "Golden Cross Before", "Golden Cross After", "Pattern Before", "Pattern After", "Transition Reason",
               "Operator Interpretation"]
    if source.empty:
        return pd.DataFrame(columns=columns + list(_stage1_audit(source, bundle, run_id)))
    context = (bundle or {}).get("context_by_symbol", {})
    out = pd.DataFrame({
        "Date": _stage1_series(source, "trade_date"), "Symbol": _stage1_series(source, "symbol_id"),
        "Previous Lifecycle": _stage1_series(source, "from_lifecycle_state"), "New Lifecycle": _stage1_series(source, "to_lifecycle_state"),
        "Previous Substate": _stage1_series(source, "from_stage1_substate"), "New Substate": _stage1_series(source, "to_stage1_substate"),
        "Score Before": _stage1_series(source, "stage1_score_before"), "Score After": _stage1_series(source, "stage1_score_after"),
        "Rank Before": _stage1_series(source, "emerging_rank_before"), "Rank After": _stage1_series(source, "emerging_rank_after"),
        "Golden Cross Before": _stage1_series(source, "golden_cross_status_before"), "Golden Cross After": _stage1_series(source, "golden_cross_status_after"),
        "Pattern Before": _stage1_series(source, "pattern_promotion_state_before"), "Pattern After": _stage1_series(source, "pattern_promotion_state_after"),
        "Transition Reason": _stage1_series(source, "transition_reason_codes", "transition_summary"),
    })
    out.loc[:, "Score Change"] = pd.to_numeric(out["Score After"], errors="coerce") - pd.to_numeric(out["Score Before"], errors="coerce")
    out.loc[:, "Rank Improvement"] = pd.to_numeric(out["Rank Before"], errors="coerce") - pd.to_numeric(out["Rank After"], errors="coerce")
    out.loc[:, "Operator Interpretation"] = out["Symbol"].map(lambda symbol: (context.get(str(symbol).upper(), {}) or {}).get("operator_reason", ""))
    order = {"PROMOTION_PENDING": 0, "BREAKOUT_READY": 1, "LATE_STAGE1": 2, "ACCUMULATING": 3, "REGRESSED": 4, "INVALIDATED": 5}
    out.loc[:, "_order"] = out["New Lifecycle"].map(order).fillna(99)
    out = out.sort_values(["Date", "_order", "Symbol"], ascending=[False, True, True], kind="stable").drop(columns="_order")
    return _with_stage1_audit(out, source, bundle, run_id)


def _stage1_exits_frame(bundle: dict[str, Any] | None, run_id: str | None) -> pd.DataFrame:
    source = _stage1_rows(bundle, "exits")
    columns = ["Date", "Symbol", "Exit Type", "Previous Lifecycle", "Current State", "Reason", "Price",
               "Last Stage-1 Score", "Peak Stage-1 Score", "Golden Cross", "Pattern State", "Operator Note"]
    if source.empty:
        return pd.DataFrame(columns=columns + list(_stage1_audit(source, bundle, run_id)))
    lifecycle = _stage1_series(source, "stage1_lifecycle_state").astype(str)
    exit_type = lifecycle.replace({"STALE_BASE": "STALE"})
    reason = source.apply(lambda row: row.get("regression_reason") or row.get("stale_reason") or row.get("invalidation_reason") or row.get("stage1_lifecycle_reason_codes") or "", axis=1)
    out = pd.DataFrame({
        "Date": _stage1_series(source, "trade_date"), "Symbol": _stage1_series(source, "symbol_id"), "Exit Type": exit_type,
        "Previous Lifecycle": _stage1_series(source, "stage1_previous_lifecycle_state"), "Current State": lifecycle,
        "Reason": reason, "Price": _stage1_series(source, "close"), "Last Stage-1 Score": _stage1_series(source, "stage1_maturity_score"),
        "Peak Stage-1 Score": _stage1_series(source, "stage1_score_peak"), "Golden Cross": _stage1_series(source, "golden_cross_status"),
        "Pattern State": _stage1_series(source, "pattern_promotion_state", "pattern_state"), "Operator Note": _stage1_series(source, "operator_reason"),
    })
    return _with_stage1_audit(out, source, bundle, run_id)


def _stage1_summary_frames(bundle: dict[str, Any] | None) -> tuple[pd.DataFrame, pd.DataFrame]:
    summary = (bundle or {}).get("summary", {})
    metrics = [("Active Stage-1", "active_count"), ("Base Building", "base_building_count"),
               ("Accumulating", "accumulating_count"), ("Late Stage-1", "late_stage1_count"),
               ("Breakout Ready", "breakout_ready_count"), ("Promotion Pending", "promotion_pending_count"),
               ("Progressions Today", "progressions_today"), ("Regressions Today", "regressions_today"),
               ("Invalidations Today", "invalidated_today")]
    counts = pd.DataFrame([{"Metric": label, "Value": summary.get(key, 0)} for label, key in metrics])
    leaders = pd.DataFrame(summary.get("top_emerging_candidates") or [])
    top = pd.DataFrame({"Symbol": _stage1_series(leaders, "symbol_id"), "Lifecycle": _stage1_series(leaders, "stage1_lifecycle_state"),
                        "Stage-1 Score": _stage1_series(leaders, "stage1_maturity_score"), "Emerging Rank": _stage1_series(leaders, "stage1_emerging_rank"),
                        "Golden Cross": _stage1_series(leaders, "golden_cross_status"), "Pivot Distance %": _stage1_series(leaders, "distance_to_pivot_pct")})
    return counts, top.head(5)




def _cap_visible_frame(frame: pd.DataFrame, *, rows: int | None = None, cols: int | None = None) -> pd.DataFrame:
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return pd.DataFrame()
    row_limit = rows if rows is not None else VISIBLE_SHEET_MAX_ROWS
    col_limit = cols if cols is not None else VISIBLE_SHEET_MAX_COLS
    return frame.iloc[:row_limit, :col_limit].copy()


def _normalise_grid(rows: list[list[Any]], *, max_rows: int = VISIBLE_SHEET_MAX_ROWS, max_cols: int = VISIBLE_SHEET_MAX_COLS) -> list[list[Any]]:
    clipped = [row[:max_cols] for row in rows[:max_rows]]
    if not clipped:
        clipped = [[]]
    normalized = [[_sheet_cell(value) for value in row] + [""] * max(0, max_cols - len(row)) for row in clipped]
    while len(normalized) < max_rows:
        normalized.append([""] * max_cols)
    return normalized


def _sections_to_grid(
    sections: list[tuple[str, pd.DataFrame]],
    *,
    max_rows: int = VISIBLE_SHEET_MAX_ROWS,
    max_cols: int = VISIBLE_SHEET_MAX_COLS,
) -> tuple[list[list[Any]], list[dict[str, Any]]]:
    rows: list[list[Any]] = []
    layouts: list[dict[str, Any]] = []
    for title, frame in sections:
        if len(rows) >= max_rows:
            break
        title_row = len(rows) + 1
        rows.append([title])
        safe = _cap_visible_frame(frame, rows=max(0, max_rows - len(rows) - 1), cols=max_cols)
        if safe.empty:
            rows.append(["No data available"])
            layouts.append({"title": title, "title_row": title_row, "header_row": None, "row_count": 0, "col_count": 1})
        else:
            header_row = len(rows) + 1
            rows.append(list(safe.columns))
            for row in safe.itertuples(index=False, name=None):
                if len(rows) >= max_rows:
                    break
                rows.append(list(row))
            layouts.append(
                {
                    "title_row": title_row,
                    "title": title,
                    "header_row": header_row,
                    "row_count": int(min(len(safe), max(0, len(rows) - header_row))),
                    "col_count": int(min(len(safe.columns), max_cols)),
                    "columns": list(safe.columns[:max_cols]),
                }
            )
        if len(rows) < max_rows:
            rows.append([])
    return _normalise_grid(rows, max_rows=max_rows, max_cols=max_cols), layouts


def _write_visible_grid_sheet(
    *,
    manager: GoogleSheetsManager,
    sheet_name: str,
    sections: list[tuple[str, pd.DataFrame]],
    extra_requests: list[dict[str, Any]] | None = None,
    extra_request_builder: Callable[[Any, list[dict[str, Any]]], list[dict[str, Any]]] | None = None,
    max_rows: int = VISIBLE_SHEET_MAX_ROWS,
    max_cols: int = VISIBLE_SHEET_MAX_COLS,
    frozen_rows: int = 1,
    frozen_cols: int = 0,
    column_widths: list[int] | None = None,
) -> tuple[Any, list[dict[str, Any]], int]:
    worksheet = manager.get_or_create_sheet(sheet_name, rows=max_rows, cols=max_cols)
    if worksheet is None:
        raise RuntimeError(f"Dashboard publish failed creating sheet '{sheet_name}': {manager.last_error or 'unknown error'}")
    grid, layouts = _sections_to_grid(sections, max_rows=max_rows, max_cols=max_cols)
    if hasattr(manager, "update_worksheet_values"):
        manager.update_worksheet_values(worksheet, grid, range_name="A1")
    else:
        raise RuntimeError("GoogleSheetsManager.update_worksheet_values is required")
    requests = _grid_layout_requests(
        worksheet,
        layouts,
        max_rows=max_rows,
        max_cols=max_cols,
        frozen_rows=frozen_rows,
        frozen_cols=frozen_cols,
        column_widths=column_widths,
    )
    requests.extend(extra_requests or [])
    if extra_request_builder is not None:
        requests.extend(extra_request_builder(worksheet, layouts))
    if requests and hasattr(manager, "batch_update"):
        manager.batch_update({"requests": requests})
    non_empty_rows = sum(1 for row in grid if any(str(value).strip() for value in row))
    return worksheet, layouts, non_empty_rows


def _grid_layout_requests(
    worksheet: Any,
    section_layouts: list[dict[str, Any]],
    *,
    max_rows: int = VISIBLE_SHEET_MAX_ROWS,
    max_cols: int = VISIBLE_SHEET_MAX_COLS,
    frozen_rows: int = 1,
    frozen_cols: int = 0,
    column_widths: list[int] | None = None,
) -> list[dict[str, Any]]:
    sheet_id = int(worksheet.id)
    requests: list[dict[str, Any]] = [
        {
            "updateSheetProperties": {
                "properties": {
                    "sheetId": sheet_id,
                    "gridProperties": {
                        "rowCount": max_rows,
                        "columnCount": max_cols,
                        "frozenRowCount": frozen_rows,
                        "frozenColumnCount": frozen_cols,
                    },
                },
                "fields": "gridProperties(rowCount,columnCount,frozenRowCount,frozenColumnCount)",
            }
        },
    ]
    widths = column_widths or [190, 130, 110, 110, 120, 160, 160, 100, 90, 120, 120, 110, 110, 130, 120, 90]
    for idx, width in enumerate(widths[:max_cols]):
        requests.append(
            {
                "updateDimensionProperties": {
                    "range": {"sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": idx, "endIndex": idx + 1},
                    "properties": {"pixelSize": width},
                    "fields": "pixelSize",
                }
            }
        )
    for layout in section_layouts:
        title_idx = int(layout["title_row"] or 1) - 1
        requests.append(
            {
                "repeatCell": {
                    "range": {"sheetId": sheet_id, "startRowIndex": title_idx, "endRowIndex": title_idx + 1, "startColumnIndex": 0, "endColumnIndex": max_cols},
                    "cell": {
                        "userEnteredFormat": {
                            "textFormat": {"bold": True, "fontSize": 11, "foregroundColor": {"red": 0.11, "green": 0.16, "blue": 0.26}},
                            "backgroundColor": {"red": 0.91, "green": 0.95, "blue": 0.99},
                        }
                    },
                    "fields": "userEnteredFormat(backgroundColor,textFormat)",
                }
            }
        )
        if layout.get("header_row"):
            header_idx = int(layout["header_row"]) - 1
            requests.append(
                {
                    "repeatCell": {
                        "range": {"sheetId": sheet_id, "startRowIndex": header_idx, "endRowIndex": header_idx + 1, "startColumnIndex": 0, "endColumnIndex": int(layout.get("col_count") or VISIBLE_SHEET_MAX_COLS)},
                        "cell": {
                            "userEnteredFormat": {
                                "textFormat": {"bold": True},
                                "backgroundColor": {"red": 0.95, "green": 0.95, "blue": 0.95},
                            }
                        },
                        "fields": "userEnteredFormat(backgroundColor,textFormat)",
                    }
                }
            )
    return requests
















def _write_hidden_data_sheet(
    manager: GoogleSheetsManager,
    sheet_name: str,
    frame: pd.DataFrame,
    *,
    max_rows: int,
    max_cols: int,
) -> Any | None:
    safe = frame.copy() if isinstance(frame, pd.DataFrame) else pd.DataFrame()
    safe = safe.iloc[:max_rows, :max_cols]
    if hasattr(manager, "write_hidden_data_sheet"):
        if not manager.write_hidden_data_sheet(sheet_name, safe, max_rows=max_rows, max_cols=max_cols):
            return None
        return manager.get_worksheet(sheet_name)
    worksheet = manager.get_or_create_sheet(sheet_name, rows=max_rows + 5, cols=max_cols)
    if worksheet is None:
        return None
    manager.write_dataframe(safe.fillna(""), sheet_name, include_header=True, clear_sheet=True)
    return worksheet


def _write_table_sheet(
    *,
    manager: GoogleSheetsManager,
    sheet_name: str,
    frame: pd.DataFrame,
    min_rows: int = VISIBLE_SHEET_MAX_ROWS,
    max_cols: int = VISIBLE_SHEET_MAX_COLS,
    frozen_cols: int = 0,
    enable_filter: bool = False,
    column_widths: list[int] | None = None,
    extra_request_builder: Callable[[Any, list[str], int], list[dict[str, Any]]] | None = None,
) -> tuple[Any, int]:
    safe = frame.copy() if isinstance(frame, pd.DataFrame) else pd.DataFrame()
    safe = safe.iloc[:, :max_cols].copy()
    rows = max(min_rows, len(safe) + 1)
    cols = max(1, min(max_cols, len(safe.columns)))
    worksheet = manager.get_or_create_sheet(sheet_name, rows=rows, cols=cols)
    if worksheet is None:
        raise RuntimeError(f"Dashboard publish failed creating sheet '{sheet_name}': {manager.last_error or 'unknown error'}")
    grid = [list(safe.columns)] + safe.where(safe.notna(), "").values.tolist()
    if not grid[0]:
        grid = [["No data available"]]
    grid = [[_sheet_cell(value) for value in row[:cols]] + [""] * max(0, cols - len(row)) for row in grid]
    if hasattr(manager, "update_worksheet_values"):
        manager.update_worksheet_values(worksheet, grid, range_name="A1")
    else:
        if not manager.write_dataframe(safe.fillna(""), sheet_name, include_header=True, clear_sheet=True):
            raise RuntimeError(f"Dashboard publish failed writing sheet '{sheet_name}': {manager.last_error or 'unknown error'}")
    if hasattr(manager, "batch_update"):
        requests = _grid_layout_requests(
                    worksheet,
                    [{"title": sheet_name, "title_row": 1, "header_row": 1, "row_count": len(safe), "col_count": cols}],
                    max_rows=rows,
                    max_cols=cols,
                    frozen_cols=frozen_cols,
                    column_widths=column_widths,
                )
        if enable_filter and len(safe):
            requests.append({"setBasicFilter": {"filter": {"range": {"sheetId": int(worksheet.id), "startRowIndex": 0, "endRowIndex": len(safe) + 1, "startColumnIndex": 0, "endColumnIndex": cols}}}})
        if extra_request_builder is not None:
            requests.extend(extra_request_builder(worksheet, list(safe.columns), len(safe)))
        manager.batch_update({"requests": requests})
    return worksheet, len(grid)








def _last_5y(frame: pd.DataFrame, date_col: str = "Date") -> pd.DataFrame:
    if frame.empty or date_col not in frame.columns:
        return frame.copy()
    out = frame.copy()
    out.loc[:, date_col] = pd.to_datetime(out[date_col], errors="coerce")
    latest = out[date_col].max()
    if pd.isna(latest):
        return out
    cutoff = latest - pd.DateOffset(years=5)
    return out.loc[out[date_col].ge(cutoff)].reset_index(drop=True)


def _market_breadth_snapshot_frame(breadth: pd.DataFrame) -> pd.DataFrame:
    columns = [
        "Metric",
        "Source Date",
        "Age (Days)",
        "Min",
        "Current",
        "Max",
        "Range Position %",
        "Low",
        "Mid",
        "High",
        "Marker",
    ]
    if breadth is None or breadth.empty:
        return pd.DataFrame(columns=columns)
    recent = _last_5y(breadth)
    specs = [
        ("% Above SMA200 (broad NSE)", ["PctAbove200"]),
        ("PE 5Y Percentile (20D avg)", ["PEPctile5YSMA20", "PEPctile5Y"]),
        ("New High / Low Ratio (10D avg)", ["HighLowRatioSMA10", "HighLowRatio", "NetNewHighs", "NetNewHighsPct"]),
    ]
    latest_date = pd.to_datetime(recent.get("Date"), errors="coerce").max()
    rows: list[dict[str, Any]] = []
    for metric, candidates in specs:
        column = next((name for name in candidates if name in recent.columns), None)
        if column is None:
            continue
        numeric = pd.to_numeric(recent[column], errors="coerce")
        series = numeric.dropna()
        if series.empty:
            continue
        current_index = series.index[-1]
        source_date = pd.to_datetime(recent.loc[current_index, "Date"], errors="coerce")
        source_date_text = "" if pd.isna(source_date) else source_date.date().isoformat()
        source_age_days = ""
        if not pd.isna(latest_date) and not pd.isna(source_date):
            source_age_days = int((latest_date.normalize() - source_date.normalize()).days)
        current = float(series.iloc[-1])
        min_value = float(series.min())
        max_value = float(series.max())
        span = max_value - min_value
        pct = 50.0 if span == 0 else max(0.0, min(100.0, ((current - min_value) / span) * 100.0))
        marker = "Low" if pct < 33 else "Mid" if pct < 67 else "High"
        rows.append(
            {
                "Metric": metric,
                "Source Date": source_date_text,
                "Age (Days)": source_age_days,
                "Min": round(min_value, 2),
                "Current": round(current, 2),
                "Max": round(max_value, 2),
                "Range Position %": round(pct, 1),
                "Low": "*" if marker == "Low" else "",
                "Mid": "*" if marker == "Mid" else "",
                "High": "*" if marker == "High" else "",
                "Marker": marker,
            }
        )
    return pd.DataFrame(rows, columns=columns)




def _sector_rotation_frame(frame: pd.DataFrame) -> pd.DataFrame:
    columns = ["date", "industry", "rs_ratio", "rs_momentum", "quadrant", "alpha_20d"]
    if frame is None or frame.empty:
        return pd.DataFrame(columns=columns)
    out = pd.DataFrame(
        {
            "date": frame.get("date", ""),
            "industry": frame.get("industry", frame.get("Sector", frame.get("sector", ""))),
            "rs_ratio": pd.to_numeric(frame.get("rs_ratio", frame.get("RS", "")), errors="coerce"),
            "rs_momentum": pd.to_numeric(frame.get("rs_momentum", frame.get("Momentum", "")), errors="coerce"),
            "quadrant": frame.get("quadrant", frame.get("Quadrant", "")),
            "alpha_20d": pd.to_numeric(frame.get("alpha_20d", pd.Series(pd.NA, index=frame.index)), errors="coerce"),
        }
    )
    out = out.dropna(subset=["rs_ratio", "rs_momentum"]).copy()
    if "date" in out.columns:
        out.loc[:, "date"] = pd.to_datetime(out["date"], errors="coerce").dt.strftime("%Y-%m-%d")
        out = out.sort_values(["date", "industry"], ascending=[False, True], na_position="last", kind="stable")
    return out[columns].reset_index(drop=True)


def _sector_rotation_latest(frame: pd.DataFrame) -> pd.DataFrame:
    columns = ["Industry", "RS Ratio", "RS Momentum", "Quadrant", "Alpha20D"]
    if frame.empty:
        return pd.DataFrame(columns=columns)
    source = _sector_rotation_latest_points(frame)
    out = pd.DataFrame(
        {
            "Industry": source.get("industry", ""),
            "RS Ratio": pd.to_numeric(source.get("rs_ratio", ""), errors="coerce").round(2),
            "RS Momentum": pd.to_numeric(source.get("rs_momentum", ""), errors="coerce").round(2),
            "Quadrant": source.get("quadrant", ""),
            "Alpha20D": pd.to_numeric(source.get("alpha_20d", ""), errors="coerce").round(3),
        }
    )
    return (
        out.sort_values(["Quadrant", "RS Ratio"], ascending=[True, False], na_position="last", kind="stable")
        .head(25)
        .reset_index(drop=True)
    )


def _sector_rotation_latest_points(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame.copy()
    source = frame.copy()
    if "industry" not in source.columns:
        return source
    source.loc[:, "_industry_key"] = source["industry"].fillna("").astype(str).str.strip().str.casefold()
    source = source.loc[source["_industry_key"].ne("")].copy()
    if source.empty:
        return source.drop(columns=["_industry_key"], errors="ignore")
    if "date" in source.columns:
        source.loc[:, "_date_sort"] = pd.to_datetime(source["date"], errors="coerce")
        source = source.sort_values(["_date_sort", "industry"], ascending=[False, True], na_position="last", kind="stable")
    source = source.drop_duplicates("_industry_key", keep="first")
    return source.drop(columns=["_industry_key", "_date_sort"], errors="ignore").reset_index(drop=True)




def _sector_quadrant_guide_frame() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"Quadrant": "Leading", "Relative Strength": "Above 100", "Momentum": "Above 100", "Operator Read": "Leadership with positive momentum"},
            {"Quadrant": "Weakening", "Relative Strength": "Above 100", "Momentum": "Below 100", "Operator Read": "Leadership losing momentum"},
            {"Quadrant": "Improving", "Relative Strength": "Below 100", "Momentum": "Above 100", "Operator Read": "Early rotation candidate"},
            {"Quadrant": "Lagging", "Relative Strength": "Below 100", "Momentum": "Below 100", "Operator Read": "Avoid until strength improves"},
        ]
    )


def _sector_rotation_chart_requests(
    *,
    manager: GoogleSheetsManager,
    visible_worksheet: Any,
    data_worksheet: Any | None,
    rotation_frame: pd.DataFrame,
) -> list[dict[str, Any]]:
    if data_worksheet is None or rotation_frame.empty:
        return []
    latest = _sector_rotation_latest(rotation_frame)
    if latest.empty:
        return []
    visible_sheet_id = int(visible_worksheet.id)
    data_sheet_id = int(data_worksheet.id)
    latest_date = rotation_frame["date"].dropna().max() if "date" in rotation_frame.columns else None
    latest_rows = _sector_rotation_latest_points(rotation_frame)
    latest_rows = latest_rows.head(60)
    start_idx = 0
    end_idx = min(len(latest_rows) + 1, DATA_SECTOR_HISTORY_MAX_ROWS + 1)
    return _existing_chart_delete_requests(manager, visible_sheet_id) + [
        {
            "addChart": {
                "chart": {
                    "spec": {
                        "title": "Sector Rotation: Relative Strength vs Momentum",
                        "subtitle": f"Latest sector points{f' as of {latest_date}' if latest_date else ''}",
                        "basicChart": {
                            "chartType": "SCATTER",
                            "legendPosition": "NO_LEGEND",
                            "headerCount": 1,
                            "axis": [
                                {"position": "BOTTOM_AXIS", "title": "Relative Strength / RS Ratio"},
                                {"position": "LEFT_AXIS", "title": "Momentum / RS Momentum"},
                            ],
                            "domains": [{"domain": _chart_range(data_sheet_id, start_idx, end_idx, 2)}],
                            "series": [_chart_series(data_sheet_id, start_idx, end_idx, 3)],
                        },
                    },
                    "position": {
                        "overlayPosition": {
                            "anchorCell": {"sheetId": visible_sheet_id, "rowIndex": 8, "columnIndex": 0},
                            "offsetXPixels": 8,
                            "offsetYPixels": 8,
                            "widthPixels": 900,
                            "heightPixels": 430,
                        }
                    },
                }
            }
        }
    ]


def _minimal_sector_frame(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=["Sector", "Rank", "RS", "Momentum", "Quadrant"])
    out = pd.DataFrame(
        {
            "Sector": df.get("Sector", df.get("sector", "")),
            "Rank": df.get("RS_rank", df.get("rank", "")),
            "RS": df.get("RS", df.get("rs", "")),
            "Momentum": df.get("Momentum", df.get("momentum", "")),
            "Quadrant": df.get("Quadrant", df.get("quadrant", df.get("state", ""))),
        }
    )
    out = _to_numeric(out, ["Rank"], 0)
    out = _to_numeric(out, ["RS", "Momentum"], 2)
    out = out.sort_values(["Rank", "RS"], ascending=[True, False], na_position="last")
    return out.reset_index(drop=True).copy()




























































def _load_operational_breadth(project_root: Path) -> pd.DataFrame:
    breadth_df = load_operational_breadth_frame(project_root)
    if breadth_df.empty:
        return pd.DataFrame(
            columns=[
                "Date",
                "PctAbove200",
                "New52WHighs",
                "New52WLows",
                "HighLowRatio",
                "HighLowRatioSMA10",
                "Advancers",
                "Decliners",
                "Unchanged",
                "ADNet",
                "ADPct",
                "ADPctSMA10",
                "ADPctSMA20",
                "ADPctSum63",
                "ADZ252",
                "ADLine",
                "NetNewHighs",
                "NetNewHighsPct",
                "IndexLevel",
                "PEPctile5Y",
                "PEPctile5YSMA20",
            ]
        )
    return breadth_df.rename(
        columns={
            "trade_date": "Date",
            "pct_above_sma200": "PctAbove200",
            "new_52w_highs": "New52WHighs",
            "new_52w_lows": "New52WLows",
            "high_low_ratio": "HighLowRatio",
            "high_low_ratio_sma10": "HighLowRatioSMA10",
            "advancers": "Advancers",
            "decliners": "Decliners",
            "unchanged": "Unchanged",
            "ad_net": "ADNet",
            "ad_pct": "ADPct",
            "ad_pct_sma10": "ADPctSMA10",
            "ad_pct_sma20": "ADPctSMA20",
            "ad_pct_sum63": "ADPctSum63",
            "ad_z252": "ADZ252",
            "ad_line": "ADLine",
            "net_new_highs": "NetNewHighs",
            "net_new_highs_pct": "NetNewHighsPct",
            "index_level": "IndexLevel",
            "pe_pctile_5y": "PEPctile5Y",
            "pe_pctile_5y_sma20": "PEPctile5YSMA20",
        }
    )[
        [
            "Date",
            "PctAbove200",
            "New52WHighs",
            "New52WLows",
            "HighLowRatio",
            "HighLowRatioSMA10",
            "Advancers",
            "Decliners",
            "Unchanged",
            "ADNet",
            "ADPct",
            "ADPctSMA10",
            "ADPctSMA20",
            "ADPctSum63",
            "ADZ252",
            "ADLine",
            "NetNewHighs",
            "NetNewHighsPct",
            "IndexLevel",
            "PEPctile5Y",
            "PEPctile5YSMA20",
        ]
    ].reset_index(drop=True)


def _chart_range(sheet_id: int, start_idx: int, end_idx: int, column: int) -> dict[str, Any]:
    return {
        "sourceRange": {
            "sources": [
                {
                    "sheetId": sheet_id,
                    "startRowIndex": start_idx,
                    "endRowIndex": end_idx,
                    "startColumnIndex": column,
                    "endColumnIndex": column + 1,
                }
            ]
        }
    }


def _chart_series(sheet_id: int, start_idx: int, end_idx: int, column: int, axis: str = "LEFT_AXIS") -> dict[str, Any]:
    return {
        "series": _chart_range(sheet_id, start_idx, end_idx, column),
        "targetAxis": axis,
    }


def _existing_chart_delete_requests(manager: GoogleSheetsManager, sheet_id: int) -> list[dict[str, Any]]:
    if manager.spreadsheet is None:
        return []
    try:
        metadata = manager.fetch_sheet_metadata() if hasattr(manager, "fetch_sheet_metadata") else {}
    except Exception:
        return []
    requests: list[dict[str, Any]] = []
    for sheet in metadata.get("sheets", []):
        properties = sheet.get("properties", {})
        if int(properties.get("sheetId", -1)) != int(sheet_id):
            continue
        for chart in sheet.get("charts", []):
            chart_id = chart.get("chartId")
            if chart_id is not None:
                requests.append({"deleteEmbeddedObject": {"objectId": chart_id}})
    return requests




def _retire_operator_tabs(manager: GoogleSheetsManager) -> dict[str, Any]:
    """Hide tabs this workbook no longer writes. Nothing is ever deleted."""
    cleanup: dict[str, Any] = {}
    try:
        date_tabs = [title for title in manager.list_worksheets() if _DATE_TAB.fullmatch(title)]
        cleanup["retired_tabs"] = manager.hide_worksheets([*RETIRED_OPERATOR_TABS, *date_tabs])
        cleanup["reordered"] = manager.reorder_worksheets(OPERATOR_TAB_ORDER)
    except Exception as exc:  # tidying must never fail the publish
        logger.warning("Operator workbook tidy-up failed: %s", exc)
        cleanup["error"] = str(exc)
    return cleanup


def publish_dashboard_payload(
    payload: Dict[str, Any],
    *,
    project_root: str | Path | None = None,
    run_date: str | None = None,
    sector_df: pd.DataFrame | None = None,
    sector_rotation_df: pd.DataFrame | None = None,
    decision_bundle: PublishDecisionBundle | None = None,
) -> Dict[str, Any]:
    """Write 04_Sector_Leadership and 05_Market_Breadth, then hide retired tabs."""
    manager = GoogleSheetsManager()
    if not manager.open_spreadsheet():
        message = manager.last_error or "spreadsheet unavailable"
        raise RuntimeError(f"Dashboard publish failed: {message}")

    source_sector = sector_df if isinstance(sector_df, pd.DataFrame) and not sector_df.empty else _frame(payload.get("sector_dashboard", []))
    source_sector_rotation = sector_rotation_df if isinstance(sector_rotation_df, pd.DataFrame) and not sector_rotation_df.empty else pd.DataFrame()
    bundle = decision_bundle or build_publish_decision_bundle(
        run_date=run_date or payload.get("summary", {}).get("run_date") or datetime.now().strftime("%Y-%m-%d"),
        sector_dashboard=source_sector,
    )

    sector_rotation = _sector_rotation_frame(source_sector_rotation)
    sector_hidden_frame = _sector_rotation_latest_points(sector_rotation) if not sector_rotation.empty else source_sector
    sector_data_worksheet = _write_hidden_data_sheet(
        manager=manager,
        sheet_name=DATA_SECTOR_HISTORY_SHEET,
        frame=sector_hidden_frame,
        max_rows=DATA_SECTOR_HISTORY_MAX_ROWS,
        max_cols=VISIBLE_SHEET_MAX_COLS,
    )
    sector_sections = (
        [
            ("SECTOR ROTATION", _sector_rotation_latest(sector_rotation)),
            ("QUADRANT GUIDE", _sector_quadrant_guide_frame()),
        ]
        if not sector_rotation.empty
        else [
            ("SECTOR LEADERSHIP", bundle.sector_leaders),
            ("SECTOR CONTEXT", _minimal_sector_frame(source_sector)),
        ]
    )
    sector_chart_requests = _sector_rotation_chart_requests(
        manager=manager,
        visible_worksheet=manager.get_or_create_sheet(SECTOR_LEADERSHIP_SHEET, rows=VISIBLE_SHEET_MAX_ROWS, cols=VISIBLE_SHEET_MAX_COLS),
        data_worksheet=sector_data_worksheet,
        rotation_frame=sector_rotation,
    ) if not sector_rotation.empty else []
    _write_visible_grid_sheet(
        manager=manager,
        sheet_name=SECTOR_LEADERSHIP_SHEET,
        sections=sector_sections,
        extra_requests=sector_chart_requests,
    )

    breadth = _load_operational_breadth(Path(project_root) if project_root else Path(__file__).resolve().parents[1])
    _write_table_sheet(
        manager=manager,
        sheet_name=MARKET_BREADTH_SHEET,
        frame=_market_breadth_snapshot_frame(breadth),
    )

    cleanup = _retire_operator_tabs(manager)

    logger.info("Operator workbook updated: %s, %s", SECTOR_LEADERSHIP_SHEET, MARKET_BREADTH_SHEET)
    quota_meta = manager.quota_metadata() if hasattr(manager, "quota_metadata") else {}
    return {
        "sector_sheet_name": SECTOR_LEADERSHIP_SHEET,
        "breadth_sheet_name": MARKET_BREADTH_SHEET,
        "cleanup": cleanup,
        **quota_meta,
    }


__all__ = ["publish_dashboard_payload"]
