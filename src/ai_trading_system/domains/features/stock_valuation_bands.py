"""Stock-level own-history valuation bands for PE, PS, and PB."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb
import pandas as pd

from ai_trading_system.domains.features.valuation_schema import ensure_valuation_schema


WINDOW_3Y = 756
WINDOW_5Y = 1260
METRICS = ("pe", "ps", "pb")


@dataclass(frozen=True)
class StockValuationBandsResult:
    status: str
    rows: int
    symbols: int
    start_date: str | None
    end_date: str | None
    latest_rows: int
    latest_date: str | None


def refresh_stock_valuation_bands(
    *,
    ohlcv_db_path: str | Path,
    from_date: str | None = None,
    to_date: str | None = None,
    universe_id: str = "UNIV_TOP1000_MCAP",
    min_history_days_3y: int = 504,
    min_history_days_5y: int = 756,
    output_csv: str | Path | None = None,
    skip_if_current: bool = False,
) -> StockValuationBandsResult:
    """Refresh stock valuation bands from `stock_valuation_daily`."""

    universe_id = str(universe_id or "UNIV_TOP1000_MCAP").strip().upper()
    conn = duckdb.connect(str(ohlcv_db_path))
    try:
        ensure_valuation_schema(conn)
        requested_from = str(from_date)[:10] if from_date else None
        requested_to = str(to_date)[:10] if to_date else requested_from
        if skip_if_current and requested_from and requested_to and _bands_current(
            conn,
            universe_id=universe_id,
            from_date=requested_from,
            to_date=requested_to,
        ):
            latest = _load_latest_bands(conn, universe_id=universe_id, to_date=requested_to)
            _write_output(latest, output_csv)
            latest_date = (
                str(pd.to_datetime(latest["date"]).dt.date.max()) if not latest.empty else requested_to
            )
            return StockValuationBandsResult(
                status="skipped_current",
                rows=0,
                symbols=int(latest["symbol"].nunique()) if not latest.empty else 0,
                start_date=requested_from,
                end_date=requested_to,
                latest_rows=int(len(latest)),
                latest_date=latest_date,
            )
        bands = _build_bands_sql(
            conn,
            universe_id=universe_id,
            from_date=from_date,
            to_date=to_date,
            min_history_days_3y=int(min_history_days_3y),
            min_history_days_5y=int(min_history_days_5y),
        )
        if bands.empty:
            _write_output(pd.DataFrame(), output_csv)
            return StockValuationBandsResult("empty", 0, 0, None, None, 0, None)
        start = str(pd.to_datetime(bands["date"]).dt.date.min())
        end = str(pd.to_datetime(bands["date"]).dt.date.max())
        conn.execute(
            """
            DELETE FROM stock_valuation_bands
            WHERE universe_id = ?
              AND date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
            """,
            [universe_id, start, end],
        )
        _insert_bands(conn, bands)
    finally:
        conn.close()

    latest_date = str(pd.to_datetime(bands["date"]).dt.date.max())
    latest = bands.loc[pd.to_datetime(bands["date"]).dt.date.astype(str).eq(latest_date)].copy()
    _write_output(latest, output_csv)
    return StockValuationBandsResult(
        status="completed",
        rows=int(len(bands)),
        symbols=int(bands["symbol"].nunique()),
        start_date=start,
        end_date=end,
        latest_rows=int(len(latest)),
        latest_date=latest_date,
    )


def _bands_current(
    conn: duckdb.DuckDBPyConnection,
    *,
    universe_id: str,
    from_date: str,
    to_date: str,
) -> bool:
    exists = conn.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'stock_valuation_bands'"
    ).fetchone()[0]
    if not exists:
        return False
    band_row = conn.execute(
        """
        SELECT COUNT(DISTINCT date), COUNT(DISTINCT symbol)
        FROM stock_valuation_bands
        WHERE universe_id = ?
          AND date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
        """,
        [universe_id, from_date, to_date],
    ).fetchone()
    if not band_row or int(band_row[0] or 0) <= 0:
        return False
    source_row = conn.execute(
        """
        SELECT COUNT(DISTINCT symbol)
        FROM stock_valuation_daily
        WHERE universe_id = ?
          AND date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
        """,
        [universe_id, from_date, to_date],
    ).fetchone()
    source_symbols = int(source_row[0] or 0) if source_row else 0
    band_symbols = int(band_row[1] or 0)
    return source_symbols > 0 and band_symbols >= source_symbols


def _load_latest_bands(
    conn: duckdb.DuckDBPyConnection,
    *,
    universe_id: str,
    to_date: str,
) -> pd.DataFrame:
    return conn.execute(
        """
        SELECT *
        FROM stock_valuation_bands
        WHERE universe_id = ?
          AND date = (
              SELECT MAX(date)
              FROM stock_valuation_bands
              WHERE universe_id = ?
                AND date <= CAST(? AS DATE)
          )
        ORDER BY symbol
        """,
        [universe_id, universe_id, to_date],
    ).df()


_SYMBOL_BATCH = 100
_SPECS = {"pe": "pe_ttm", "ps": "ps_ttm", "pb": "pb"}


def _build_bands_sql(
    conn: duckdb.DuckDBPyConnection,
    *,
    universe_id: str,
    from_date: str | None,
    to_date: str | None,
    min_history_days_3y: int,
    min_history_days_5y: int,
) -> pd.DataFrame:
    """Compute window stats only for output dates; windows are the last N rows per symbol."""

    to_filter = " AND date <= CAST(? AS DATE)" if to_date else ""
    to_params = [str(to_date)[:10]] if to_date else []
    out_filter = ""
    out_params: list[str] = []
    if from_date:
        out_filter += " AND date >= CAST(? AS DATE)"
        out_params.append(str(from_date)[:10])
    if to_date:
        out_filter += " AND date <= CAST(? AS DATE)"
        out_params.append(str(to_date)[:10])
    symbols = [
        row[0]
        for row in conn.execute(
            f"SELECT DISTINCT symbol FROM stock_valuation_daily WHERE universe_id = ?{out_filter} ORDER BY symbol",
            [universe_id, *out_params],
        ).fetchall()
    ]
    aggregates = []
    for prefix in _SPECS:
        for years, window in (("3y", WINDOW_3Y), ("5y", WINDOW_5Y)):
            win = f"w.rn > o.rn - {window}"
            aggregates.append(f"median(w.{prefix}_v) FILTER (WHERE {win}) AS {prefix}_median_{years}")
            aggregates.append(
                f"CASE WHEN o.{prefix}_v IS NULL THEN NULL ELSE "
                f"count(w.{prefix}_v) FILTER (WHERE {win} AND w.{prefix}_v <= o.{prefix}_v) * 100.0 "
                f"/ count(w.{prefix}_v) FILTER (WHERE {win}) END AS {prefix}_pctile_{years}"
            )
    value_cols = ", ".join(
        f"CASE WHEN {col} > 0 AND NOT isnan({col}) THEN {col} END AS {prefix}_v" for prefix, col in _SPECS.items()
    )
    group_cols = "o.universe_id, o.date, o.symbol, o.sector_name, o.rn, " + ", ".join(
        f"o.{prefix}_v" for prefix in _SPECS
    )
    sql = f"""
        WITH s AS (
            SELECT universe_id, date, symbol, sector_name, {value_cols},
                   row_number() OVER (PARTITION BY symbol ORDER BY date) AS rn
            FROM stock_valuation_daily
            WHERE universe_id = ?{to_filter} AND symbol IN ({{placeholders}})
        )
        SELECT o.universe_id, o.date, o.symbol, o.sector_name,
               o.pe_v AS pe_ttm, o.ps_v AS ps_ttm, o.pb_v AS pb,
               {', '.join(aggregates)},
               least(o.rn, {WINDOW_3Y}) AS observations_3y,
               least(o.rn, {WINDOW_5Y}) AS observations_5y
        FROM (SELECT * FROM s WHERE true{out_filter}) o
        JOIN s w ON w.symbol = o.symbol AND w.rn BETWEEN o.rn - {WINDOW_5Y - 1} AND o.rn
        GROUP BY {group_cols}
        ORDER BY o.symbol, o.date
    """
    frames = []
    for start in range(0, len(symbols), _SYMBOL_BATCH):
        batch = symbols[start : start + _SYMBOL_BATCH]
        placeholders = ", ".join("?" for _ in batch)
        frames.append(
            conn.execute(
                sql.replace("{placeholders}", placeholders),
                [universe_id, *to_params, *batch, *out_params],
            ).df()
        )
    if not frames:
        return pd.DataFrame()
    bands = pd.concat(frames, ignore_index=True)
    for prefix, column in _SPECS.items():
        values = bands[column]
        bands[f"{prefix}_vs_3y_median_pct"] = _vs_median(values, bands[f"{prefix}_median_3y"])
        bands[f"{prefix}_vs_5y_median_pct"] = _vs_median(values, bands[f"{prefix}_median_5y"])
    scored = bands.apply(
        lambda row: _score_row(
            row,
            min_history_days_3y=min_history_days_3y,
            min_history_days_5y=min_history_days_5y,
        ),
        axis=1,
        result_type="expand",
    )
    bands["valuation_history_score"] = scored["score"]
    bands["valuation_history_bucket"] = scored["bucket"]
    bands["valuation_reason"] = scored["reason"]
    bands["created_at"] = pd.Timestamp.utcnow().tz_localize(None)
    return bands[_columns()]


def _vs_median(values: pd.Series, median: pd.Series) -> pd.Series:
    median = pd.to_numeric(median, errors="coerce")
    return ((values / median.where(median.gt(0))) - 1.0) * 100.0


def _score_row(row: pd.Series, *, min_history_days_3y: int, min_history_days_5y: int) -> dict[str, object]:
    if int(row.get("observations_5y") or 0) < min_history_days_5y and int(row.get("observations_3y") or 0) < min_history_days_3y:
        return {"score": 50.0, "bucket": "INSUFFICIENT_HISTORY", "reason": "Insufficient stock valuation history"}

    scores = {metric: _metric_score(row, metric) for metric in METRICS}
    pe_available = pd.notna(row.get("pe_ttm")) and float(row.get("pe_ttm")) > 0
    if pe_available:
        score = 0.40 * _neutral(scores["pe"]) + 0.35 * _neutral(scores["ps"]) + 0.25 * _neutral(scores["pb"])
    else:
        score = 0.60 * _neutral(scores["ps"]) + 0.40 * _neutral(scores["pb"])

    low = [_is_low(row, metric) for metric in METRICS]
    below = [_is_below_median(row, metric) for metric in METRICS]
    high = [_is_high(row, metric) for metric in METRICS]
    above = [_is_above_median(row, metric) for metric in METRICS]
    if sum(high) >= 2:
        bucket = "EXPENSIVE_VS_HISTORY"
    elif sum(low) >= 2:
        bucket = "DEEPLY_BELOW_HISTORY"
    elif sum(below) >= 2:
        bucket = "BELOW_OWN_MEDIAN"
    elif 45 <= score <= 65:
        bucket = "FAIR_VALUE"
    elif sum(above) >= 2:
        bucket = "ABOVE_OWN_MEDIAN"
    else:
        bucket = "FAIR_VALUE"
    return {"score": round(float(score), 2), "bucket": bucket, "reason": _valuation_reason(row, bucket)}


def _metric_score(row: pd.Series, metric: str) -> float | None:
    current = row.get("pe_ttm" if metric == "pe" else f"{metric}_ttm" if metric == "ps" else "pb")
    median = row.get(f"{metric}_median_5y")
    pctile = row.get(f"{metric}_pctile_5y")
    if pd.isna(current) or float(current) <= 0:
        return None
    current = float(current)
    median = float(median) if pd.notna(median) and float(median) > 0 else None
    pctile = float(pctile) if pd.notna(pctile) else None
    if (pctile is not None and pctile <= 20) or (median is not None and current <= 0.80 * median):
        return 85.0
    if median is not None and current <= median:
        return 70.0
    if median is not None and current <= 1.15 * median:
        return 55.0
    if (pctile is not None and pctile >= 80) or (median is not None and current >= 1.25 * median):
        return 25.0
    return 50.0


def _neutral(value: float | None) -> float:
    return 50.0 if value is None or pd.isna(value) else float(value)


def _metric_value(row: pd.Series, metric: str) -> float | None:
    column = "pe_ttm" if metric == "pe" else "ps_ttm" if metric == "ps" else "pb"
    value = row.get(column)
    return float(value) if pd.notna(value) and float(value) > 0 else None


def _is_low(row: pd.Series, metric: str) -> bool:
    current = _metric_value(row, metric)
    median = row.get(f"{metric}_median_5y")
    pctile = row.get(f"{metric}_pctile_5y")
    return current is not None and (
        (pd.notna(pctile) and float(pctile) <= 20)
        or (pd.notna(median) and float(median) > 0 and current <= 0.80 * float(median))
    )


def _is_below_median(row: pd.Series, metric: str) -> bool:
    current = _metric_value(row, metric)
    median = row.get(f"{metric}_median_5y")
    return current is not None and pd.notna(median) and float(median) > 0 and current <= float(median)


def _is_high(row: pd.Series, metric: str) -> bool:
    current = _metric_value(row, metric)
    median = row.get(f"{metric}_median_5y")
    pctile = row.get(f"{metric}_pctile_5y")
    return current is not None and (
        (pd.notna(pctile) and float(pctile) >= 80)
        or (pd.notna(median) and float(median) > 0 and current >= 1.25 * float(median))
    )


def _is_above_median(row: pd.Series, metric: str) -> bool:
    current = _metric_value(row, metric)
    median = row.get(f"{metric}_median_5y")
    return current is not None and pd.notna(median) and float(median) > 0 and current > float(median)


def _valuation_reason(row: pd.Series, bucket: str) -> str:
    if bucket == "INSUFFICIENT_HISTORY":
        return "Insufficient stock valuation history"
    low_metrics = [metric.upper() for metric in METRICS if _is_low(row, metric)]
    below_metrics = [metric.upper() for metric in METRICS if _is_below_median(row, metric)]
    high_metrics = [metric.upper() for metric in METRICS if _is_high(row, metric)]
    if bucket == "EXPENSIVE_VS_HISTORY" and high_metrics:
        return f"Expensive: {'/'.join(high_metrics)} above 80th percentile or 1.25x own 5Y median"
    if bucket == "DEEPLY_BELOW_HISTORY" and low_metrics:
        return f"{' and '.join(low_metrics[:2])} below 20th percentile or 0.80x own 5Y median"
    if bucket == "BELOW_OWN_MEDIAN" and below_metrics:
        return f"{'/'.join(below_metrics)} below own 5Y median"
    if bucket == "ABOVE_OWN_MEDIAN":
        return "At least two valuation metrics above own 5Y median"
    return "Fair versus own valuation history"


def _insert_bands(conn: duckdb.DuckDBPyConnection, bands: pd.DataFrame) -> None:
    columns = _columns()
    conn.register("_stock_valuation_bands_frame", bands[columns])
    try:
        conn.execute(
            f"""
            INSERT INTO stock_valuation_bands ({', '.join(columns)})
            SELECT {', '.join(columns)}
            FROM _stock_valuation_bands_frame
            """
        )
    finally:
        conn.unregister("_stock_valuation_bands_frame")


def _write_output(frame: pd.DataFrame, output_csv: str | Path | None) -> None:
    if output_csv is None:
        return
    path = Path(output_csv)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(path, index=False)


def _columns() -> list[str]:
    return [
        "universe_id",
        "date",
        "symbol",
        "sector_name",
        "pe_ttm",
        "ps_ttm",
        "pb",
        "pe_median_3y",
        "pe_median_5y",
        "ps_median_3y",
        "ps_median_5y",
        "pb_median_3y",
        "pb_median_5y",
        "pe_pctile_3y",
        "pe_pctile_5y",
        "ps_pctile_3y",
        "ps_pctile_5y",
        "pb_pctile_3y",
        "pb_pctile_5y",
        "pe_vs_3y_median_pct",
        "pe_vs_5y_median_pct",
        "ps_vs_3y_median_pct",
        "ps_vs_5y_median_pct",
        "pb_vs_3y_median_pct",
        "pb_vs_5y_median_pct",
        "valuation_history_score",
        "valuation_history_bucket",
        "valuation_reason",
        "observations_3y",
        "observations_5y",
        "created_at",
    ]


__all__ = ["StockValuationBandsResult", "refresh_stock_valuation_bands"]
