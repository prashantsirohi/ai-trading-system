"""Governed loader for the system benchmark index.

The canonical liquidity benchmark is the adjusted-close, monthly
point-in-time top-1000 liquid equal-weight index stored in
``ohlcv.duckdb::_index_catalog`` under ``UNIV_TOP1000``.

Legacy calibration manifests using ``universe_index_daily:UNIV_TOP1000_MCAP:equal_weight``
remain supported for reproducibility; ``universe_index_daily`` is otherwise
scoped to market-cap-ranked valuation and breadth analytics.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd

BENCHMARK_SYMBOL = "UNIV_TOP1000"
BENCHMARK_SOURCE = "_index_catalog:UNIV_TOP1000"
_ALLOWED_TABLES = frozenset({"_index_catalog", "universe_index_daily"})


def load_benchmark_levels(
    ohlcv_db: Path | str,
    *,
    source: str = BENCHMARK_SOURCE,
    through_date: str | None = None,
) -> pd.DataFrame:
    """Return the benchmark daily series as ``date``/``close`` columns.

    Supports ``_index_catalog:<index_code>`` (canonical) and legacy
    ``universe_index_daily:<universe_id>:<index_type>``. Raises when the
    source is unsupported, the table is missing, or no rows are returned.
    """
    parts = [part.strip() for part in str(source).split(":")]
    if len(parts) not in (2, 3) or parts[0] not in _ALLOWED_TABLES:
        raise ValueError(f"Unsupported benchmark source: {source!r}")
    table = parts[0]
    conn = duckdb.connect(str(ohlcv_db), read_only=True)
    try:
        exists = bool(conn.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [table]
        ).fetchone()[0])
        if not exists:
            raise RuntimeError(f"benchmark source table {table} is missing from {ohlcv_db}")
        clause = "AND date <= CAST(? AS DATE)" if through_date else ""
        if table == "_index_catalog":
            if len(parts) != 2:
                raise ValueError(f"Unsupported benchmark source: {source!r}")
            params: list[object] = [parts[1]]
            if through_date:
                params.append(through_date)
            frame = conn.execute(
                f"""
                SELECT CAST(date AS DATE) AS date, close
                FROM _index_catalog
                WHERE index_code = ? {clause}
                ORDER BY date
                """,
                params,
            ).fetchdf()
        else:
            if len(parts) != 3:
                raise ValueError(f"Unsupported benchmark source: {source!r}")
            params = [parts[1], parts[2]]
            if through_date:
                params.append(through_date)
            frame = conn.execute(
                f"""
                SELECT CAST(date AS DATE) AS date, level AS close
                FROM universe_index_daily
                WHERE universe_id = ? AND index_type = ? {clause}
                ORDER BY date
                """,
                params,
            ).fetchdf()
    finally:
        conn.close()
    if frame.empty:
        raise RuntimeError(f"benchmark source {source} returned no rows from {ohlcv_db}")
    frame["date"] = pd.to_datetime(frame["date"]).dt.normalize()
    return frame


def load_benchmark_as_market_rows(
    ohlcv_db: Path | str,
    *,
    exchange: str,
    through_date: str,
    symbol: str = BENCHMARK_SYMBOL,
    source: str = BENCHMARK_SOURCE,
) -> pd.DataFrame:
    """Return the benchmark shaped as OHLCV market-frame rows for one exchange."""
    levels = load_benchmark_levels(ohlcv_db, source=source, through_date=through_date)
    return pd.DataFrame({
        "symbol_id": symbol,
        "exchange": exchange,
        "timestamp": levels["date"],
        "open": levels["close"],
        "high": levels["close"],
        "low": levels["close"],
        "close": levels["close"],
        "volume": 0,
    })
