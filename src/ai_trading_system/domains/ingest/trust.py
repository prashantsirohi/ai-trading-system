"""Shared helpers for OHLC provenance, quarantine, and trust summaries."""

from __future__ import annotations

import math
from datetime import date
from pathlib import Path
from typing import Any, Iterable

import duckdb
import pandas as pd

from ai_trading_system.pipeline.contracts import TrustConfidenceEnvelope


CATALOG_TRUST_COLUMNS: dict[str, str] = {
    "provider": "VARCHAR",
    "provider_priority": "INTEGER",
    "validation_status": "VARCHAR",
    "validated_against": "VARCHAR",
    "ingest_run_id": "VARCHAR",
    "repair_batch_id": "VARCHAR",
    "provider_confidence": "DOUBLE",
    "provider_discrepancy_flag": "BOOLEAN",
    "provider_discrepancy_note": "VARCHAR",
    "adjusted_open": "DOUBLE",
    "adjusted_high": "DOUBLE",
    "adjusted_low": "DOUBLE",
    "adjusted_close": "DOUBLE",
    "adjustment_factor": "DOUBLE",
    "adjustment_source": "VARCHAR",
    "instrument_type": "VARCHAR",
    "is_benchmark": "BOOLEAN",
    "benchmark_label": "VARCHAR",
    "isin": "VARCHAR",
    "series": "VARCHAR",
    "trading_segment": "VARCHAR",
}

# Index catalog schemas for sectoral indices (NIFTY BANK, NIFTY AUTO, etc.)
INDEX_METADATA_COLUMNS: dict[str, str] = {
    "index_code": "VARCHAR PRIMARY KEY",
    "display_name": "VARCHAR NOT NULL",
    "family": "VARCHAR",
    "is_sectoral": "BOOLEAN DEFAULT TRUE",
    "benchmark_for": "VARCHAR",
    "source": "VARCHAR DEFAULT 'nseindia'",
    "active": "BOOLEAN DEFAULT TRUE",
    "created_at": "TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
    "updated_at": "TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
}

INDEX_CATALOG_COLUMNS: dict[str, str] = {
    "index_code": "VARCHAR NOT NULL",
    "date": "DATE NOT NULL",
    "open": "DOUBLE",
    "high": "DOUBLE",
    "low": "DOUBLE",
    "close": "DOUBLE NOT NULL",
    "volume": "BIGINT",
    "value": "DOUBLE",
    "provider": "VARCHAR DEFAULT 'nseindia'",
    "ingest_run_id": "VARCHAR",
    "validated_at": "TIMESTAMP",
}

SECTOR_TO_INDEX_COLUMNS: dict[str, str] = {
    "system_sector": "VARCHAR PRIMARY KEY",
    "index_code": "VARCHAR NOT NULL",
    "index_name": "VARCHAR NOT NULL",
    "is_primary": "BOOLEAN DEFAULT TRUE",
    "fallback_index": "VARCHAR DEFAULT 'NIFTY_50'",
    "created_at": "TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
}


def _connect(db_path_or_conn: duckdb.DuckDBPyConnection | str | Path) -> tuple[duckdb.DuckDBPyConnection, bool]:
    if isinstance(db_path_or_conn, duckdb.DuckDBPyConnection):
        return db_path_or_conn, False
    conn = duckdb.connect(str(db_path_or_conn))
    return conn, True


def _table_columns(conn: duckdb.DuckDBPyConnection, table_name: str) -> set[str]:
    rows = conn.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_name = ?
        """,
        [table_name],
    ).fetchall()
    return {str(row[0]) for row in rows}


def effective_symbol_threshold(
    *,
    base_threshold: int,
    ratio_threshold: float,
    eligible_total: int,
) -> int:
    """Scale symbol-count tolerances with universe size while preserving a floor."""
    scaled_threshold = (
        math.ceil(max(0.0, float(eligible_total) * float(ratio_threshold)))
        if eligible_total > 0
        else 0
    )
    return max(int(base_threshold), int(scaled_threshold))


def load_critical_symbol_universe(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
    *,
    run_date: str | None = None,
    top_n: int = 1000,
    lookback_days: int = 365,
    min_recent_days: int = 1,
    extra_symbols: Iterable[str] | None = None,
) -> set[str]:
    """Return symbols important enough for quarantine rows to block production stages."""
    conn, should_close = _connect(db_path_or_conn)
    try:
        catalog_columns = _table_columns(conn, "_catalog")
        if not catalog_columns or "symbol_id" not in catalog_columns or "timestamp" not in catalog_columns:
            return {str(symbol).strip().upper() for symbol in (extra_symbols or []) if str(symbol).strip()}

        end_date = run_date
        if end_date:
            end_date = pd.Timestamp(end_date).date().isoformat()
        else:
            latest = conn.execute(
                "SELECT MAX(CAST(timestamp AS DATE)) FROM _catalog WHERE exchange = 'NSE'"
            ).fetchone()[0]
            end_date = str(latest) if latest is not None else None
        if not end_date:
            return {str(symbol).strip().upper() for symbol in (extra_symbols or []) if str(symbol).strip()}

        lookback_start = (
            pd.Timestamp(end_date) - pd.Timedelta(days=max(1, int(lookback_days)))
        ).date().isoformat()
        liquidity_symbols = conn.execute(
            """
            SELECT symbol_id
            FROM _catalog
            WHERE exchange = 'NSE'
              AND CAST(timestamp AS DATE) BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
              AND symbol_id IS NOT NULL
              AND close IS NOT NULL
              AND volume IS NOT NULL
              AND volume > 0
            GROUP BY symbol_id
            HAVING COUNT(*) >= ?
            ORDER BY MEDIAN(close * volume) DESC, AVG(close * volume) DESC, symbol_id
            LIMIT ?
            """,
            [lookback_start, end_date, max(1, int(min_recent_days)), max(1, int(top_n))],
        ).fetchall()
        symbols = {str(row[0]).strip().upper() for row in liquidity_symbols if str(row[0]).strip()}

        if "is_benchmark" in catalog_columns:
            benchmark_rows = conn.execute(
                """
                SELECT DISTINCT symbol_id
                FROM _catalog
                WHERE exchange = 'NSE'
                  AND COALESCE(is_benchmark, FALSE)
                  AND symbol_id IS NOT NULL
                """
            ).fetchall()
            symbols.update(str(row[0]).strip().upper() for row in benchmark_rows if str(row[0]).strip())

        symbols.update(str(symbol).strip().upper() for symbol in (extra_symbols or []) if str(symbol).strip())

        # Exclude symbols flagged as delisted/suspended/permanently_unavailable
        # via the symbol-state override registry. These are genuinely external
        # situations and should not block production gates.
        if _table_columns(conn, "_symbol_state_overrides"):
            blocked = load_blocking_symbol_overrides(conn, run_date=end_date)
            if blocked:
                symbols = {sym for sym in symbols if sym not in blocked}

        return symbols
    finally:
        if should_close:
            conn.close()


def ensure_data_trust_schema(db_path_or_conn: duckdb.DuckDBPyConnection | str | Path) -> None:
    conn, should_close = _connect(db_path_or_conn)
    try:
        for table_name in ("_catalog", "_catalog_history"):
            if not _table_columns(conn, table_name):
                continue
            existing = _table_columns(conn, table_name)
            for column_name, column_type in CATALOG_TRUST_COLUMNS.items():
                if column_name not in existing:
                    conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS _catalog_provenance (
                symbol_id VARCHAR,
                security_id VARCHAR,
                exchange VARCHAR,
                timestamp TIMESTAMP,
                provider VARCHAR,
                provider_priority INTEGER,
                validation_status VARCHAR,
                validated_against VARCHAR,
                provider_confidence DOUBLE,
                provider_discrepancy_flag BOOLEAN,
                provider_discrepancy_note VARCHAR,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                volume BIGINT,
                adjusted_open DOUBLE,
                adjusted_high DOUBLE,
                adjusted_low DOUBLE,
                adjusted_close DOUBLE,
                adjustment_factor DOUBLE,
                adjustment_source VARCHAR,
                instrument_type VARCHAR,
                is_benchmark BOOLEAN,
                benchmark_label VARCHAR,
                isin VARCHAR,
                ingest_run_id VARCHAR,
                repair_batch_id VARCHAR,
                recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        provenance_expected = {
            "provider_confidence": "DOUBLE",
            "provider_discrepancy_flag": "BOOLEAN",
            "provider_discrepancy_note": "VARCHAR",
            "adjusted_open": "DOUBLE",
            "adjusted_high": "DOUBLE",
            "adjusted_low": "DOUBLE",
            "adjusted_close": "DOUBLE",
            "adjustment_factor": "DOUBLE",
            "adjustment_source": "VARCHAR",
            "instrument_type": "VARCHAR",
            "is_benchmark": "BOOLEAN",
            "benchmark_label": "VARCHAR",
            "isin": "VARCHAR",
        }
        provenance_existing = _table_columns(conn, "_catalog_provenance")
        for column_name, column_type in provenance_expected.items():
            if column_name not in provenance_existing:
                conn.execute(f"ALTER TABLE _catalog_provenance ADD COLUMN {column_name} {column_type}")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS _catalog_quarantine (
                symbol_id VARCHAR,
                security_id VARCHAR,
                exchange VARCHAR,
                trade_date DATE,
                reason VARCHAR,
                status VARCHAR DEFAULT 'active',
                source_run_id VARCHAR,
                repair_batch_id VARCHAR,
                note VARCHAR,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                resolved_at TIMESTAMP
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_catalog_quarantine_scope
            ON _catalog_quarantine (exchange, trade_date, status, symbol_id)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_catalog_provenance_scope
            ON _catalog_provenance (exchange, timestamp, provider, symbol_id)
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS _symbol_state_overrides (
                symbol_id VARCHAR NOT NULL,
                exchange VARCHAR NOT NULL,
                state VARCHAR NOT NULL,
                effective_from DATE,
                effective_to DATE,
                reason VARCHAR,
                source VARCHAR,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_symbol_state_overrides_scope
            ON _symbol_state_overrides (exchange, symbol_id, effective_from)
            """
        )
    finally:
        if should_close:
            conn.close()


# Symbol-state vocabulary. Symbols in any of these states are excluded from
# the critical universe and therefore from blocking quarantine ratios.
SYMBOL_STATE_BLOCKING: frozenset[str] = frozenset({
    "delisted",
    "suspended",
    "permanently_unavailable",
})


def mark_symbol_state(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
    *,
    symbol_id: str,
    exchange: str,
    state: str,
    reason: str | None = None,
    effective_from: str | date | None = None,
    effective_to: str | date | None = None,
    source: str = "manual",
) -> None:
    """Insert (or replace) a symbol-state override row."""
    conn, should_close = _connect(db_path_or_conn)
    try:
        ensure_data_trust_schema(conn)
        conn.execute(
            """
            DELETE FROM _symbol_state_overrides
            WHERE symbol_id = ? AND exchange = ? AND state = ?
              AND COALESCE(effective_from, DATE '1900-01-01') = COALESCE(CAST(? AS DATE), DATE '1900-01-01')
            """,
            [symbol_id, exchange, state, effective_from],
        )
        conn.execute(
            """
            INSERT INTO _symbol_state_overrides
                (symbol_id, exchange, state, effective_from, effective_to, reason, source, created_at)
            VALUES (?, ?, ?, CAST(? AS DATE), CAST(? AS DATE), ?, ?, CURRENT_TIMESTAMP)
            """,
            [symbol_id, exchange, state, effective_from, effective_to, reason, source],
        )
    finally:
        if should_close:
            conn.close()


def clear_symbol_state(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
    *,
    symbol_id: str,
    exchange: str,
    state: str | None = None,
) -> int:
    """Delete override rows. If state is None, clear all states for the symbol.

    Returns the number of rows deleted.
    """
    conn, should_close = _connect(db_path_or_conn)
    try:
        ensure_data_trust_schema(conn)
        before = int(conn.execute(
            "SELECT COUNT(*) FROM _symbol_state_overrides WHERE symbol_id = ? AND exchange = ?"
            + (" AND state = ?" if state else ""),
            [symbol_id, exchange] + ([state] if state else []),
        ).fetchone()[0] or 0)
        if state:
            conn.execute(
                "DELETE FROM _symbol_state_overrides WHERE symbol_id = ? AND exchange = ? AND state = ?",
                [symbol_id, exchange, state],
            )
        else:
            conn.execute(
                "DELETE FROM _symbol_state_overrides WHERE symbol_id = ? AND exchange = ?",
                [symbol_id, exchange],
            )
        return before
    finally:
        if should_close:
            conn.close()


def load_blocking_symbol_overrides(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
    *,
    run_date: str | None = None,
    exchange: str = "NSE",
) -> set[str]:
    """Return the set of symbol_ids whose override state should exclude them
    from the critical universe on ``run_date``.
    """
    conn, should_close = _connect(db_path_or_conn)
    try:
        if not _table_columns(conn, "_symbol_state_overrides"):
            return set()
        run_date_clause = ""
        params: list[object] = [exchange, list(SYMBOL_STATE_BLOCKING)]
        if run_date:
            run_date_clause = (
                " AND (effective_from IS NULL OR effective_from <= CAST(? AS DATE))"
                " AND (effective_to IS NULL OR effective_to >= CAST(? AS DATE))"
            )
            params.extend([run_date, run_date])
        rows = conn.execute(
            f"""
            SELECT DISTINCT UPPER(TRIM(symbol_id))
            FROM _symbol_state_overrides
            WHERE exchange = ?
              AND state IN (SELECT UNNEST(?))
              {run_date_clause}
            """,
            params,
        ).fetchall()
        return {str(row[0]) for row in rows if row[0]}
    finally:
        if should_close:
            conn.close()


def sweep_stale_quarantine(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
    *,
    run_date: str,
    exchange: str = "NSE",
    stale_days: int = 14,
) -> dict[str, int]:
    """Mark long-stuck quarantine rows as ``permanently_unavailable``.

    Rows whose trade_date is older than ``run_date - stale_days`` AND whose
    symbol has no successful catalog row at-or-after that trade_date are
    flipped from ``status='active'`` to ``status='permanently_unavailable'``.
    The same symbols get a row in ``_symbol_state_overrides`` so the critical
    universe excludes them.

    Returns a counts dict for telemetry: ``{"flipped": N, "marked": M}``.
    """
    conn, should_close = _connect(db_path_or_conn)
    try:
        ensure_data_trust_schema(conn)
        if not _table_columns(conn, "_catalog_quarantine"):
            return {"flipped": 0, "marked": 0}

        candidate_rows = conn.execute(
            """
            SELECT q.symbol_id, MIN(q.trade_date) AS oldest_active_date
            FROM _catalog_quarantine q
            WHERE q.exchange = ?
              AND q.status = 'active'
              AND q.trade_date < CAST(? AS DATE) - INTERVAL (?) DAY
              AND NOT EXISTS (
                  SELECT 1 FROM _catalog c
                  WHERE c.exchange = q.exchange
                    AND UPPER(c.symbol_id) = UPPER(q.symbol_id)
                    AND CAST(c.timestamp AS DATE) >= q.trade_date
              )
            GROUP BY q.symbol_id
            """,
            [exchange, run_date, int(stale_days)],
        ).fetchall()
        symbols = [str(row[0]) for row in candidate_rows if row and row[0]]
        if not symbols:
            return {"flipped": 0, "marked": 0}

        flipped = 0
        for symbol in symbols:
            conn.execute(
                """
                UPDATE _catalog_quarantine
                SET status = 'permanently_unavailable',
                    resolved_at = CURRENT_TIMESTAMP,
                    note = COALESCE(note, '') || ' | swept stale ' || ?
                WHERE exchange = ?
                  AND symbol_id = ?
                  AND status = 'active'
                  AND trade_date < CAST(? AS DATE) - INTERVAL (?) DAY
                """,
                [run_date, exchange, symbol, run_date, int(stale_days)],
            )
            count = conn.execute(
                """
                SELECT COUNT(*) FROM _catalog_quarantine
                WHERE exchange = ? AND symbol_id = ? AND status = 'permanently_unavailable'
                """,
                [exchange, symbol],
            ).fetchone()[0] or 0
            flipped += int(count)

            mark_symbol_state(
                conn,
                symbol_id=symbol,
                exchange=exchange,
                state="permanently_unavailable",
                reason=f"sweep_stale_quarantine on {run_date} (stale_days={stale_days})",
                effective_from=run_date,
                source="auto_sweep",
            )

        return {"flipped": flipped, "marked": len(symbols)}
    finally:
        if should_close:
            conn.close()


def ensure_index_schema(db_path_or_conn: duckdb.DuckDBPyConnection | str | Path) -> None:
    """Ensure index catalog tables exist with proper schema."""
    conn, should_close = _connect(db_path_or_conn)
    try:
        # Create _index_metadata table
        existing_meta = _table_columns(conn, "_index_metadata")
        if not existing_meta:
            conn.execute("""
                CREATE TABLE _index_metadata (
                    index_code VARCHAR PRIMARY KEY,
                    display_name VARCHAR NOT NULL,
                    family VARCHAR,
                    is_sectoral BOOLEAN DEFAULT TRUE,
                    benchmark_for VARCHAR,
                    source VARCHAR DEFAULT 'nseindia',
                    active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            # Add columns if table existed but missing columns
        else:
            for col, dtype in INDEX_METADATA_COLUMNS.items():
                if col not in existing_meta:
                    conn.execute(f"ALTER TABLE _index_metadata ADD COLUMN {col} {dtype}")

        # Create _index_catalog table
        existing_cat = _table_columns(conn, "_index_catalog")
        if not existing_cat:
            conn.execute("""
                CREATE TABLE _index_catalog (
                    index_code VARCHAR NOT NULL,
                    date DATE NOT NULL,
                    open DOUBLE,
                    high DOUBLE,
                    low DOUBLE,
                    close DOUBLE NOT NULL,
                    volume BIGINT,
                    value DOUBLE,
                    provider VARCHAR DEFAULT 'nseindia',
                    ingest_run_id VARCHAR,
                    validated_at TIMESTAMP,
                    PRIMARY KEY (index_code, date)
                )
            """)
        else:
            for col, dtype in INDEX_CATALOG_COLUMNS.items():
                if col not in existing_cat:
                    conn.execute(f"ALTER TABLE _index_catalog ADD COLUMN {col} {dtype}")

        # Create sector_to_index mapping table
        existing_map = _table_columns(conn, "sector_to_index")
        if not existing_map:
            conn.execute("""
                CREATE TABLE sector_to_index (
                    system_sector VARCHAR PRIMARY KEY,
                    index_code VARCHAR NOT NULL,
                    index_name VARCHAR NOT NULL,
                    is_primary BOOLEAN DEFAULT TRUE,
                    fallback_index VARCHAR DEFAULT 'NIFTY_50',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
        else:
            for col, dtype in SECTOR_TO_INDEX_COLUMNS.items():
                if col not in existing_map:
                    conn.execute(f"ALTER TABLE sector_to_index ADD COLUMN {col} {dtype}")

    finally:
        if should_close:
            conn.close()


def record_provenance_rows(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
    rows: pd.DataFrame,
) -> int:
    if rows is None or rows.empty:
        return 0
    conn, should_close = _connect(db_path_or_conn)
    try:
        ensure_data_trust_schema(conn)
        frame = rows.copy()
        for column in [
            "symbol_id",
            "security_id",
            "exchange",
            "timestamp",
            "provider",
            "provider_priority",
            "validation_status",
            "validated_against",
            "provider_confidence",
            "provider_discrepancy_flag",
            "provider_discrepancy_note",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "adjusted_open",
            "adjusted_high",
            "adjusted_low",
            "adjusted_close",
            "adjustment_factor",
            "adjustment_source",
            "instrument_type",
            "is_benchmark",
            "benchmark_label",
            "isin",
            "ingest_run_id",
            "repair_batch_id",
        ]:
            if column not in frame.columns:
                frame[column] = None
        conn.register("trust_rows", frame)
        conn.execute(
            """
            INSERT INTO _catalog_provenance
            (symbol_id, security_id, exchange, timestamp, provider, provider_priority,
             validation_status, validated_against, provider_confidence, provider_discrepancy_flag, provider_discrepancy_note,
             open, high, low, close, volume,
             adjusted_open, adjusted_high, adjusted_low, adjusted_close, adjustment_factor, adjustment_source,
             instrument_type, is_benchmark, benchmark_label, isin,
             ingest_run_id, repair_batch_id)
            SELECT
                symbol_id,
                security_id,
                exchange,
                timestamp,
                provider,
                provider_priority,
                validation_status,
                validated_against,
                provider_confidence,
                provider_discrepancy_flag,
                provider_discrepancy_note,
                open,
                high,
                low,
                close,
                volume,
                adjusted_open,
                adjusted_high,
                adjusted_low,
                adjusted_close,
                adjustment_factor,
                adjustment_source,
                instrument_type,
                is_benchmark,
                benchmark_label,
                isin,
                ingest_run_id,
                repair_batch_id
            FROM trust_rows
            """
        )
        return int(len(frame))
    finally:
        if should_close:
            conn.close()


def reconcile_provider_row(primary_row: dict, fallback_row: dict | None = None) -> dict:
    """Keep primary row authoritative while surfacing discrepancy metadata."""
    chosen = dict(primary_row or {})
    chosen["provider_confidence"] = float(chosen.get("provider_confidence", 1.0) or 1.0)
    chosen["provider_discrepancy_flag"] = bool(chosen.get("provider_discrepancy_flag", False))
    chosen["provider_discrepancy_note"] = chosen.get("provider_discrepancy_note")

    if fallback_row is None:
        return chosen

    primary_close = primary_row.get("close")
    fallback_close = fallback_row.get("close")
    if primary_close is None or fallback_close is None:
        return chosen

    try:
        diff = abs(float(primary_close) - float(fallback_close))
    except (TypeError, ValueError):
        return chosen
    if diff > 0:
        chosen["provider_discrepancy_flag"] = True
        chosen["provider_discrepancy_note"] = f"primary_vs_fallback_close_diff={diff}"
        chosen["provider_confidence"] = min(float(chosen["provider_confidence"]), 0.8)
    return chosen


def annotate_provider_reconciliation(
    frame: pd.DataFrame,
    *,
    primary_provider: str = "nse_bhavcopy",
    fallback_provider: str = "yfinance",
) -> pd.DataFrame:
    """Add provider confidence and discrepancy markers to ingest rows."""
    if frame is None or frame.empty:
        return pd.DataFrame(columns=frame.columns if isinstance(frame, pd.DataFrame) else None)
    output = frame.copy(deep=True)
    if "provider_confidence" in output.columns:
        provider_confidence = pd.to_numeric(output["provider_confidence"], errors="coerce")
        output.loc[:, "provider_confidence"] = provider_confidence.where(provider_confidence.notna(), 1.0)
    else:
        output.loc[:, "provider_confidence"] = 1.0
    output.loc[:, "provider_discrepancy_flag"] = False
    output.loc[:, "provider_discrepancy_note"] = None

    required = {"symbol_id", "exchange", "timestamp", "provider", "close"}
    if not required.issubset(set(output.columns)):
        return output

    keys = ["symbol_id", "exchange", "timestamp"]
    primary = output[output["provider"] == primary_provider]
    fallback = output[output["provider"] == fallback_provider]
    if primary.empty or fallback.empty:
        return output

    merged = primary[keys + ["close"]].merge(
        fallback[keys + ["close"]],
        on=keys,
        how="inner",
        suffixes=("_primary", "_fallback"),
    )
    if merged.empty:
        return output

    for row in merged.itertuples(index=False):
        primary_row = {"close": row.close_primary}
        fallback_row = {"close": row.close_fallback}
        reconciled = reconcile_provider_row(primary_row, fallback_row)
        mask = (
            (output["provider"] == primary_provider)
            & (output["symbol_id"] == row.symbol_id)
            & (output["exchange"] == row.exchange)
            & (output["timestamp"] == row.timestamp)
        )
        output.loc[mask, "provider_confidence"] = float(reconciled["provider_confidence"])
        output.loc[mask, "provider_discrepancy_flag"] = bool(reconciled["provider_discrepancy_flag"])
        output.loc[mask, "provider_discrepancy_note"] = reconciled["provider_discrepancy_note"]
    return output


def quarantine_symbol_dates(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
    *,
    symbol_rows: Iterable[dict[str, Any]],
    trade_dates: Iterable[str],
    reason: str,
    status: str = "active",
    source_run_id: str | None = None,
    repair_batch_id: str | None = None,
    note: str | None = None,
) -> int:
    trade_date_list = sorted({str(item) for item in trade_dates if item})
    symbol_row_list = [row for row in symbol_rows if row]
    if not trade_date_list or not symbol_row_list:
        return 0

    rows: list[dict[str, Any]] = []
    for trade_date in trade_date_list:
        for row in symbol_row_list:
            rows.append(
                {
                    "symbol_id": str(row.get("symbol_id", "")),
                    "security_id": str(row.get("security_id", "")),
                    "exchange": str(row.get("exchange", "NSE") or "NSE"),
                    "trade_date": trade_date,
                    "reason": reason,
                    "status": str(status or "active"),
                    "source_run_id": source_run_id,
                    "repair_batch_id": repair_batch_id,
                    "note": note,
                }
            )

    if not rows:
        return 0

    conn, should_close = _connect(db_path_or_conn)
    try:
        ensure_data_trust_schema(conn)
        frame = pd.DataFrame(rows)
        conn.register("quarantine_rows", frame)
        conn.execute(
            """
            DELETE FROM _catalog_quarantine
            USING quarantine_rows
            WHERE _catalog_quarantine.symbol_id = quarantine_rows.symbol_id
              AND _catalog_quarantine.exchange = quarantine_rows.exchange
              AND _catalog_quarantine.trade_date = CAST(quarantine_rows.trade_date AS DATE)
              AND _catalog_quarantine.reason IS NOT DISTINCT FROM quarantine_rows.reason
            """
        )
        conn.execute(
            """
            INSERT INTO _catalog_quarantine
            (symbol_id, security_id, exchange, trade_date, reason, status, source_run_id, repair_batch_id, note)
            SELECT
                symbol_id,
                security_id,
                exchange,
                CAST(trade_date AS DATE),
                reason,
                status,
                source_run_id,
                repair_batch_id,
                note
            FROM quarantine_rows
            """
        )
        return int(len(frame))
    finally:
        if should_close:
            conn.close()


def deduplicate_quarantine_rows(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
) -> dict[str, int]:
    """Retain one lifecycle-state row per symbol/exchange/date/reason key.

    Active state wins first so cleanup cannot hide a current trust problem.
    Terminal lifecycle states then win over observed evidence. Within the same
    state, the most recently recorded row is retained.
    """
    conn, should_close = _connect(db_path_or_conn)
    try:
        ensure_data_trust_schema(conn)
        before = int(conn.execute("SELECT COUNT(*) FROM _catalog_quarantine").fetchone()[0] or 0)
        conn.execute(
            """
            CREATE OR REPLACE TEMP TABLE quarantine_deduplicated AS
            SELECT * EXCLUDE (row_priority)
            FROM (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY symbol_id, exchange, trade_date, reason
                        ORDER BY
                            CASE status
                                WHEN 'active' THEN 4
                                WHEN 'permanently_unavailable' THEN 3
                                WHEN 'resolved' THEN 2
                                WHEN 'observed' THEN 1
                                ELSE 0
                            END DESC,
                            COALESCE(resolved_at, created_at) DESC NULLS LAST,
                            created_at DESC NULLS LAST,
                            source_run_id DESC NULLS LAST
                    ) AS row_priority
                FROM _catalog_quarantine
            ) ranked
            WHERE row_priority = 1
            """
        )
        after = int(conn.execute("SELECT COUNT(*) FROM quarantine_deduplicated").fetchone()[0] or 0)
        if after == before:
            return {"rows_before": before, "rows_after": after, "rows_removed": 0}

        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute("DELETE FROM _catalog_quarantine")
            conn.execute("INSERT INTO _catalog_quarantine SELECT * FROM quarantine_deduplicated")
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        return {
            "rows_before": before,
            "rows_after": after,
            "rows_removed": before - after,
        }
    finally:
        if should_close:
            conn.close()


# A quarantine row may resolve only when _catalog holds a trusted, undisputed bar for the same
# symbol, exchange and date. Shared by the ingest callers and the one-time reconcile command.
QUARANTINE_OPEN_STATUSES = ("active", "observed")
TRUSTED_BAR_STATUSES = ("trusted_primary", "trusted_repaired")
QUARANTINE_TRUSTED_BAR_MATCH = """
    c.symbol_id = q.symbol_id
    AND c.exchange = q.exchange
    AND CAST(c.timestamp AS DATE) = q.trade_date
"""
QUARANTINE_RESOLVABLE_CONDITION = f"""
    q.status IN ({", ".join(repr(x) for x in QUARANTINE_OPEN_STATUSES)})
    AND EXISTS (
        SELECT 1 FROM _catalog c
        WHERE {QUARANTINE_TRUSTED_BAR_MATCH}
          AND c.validation_status IN ({", ".join(repr(x) for x in TRUSTED_BAR_STATUSES)})
          AND NOT COALESCE(c.provider_discrepancy_flag, FALSE)
    )
"""


def resolve_trusted_quarantine(
    conn: duckdb.DuckDBPyConnection,
    *,
    note: str | None = None,
    restrict_to_registered_rows: bool = False,
) -> int:
    """Resolve open quarantine rows backed by a trusted bar; returns rows updated.

    With restrict_to_registered_rows, only keys in the registered `resolved_rows` view qualify.
    """
    if not _table_columns(conn, "_catalog"):
        return 0  # no bars at all, so nothing can be trusted
    restriction = (
        """AND EXISTS (
            SELECT 1 FROM resolved_rows r
            WHERE r.symbol_id = q.symbol_id AND r.exchange = q.exchange
              AND CAST(r.trade_date AS DATE) = q.trade_date
        )"""
        if restrict_to_registered_rows
        else ""
    )
    updated = conn.execute(
        f"""
        UPDATE _catalog_quarantine AS q
        SET status = 'resolved',
            resolved_at = CURRENT_TIMESTAMP,
            note = COALESCE(?, q.note)
        WHERE {QUARANTINE_RESOLVABLE_CONDITION}
        {restriction}
        RETURNING 1
        """,
        [note],
    ).fetchall()
    return int(len(updated))


def resolve_quarantine_for_rows(
    db_path_or_conn: duckdb.DuckDBPyConnection | str | Path,
    rows: pd.DataFrame,
    *,
    note: str | None = None,
) -> int:
    """Callers must have upserted `rows` into _catalog (with validation_status) before calling."""
    if rows is None or rows.empty:
        return 0
    frame = rows.copy(deep=True)
    if "timestamp" not in frame.columns:
        return 0
    frame.loc[:, "trade_date"] = pd.to_datetime(frame["timestamp"]).dt.date.astype(str)
    for column in ("symbol_id", "exchange"):
        if column not in frame.columns:
            return 0
    frame = frame[["symbol_id", "exchange", "trade_date"]].drop_duplicates()
    if frame.empty:
        return 0

    conn, should_close = _connect(db_path_or_conn)
    try:
        ensure_data_trust_schema(conn)
        conn.register("resolved_rows", frame)
        return resolve_trusted_quarantine(conn, note=note, restrict_to_registered_rows=True)
    finally:
        if should_close:
            conn.close()


def load_data_trust_summary(
    db_path: str | Path,
    *,
    run_date: str | None = None,
    fallback_warn_threshold: float = 0.25,
    quarantine_lookback_days: int = 30,
    blocked_quarantine_symbol_threshold: int = 10,
    blocked_quarantine_ratio_threshold: float = 0.01,
) -> dict[str, Any]:
    path = Path(db_path)
    if not path.exists():
        envelope = TrustConfidenceEnvelope.from_trust_summary({"status": "missing"})
        return {
            "status": "missing",
            "db_path": str(path),
            "latest_trade_date": None,
            "latest_validated_date": None,
            "provider_counts_by_date": {},
            "active_quarantined_dates": [],
            "active_quarantined_symbols": 0,
            "fallback_ratio_latest": 0.0,
            "latest_provider_stats": {},
            "latest_repair_batch": {},
            "latest_quarantined_symbols": 0,
            "latest_quarantined_symbol_ratio": 0.0,
            "trust_confidence": envelope.to_dict(),
        }

    conn = duckdb.connect(str(path), read_only=True)
    try:
        catalog_columns = _table_columns(conn, "_catalog")
        if not catalog_columns:
            envelope = TrustConfidenceEnvelope.from_trust_summary({"status": "missing"})
            return {
                "status": "missing",
                "db_path": str(path),
                "latest_trade_date": None,
                "latest_validated_date": None,
                "provider_counts_by_date": {},
                "active_quarantined_dates": [],
                "active_quarantined_symbols": 0,
                "fallback_ratio_latest": 0.0,
                "latest_provider_stats": {},
                "latest_repair_batch": {},
                "latest_quarantined_symbols": 0,
                "latest_quarantined_symbol_ratio": 0.0,
                "trust_confidence": envelope.to_dict(),
            }
        latest_trade_date = conn.execute(
            "SELECT MAX(CAST(timestamp AS DATE)) FROM _catalog WHERE exchange = 'NSE'"
        ).fetchone()[0]
        latest_validated_date = None
        if "validation_status" in catalog_columns:
            latest_validated_date = conn.execute(
                """
                SELECT MAX(CAST(timestamp AS DATE))
                FROM _catalog
                WHERE exchange = 'NSE'
                  AND COALESCE(validation_status, 'legacy_unverified') != 'legacy_unverified'
                """
            ).fetchone()[0]
        effective_run_date = str(run_date or latest_trade_date or "")
        quarantine_window_start = None
        if effective_run_date:
            quarantine_window_start = (
                pd.Timestamp(effective_run_date) - pd.Timedelta(days=int(quarantine_lookback_days))
            ).date().isoformat()

        provider_expr = "COALESCE(provider, 'unknown')" if "provider" in catalog_columns else "'unknown'"
        provider_rows = conn.execute(
            f"""
            SELECT
                CAST(timestamp AS DATE) AS trade_date,
                {provider_expr} AS provider,
                COUNT(*) AS row_count
            FROM _catalog
            WHERE exchange = 'NSE'
              AND CAST(timestamp AS DATE) >= COALESCE(CAST(? AS DATE), CURRENT_DATE) - INTERVAL 7 DAY
            GROUP BY 1, 2
            ORDER BY 1, 2
            """,
            [run_date],
        ).fetchall()
        quarantine_rows = []
        active_quarantine_details: list[tuple[Any, str]] = []
        if _table_columns(conn, "_catalog_quarantine"):
            quarantine_rows = conn.execute(
                """
                SELECT trade_date, COUNT(*) AS row_count, COUNT(DISTINCT symbol_id) AS symbol_count
                FROM _catalog_quarantine
                WHERE exchange = 'NSE'
                  AND status = 'active'
                  AND trade_date >= COALESCE(CAST(? AS DATE), CURRENT_DATE - INTERVAL 30 DAY)
                GROUP BY trade_date
                ORDER BY trade_date
                """,
                [quarantine_window_start],
            ).fetchall()
            active_quarantine_details = conn.execute(
                """
                SELECT trade_date, symbol_id
                FROM _catalog_quarantine
                WHERE exchange = 'NSE'
                  AND status = 'active'
                  AND trade_date >= COALESCE(CAST(? AS DATE), CURRENT_DATE - INTERVAL 30 DAY)
                """,
                [quarantine_window_start],
            ).fetchall()
        critical_symbols = load_critical_symbol_universe(
            conn,
            run_date=effective_run_date or None,
        )
        latest_repair_row = None
        if "repair_batch_id" in catalog_columns:
            latest_repair_row = conn.execute(
                """
                SELECT repair_batch_id, MAX(timestamp) AS latest_timestamp, COUNT(*) AS repaired_rows
                FROM _catalog
                WHERE repair_batch_id IS NOT NULL
                GROUP BY repair_batch_id
                ORDER BY latest_timestamp DESC
                LIMIT 1
                """
            ).fetchone()
    finally:
        conn.close()

    provider_counts_by_date: dict[str, dict[str, int]] = {}
    for trade_date, provider, row_count in provider_rows:
        key = str(trade_date)
        provider_counts_by_date.setdefault(key, {})
        provider_counts_by_date[key][str(provider)] = int(row_count)

    latest_trade_key = str(latest_trade_date) if latest_trade_date is not None else None
    latest_provider_stats = provider_counts_by_date.get(latest_trade_key or "", {})
    latest_total = sum(latest_provider_stats.values())
    latest_primary = int(latest_provider_stats.get("nse_bhavcopy", 0))
    latest_fallback = int(latest_provider_stats.get("yfinance", 0)) + int(latest_provider_stats.get("nse_mcp", 0))
    latest_unknown = int(latest_provider_stats.get("unknown", 0))
    fallback_ratio_latest = (latest_fallback / latest_total) if latest_total else 0.0
    primary_ratio_latest = (latest_primary / latest_total) if latest_total else 0.0
    unknown_ratio_latest = (latest_unknown / latest_total) if latest_total else 0.0

    active_quarantined_dates = [str(row[0]) for row in quarantine_rows]
    active_quarantined_symbols = int(sum(int(row[2]) for row in quarantine_rows))
    quarantine_symbol_count_by_date = {str(row[0]): int(row[2] or 0) for row in quarantine_rows}
    latest_quarantined_symbols = int(quarantine_symbol_count_by_date.get(latest_trade_key or "", 0))
    latest_quarantined_symbol_ratio = (
        (latest_quarantined_symbols / latest_total) if latest_total else 0.0
    )
    latest_critical_quarantined_symbols = {
        str(symbol_id).strip().upper()
        for trade_date, symbol_id in active_quarantine_details
        if str(trade_date) == str(latest_trade_key)
        and str(symbol_id).strip().upper() in critical_symbols
    }
    critical_quarantined_symbols = {
        str(symbol_id).strip().upper()
        for _, symbol_id in active_quarantine_details
        if str(symbol_id).strip().upper() in critical_symbols
    }
    latest_critical_quarantined_symbol_count = int(len(latest_critical_quarantined_symbols))
    critical_universe_symbol_count = int(len(critical_symbols))
    latest_critical_quarantined_symbol_ratio = (
        (latest_critical_quarantined_symbol_count / critical_universe_symbol_count)
        if critical_universe_symbol_count
        else 0.0
    )
    latest_repair_batch = (
        {
            "repair_batch_id": str(latest_repair_row[0]),
            "latest_timestamp": str(latest_repair_row[1]) if latest_repair_row[1] is not None else None,
            "repaired_rows": int(latest_repair_row[2] or 0),
            "status": "incomplete" if active_quarantined_dates else "completed",
        }
        if latest_repair_row
        else {}
    )

    status = "legacy" if "validation_status" not in catalog_columns else "trusted"
    if status != "legacy":
        if latest_trade_key and latest_trade_key in active_quarantined_dates:
            effective_blocked_symbol_threshold = effective_symbol_threshold(
                base_threshold=int(blocked_quarantine_symbol_threshold),
                ratio_threshold=float(blocked_quarantine_ratio_threshold),
                eligible_total=int(critical_universe_symbol_count),
            )
            exceeds_symbol_threshold = latest_critical_quarantined_symbol_count > effective_blocked_symbol_threshold
            exceeds_ratio_threshold = latest_critical_quarantined_symbol_ratio > float(blocked_quarantine_ratio_threshold)
            status = "blocked" if (exceeds_symbol_threshold or exceeds_ratio_threshold) else "degraded"
        elif active_quarantined_dates:
            status = "degraded"
        elif latest_unknown > 0:
            status = "degraded"
        elif fallback_ratio_latest > fallback_warn_threshold:
            status = "degraded"

    provider_confidence = max(0.0, min(1.0, 1.0 - float(fallback_ratio_latest) - float(unknown_ratio_latest)))
    envelope = TrustConfidenceEnvelope.from_trust_summary(
        {
            "status": status,
            "active_quarantined_dates": active_quarantined_dates,
            "active_quarantined_symbols": active_quarantined_symbols,
            "critical_universe_symbol_count": critical_universe_symbol_count,
            "latest_critical_quarantined_symbols": latest_critical_quarantined_symbol_count,
            "fallback_ratio_latest": round(fallback_ratio_latest, 4),
            "primary_ratio_latest": round(primary_ratio_latest, 4),
            "unknown_ratio_latest": round(unknown_ratio_latest, 4),
            "latest_provider_stats": {
                "trade_date": latest_trade_key,
                "counts": latest_provider_stats,
                "total_rows": latest_total,
                "primary_rows": latest_primary,
                "fallback_rows": latest_fallback,
                "unknown_rows": latest_unknown,
            },
            "latest_trade_date": latest_trade_key,
            "latest_validated_date": str(latest_validated_date) if latest_validated_date is not None else None,
            "trust_confidence": {"provider_confidence": round(provider_confidence, 4)},
        }
    )

    return {
        "status": status,
        "db_path": str(path),
        "latest_trade_date": latest_trade_key,
        "latest_validated_date": str(latest_validated_date) if latest_validated_date is not None else None,
        "provider_counts_by_date": provider_counts_by_date,
        "active_quarantined_dates": active_quarantined_dates,
        "active_quarantined_symbols": active_quarantined_symbols,
        "critical_quarantined_symbols": int(len(critical_quarantined_symbols)),
        "critical_universe_symbol_count": critical_universe_symbol_count,
        "latest_quarantined_symbols": latest_quarantined_symbols,
        "latest_quarantined_symbol_ratio": round(latest_quarantined_symbol_ratio, 4),
        "latest_critical_quarantined_symbols": latest_critical_quarantined_symbol_count,
        "latest_critical_quarantined_symbol_ratio": round(latest_critical_quarantined_symbol_ratio, 4),
        "fallback_ratio_latest": round(fallback_ratio_latest, 4),
        "primary_ratio_latest": round(primary_ratio_latest, 4),
        "unknown_ratio_latest": round(unknown_ratio_latest, 4),
        "latest_provider_stats": {
            "trade_date": latest_trade_key,
            "counts": latest_provider_stats,
            "total_rows": latest_total,
            "primary_rows": latest_primary,
            "fallback_rows": latest_fallback,
            "unknown_rows": latest_unknown,
        },
        "latest_repair_batch": latest_repair_batch,
        "trust_confidence": envelope.to_dict(),
    }


def load_symbol_trust_state(
    db_path: str | Path,
    symbols: Iterable[str],
) -> pd.DataFrame:
    symbol_list = sorted({str(symbol).upper() for symbol in symbols if symbol})
    if not symbol_list:
        return pd.DataFrame(
            columns=[
                "symbol_id",
                "provider",
                "validation_status",
                "validated_against",
                "repair_batch_id",
                "latest_trade_date",
                "is_quarantined",
            ]
        )
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        placeholders = ", ".join(["?"] * len(symbol_list))
        frame = conn.execute(
            f"""
            WITH latest_catalog AS (
                SELECT
                    symbol_id,
                    provider,
                    validation_status,
                    validated_against,
                    repair_batch_id,
                    CAST(timestamp AS DATE) AS latest_trade_date,
                    ROW_NUMBER() OVER (
                        PARTITION BY symbol_id
                        ORDER BY timestamp DESC
                    ) AS rn
                FROM _catalog
                WHERE exchange = 'NSE'
                  AND UPPER(symbol_id) IN ({placeholders})
            ),
            active_quarantine AS (
                SELECT DISTINCT symbol_id
                FROM _catalog_quarantine
                WHERE exchange = 'NSE'
                  AND status = 'active'
                  AND UPPER(symbol_id) IN ({placeholders})
            )
            SELECT
                latest_catalog.symbol_id,
                latest_catalog.provider,
                latest_catalog.validation_status,
                latest_catalog.validated_against,
                latest_catalog.repair_batch_id,
                latest_catalog.latest_trade_date,
                CASE WHEN active_quarantine.symbol_id IS NULL THEN FALSE ELSE TRUE END AS is_quarantined
            FROM latest_catalog
            LEFT JOIN active_quarantine
                ON latest_catalog.symbol_id = active_quarantine.symbol_id
            WHERE latest_catalog.rn = 1
            """,
            [*symbol_list, *symbol_list],
        ).fetchdf()
    finally:
        conn.close()
    return frame
