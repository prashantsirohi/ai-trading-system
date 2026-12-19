"""One-time reconcile: resolve open quarantine rows already backed by a trusted bar.

Dry run (default) opens the database read-only. --apply writes.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

from ai_trading_system.domains.ingest.trust import (
    QUARANTINE_OPEN_STATUSES,
    QUARANTINE_RESOLVABLE_CONDITION,
    QUARANTINE_TRUSTED_BAR_MATCH,
    resolve_trusted_quarantine,
)

_OPEN = ", ".join(repr(x) for x in QUARANTINE_OPEN_STATUSES)


def _rows(conn: duckdb.DuckDBPyConnection, sql: str) -> list[tuple]:
    return conn.execute(sql).fetchall()


def build_report(conn: duckdb.DuckDBPyConnection) -> dict:
    by_status_exchange = _rows(
        conn,
        "SELECT status, exchange, COUNT(*) FROM _catalog_quarantine GROUP BY 1, 2 ORDER BY 1, 2",
    )
    would_resolve, symbols = _rows(
        conn,
        f"SELECT COUNT(*), COUNT(DISTINCT q.symbol_id) FROM _catalog_quarantine q "
        f"WHERE {QUARANTINE_RESOLVABLE_CONDITION}",
    )[0]
    # Unresolved open rows, classified by the best bar available for the same key.
    unresolved = _rows(
        conn,
        f"""
        SELECT
            CASE
                WHEN b.n_bars IS NULL THEN 'no bar'
                WHEN b.n_flagged > 0 AND b.n_trusted_status > 0 THEN 'discrepancy'
                ELSE 'bar not trusted: ' || b.statuses
            END AS reason,
            COUNT(*)
        FROM _catalog_quarantine q
        LEFT JOIN (
            SELECT c.symbol_id, c.exchange, CAST(c.timestamp AS DATE) AS d,
                   COUNT(*) AS n_bars,
                   COUNT(*) FILTER (WHERE c.validation_status IN ('trusted_primary','trusted_repaired')) AS n_trusted_status,
                   COUNT(*) FILTER (WHERE COALESCE(c.provider_discrepancy_flag, FALSE)) AS n_flagged,
                   STRING_AGG(DISTINCT COALESCE(c.validation_status, 'NULL'), ',') AS statuses
            FROM _catalog c GROUP BY 1, 2, 3
        ) b ON b.symbol_id = q.symbol_id AND b.exchange = q.exchange AND b.d = q.trade_date
        WHERE q.status IN ({_OPEN}) AND NOT ({QUARANTINE_RESOLVABLE_CONDITION})
        GROUP BY 1 ORDER BY 1
        """,
    )
    return {
        "by_status_exchange": by_status_exchange,
        "would_resolve": int(would_resolve),
        "symbols": int(symbols),
        "unresolved": unresolved,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--apply", action="store_true", help="write changes (default: read-only dry run)")
    args = parser.parse_args(argv)

    conn = duckdb.connect(str(args.db), read_only=not args.apply)
    try:
        report = build_report(conn)
        print("quarantine rows by status, exchange:")
        for status, exchange, count in report["by_status_exchange"]:
            print(f"  {status:<24}{exchange:<6}{count}")
        print(f"rows that resolve: {report['would_resolve']} across {report['symbols']} symbols")
        print("open rows that remain unresolved:")
        for reason, count in report["unresolved"]:
            print(f"  {reason}: {count}")
        if args.apply:
            print(f"applied: {resolve_trusted_quarantine(conn, note='Resolved by reconcile_quarantine')} rows resolved")
        else:
            print("dry run: nothing written (use --apply)")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
