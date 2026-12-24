"""Canonical 3-level sector/industry taxonomy loader backed by master.db.

Levels
------
- ``system_sector`` (Level 1): macro sector from ``sector_mapping.system_sector``
  (falls back to ``symbols.sector``, then ``'Other'``).
- ``industry_group`` (Level 2): sub-sector / group from ``symbols.sector``
  (falls back to ``symbols.industry``, then ``'Other'``).
- ``industry`` (Level 3): granular industry from ``symbols.industry``
  (falls back to ``symbols.sector``, then ``'Other'``).
"""

from __future__ import annotations

import sqlite3
from collections import Counter
from pathlib import Path


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        [table_name],
    ).fetchone()
    return row is not None


def _table_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    return {
        str(row[1])
        for row in conn.execute(f"PRAGMA table_info('{table_name}')").fetchall()
    }


def load_symbol_taxonomy(
    master_db_path: str | Path,
    *,
    exchange: str = "NSE",
) -> dict[str, dict[str, str]]:
    """Load canonical 3-level taxonomy per symbol from ``master.db`` read-only."""

    path = Path(master_db_path)
    if not path.exists():
        return {}
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        if not _table_exists(conn, "symbols"):
            return {}
        sym_cols = _table_columns(conn, "symbols")
        has_sector_mapping = _table_exists(conn, "sector_mapping")
        sector_expr = "s.sector" if "sector" in sym_cols else "NULL"
        industry_expr = "s.industry" if "industry" in sym_cols else "NULL"
        if has_sector_mapping:
            join_sql = f"LEFT JOIN sector_mapping sm ON {sector_expr} = sm.industry"
            system_sector_expr = (
                f"COALESCE(NULLIF(TRIM(sm.system_sector), ''), "
                f"NULLIF(TRIM({sector_expr}), ''), 'Other')"
            )
        else:
            join_sql = ""
            system_sector_expr = f"COALESCE(NULLIF(TRIM({sector_expr}), ''), 'Other')"

        industry_group_expr = (
            f"COALESCE(NULLIF(TRIM({sector_expr}), ''), "
            f"NULLIF(TRIM({industry_expr}), ''), 'Other')"
        )
        canonical_industry_expr = (
            f"COALESCE(NULLIF(TRIM({industry_expr}), ''), "
            f"NULLIF(TRIM({sector_expr}), ''), 'Other')"
        )
        rows = conn.execute(
            f"""
            SELECT
                s.symbol_id,
                {system_sector_expr} AS system_sector,
                {industry_group_expr} AS industry_group,
                {canonical_industry_expr} AS industry
            FROM symbols s
            {join_sql}
            WHERE s.exchange = ?
            """,
            [exchange],
        ).fetchall()
    finally:
        conn.close()

    return {
        str(symbol).strip().upper(): {
            "system_sector": str(system_sector or "Other").strip() or "Other",
            "industry_group": str(industry_group or "Other").strip() or "Other",
            "industry": str(industry or "Other").strip() or "Other",
        }
        for symbol, system_sector, industry_group, industry in rows
        if symbol is not None and str(symbol).strip()
    }


def industry_group_to_sector_map(
    taxonomy: dict[str, dict[str, str]],
) -> dict[str, str]:
    """Map each Level 2 ``industry_group`` to its canonical parent ``system_sector``."""

    counts: dict[str, Counter[str]] = {}
    for entry in taxonomy.values():
        group = str(entry.get("industry_group") or "Other").strip() or "Other"
        sector = str(entry.get("system_sector") or "Other").strip() or "Other"
        counts.setdefault(group, Counter())[sector] += 1

    resolved: dict[str, str] = {}
    for group, counter in counts.items():
        # Deterministic mode: highest count, tie-breaking alphabetically.
        best_sector = min(counter.items(), key=lambda item: (-item[1], item[0]))[0]
        resolved[group] = best_sector
    return resolved


__all__ = ["industry_group_to_sector_map", "load_symbol_taxonomy"]
