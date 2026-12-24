"""Point-in-time read-only tools for benchmark indices, sector valuation, and industry RS."""

from __future__ import annotations

from datetime import date
from typing import Any

from ai_trading_system.interfaces.mcp.context import McpContext
from ai_trading_system.interfaces.mcp.envelope import (
    AS_OF_EXACT,
    AS_OF_LATEST,
    AS_OF_NO_DATA,
    clamp_limit,
    coerce_date,
    envelope,
    json_safe,
)

DATE_FIELDS = ("date",)
_VALID_BENCHMARK_SOURCES = frozenset({"index_catalog", "valuation_index"})
_VALID_INDEX_TYPES = frozenset({"equal_weight", "market_cap_weight"})


def _exists(conn: Any, table: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_name = ?", [table]
        ).fetchone()
        is not None
    )


def _columns(conn: Any, table: str) -> set[str]:
    return {
        str(row[1])
        for row in conn.execute(f"PRAGMA table_info('{table}')").fetchall()
    }


def _records(cursor: Any) -> list[dict[str, Any]]:
    names = [item[0] for item in (cursor.description or [])]
    return [
        {name: json_safe(value) for name, value in zip(names, row, strict=True)}
        for row in cursor.fetchall()
    ]


def _effective_cutoff(
    to_date: str | date | None, as_of: str | date | None
) -> date | None:
    bounds = [value for value in (coerce_date(to_date), coerce_date(as_of)) if value]
    return min(bounds) if bounds else None


def _as_of_status(as_of: str | date | None, has_rows: bool) -> str:
    if as_of is None:
        return AS_OF_LATEST
    return AS_OF_EXACT if has_rows else AS_OF_NO_DATA


def _validate_as_of(as_of: str | date | None) -> None:
    if as_of is not None and coerce_date(as_of) is None:
        raise ValueError(f"Invalid as_of date: {as_of!r}; expected an ISO date such as YYYY-MM-DD.")


def get_benchmark_index(
    ctx: McpContext,
    *,
    index_code: str = "UNIV_TOP1000",
    source: str = "index_catalog",
    index_type: str = "equal_weight",
    from_date: str | date | None = None,
    to_date: str | date | None = None,
    as_of: str | date | None = None,
    limit: int | None = 250,
) -> dict[str, Any]:
    """Read PIT benchmark levels from ``_index_catalog`` or ``universe_index_daily``."""

    _validate_as_of(as_of)
    source_key = str(source).strip().lower()
    if source_key not in _VALID_BENCHMARK_SOURCES:
        raise ValueError(
            f"Unsupported source: {source!r} (expected 'index_catalog' or 'valuation_index')"
        )
    code = ctx.normalize_symbol(index_code)
    start = coerce_date(from_date)
    cutoff = _effective_cutoff(to_date, as_of)
    bounded = clamp_limit(limit, default=250, maximum=2000)

    if source_key == "index_catalog":
        table = "_index_catalog"
        with ctx.ohlcv() as conn:
            if not _exists(conn, table):
                rows: list[dict[str, Any]] = []
            else:
                has_diag = _exists(conn, "_universe_index_diagnostics")
                clauses = ["c.index_code = ?"]
                params: list[Any] = [code]
                if start is not None:
                    clauses.append("CAST(c.date AS DATE) >= CAST(? AS DATE)")
                    params.append(start.isoformat())
                if cutoff is not None:
                    clauses.append("CAST(c.date AS DATE) <= CAST(? AS DATE)")
                    params.append(cutoff.isoformat())
                if has_diag:
                    join_sql = (
                        "LEFT JOIN _universe_index_diagnostics d "
                        "ON d.index_code = c.index_code AND d.date = c.date"
                    )
                    diag_cols = (
                        "d.daily_return, d.rebalance_date, d.n_members, d.n_used, "
                        "d.n_missing, d.used_ratio, d.quality_flag"
                    )
                else:
                    join_sql = ""
                    diag_cols = (
                        "NULL AS daily_return, NULL AS rebalance_date, NULL AS n_members, "
                        "NULL AS n_used, NULL AS n_missing, NULL AS used_ratio, NULL AS quality_flag"
                    )
                rows = _records(
                    conn.execute(
                        f"""
                        SELECT
                            c.index_code,
                            CAST(c.date AS DATE) AS date,
                            c.close AS level,
                            {diag_cols},
                            c.provider
                        FROM _index_catalog c
                        {join_sql}
                        WHERE {' AND '.join(clauses)}
                        ORDER BY c.date
                        """,
                        params,
                    )
                )
        extra = {"index_code": code, "benchmark_source": source_key, "price_basis": "adjusted"}
    else:
        type_key = str(index_type).strip().lower()
        if type_key not in _VALID_INDEX_TYPES:
            raise ValueError(
                f"Unsupported index_type: {index_type!r} (expected 'equal_weight' or 'market_cap_weight')"
            )
        table = "universe_index_daily"
        with ctx.ohlcv() as conn:
            if not _exists(conn, table):
                rows = []
            else:
                clauses = ["universe_id = ?", "index_type = ?"]
                params = [code, type_key]
                if start is not None:
                    clauses.append("CAST(date AS DATE) >= CAST(? AS DATE)")
                    params.append(start.isoformat())
                if cutoff is not None:
                    clauses.append("CAST(date AS DATE) <= CAST(? AS DATE)")
                    params.append(cutoff.isoformat())
                rows = _records(
                    conn.execute(
                        f"""
                        SELECT
                            universe_id,
                            index_type,
                            CAST(date AS DATE) AS date,
                            level,
                            return_1d,
                            constituent_count,
                            total_market_cap_cr,
                            total_ttm_profit_cr,
                            pe_ttm,
                            earnings_yield
                        FROM universe_index_daily
                        WHERE {' AND '.join(clauses)}
                        ORDER BY date
                        """,
                        params,
                    )
                )
        extra = {
            "universe_id": code,
            "index_type": type_key,
            "benchmark_source": source_key,
            "price_basis": "adjusted",
        }

    truncated = len(rows) > bounded
    if truncated:
        rows = rows[-bounded:]
    effective = rows[-1]["date"] if rows else None
    notes = (
        [f"Truncated to the most recent {bounded} sessions; narrow the date window or raise 'limit'."]
        if truncated
        else []
    )
    return envelope(
        rows,
        source=ctx.store_label(ctx.ohlcv_db, table),
        as_of_status=_as_of_status(as_of, bool(rows)),
        as_of_requested=as_of,
        as_of_effective=effective,
        date_fields=DATE_FIELDS,
        notes=notes,
        truncated=truncated,
        data_domain=ctx.paths.domain,
        **extra,
    )


def get_sector_valuation(
    ctx: McpContext,
    *,
    universe_id: str = "UNIV_TOP1000_MCAP",
    sector: str | None = None,
    from_date: str | date | None = None,
    to_date: str | date | None = None,
    as_of: str | date | None = None,
    limit: int | None = 250,
) -> dict[str, Any]:
    """Read PIT sectoral valuation and paired sectoral price indices."""

    _validate_as_of(as_of)
    universe = ctx.normalize_symbol(universe_id)
    sector_key = str(sector).strip().upper() if sector and str(sector).strip() else None
    start = coerce_date(from_date)
    cutoff = _effective_cutoff(to_date, as_of)
    bounded = clamp_limit(limit, default=250, maximum=2000)

    with ctx.ohlcv() as conn:
        if not _exists(conn, "sector_valuation_daily"):
            rows: list[dict[str, Any]] = []
            has_cycle = False
        else:
            sv_cols = _columns(conn, "sector_valuation_daily")
            has_cycle = _exists(conn, "valuation_cycle_features")
            vcf_cols = _columns(conn, "valuation_cycle_features") if has_cycle else set()

            def _opt_sv(col: str) -> str:
                return f"sv.{col}" if col in sv_cols else f"NULL AS {col}"

            def _opt_vcf(col: str) -> str:
                return f"vcf.{col}" if (has_cycle and col in vcf_cols) else f"NULL AS {col}"

            clauses = ["sv.universe_id = ?"]
            params: list[Any] = [universe]
            cross_section = sector_key is None and start is None
            if cross_section:
                pin_clauses = ["universe_id = ?"]
                pin_params: list[Any] = [universe]
                if cutoff is not None:
                    pin_clauses.append("CAST(date AS DATE) <= CAST(? AS DATE)")
                    pin_params.append(cutoff.isoformat())
                pinned = conn.execute(
                    f"SELECT MAX(CAST(date AS DATE)) FROM sector_valuation_daily WHERE {' AND '.join(pin_clauses)}",
                    pin_params,
                ).fetchone()[0]
                if pinned is None:
                    rows = []
                else:
                    clauses.append("CAST(sv.date AS DATE) = CAST(? AS DATE)")
                    params.append(coerce_date(pinned).isoformat())
                    order_sql = "sv.sector_name ASC"
                    join_sql = (
                        "LEFT JOIN valuation_cycle_features vcf "
                        "ON LOWER(vcf.entity_type) = 'sector' "
                        "AND vcf.entity_id = sv.universe_id || ':' || sv.sector_name "
                        "AND CAST(vcf.date AS DATE) = CAST(sv.date AS DATE)"
                        if has_cycle
                        else ""
                    )
                    rows = _records(
                        conn.execute(
                            f"""
                            SELECT
                                sv.universe_id,
                                CAST(sv.date AS DATE) AS date,
                                sv.sector_name,
                                sv.constituent_count,
                                sv.positive_earnings_count,
                                sv.loss_making_count,
                                sv.total_market_cap_cr,
                                sv.total_ttm_profit_cr,
                                sv.pe_ttm,
                                {_opt_sv('pe_ttm_profitable_only')},
                                sv.pe_median,
                                sv.pe_trimmed_avg,
                                sv.earnings_yield,
                                sv.loss_mcap_pct,
                                {_opt_sv('earnings_coverage_pct')},
                                {_opt_sv('quality_flag')},
                                {_opt_sv('level_equal_weight')},
                                {_opt_sv('return_1d_ew')},
                                {_opt_sv('level_mcap_weight')},
                                {_opt_sv('return_1d_mcap')},
                                {_opt_vcf('pe_pctile_3y')},
                                {_opt_vcf('pe_pctile_5y')},
                                {_opt_vcf('pe_pctile_10y')},
                                {_opt_vcf('pe_median_5y')},
                                {_opt_vcf('pe_avg_5y')},
                                {_opt_vcf('pe_200dma')},
                                {_opt_vcf('pe_distance_from_200dma')},
                                {_opt_vcf('pe_zscore_3y')},
                                {_opt_vcf('pe_zscore_5y')},
                                {_opt_vcf('pe_zscore_10y')},
                                {_opt_vcf('valuation_zone')},
                                {_opt_vcf('cycle_signal')}
                            FROM sector_valuation_daily sv
                            {join_sql}
                            WHERE {' AND '.join(clauses)}
                            ORDER BY {order_sql}
                            """,
                            params,
                        )
                    )
            else:
                if sector_key is not None:
                    clauses.append("UPPER(sv.sector_name) = ?")
                    params.append(sector_key)
                if start is not None:
                    clauses.append("CAST(sv.date AS DATE) >= CAST(? AS DATE)")
                    params.append(start.isoformat())
                if cutoff is not None:
                    clauses.append("CAST(sv.date AS DATE) <= CAST(? AS DATE)")
                    params.append(cutoff.isoformat())
                join_sql = (
                    "LEFT JOIN valuation_cycle_features vcf "
                    "ON LOWER(vcf.entity_type) = 'sector' "
                    "AND vcf.entity_id = sv.universe_id || ':' || sv.sector_name "
                    "AND CAST(vcf.date AS DATE) = CAST(sv.date AS DATE)"
                    if has_cycle
                    else ""
                )
                rows = _records(
                    conn.execute(
                        f"""
                        SELECT
                            sv.universe_id,
                            CAST(sv.date AS DATE) AS date,
                            sv.sector_name,
                            sv.constituent_count,
                            sv.positive_earnings_count,
                            sv.loss_making_count,
                            sv.total_market_cap_cr,
                            sv.total_ttm_profit_cr,
                            sv.pe_ttm,
                            {_opt_sv('pe_ttm_profitable_only')},
                            sv.pe_median,
                            sv.pe_trimmed_avg,
                            sv.earnings_yield,
                            sv.loss_mcap_pct,
                            {_opt_sv('earnings_coverage_pct')},
                            {_opt_sv('quality_flag')},
                            {_opt_sv('level_equal_weight')},
                            {_opt_sv('return_1d_ew')},
                            {_opt_sv('level_mcap_weight')},
                            {_opt_sv('return_1d_mcap')},
                            {_opt_vcf('pe_pctile_3y')},
                            {_opt_vcf('pe_pctile_5y')},
                            {_opt_vcf('pe_pctile_10y')},
                            {_opt_vcf('pe_median_5y')},
                            {_opt_vcf('pe_avg_5y')},
                            {_opt_vcf('pe_200dma')},
                            {_opt_vcf('pe_distance_from_200dma')},
                            {_opt_vcf('pe_zscore_3y')},
                            {_opt_vcf('pe_zscore_5y')},
                            {_opt_vcf('pe_zscore_10y')},
                            {_opt_vcf('valuation_zone')},
                            {_opt_vcf('cycle_signal')}
                        FROM sector_valuation_daily sv
                        {join_sql}
                        WHERE {' AND '.join(clauses)}
                        ORDER BY sv.date, sv.sector_name
                        """,
                        params,
                    )
                )

    truncated = len(rows) > bounded
    if truncated:
        rows = rows[-bounded:]
    effective = max((coerce_date(row.get("date")) for row in rows), default=None)
    source = (
        f"{ctx.ohlcv_db.name}:sector_valuation_daily + {ctx.ohlcv_db.name}:valuation_cycle_features"
        if has_cycle
        else ctx.store_label(ctx.ohlcv_db, "sector_valuation_daily")
    )
    return envelope(
        rows,
        source=source,
        as_of_status=_as_of_status(as_of, bool(rows)),
        as_of_requested=as_of,
        as_of_effective=effective,
        date_fields=DATE_FIELDS,
        universe_id=universe,
        sector=sector_key,
        truncated=truncated,
        data_domain=ctx.paths.domain,
    )


def get_industry_rs(
    ctx: McpContext,
    *,
    industry_group: str | None = None,
    system_sector: str | None = None,
    include_sparse: bool = False,
    from_date: str | date | None = None,
    to_date: str | date | None = None,
    as_of: str | date | None = None,
    limit: int | None = 250,
) -> dict[str, Any]:
    """Read PIT Level 2 ``industry_group`` relative strength from ``industry_rs_daily``."""

    _validate_as_of(as_of)
    ind_key = (
        str(industry_group).strip().upper()
        if industry_group and str(industry_group).strip()
        else None
    )
    sec_key = (
        str(system_sector).strip().upper()
        if system_sector and str(system_sector).strip()
        else None
    )
    start = coerce_date(from_date)
    cutoff = _effective_cutoff(to_date, as_of)
    bounded = clamp_limit(limit, default=250, maximum=2000)

    with ctx.ohlcv() as conn:
        if not _exists(conn, "industry_rs_daily"):
            rows: list[dict[str, Any]] = []
        else:
            clauses: list[str] = []
            params: list[Any] = []
            if ind_key is not None:
                clauses.append("UPPER(industry_group) = ?")
                params.append(ind_key)
            if sec_key is not None:
                clauses.append("UPPER(system_sector) = ?")
                params.append(sec_key)
            if not include_sparse:
                clauses.append("NOT sparse_industry")

            cross_section = ind_key is None and start is None
            if cross_section:
                pin_clauses = list(clauses)
                pin_params = list(params)
                if cutoff is not None:
                    pin_clauses.append("CAST(date AS DATE) <= CAST(? AS DATE)")
                    pin_params.append(cutoff.isoformat())
                pin_where = f"WHERE {' AND '.join(pin_clauses)}" if pin_clauses else ""
                pinned = conn.execute(
                    f"SELECT MAX(CAST(date AS DATE)) FROM industry_rs_daily {pin_where}",
                    pin_params,
                ).fetchone()[0]
                if pinned is None:
                    rows = []
                else:
                    clauses.append("CAST(date AS DATE) = CAST(? AS DATE)")
                    params.append(coerce_date(pinned).isoformat())
                    rows = _records(
                        conn.execute(
                            f"""
                            SELECT
                                CAST(date AS DATE) AS date,
                                industry_group,
                                system_sector,
                                constituent_count,
                                sparse_industry,
                                industry_ew_index,
                                industry_return_1d,
                                industry_vs_universe_rs,
                                industry_vs_sector_rs,
                                industry_member_rs_breadth,
                                industry_breadth_above_ma,
                                industry_rs_final,
                                fallback_sector_rs
                            FROM industry_rs_daily
                            WHERE {' AND '.join(clauses)}
                            ORDER BY industry_rs_final DESC NULLS LAST, industry_group ASC
                            """,
                            params,
                        )
                    )
            else:
                if start is not None:
                    clauses.append("CAST(date AS DATE) >= CAST(? AS DATE)")
                    params.append(start.isoformat())
                if cutoff is not None:
                    clauses.append("CAST(date AS DATE) <= CAST(? AS DATE)")
                    params.append(cutoff.isoformat())
                where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
                rows = _records(
                    conn.execute(
                        f"""
                        SELECT
                            CAST(date AS DATE) AS date,
                            industry_group,
                            system_sector,
                            constituent_count,
                            sparse_industry,
                            industry_ew_index,
                            industry_return_1d,
                            industry_vs_universe_rs,
                            industry_vs_sector_rs,
                            industry_member_rs_breadth,
                            industry_breadth_above_ma,
                            industry_rs_final,
                            fallback_sector_rs
                        FROM industry_rs_daily
                        {where_sql}
                        ORDER BY date, industry_group
                        """,
                        params,
                    )
                )

    truncated = len(rows) > bounded
    if truncated:
        rows = rows[-bounded:]
    effective = max((coerce_date(row.get("date")) for row in rows), default=None)
    return envelope(
        rows,
        source=ctx.store_label(ctx.ohlcv_db, "industry_rs_daily"),
        as_of_status=_as_of_status(as_of, bool(rows)),
        as_of_requested=as_of,
        as_of_effective=effective,
        date_fields=DATE_FIELDS,
        industry_group=ind_key,
        system_sector=sec_key,
        include_sparse=include_sparse,
        truncated=truncated,
        data_domain=ctx.paths.domain,
    )


__all__ = ["get_benchmark_index", "get_industry_rs", "get_sector_valuation"]
