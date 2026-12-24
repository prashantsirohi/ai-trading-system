"""Universe membership, daily stock valuation, and valuation indexes."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pandas as pd

from ai_trading_system.domains.features.valuation_schema import ensure_valuation_schema

DEFAULT_UNIVERSES = ("UNIV_TOP500_MCAP", "UNIV_TOP1000_MCAP")
MIN_SOURCE_DATE_COVERAGE_RATIO = 0.5
MAX_RETURN_GAP_DAYS = 7
MIN_INDEX_USED_RATIO = 0.70
MIN_SECTOR_CONSTITUENTS = 5
MIN_SECTOR_EARNINGS_COVERAGE = 0.70


@dataclass(frozen=True)
class ValuationIndexResult:
    stock_rows: int
    membership_rows: int
    universe_index_rows: int
    sector_rows: int
    universes: list[str]
    start_date: str | None
    end_date: str | None
    missing_earnings_rows: int
    loss_mcap_pct_max: float | None


def refresh_valuation_index(
    *,
    ohlcv_db_path: str | Path,
    master_db_path: str | Path,
    universes: list[str] | tuple[str, ...] = DEFAULT_UNIVERSES,
    from_date: str | None = None,
    to_date: str | None = None,
) -> ValuationIndexResult:
    """Refresh stock, universe, sector, and index valuation tables."""

    universe_ids = [str(universe).strip().upper() for universe in universes if str(universe).strip()]
    if not universe_ids:
        universe_ids = list(DEFAULT_UNIVERSES)
    sector_map = _load_sector_map(master_db_path)
    conn = duckdb.connect(str(ohlcv_db_path))
    try:
        ensure_valuation_schema(conn)
        prices = _load_prices(conn, from_date=from_date, to_date=to_date)
        if prices.empty:
            return ValuationIndexResult(0, 0, 0, 0, universe_ids, None, None, 0, None)
        prices.loc[:, "date"] = pd.to_datetime(prices["date"]).dt.date
        ttm = conn.execute(
            """
            SELECT
                symbol,
                as_of_date AS date,
                adjusted_equity_shares_cr,
                ttm_sales_cr,
                ttm_net_profit_cr,
                book_value_cr,
                earnings_source
            FROM fundamental_ttm
            WHERE as_of_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
            """,
            [prices["date"].min(), prices["date"].max()],
        ).df()
        if ttm.empty:
            return ValuationIndexResult(0, 0, 0, 0, universe_ids, str(prices["date"].min()), str(prices["date"].max()), 0, None)
        ttm.loc[:, "date"] = pd.to_datetime(ttm["date"]).dt.date
        base = prices.merge(ttm, on=["symbol", "date"], how="inner")
        if base.empty:
            return ValuationIndexResult(0, 0, 0, 0, universe_ids, str(prices["date"].min()), str(prices["date"].max()), 0, None)
        base.loc[:, "sector_name"] = base["symbol"].map(lambda symbol: sector_map.get(str(symbol), {}).get("sector_name", "Other"))
        base.loc[:, "industry_group"] = base["symbol"].map(lambda symbol: sector_map.get(str(symbol), {}).get("industry_group", ""))
        base.loc[:, "market_cap_cr"] = pd.to_numeric(base["close"], errors="coerce") * pd.to_numeric(
            base["adjusted_equity_shares_cr"], errors="coerce"
        )
        base.loc[:, "ttm_sales_cr"] = pd.to_numeric(base["ttm_sales_cr"], errors="coerce")
        base.loc[:, "ttm_net_profit_cr"] = pd.to_numeric(base["ttm_net_profit_cr"], errors="coerce")
        base.loc[:, "book_value_cr"] = pd.to_numeric(base["book_value_cr"], errors="coerce")
        base.loc[:, "pe_ttm"] = base["market_cap_cr"] / base["ttm_net_profit_cr"].where(base["ttm_net_profit_cr"].gt(0))
        base.loc[:, "ps_ttm"] = base["market_cap_cr"] / base["ttm_sales_cr"].where(base["ttm_sales_cr"].gt(0))
        base.loc[:, "pb"] = base["market_cap_cr"] / base["book_value_cr"].where(base["book_value_cr"].gt(0))
        base.loc[:, "earnings_yield"] = base["ttm_net_profit_cr"] / base["market_cap_cr"].where(base["market_cap_cr"].ne(0))
        base.loc[:, "valuation_warning"] = base.apply(_valuation_warning, axis=1)
        base = base.loc[base["market_cap_cr"].notna() & base["market_cap_cr"].gt(0)].copy()
        dates_s = pd.to_datetime(base["date"], errors="coerce")
        prev_dates_s = pd.to_datetime(base.get("previous_date"), errors="coerce")
        recent_previous = dates_s.sub(prev_dates_s).dt.days.between(1, MAX_RETURN_GAP_DAYS)
        prev_close = pd.to_numeric(base.get("previous_close"), errors="coerce")
        shares_cr = pd.to_numeric(base["adjusted_equity_shares_cr"], errors="coerce")
        prior_market_cap_cr = prev_close.where(recent_previous & prev_close.gt(0)) * shares_cr
        base.loc[:, "prior_market_cap_cr"] = prior_market_cap_cr
        # Determine day-t membership from t-1 closing market cap (avoiding
        # contemporaneous selection lookahead); fall back to day-t market cap
        # only when no recent prior close exists (e.g., initial date of history).
        ranking_market_cap_cr = prior_market_cap_cr.where(
            prior_market_cap_cr.gt(0), base["market_cap_cr"]
        )
        replace_start = str(from_date)[:10] if from_date else str(base["date"].min())
        replace_end = str(to_date)[:10] if to_date else str(base["date"].max())

        stock_frames = []
        membership_frames = []
        ranked = base.copy()
        ranked.loc[:, "market_cap_rank"] = (
            ranking_market_cap_cr.groupby(ranked["date"], sort=False)
            .rank(method="first", ascending=False)
            .astype(int)
        )
        for universe_id in universe_ids:
            limit = _universe_limit(universe_id)
            members = ranked.loc[ranked["market_cap_rank"].le(limit)].copy()
            members.loc[:, "universe_id"] = universe_id
            stock_frames.append(members)
            membership_frames.append(
                members[
                    [
                        "universe_id",
                        "date",
                        "symbol",
                        "sector_name",
                        "industry_group",
                        "market_cap_rank",
                    ]
                ]
                .rename(columns={"date": "as_of_date"})
                .assign(included=True, reason=f"top_{limit}_market_cap")
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO universe_definition
                VALUES (?, ?, 'market_cap_rank', ?, 1000, CURRENT_TIMESTAMP)
                """,
                [universe_id, universe_id.replace("_", " "), str(base["date"].min())],
            )

        stock = pd.concat(stock_frames, ignore_index=True) if stock_frames else pd.DataFrame()
        membership = pd.concat(membership_frames, ignore_index=True) if membership_frames else pd.DataFrame()
        _replace_range(conn, "stock_valuation_daily", stock, start=replace_start, end=replace_end)
        _replace_range(conn, "universe_membership", membership, date_col="as_of_date", start=replace_start, end=replace_end)

        prior_index_levels = _load_prior_index_levels(
            conn,
            universe_ids=universe_ids,
            before_date=replace_start,
        )
        prior_sector_levels = _load_prior_sector_index_levels(
            conn,
            universe_ids=universe_ids,
            before_date=replace_start,
        )
        universe_index = _build_universe_index(stock, prior_index_levels=prior_index_levels)
        sector_valuation = _build_sector_valuation(stock, prior_sector_levels=prior_sector_levels)
        _replace_range(conn, "universe_index_daily", universe_index, start=replace_start, end=replace_end)
        _rechain_subsequent_index_levels(
            conn,
            universe_ids=universe_ids,
            after_date=replace_end,
        )
        _replace_range(conn, "sector_valuation_daily", sector_valuation, start=replace_start, end=replace_end)
        _rechain_subsequent_sector_index_levels(
            conn,
            universe_ids=universe_ids,
            after_date=replace_end,
        )
    finally:
        conn.close()

    loss_mcap_pct_max = None
    if not sector_valuation.empty and "loss_mcap_pct" in sector_valuation.columns:
        loss_mcap_pct_max = float(pd.to_numeric(sector_valuation["loss_mcap_pct"], errors="coerce").max())
    return ValuationIndexResult(
        stock_rows=len(stock),
        membership_rows=len(membership),
        universe_index_rows=len(universe_index),
        sector_rows=len(sector_valuation),
        universes=universe_ids,
        start_date=str(base["date"].min()),
        end_date=str(base["date"].max()),
        missing_earnings_rows=int(stock["ttm_net_profit_cr"].isna().sum()) if not stock.empty else 0,
        loss_mcap_pct_max=loss_mcap_pct_max,
    )


def _load_prices(conn: duckdb.DuckDBPyConnection, *, from_date: str | None, to_date: str | None) -> pd.DataFrame:
    filters = []
    params: list[str] = []
    if from_date:
        filters.append("date >= CAST(? AS DATE)")
        params.append(str(from_date)[:10])
    if to_date:
        filters.append("date <= CAST(? AS DATE)")
        params.append(str(to_date)[:10])
    outer_filter = f"WHERE {' AND '.join(filters)}" if filters else ""
    return conn.execute(
        f"""
        WITH daily_raw AS (
            SELECT
                symbol_id AS symbol,
                CAST(timestamp AS DATE) AS date,
                COALESCE(adjusted_close, close) AS close
            FROM _catalog
            WHERE exchange = 'NSE'
              AND COALESCE(adjusted_close, close) IS NOT NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY symbol_id, CAST(timestamp AS DATE)
                ORDER BY timestamp DESC
            ) = 1
        ),
        eligible_dates AS (
            SELECT date
            FROM daily_raw
            GROUP BY date
            HAVING COUNT(DISTINCT symbol) >= (
                SELECT GREATEST(1, CEIL(MAX(symbol_count) * {MIN_SOURCE_DATE_COVERAGE_RATIO}))
                FROM (
                    SELECT COUNT(DISTINCT symbol) AS symbol_count
                    FROM daily_raw
                    GROUP BY date
                )
            )
        ),
        daily AS (
            SELECT daily_raw.*
            FROM daily_raw
            INNER JOIN eligible_dates USING (date)
        ),
        with_previous AS (
            SELECT
                symbol,
                date,
                close,
                LAG(date) OVER (
                    PARTITION BY symbol
                    ORDER BY date
                ) AS previous_date,
                LAG(close) OVER (
                    PARTITION BY symbol
                    ORDER BY date
                ) AS previous_close
            FROM daily
        )
        SELECT
            symbol,
            date,
            close,
            previous_date,
            previous_close
        FROM with_previous
        {outer_filter}
        """,
        params,
    ).df()


def _load_sector_map(master_db_path: str | Path) -> dict[str, dict[str, str]]:
    if not Path(master_db_path).exists():
        return {}
    conn = sqlite3.connect(str(master_db_path))
    try:
        rows = conn.execute(
            """
            SELECT
                s.symbol_id,
                COALESCE(sm.system_sector, s.sector, 'Other') AS sector_name,
                COALESCE(s.industry, s.sector, '') AS industry_group
            FROM symbols s
            LEFT JOIN sector_mapping sm ON s.sector = sm.industry
            WHERE s.exchange = 'NSE'
            """
        ).fetchall()
    finally:
        conn.close()
    return {
        str(symbol).upper(): {"sector_name": str(sector or "Other"), "industry_group": str(industry or "")}
        for symbol, sector, industry in rows
    }


def _universe_limit(universe_id: str) -> int:
    digits = "".join(ch for ch in universe_id if ch.isdigit())
    return int(digits or 1000)


def _load_prior_index_levels(
    conn: duckdb.DuckDBPyConnection,
    *,
    universe_ids: list[str],
    before_date: str,
) -> dict[tuple[str, str], float]:
    if not universe_ids:
        return {}
    placeholders = ", ".join("?" for _ in universe_ids)
    rows = conn.execute(
        f"""
        SELECT universe_id, index_type, level
        FROM universe_index_daily
        WHERE universe_id IN ({placeholders})
          AND date < CAST(? AS DATE)
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY universe_id, index_type
            ORDER BY date DESC
        ) = 1
        """,
        [*universe_ids, before_date],
    ).fetchall()
    return {
        (str(universe_id), str(index_type)): float(level)
        for universe_id, index_type, level in rows
        if level is not None
    }


def _rechain_subsequent_index_levels(
    conn: duckdb.DuckDBPyConnection,
    *,
    universe_ids: list[str],
    after_date: str,
) -> None:
    """Re-chain persisted levels after ``after_date`` following a mid-history repair."""
    if not universe_ids:
        return
    placeholders = ", ".join("?" for _ in universe_ids)
    subsequent = conn.execute(
        f"""
        SELECT universe_id, index_type, date, return_1d
        FROM universe_index_daily
        WHERE universe_id IN ({placeholders})
          AND date > CAST(? AS DATE)
        ORDER BY universe_id, index_type, date
        """,
        [*universe_ids, after_date],
    ).df()
    if subsequent.empty:
        return
    seeds = _load_prior_index_levels(
        conn,
        universe_ids=universe_ids,
        before_date=str(pd.to_datetime(after_date).date() + pd.Timedelta(days=1)),
    )
    updates: list[tuple[float, str, str, object]] = []
    for (universe_id, index_type), group in subsequent.groupby(["universe_id", "index_type"], sort=True):
        seed = seeds.get((str(universe_id), str(index_type)), 1000.0)
        ordered = group.sort_values("date", kind="stable")
        returns = pd.to_numeric(ordered["return_1d"], errors="coerce").fillna(0.0)
        levels = (1.0 + returns).cumprod() * seed
        for day, level in zip(ordered["date"], levels):
            updates.append((float(level), str(universe_id), str(index_type), day))
    if updates:
        conn.executemany(
            """
            UPDATE universe_index_daily
            SET level = ?
            WHERE universe_id = ?
              AND index_type = ?
              AND date = CAST(? AS DATE)
            """,
            updates,
        )


def _build_universe_index(
    stock: pd.DataFrame,
    *,
    prior_index_levels: dict[tuple[str, str], float] | None = None,
    min_used_ratio: float = MIN_INDEX_USED_RATIO,
) -> pd.DataFrame:
    if stock.empty:
        return pd.DataFrame()
    seeds = prior_index_levels or {}
    ordered = stock.sort_values(["universe_id", "symbol", "date"], kind="stable").copy()
    close = pd.to_numeric(ordered["close"], errors="coerce")
    previous_close = pd.to_numeric(ordered.get("previous_close"), errors="coerce")
    dates = pd.to_datetime(ordered["date"], errors="coerce")
    previous_dates = pd.to_datetime(ordered.get("previous_date"), errors="coerce")
    recent_previous = dates.sub(previous_dates).dt.days.between(1, MAX_RETURN_GAP_DAYS)
    ordered.loc[:, "stock_return_1d"] = close / previous_close.where(previous_close.ne(0) & recent_previous) - 1.0
    if "prior_market_cap_cr" in ordered.columns:
        prior_mcap = pd.to_numeric(ordered["prior_market_cap_cr"], errors="coerce")
        fallback_mcap = pd.to_numeric(ordered["market_cap_cr"], errors="coerce")
        ordered.loc[:, "_weight_mcap"] = prior_mcap.where(prior_mcap.gt(0), fallback_mcap)
    else:
        ordered.loc[:, "_weight_mcap"] = pd.to_numeric(ordered["market_cap_cr"], errors="coerce")
    rows = []
    for universe_id, group in ordered.groupby("universe_id", sort=True):
        daily = group.groupby("date", sort=True).agg(
            constituent_count=("symbol", "nunique"),
            total_market_cap_cr=("market_cap_cr", "sum"),
            total_ttm_profit_cr=("ttm_net_profit_cr", "sum"),
            valid_return_count=("stock_return_1d", "count"),
        )
        daily.loc[:, "pe_ttm"] = daily["total_market_cap_cr"] / daily["total_ttm_profit_cr"].where(daily["total_ttm_profit_cr"].ne(0))
        daily.loc[:, "earnings_yield"] = daily["total_ttm_profit_cr"] / daily["total_market_cap_cr"].where(daily["total_market_cap_cr"].ne(0))
        used_ratio = daily["valid_return_count"] / daily["constituent_count"].where(daily["constituent_count"].gt(0))
        low_coverage = daily["valid_return_count"].gt(0) & used_ratio.lt(min_used_ratio)

        ew_ret = group.groupby("date", sort=True)["stock_return_1d"].mean()
        ew_ret = ew_ret.where(~low_coverage)

        weighted = group.copy()
        valid_weight = weighted["_weight_mcap"].where(weighted["stock_return_1d"].notna() & weighted["_weight_mcap"].gt(0))
        weight_denom = valid_weight.groupby(weighted["date"]).transform("sum")
        weighted.loc[:, "weight"] = valid_weight / weight_denom.where(weight_denom.gt(0))
        mw_ret = weighted.assign(weighted_return=weighted["weight"] * weighted["stock_return_1d"]).groupby("date", sort=True)["weighted_return"].sum(min_count=1)
        mw_ret = mw_ret.where(~low_coverage)

        for index_type, returns in {"equal_weight": ew_ret, "market_cap_weight": mw_ret}.items():
            seed = seeds.get((str(universe_id), index_type), 1000.0)
            levels = (1 + returns.fillna(0)).cumprod() * seed
            frame = daily.copy()
            frame.loc[:, "universe_id"] = universe_id
            frame.loc[:, "index_type"] = index_type
            frame.loc[:, "return_1d"] = returns
            frame.loc[:, "level"] = levels
            frame = frame.reset_index()
            rows.append(
                frame[
                    [
                        "universe_id",
                        "index_type",
                        "date",
                        "level",
                        "return_1d",
                        "constituent_count",
                        "total_market_cap_cr",
                        "total_ttm_profit_cr",
                        "pe_ttm",
                        "earnings_yield",
                    ]
                ]
            )
    return pd.concat(rows, ignore_index=True) if rows else pd.DataFrame()


def _load_prior_sector_index_levels(
    conn: duckdb.DuckDBPyConnection,
    *,
    universe_ids: list[str],
    before_date: str,
) -> dict[tuple[str, str], tuple[float, float]]:
    if not universe_ids:
        return {}
    placeholders = ", ".join("?" for _ in universe_ids)
    rows = conn.execute(
        f"""
        SELECT universe_id, sector_name, level_equal_weight, level_mcap_weight
        FROM sector_valuation_daily
        WHERE universe_id IN ({placeholders})
          AND date < CAST(? AS DATE)
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY universe_id, sector_name
            ORDER BY date DESC
        ) = 1
        """,
        [*universe_ids, before_date],
    ).fetchall()
    return {
        (str(universe_id), str(sector_name)): (
            float(level_ew) if level_ew is not None else 1000.0,
            float(level_mw) if level_mw is not None else 1000.0,
        )
        for universe_id, sector_name, level_ew, level_mw in rows
    }


def _rechain_subsequent_sector_index_levels(
    conn: duckdb.DuckDBPyConnection,
    *,
    universe_ids: list[str],
    after_date: str,
) -> None:
    """Re-chain sectoral price levels after ``after_date`` following a mid-history repair."""
    if not universe_ids:
        return
    placeholders = ", ".join("?" for _ in universe_ids)
    subsequent = conn.execute(
        f"""
        SELECT universe_id, sector_name, date, return_1d_ew, return_1d_mcap
        FROM sector_valuation_daily
        WHERE universe_id IN ({placeholders})
          AND date > CAST(? AS DATE)
        ORDER BY universe_id, sector_name, date
        """,
        [*universe_ids, after_date],
    ).df()
    if subsequent.empty:
        return
    seeds = _load_prior_sector_index_levels(
        conn,
        universe_ids=universe_ids,
        before_date=str(pd.to_datetime(after_date).date() + pd.Timedelta(days=1)),
    )
    updates: list[tuple[float, float, str, str, object]] = []
    for (universe_id, sector_name), group in subsequent.groupby(["universe_id", "sector_name"], sort=True):
        seed_ew, seed_mw = seeds.get((str(universe_id), str(sector_name)), (1000.0, 1000.0))
        ordered = group.sort_values("date", kind="stable")
        ret_ew = pd.to_numeric(ordered["return_1d_ew"], errors="coerce").fillna(0.0)
        ret_mw = pd.to_numeric(ordered["return_1d_mcap"], errors="coerce").fillna(0.0)
        levels_ew = (1.0 + ret_ew).cumprod() * seed_ew
        levels_mw = (1.0 + ret_mw).cumprod() * seed_mw
        for day, lvl_ew, lvl_mw in zip(ordered["date"], levels_ew, levels_mw):
            updates.append((float(lvl_ew), float(lvl_mw), str(universe_id), str(sector_name), day))
    if updates:
        conn.executemany(
            """
            UPDATE sector_valuation_daily
            SET level_equal_weight = ?, level_mcap_weight = ?
            WHERE universe_id = ?
              AND sector_name = ?
              AND date = CAST(? AS DATE)
            """,
            updates,
        )


def _build_sector_valuation(
    stock: pd.DataFrame,
    *,
    prior_sector_levels: dict[tuple[str, str], tuple[float, float]] | None = None,
    min_used_ratio: float = MIN_INDEX_USED_RATIO,
) -> pd.DataFrame:
    if stock.empty:
        return pd.DataFrame()
    seeds = prior_sector_levels or {}
    ordered = stock.sort_values(["universe_id", "sector_name", "date", "symbol"], kind="stable").copy()
    close = pd.to_numeric(ordered["close"], errors="coerce")
    previous_close = pd.to_numeric(ordered.get("previous_close"), errors="coerce")
    dates = pd.to_datetime(ordered["date"], errors="coerce")
    previous_dates = pd.to_datetime(ordered.get("previous_date"), errors="coerce")
    recent_previous = dates.sub(previous_dates).dt.days.between(1, MAX_RETURN_GAP_DAYS)
    ordered.loc[:, "stock_return_1d"] = close / previous_close.where(previous_close.ne(0) & recent_previous) - 1.0
    if "prior_market_cap_cr" in ordered.columns:
        prior_mcap = pd.to_numeric(ordered["prior_market_cap_cr"], errors="coerce")
        fallback_mcap = pd.to_numeric(ordered["market_cap_cr"], errors="coerce")
        ordered.loc[:, "_weight_mcap"] = prior_mcap.where(prior_mcap.gt(0), fallback_mcap)
    else:
        ordered.loc[:, "_weight_mcap"] = pd.to_numeric(ordered["market_cap_cr"], errors="coerce")
    ordered.loc[:, "sector_name"] = ordered["sector_name"].fillna("Other").replace("", "Other")

    rows = []
    for (universe_id, sector), sector_group in ordered.groupby(["universe_id", "sector_name"], sort=True):
        level_ew, level_mw = seeds.get((str(universe_id), str(sector)), (1000.0, 1000.0))
        for day, group in sector_group.groupby("date", sort=True):
            constituent_count = int(group["symbol"].nunique())
            positive = group.loc[group["ttm_net_profit_cr"].gt(0)]
            loss = group.loc[group["ttm_net_profit_cr"].le(0) | group["ttm_net_profit_cr"].isna()]
            covered = group.loc[group["ttm_net_profit_cr"].notna()]
            total_mcap = float(group["market_cap_cr"].sum())
            total_profit = float(group["ttm_net_profit_cr"].sum())
            positive_mcap = float(positive["market_cap_cr"].sum())
            positive_profit = float(positive["ttm_net_profit_cr"].sum())
            earnings_coverage_pct = float(covered["market_cap_cr"].sum()) / total_mcap if total_mcap > 0 else None

            if constituent_count < MIN_SECTOR_CONSTITUENTS:
                quality_flag = "low_constituents"
            elif earnings_coverage_pct is None or earnings_coverage_pct < MIN_SECTOR_EARNINGS_COVERAGE:
                quality_flag = "low_earnings_coverage"
            elif total_profit <= 0:
                quality_flag = "negative_earnings"
            else:
                quality_flag = "ok"

            valid_returns = group.loc[group["stock_return_1d"].notna()]
            valid_return_count = int(len(valid_returns))
            used_ratio = (valid_return_count / constituent_count) if constituent_count > 0 else 0.0
            if valid_return_count == 0 or used_ratio < min_used_ratio:
                ret_ew = None
                ret_mw = None
            else:
                ret_ew = float(valid_returns["stock_return_1d"].mean())
                valid_w = valid_returns["_weight_mcap"].where(valid_returns["_weight_mcap"].gt(0))
                w_sum = float(valid_w.sum())
                if w_sum > 0:
                    ret_mw = float((valid_returns["stock_return_1d"] * (valid_w / w_sum)).sum())
                else:
                    ret_mw = None

            if ret_ew is not None:
                level_ew = level_ew * (1.0 + ret_ew)
            if ret_mw is not None:
                level_mw = level_mw * (1.0 + ret_mw)

            pe_values = pd.to_numeric(
                group["pe_ttm"].replace([float("inf"), float("-inf")], pd.NA),
                errors="coerce",
            ).dropna()
            rows.append(
                {
                    "universe_id": universe_id,
                    "date": day,
                    "sector_name": sector or "Other",
                    "constituent_count": constituent_count,
                    "positive_earnings_count": int(len(positive)),
                    "loss_making_count": int(len(loss)),
                    "total_market_cap_cr": total_mcap,
                    "total_ttm_profit_cr": total_profit,
                    "pe_ttm": total_mcap / total_profit if total_profit > 0 else None,
                    "pe_ttm_profitable_only": positive_mcap / positive_profit if positive_profit > 0 else None,
                    "pe_median": float(pe_values.median()) if not pe_values.empty else None,
                    "pe_trimmed_avg": _trimmed_average(pe_values),
                    "earnings_yield": total_profit / total_mcap if total_mcap else None,
                    "loss_mcap_pct": float(loss["market_cap_cr"].sum()) / total_mcap if total_mcap else None,
                    "earnings_coverage_pct": earnings_coverage_pct,
                    "quality_flag": quality_flag,
                    "level_equal_weight": level_ew,
                    "return_1d_ew": ret_ew,
                    "level_mcap_weight": level_mw,
                    "return_1d_mcap": ret_mw,
                }
            )
    return pd.DataFrame(rows)


def _trimmed_average(values: pd.Series) -> float | None:
    if values.empty:
        return None
    if len(values) < 5:
        return float(values.mean())
    lower = values.quantile(0.1)
    upper = values.quantile(0.9)
    trimmed = values.loc[values.ge(lower) & values.le(upper)]
    return float(trimmed.mean()) if not trimmed.empty else float(values.mean())


def _replace_range(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    frame: pd.DataFrame,
    *,
    start: str,
    end: str,
    date_col: str = "date",
) -> None:
    conn.execute(
        f"DELETE FROM {table_name} WHERE {date_col} BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)",
        [start, end],
    )
    if frame.empty:
        return
    columns_by_table = {
        "stock_valuation_daily": [
            "universe_id",
            "date",
            "symbol",
            "sector_name",
            "close",
            "adjusted_equity_shares_cr",
            "market_cap_cr",
            "ttm_sales_cr",
            "ttm_net_profit_cr",
            "book_value_cr",
            "pe_ttm",
            "ps_ttm",
            "pb",
            "earnings_yield",
            "valuation_warning",
            "earnings_source",
        ],
        "universe_membership": [
            "universe_id",
            "as_of_date",
            "symbol",
            "sector_name",
            "industry_group",
            "market_cap_rank",
            "included",
            "reason",
        ],
        "universe_index_daily": [
            "universe_id",
            "index_type",
            "date",
            "level",
            "return_1d",
            "constituent_count",
            "total_market_cap_cr",
            "total_ttm_profit_cr",
            "pe_ttm",
            "earnings_yield",
        ],
        "sector_valuation_daily": [
            "universe_id",
            "date",
            "sector_name",
            "constituent_count",
            "positive_earnings_count",
            "loss_making_count",
            "total_market_cap_cr",
            "total_ttm_profit_cr",
            "pe_ttm",
            "pe_ttm_profitable_only",
            "pe_median",
            "pe_trimmed_avg",
            "earnings_yield",
            "loss_mcap_pct",
            "earnings_coverage_pct",
            "quality_flag",
            "level_equal_weight",
            "return_1d_ew",
            "level_mcap_weight",
            "return_1d_mcap",
        ],
    }
    columns = columns_by_table.get(table_name, list(frame.columns))
    missing = [column for column in columns if column not in frame.columns]
    if missing:
        raise ValueError(f"{table_name} frame missing required columns: {missing}")
    conn.register("_valuation_frame", frame[columns])
    try:
        conn.execute(f"INSERT INTO {table_name} ({', '.join(columns)}) SELECT {', '.join(columns)} FROM _valuation_frame")
    finally:
        conn.unregister("_valuation_frame")


def _valuation_warning(row: pd.Series) -> str | None:
    warnings: list[str] = []
    profit = row.get("ttm_net_profit_cr")
    sales = row.get("ttm_sales_cr")
    book = row.get("book_value_cr")
    if pd.isna(profit) or float(profit) <= 0:
        warnings.append("loss_making_or_negative_ttm_profit")
    if pd.isna(sales) or float(sales) <= 0:
        warnings.append("missing_sales")
    if pd.isna(book) or float(book) <= 0:
        warnings.append("missing_book_value")
    return "; ".join(warnings) if warnings else None


__all__ = ["DEFAULT_UNIVERSES", "ValuationIndexResult", "refresh_valuation_index"]
