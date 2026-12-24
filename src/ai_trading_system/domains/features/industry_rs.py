"""Point-in-time, adjusted-close Level 2 (``industry_group``) Relative Strength.

Persists daily history to ``ohlcv.duckdb:industry_rs_daily`` and optional
Parquet artifacts under ``<feature_store_dir>/industry_rs/``:
- ``industry_rs_daily.parquet``
- ``industry_ew_index.parquet``
- ``stock_vs_industry_rs.parquet``

Anti-lookahead & data-trust invariants
--------------------------------------
- Returns use ``COALESCE(adjusted_close, close)`` and exclude prior closes
  older than ``MAX_RETURN_GAP_DAYS`` calendar days.
- Strictly filters ``exchange = 'NSE'``.
- When ``_universe_membership`` is populated, each date uses only the latest
  monthly membership snapshot with ``rebalance_date <= date``.
- Industries with fewer than ``min_constituents`` (default 5) PIT-eligible
  members on a given date are flagged ``sparse_industry = TRUE``, excluded from
  cross-sectional industry percentile ranking, and carry ``fallback_sector_rs``
  from their parent ``system_sector``.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from ai_trading_system.domains.features.sector_rs import (
    _build_close_matrix,
    _resolve_rs_lookbacks,
)
from ai_trading_system.domains.features.taxonomy import (
    industry_group_to_sector_map,
    load_symbol_taxonomy,
)

DEFAULT_MIN_INDUSTRY_CONSTITUENTS = 5
MAX_RETURN_GAP_DAYS = 7
INDUSTRY_RS_TABLE = "industry_rs_daily"


@dataclass(frozen=True)
class IndustryRsResult:
    status: str
    rows: int
    industries: int
    active_industries: int
    sparse_industries: int
    start_date: str | None
    end_date: str | None


def ensure_industry_rs_schema(conn: duckdb.DuckDBPyConnection) -> None:
    """Idempotently create ``industry_rs_daily`` and its date index."""

    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {INDUSTRY_RS_TABLE} (
            date DATE NOT NULL,
            industry_group VARCHAR NOT NULL,
            system_sector VARCHAR NOT NULL,
            constituent_count INTEGER NOT NULL,
            sparse_industry BOOLEAN NOT NULL DEFAULT FALSE,
            industry_ew_index DOUBLE,
            industry_return_1d DOUBLE,
            industry_vs_universe_rs DOUBLE,
            industry_vs_sector_rs DOUBLE,
            industry_member_rs_breadth DOUBLE,
            industry_breadth_above_ma DOUBLE,
            industry_rs_final DOUBLE,
            fallback_sector_rs DOUBLE,
            PRIMARY KEY (date, industry_group)
        )
        """
    )
    conn.execute(
        f"CREATE INDEX IF NOT EXISTS idx_industry_rs_date ON {INDUSTRY_RS_TABLE}(date)"
    )


def _table_exists(conn: duckdb.DuckDBPyConnection, table_name: str) -> bool:
    return bool(
        conn.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
            [table_name],
        ).fetchone()[0]
    )


def _build_pit_membership_mask(
    dates: pd.DatetimeIndex,
    symbols: pd.Index,
    membership_df: pd.DataFrame,
) -> pd.DataFrame:
    """Boolean mask (date x symbol) using latest ``rebalance_date <= date``."""

    if membership_df.empty:
        return pd.DataFrame(True, index=dates, columns=symbols)

    members_by_rebalance: dict[pd.Timestamp, set[str]] = {}
    for reb, group in membership_df.groupby("rebalance_date", sort=True):
        members_by_rebalance[pd.Timestamp(reb).normalize()] = {
            str(sym).strip().upper() for sym in group["symbol_id"].tolist()
        }
    rebalance_dates = sorted(members_by_rebalance.keys())
    sym_list = [str(s).strip().upper() for s in symbols]
    mask = np.zeros((len(dates), len(sym_list)), dtype=bool)
    sym_to_idx = {sym: idx for idx, sym in enumerate(sym_list)}

    reb_idx = -1
    active_cols: list[int] = []
    for row_idx, d in enumerate(dates):
        day = pd.Timestamp(d).normalize()
        advanced = False
        while reb_idx + 1 < len(rebalance_dates) and rebalance_dates[reb_idx + 1] <= day:
            reb_idx += 1
            advanced = True
        if advanced:
            active_cols = [
                sym_to_idx[sym]
                for sym in members_by_rebalance[rebalance_dates[reb_idx]]
                if sym in sym_to_idx
            ]
        if reb_idx >= 0 and active_cols:
            mask[row_idx, active_cols] = True

    return pd.DataFrame(mask, index=dates, columns=symbols)


def _compute_gap_guarded_returns(
    close_df: pd.DataFrame,
    *,
    max_gap_days: int = MAX_RETURN_GAP_DAYS,
) -> pd.DataFrame:
    """Daily returns masked when prior valid close exceeds ``max_gap_days``."""

    raw_returns = close_df.pct_change(fill_method=None)
    if close_df.empty:
        return raw_returns
    dates_ns = close_df.index.to_numpy(dtype="datetime64[D]")
    date_grid = np.broadcast_to(dates_ns[:, None], close_df.shape)
    valid = close_df.notna().to_numpy()
    last_valid = np.where(valid, date_grid, np.datetime64("NaT", "D"))
    prev_valid = pd.DataFrame(last_valid, index=close_df.index, columns=close_df.columns).ffill().shift(1)
    gap_days = (pd.DataFrame(date_grid, index=close_df.index, columns=close_df.columns) - prev_valid)
    gap_numeric = gap_days.apply(lambda col: col.dt.days)
    return raw_returns.where((gap_numeric >= 1) & (gap_numeric <= max_gap_days))


def _breadth_above_ma(close_df: pd.DataFrame, group_labels: pd.Series) -> pd.DataFrame:
    """0.60 * pct_above_50dma + 0.40 * pct_above_200dma per group."""

    sma50 = close_df.rolling(50, min_periods=30).mean()
    sma200 = close_df.rolling(200, min_periods=120).mean()
    valid50 = sma50.notna() & close_df.notna()
    valid200 = sma200.notna() & close_df.notna()
    above50 = (close_df > sma50).where(valid50)
    above200 = (close_df > sma200).where(valid200)
    pct50 = above50.astype(float).T.groupby(group_labels).mean().T
    pct200 = above200.astype(float).T.groupby(group_labels).mean().T
    return 0.60 * pct50 + 0.40 * pct200


def compute_industry_rs(
    *,
    ohlcv_db_path: str | Path,
    master_db_path: str | Path,
    feature_store_dir: str | Path | None = None,
    min_constituents: int = DEFAULT_MIN_INDUSTRY_CONSTITUENTS,
    exchange: str = "NSE",
) -> IndustryRsResult:
    """Compute PIT Level 2 ``industry_group`` RS and persist to DuckDB/Parquet."""

    ohlcv_path = Path(ohlcv_db_path)
    master_path = Path(master_db_path)
    if not ohlcv_path.exists() or not master_path.exists():
        return IndustryRsResult("skipped", 0, 0, 0, 0, None, None)

    taxonomy = load_symbol_taxonomy(master_path, exchange=exchange)
    if not taxonomy:
        return IndustryRsResult("skipped", 0, 0, 0, 0, None, None)

    group_to_sector = industry_group_to_sector_map(taxonomy)
    mapped_symbols = sorted(taxonomy.keys())

    conn = duckdb.connect(str(ohlcv_path))
    try:
        if not _table_exists(conn, "_catalog"):
            return IndustryRsResult("skipped", 0, 0, 0, 0, None, None)
        catalog_cols = {
            str(row[1])
            for row in conn.execute("PRAGMA table_info('_catalog')").fetchall()
        }
        price_expr = (
            "COALESCE(adjusted_close, close)"
            if "adjusted_close" in catalog_cols
            else "close"
        )
        ohlcv = conn.execute(
            f"""
            SELECT
                UPPER(symbol_id) AS symbol_id,
                CAST(timestamp AS DATE) AS timestamp,
                {price_expr} AS close
            FROM _catalog
            WHERE exchange = ?
              AND UPPER(symbol_id) = ANY(?)
              AND {price_expr} > 0
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY UPPER(symbol_id), CAST(timestamp AS DATE)
                ORDER BY timestamp DESC
            ) = 1
            ORDER BY symbol_id, timestamp
            """,
            [exchange, mapped_symbols],
        ).df()

        membership_df = pd.DataFrame()
        if _table_exists(conn, "_universe_membership"):
            membership_df = conn.execute(
                """
                SELECT rebalance_date, UPPER(symbol_id) AS symbol_id
                FROM _universe_membership
                ORDER BY rebalance_date, symbol_id
                """
            ).df()

        bench_df = pd.DataFrame()
        if _table_exists(conn, "_index_catalog"):
            bench_df = conn.execute(
                """
                SELECT CAST(date AS DATE) AS date, close
                FROM _index_catalog
                WHERE index_code = 'UNIV_TOP1000'
                ORDER BY date
                """
            ).df()

        if ohlcv.empty:
            return IndustryRsResult("skipped", 0, 0, 0, 0, None, None)

        close_df_all = _build_close_matrix(ohlcv)
        if close_df_all.empty:
            return IndustryRsResult("skipped", 0, 0, 0, 0, None, None)

        pit_mask = _build_pit_membership_mask(
            close_df_all.index, close_df_all.columns, membership_df
        )
        close_df = close_df_all.where(pit_mask)
        returns = _compute_gap_guarded_returns(close_df_all, max_gap_days=MAX_RETURN_GAP_DAYS).where(pit_mask)

        # Resolve benchmark: prefer canonical UNIV_TOP1000 when >=2 dates overlap.
        ew_index: pd.Series | None = None
        if not bench_df.empty:
            bench_series = (
                bench_df.assign(date=pd.to_datetime(bench_df["date"]).dt.normalize())
                .drop_duplicates(subset=["date"], keep="last")
                .set_index("date")["close"]
                .astype(float)
            )
            aligned_bench = bench_series.reindex(close_df.index)
            if int(aligned_bench.notna().sum()) >= 2:
                ew_index = aligned_bench.rename("ew_index")
        if ew_index is None:
            ew_index = (1.0 + returns.mean(axis=1).fillna(0.0)).cumprod() * 100.0
            ew_index.name = "ew_index"

        lookbacks = _resolve_rs_lookbacks(len(close_df.index))
        if not lookbacks:
            return IndustryRsResult("skipped", 0, 0, 0, 0, None, None)

        industry_labels = pd.Series(
            {sym: taxonomy.get(sym, {}).get("industry_group", "Other") for sym in close_df.columns},
            index=close_df.columns,
            dtype="object",
        )
        sector_labels = pd.Series(
            {sym: taxonomy.get(sym, {}).get("system_sector", "Other") for sym in close_df.columns},
            index=close_df.columns,
            dtype="object",
        )

        # Stock RS vs universe benchmark (cross-sectional percentile over PIT-eligible symbols).
        stock_rank_frames = []
        for lb in lookbacks:
            stock_ret = close_df_all.div(close_df_all.shift(lb)).where(pit_mask)
            univ_ret = ew_index / ew_index.shift(lb)
            rs_lb = stock_ret.div(univ_ret, axis=0)
            stock_rank_frames.append(rs_lb.rank(axis=1, pct=True))
        rs_combined = pd.concat(stock_rank_frames, keys=lookbacks).groupby(level=1).mean()

        # Parent system_sector EW index and composite RS (same PIT universe & adjusted closes).
        sector_ew_returns = returns.T.groupby(sector_labels).mean().T
        sector_ew_index = (1.0 + sector_ew_returns.fillna(0.0)).cumprod() * 100.0
        sector_member_breadth = rs_combined.T.groupby(sector_labels).mean().T
        sector_vs_univ_frames = []
        for lb in lookbacks:
            s_ret = sector_ew_index / sector_ew_index.shift(lb)
            u_ret = ew_index / ew_index.shift(lb)
            sector_vs_univ_frames.append(s_ret.div(u_ret, axis=0).rank(axis=1, pct=True))
        sector_ew_vs_univ = pd.concat(sector_vs_univ_frames, keys=lookbacks).groupby(level=1).mean()
        sector_breadth_ma = _breadth_above_ma(close_df, sector_labels)
        sector_rs_final = (
            0.50 * sector_member_breadth.reindex(index=close_df.index, columns=sector_ew_index.columns).fillna(0.5)
            + 0.30 * sector_ew_vs_univ.reindex(index=close_df.index, columns=sector_ew_index.columns).fillna(0.5)
            + 0.20 * sector_breadth_ma.reindex(index=close_df.index, columns=sector_ew_index.columns).fillna(0.5)
        )

        # Level 2 industry_group metrics.
        constituent_counts = (
            close_df.notna().astype(int).T.groupby(industry_labels).sum().T
        )
        sparse_mask = constituent_counts < int(min_constituents)
        industry_return_1d = returns.T.groupby(industry_labels).mean().T
        industry_ew_index = (1.0 + industry_return_1d.fillna(0.0)).cumprod() * 100.0
        industry_member_breadth = rs_combined.T.groupby(industry_labels).mean().T
        industry_breadth_ma = _breadth_above_ma(close_df, industry_labels)

        # Rank industry EW return vs universe strictly among non-sparse industries.
        ind_vs_univ_frames = []
        ind_vs_sector_frames = []
        industries = sorted(industry_ew_index.columns.tolist())
        parent_sector_ew = pd.DataFrame(
            {
                ind: sector_ew_index[group_to_sector.get(ind, "Other")]
                for ind in industries
                if group_to_sector.get(ind, "Other") in sector_ew_index.columns
            },
            index=close_df.index,
        )
        for lb in lookbacks:
            i_ret = industry_ew_index / industry_ew_index.shift(lb)
            u_ret = ew_index / ew_index.shift(lb)
            vs_univ_raw = i_ret.div(u_ret, axis=0).where(~sparse_mask)
            ind_vs_univ_frames.append(vs_univ_raw.rank(axis=1, pct=True))

            common_cols = [c for c in industries if c in parent_sector_ew.columns]
            if common_cols:
                p_ret = parent_sector_ew[common_cols] / parent_sector_ew[common_cols].shift(lb)
                vs_sec_lb = (i_ret[common_cols] / p_ret) - 1.0
                ind_vs_sector_frames.append(vs_sec_lb.reindex(columns=industries))

        industry_vs_univ = (
            pd.concat(ind_vs_univ_frames, keys=lookbacks).groupby(level=1).mean()
            .reindex(index=close_df.index, columns=industries)
        )
        industry_vs_sector = (
            pd.concat(ind_vs_sector_frames, keys=lookbacks).groupby(level=1).mean()
            .reindex(index=close_df.index, columns=industries)
            if ind_vs_sector_frames
            else pd.DataFrame(np.nan, index=close_df.index, columns=industries)
        )
        member_aligned = industry_member_breadth.reindex(index=close_df.index, columns=industries)
        breadth_ma_aligned = industry_breadth_ma.reindex(index=close_df.index, columns=industries)
        industry_rs_final = (
            0.50 * member_aligned.fillna(0.5)
            + 0.30 * industry_vs_univ.fillna(0.5)
            + 0.20 * breadth_ma_aligned.fillna(0.5)
        ).where(~sparse_mask.reindex(index=close_df.index, columns=industries).fillna(True))

        # Stock vs industry RS.
        stock_vs_industry = pd.DataFrame(
            index=rs_combined.index, columns=rs_combined.columns, dtype=float
        )
        for ind in industries:
            ind_syms = [s for s in rs_combined.columns if industry_labels.get(s, "Other") == ind]
            if ind_syms:
                stock_vs_industry[ind_syms] = (
                    rs_combined[ind_syms].values
                    - member_aligned[ind].values[:, None]
                )

        # Build long daily table.
        records = []
        for ind in industries:
            parent_sec = group_to_sector.get(ind, "Other")
            fallback_series = (
                sector_rs_final[parent_sec]
                if parent_sec in sector_rs_final.columns
                else pd.Series(np.nan, index=close_df.index)
            )
            ind_frame = pd.DataFrame(
                {
                    "date": close_df.index.date,
                    "industry_group": ind,
                    "system_sector": parent_sec,
                    "constituent_count": constituent_counts[ind].astype(int).to_numpy(),
                    "sparse_industry": sparse_mask[ind].astype(bool).to_numpy(),
                    "industry_ew_index": industry_ew_index[ind].to_numpy(),
                    "industry_return_1d": industry_return_1d[ind].to_numpy(),
                    "industry_vs_universe_rs": industry_vs_univ[ind].to_numpy(),
                    "industry_vs_sector_rs": industry_vs_sector[ind].to_numpy(),
                    "industry_member_rs_breadth": member_aligned[ind].to_numpy(),
                    "industry_breadth_above_ma": breadth_ma_aligned[ind].to_numpy(),
                    "industry_rs_final": industry_rs_final[ind].to_numpy(),
                    "fallback_sector_rs": fallback_series.to_numpy(),
                }
            )
            records.append(ind_frame)
        daily_df = pd.concat(records, ignore_index=True) if records else pd.DataFrame()

        if daily_df.empty:
            return IndustryRsResult("skipped", 0, 0, 0, 0, None, None)

        ensure_industry_rs_schema(conn)
        start_date = str(daily_df["date"].min())
        end_date = str(daily_df["date"].max())
        conn.execute(
            f"DELETE FROM {INDUSTRY_RS_TABLE} WHERE date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)",
            [start_date, end_date],
        )
        conn.register("_industry_rs_frame", daily_df)
        try:
            conn.execute(
                f"""
                INSERT INTO {INDUSTRY_RS_TABLE} (
                    date, industry_group, system_sector, constituent_count,
                    sparse_industry, industry_ew_index, industry_return_1d,
                    industry_vs_universe_rs, industry_vs_sector_rs,
                    industry_member_rs_breadth, industry_breadth_above_ma,
                    industry_rs_final, fallback_sector_rs
                )
                SELECT
                    date, industry_group, system_sector, constituent_count,
                    sparse_industry, industry_ew_index, industry_return_1d,
                    industry_vs_universe_rs, industry_vs_sector_rs,
                    industry_member_rs_breadth, industry_breadth_above_ma,
                    industry_rs_final, fallback_sector_rs
                FROM _industry_rs_frame
                """
            )
        finally:
            conn.unregister("_industry_rs_frame")
    finally:
        conn.close()

    if feature_store_dir is not None:
        out_dir = Path(feature_store_dir) / "industry_rs"
        out_dir.mkdir(parents=True, exist_ok=True)
        daily_df.to_parquet(out_dir / "industry_rs_daily.parquet", index=False)
        industry_ew_index.to_parquet(out_dir / "industry_ew_index.parquet", index=True)
        stock_vs_industry.to_parquet(out_dir / "stock_vs_industry_rs.parquet", index=True)

    latest_date = daily_df["date"].max()
    latest_slice = daily_df.loc[daily_df["date"] == latest_date]
    active_count = int((~latest_slice["sparse_industry"]).sum())
    sparse_count = int(latest_slice["sparse_industry"].sum())
    return IndustryRsResult(
        status="completed",
        rows=int(len(daily_df)),
        industries=len(industries),
        active_industries=active_count,
        sparse_industries=sparse_count,
        start_date=start_date,
        end_date=end_date,
    )


__all__ = [
    "DEFAULT_MIN_INDUSTRY_CONSTITUENTS",
    "INDUSTRY_RS_TABLE",
    "IndustryRsResult",
    "compute_industry_rs",
    "ensure_industry_rs_schema",
]
