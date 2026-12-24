import pandas as pd
import numpy as np
import duckdb
import sqlite3
from pathlib import Path
from ai_trading_system.platform.db.paths import get_domain_paths
from ai_trading_system.platform.logging.logger import logger


_PATHS = get_domain_paths()
_DEFAULT_MASTERDB = str(_PATHS.master_db_path)
_DEFAULT_OHLCV = str(_PATHS.ohlcv_db_path)
_DEFAULT_FEATURE_STORE = str(_PATHS.feature_store_dir)


def add_benchmark_relative_features(
    frame: pd.DataFrame,
    benchmark_frame: pd.DataFrame,
    benchmark_symbol: str = "UNIV_TOP1000",
) -> pd.DataFrame:
    """Attach benchmark-relative return context without mutating core columns."""
    output = frame.copy()
    if output.empty:
        output.loc[:, "benchmark_close"] = pd.Series(dtype=float)
        output.loc[:, "stock_vs_benchmark"] = pd.Series(dtype=float)
        return output
    if benchmark_frame is None or benchmark_frame.empty:
        output.loc[:, "benchmark_close"] = np.nan
        output.loc[:, "stock_vs_benchmark"] = np.nan
        return output

    bench = benchmark_frame.copy()
    if "symbol_id" not in bench.columns and "symbol" in bench.columns:
        bench.loc[:, "symbol_id"] = bench["symbol"]
    symbol_col = "symbol_id" if "symbol_id" in bench.columns else "symbol"
    if symbol_col not in bench.columns:
        output.loc[:, "benchmark_close"] = np.nan
        output.loc[:, "stock_vs_benchmark"] = np.nan
        return output

    bench = bench[bench[symbol_col] == benchmark_symbol].copy()
    if bench.empty:
        output.loc[:, "benchmark_close"] = np.nan
        output.loc[:, "stock_vs_benchmark"] = np.nan
        return output

    if "date" not in bench.columns and "timestamp" in bench.columns:
        bench.loc[:, "date"] = pd.to_datetime(bench["timestamp"]).dt.normalize()
    if "date" not in output.columns and "timestamp" in output.columns:
        output.loc[:, "date"] = pd.to_datetime(output["timestamp"]).dt.normalize()
    if "date" not in bench.columns or "date" not in output.columns:
        output.loc[:, "benchmark_close"] = np.nan
        output.loc[:, "stock_vs_benchmark"] = np.nan
        return output

    bench = bench[["date", "close"]].rename(columns={"close": "benchmark_close"})
    bench = bench.drop_duplicates(subset=["date"], keep="last")
    output = output.merge(bench, on="date", how="left").copy()
    output.loc[:, "stock_vs_benchmark"] = (
        pd.to_numeric(output.get("close"), errors="coerce")
        / pd.to_numeric(output.get("benchmark_close"), errors="coerce")
    ) - 1.0
    return output


def load_all_symbols_with_sector(masterdb_path: str = _DEFAULT_MASTERDB):
    """Load all symbols from symbols table with sector mapping via sector_mapping"""
    conn = sqlite3.connect(masterdb_path)

    rows = conn.execute("""
        SELECT s.symbol_id, COALESCE(sm.system_sector, 'Other')
        FROM symbols s
        LEFT JOIN sector_mapping sm ON s.sector = sm.industry
        WHERE s.exchange = 'NSE'
    """).fetchall()

    conn.close()

    sector_map = {sym: sector for sym, sector in rows}

    return sector_map


def load_liquidity_filtered_symbols(
    db_path: str,
    sector_map: dict[str, str],
    top_n: int = 800,
    min_recent_days: int = 180,
    lookback_days: int = 365,
    exchange: str = "NSE",
) -> list[str]:
    """Select a broad but liquid sector-strength universe from recent OHLCV history.

    The production default is the top `top_n` symbols by median traded value over the
    recent lookback window, with a minimum observation threshold so thin/new listings
    do not distort the sector breadth signal.
    """
    conn_duck = duckdb.connect(db_path, read_only=True)
    max_ts = conn_duck.execute(
        "SELECT MAX(timestamp) FROM _catalog WHERE exchange = ?",
        [exchange],
    ).fetchone()[0]
    if max_ts is None:
        conn_duck.close()
        return []

    lookback_start = pd.Timestamp(max_ts).normalize() - pd.Timedelta(days=lookback_days)
    query = """
        SELECT
            symbol_id,
            MEDIAN(close * volume) AS median_turnover,
            AVG(close * volume) AS avg_turnover,
            COUNT(DISTINCT CAST(timestamp AS DATE)) AS recent_days
        FROM _catalog
        WHERE exchange = ?
          AND timestamp >= ?
          AND close IS NOT NULL
          AND volume IS NOT NULL
          AND volume > 0
        GROUP BY symbol_id
        HAVING COUNT(DISTINCT CAST(timestamp AS DATE)) >= ?
        ORDER BY median_turnover DESC, avg_turnover DESC, symbol_id ASC
    """
    liq_df = conn_duck.execute(query, [exchange, lookback_start, min_recent_days]).df()
    conn_duck.close()
    if liq_df.empty:
        return []

    liq_df = liq_df.copy(deep=True)
    liq_df.loc[:, "symbol_id"] = liq_df["symbol_id"].astype(str)
    liq_df = liq_df[liq_df["symbol_id"].isin(sector_map)].copy()
    liq_df = liq_df.head(top_n).copy()

    logger.info(
        "Selected %s liquid symbols using %s-day lookback and >=%s recent days",
        len(liq_df),
        lookback_days,
        min_recent_days,
    )
    return liq_df["symbol_id"].tolist()


def _resolve_liquidity_universe(
    db_path: str,
    sector_map: dict[str, str],
    universe_top_n: int,
    min_recent_days: int,
    lookback_days: int,
) -> tuple[list[str], int]:
    """Return a liquidity-filtered universe, relaxing thresholds when history is shallow."""
    attempts = [
        (universe_top_n, min_recent_days, lookback_days),
        (universe_top_n, min(90, min_recent_days), min(180, lookback_days)),
        (universe_top_n, min(30, min_recent_days), min(90, lookback_days)),
        (min(400, universe_top_n), min(10, min_recent_days), min(30, lookback_days)),
    ]

    for top_n, min_days, lb_days in attempts:
        symbols = load_liquidity_filtered_symbols(
            db_path=db_path,
            sector_map=sector_map,
            top_n=top_n,
            min_recent_days=min_days,
            lookback_days=lb_days,
        )
        if symbols:
            return symbols, min_days

    logger.warning(
        "Liquidity filter returned no symbols across adaptive attempts; falling back to all mapped symbols."
    )
    return list(sector_map.keys()), 0


def _resolve_rs_lookbacks(available_days: int) -> list[int]:
    """Choose RS lookbacks that fit the currently available history."""
    preferred = [20, 50, 100]
    usable = [lb for lb in preferred if lb < available_days]
    if usable:
        return usable

    if available_days >= 8:
        return [3, 5, min(7, available_days - 1)]
    if available_days >= 5:
        return [2, 3, available_days - 1]
    if available_days >= 3:
        return [1, 2]
    return []


def _build_close_matrix(ohlcv: pd.DataFrame) -> pd.DataFrame:
    """Build a stable wide close matrix without pandas pivot/unstack date corruption."""
    if ohlcv.empty:
        return pd.DataFrame()

    normalized = ohlcv.loc[:, ["symbol_id", "timestamp", "close"]].copy(deep=True)
    normalized.loc[:, "date"] = pd.to_datetime(normalized["timestamp"]).dt.normalize()
    raw_unique_dates = int(normalized["date"].nunique())

    series_by_symbol: dict[str, pd.Series] = {}
    for symbol, group in normalized.groupby("symbol_id", sort=True):
        closes = group.groupby("date", sort=True)["close"].last()
        closes.index = pd.to_datetime(closes.index)
        series_by_symbol[str(symbol)] = closes

    close_df = pd.concat(series_by_symbol, axis=1).sort_index()
    close_df = close_df.dropna(how="all", axis=1)

    # Guard against silent reshape corruption that can collapse hundreds of dates
    # into a 1-2 row matrix even when the source OHLCV history is intact.
    if raw_unique_dates > 10 and close_df.index.nunique() <= 2:
        raise RuntimeError(
            "Sector RS close-matrix construction collapsed trading history unexpectedly "
            f"(raw_dates={raw_unique_dates}, matrix_dates={close_df.index.nunique()})"
        )

    return close_df


def _build_sector_labels(close_df: pd.DataFrame, sector_map: dict[str, str]) -> pd.Series:
    """Return sector labels aligned to the close matrix columns."""
    return pd.Series(
        {symbol: sector_map.get(symbol, "Other") for symbol in close_df.columns},
        index=close_df.columns,
        dtype="object",
    )


def _compute_sector_ew_return_vs_universe_rank(
    returns: pd.DataFrame,
    ew_index: pd.Series,
    lookbacks: list[int],
    sector_labels: pd.Series,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Rank sector equal-weight return strength versus the universe index."""
    sector_ew_returns = returns.T.groupby(sector_labels).mean().T
    sector_ew_index = (1 + sector_ew_returns).cumprod() * 100

    rank_frames = []
    for lb in lookbacks:
        sector_index_ret = sector_ew_index / sector_ew_index.shift(lb)
        universe_ret = ew_index / ew_index.shift(lb)
        sector_vs_universe_rs = sector_index_ret.div(universe_ret, axis=0)
        rank_frames.append(sector_vs_universe_rs.rank(axis=1, pct=True))

    if not rank_frames:
        return pd.DataFrame(index=returns.index), sector_ew_index

    sector_ew_return_vs_universe_rank = (
        pd.concat(rank_frames, keys=lookbacks).groupby(level=1).mean()
    )
    return sector_ew_return_vs_universe_rank, sector_ew_index


def _compute_sector_breadth_above_ma(
    close_df: pd.DataFrame,
    sector_labels: pd.Series,
) -> pd.DataFrame:
    """Compute sector breadth from shares trading above 50DMA and 200DMA."""
    sma50 = close_df.rolling(50, min_periods=30).mean()
    sma200 = close_df.rolling(200, min_periods=120).mean()

    above50 = close_df > sma50
    above200 = close_df > sma200

    sector_pct_above50 = above50.T.groupby(sector_labels).mean().T
    sector_pct_above200 = above200.T.groupby(sector_labels).mean().T

    return 0.60 * sector_pct_above50 + 0.40 * sector_pct_above200


def _align_sector_component(
    component: pd.DataFrame,
    reference: pd.DataFrame,
    fill_value: float = 0.5,
) -> pd.DataFrame:
    """Align a sector component to a reference sector frame and fill gaps neutrally."""
    if reference.empty:
        return pd.DataFrame(
            index=reference.index,
            columns=reference.columns,
            dtype=float,
        )

    aligned = component.copy()
    aligned.index = pd.to_datetime(aligned.index).normalize()
    aligned = aligned[~aligned.index.duplicated(keep="last")]
    aligned = aligned.reindex(index=reference.index, columns=reference.columns)
    return aligned.fillna(fill_value)


def _log_latest_top_sectors(label: str, frame: pd.DataFrame, top_n: int = 5) -> None:
    """Log the latest top sectors for a component when data is available."""
    if frame.empty:
        logger.info("%s latest top sectors: <empty>", label)
        return

    latest = frame.dropna(how="all")
    if latest.empty:
        logger.info("%s latest top sectors: <all NaN>", label)
        return

    top = latest.iloc[-1].dropna().sort_values(ascending=False).head(top_n)
    if top.empty:
        logger.info("%s latest top sectors: <none>", label)
        return

    logger.info("%s latest top sectors:", label)
    for sector, value in top.items():
        logger.info("  %s: %.3f", sector, value)


def compute_all_symbols_rs(
    db_path: str = _DEFAULT_OHLCV,
    feature_store_dir: str = _DEFAULT_FEATURE_STORE,
    masterdb_path: str = _DEFAULT_MASTERDB,
    universe_top_n: int = 800,
    min_recent_days: int = 180,
    lookback_days: int = 365,
):
    logger.info("=" * 60)
    logger.info("Sector RS Analysis - Liquidity-Filtered Broad Universe")
    logger.info("=" * 60)

    logger.info("Step 1: Loading sector mapping from sector_mapping table...")
    sector_map = load_all_symbols_with_sector(masterdb_path=masterdb_path)
    logger.info("Mapped %s stocks to sectors", len(sector_map))

    sector_counts = {}
    for sym, sector in sector_map.items():
        sector_counts[sector] = sector_counts.get(sector, 0) + 1

    logger.info("Sector distribution:")
    for sector, count in sorted(sector_counts.items(), key=lambda x: -x[1]):
        logger.info("  %s: %s", sector, count)

    logger.info("Step 2: Selecting liquidity-filtered sector universe...")
    all_symbols, effective_min_recent_days = _resolve_liquidity_universe(
        db_path=db_path,
        sector_map=sector_map,
        universe_top_n=universe_top_n,
        min_recent_days=min_recent_days,
        lookback_days=lookback_days,
    )
    logger.info("Sector-strength universe contains %s symbols", len(all_symbols))
    if effective_min_recent_days and effective_min_recent_days != min_recent_days:
        logger.info(
            "Adaptive liquidity fallback used min_recent_days=%s instead of %s",
            effective_min_recent_days,
            min_recent_days,
        )

    logger.info("Step 3: Fetching OHLCV data from DuckDB...")
    conn_duck = duckdb.connect(db_path, read_only=True)
    try:
        catalog_columns = {
            str(row[1])
            for row in conn_duck.execute("PRAGMA table_info('_catalog')").fetchall()
        }
        price_expr = (
            "COALESCE(adjusted_close, close)"
            if "adjusted_close" in catalog_columns
            else "close"
        )
        query = f"""
            SELECT symbol_id, timestamp, {price_expr} AS close
            FROM _catalog
            WHERE symbol_id = ANY(?)
              AND exchange = 'NSE'
            ORDER BY symbol_id, timestamp
        """
        ohlcv = conn_duck.execute(query, [all_symbols]).df()
        univ_bench_df = pd.DataFrame()
        has_index_catalog = bool(
            conn_duck.execute(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '_index_catalog'"
            ).fetchone()[0]
        )
        if has_index_catalog:
            univ_bench_df = conn_duck.execute(
                """
                SELECT CAST(date AS DATE) AS date, close
                FROM _index_catalog
                WHERE index_code = 'UNIV_TOP1000'
                ORDER BY date
                """
            ).df()
    finally:
        conn_duck.close()
    logger.info("Fetched %s rows for %s symbols", len(ohlcv), len(all_symbols))
    if ohlcv.empty:
        logger.warning("No OHLCV rows available for sector RS; writing empty artifacts.")
        return _write_empty_outputs(feature_store_dir=feature_store_dir)

    logger.info("Step 4: Building close matrix...")
    close_df = _build_close_matrix(ohlcv)
    logger.info("Wide format: %s", close_df.shape)
    if close_df.empty:
        logger.warning("Pivoted close matrix is empty; writing empty sector RS artifacts.")
        return _write_empty_outputs(feature_store_dir=feature_store_dir)
    sector_labels = _build_sector_labels(close_df=close_df, sector_map=sector_map)

    logger.info("Step 5: Computing daily returns...")
    returns = close_df.pct_change(fill_method=None)
    logger.info("Returns shape: %s", returns.shape)

    logger.info("Step 6: Resolving benchmark index (preferring UNIV_TOP1000)...")
    ew_index: pd.Series | None = None
    if not univ_bench_df.empty:
        bench_series = (
            univ_bench_df.assign(date=pd.to_datetime(univ_bench_df["date"]).dt.normalize())
            .drop_duplicates(subset=["date"], keep="last")
            .set_index("date")["close"]
            .astype(float)
        )
        aligned_bench = bench_series.reindex(close_df.index)
        if int(aligned_bench.notna().sum()) >= 2:
            ew_index = aligned_bench.rename("ew_index")
            logger.info(
                "Using persisted UNIV_TOP1000 benchmark (%s overlapping days)",
                int(ew_index.notna().sum()),
            )
    if ew_index is None:
        ew_index_ret = returns.mean(axis=1)
        logger.info("Fallback EW Index returns: %s days", len(ew_index_ret))
        ew_index = (1 + ew_index_ret).cumprod() * 100
        ew_index.name = "ew_index"
    logger.info("EW Index range: %.2f to %.2f", ew_index.min(), ew_index.max())

    logger.info("Step 8: Computing RS features...")
    lookbacks = _resolve_rs_lookbacks(len(close_df.index))
    if not lookbacks:
        logger.warning(
            "Not enough history (%s days) to compute sector RS; writing empty artifacts.",
            len(close_df.index),
        )
        return _write_empty_outputs(feature_store_dir=feature_store_dir)
    logger.info("Using adaptive RS lookbacks: %s", lookbacks)
    rs_dict = {}

    for lb in lookbacks:
        stock_ret = close_df / close_df.shift(lb)
        index_ret = ew_index / ew_index.shift(lb)
        rs = stock_ret.div(index_ret, axis=0)
        rs_dict[lb] = rs
        logger.info("RS_%s: %s", lb, rs.shape)

    logger.info("Step 9: Computing RS ranks and combined...")
    rank_frames = [rs_dict[lb].rank(axis=1, pct=True) for lb in lookbacks]
    rs_combined = pd.concat(rank_frames, keys=lookbacks).groupby(level=1).mean()
    logger.info("Combined RS: %s", rs_combined.shape)

    logger.info("Step 10: Aggregating RS per sector...")
    sector_member_rs_breadth = rs_combined.T.groupby(sector_labels).mean().T
    sector_member_rs_breadth.index = pd.to_datetime(
        sector_member_rs_breadth.index
    ).normalize()
    sector_member_rs_breadth = sector_member_rs_breadth[
        ~sector_member_rs_breadth.index.duplicated(keep="last")
    ]
    logger.info("Sector member breadth shape: %s", sector_member_rs_breadth.shape)
    if sector_member_rs_breadth.empty:
        logger.warning("Sector RS computation produced no rows; writing empty artifacts.")
        return _write_empty_outputs(feature_store_dir=feature_store_dir)
    _log_latest_top_sectors("Sector member breadth", sector_member_rs_breadth)

    logger.info("Step 11: Computing Sector RS v2 components...")
    sector_ew_return_vs_universe_rank, sector_ew_index = (
        _compute_sector_ew_return_vs_universe_rank(
            returns=returns,
            ew_index=ew_index,
            lookbacks=lookbacks,
            sector_labels=sector_labels,
        )
    )
    logger.info(
        "Sector EW return-vs-universe shape: %s",
        sector_ew_return_vs_universe_rank.shape,
    )
    _log_latest_top_sectors(
        "Sector EW return-vs-universe", sector_ew_return_vs_universe_rank
    )

    sector_breadth_above_ma = _compute_sector_breadth_above_ma(
        close_df=close_df,
        sector_labels=sector_labels,
    )
    logger.info("Sector breadth-above-MA shape: %s", sector_breadth_above_ma.shape)
    _log_latest_top_sectors("Sector breadth-above-MA", sector_breadth_above_ma)

    member_component = _align_sector_component(
        sector_member_rs_breadth,
        sector_member_rs_breadth,
    )
    ew_component = _align_sector_component(
        sector_ew_return_vs_universe_rank,
        sector_member_rs_breadth,
    )
    breadth_component = _align_sector_component(
        sector_breadth_above_ma,
        sector_member_rs_breadth,
    )
    sector_rs_final = (
        0.50 * member_component
        + 0.30 * ew_component
        + 0.20 * breadth_component
    )
    sector_rs_final = sector_rs_final.dropna(how="all")
    logger.info("Final composite sector RS shape: %s", sector_rs_final.shape)
    _log_latest_top_sectors("Final composite sector RS", sector_rs_final)

    logger.info("Step 12: Ranking sectors...")
    sector_rank = sector_rs_final.rank(axis=1, pct=True)
    logger.info("Strong sectors (>70th percentile):")
    latest_sector_rank = sector_rank.iloc[-1]
    strong_sectors = latest_sector_rank[latest_sector_rank > 0.7].sort_values(
        ascending=False
    )
    for sector, rank in strong_sectors.items():
        logger.info("  %s: %.2f%%", sector, rank * 100)
    logger.info("Weak sectors (<30th percentile):")
    weak_sectors = latest_sector_rank[latest_sector_rank < 0.3].sort_values()
    for sector, rank in weak_sectors.items():
        logger.info("  %s: %.2f%%", sector, rank * 100)

    logger.info("Step 13: Computing stock RS vs sector...")
    rs_vs_sector = pd.DataFrame(
        index=rs_combined.index, columns=rs_combined.columns, dtype=float
    )
    for sector in sector_member_rs_breadth.columns:
        sector_stocks = [
            s for s in rs_combined.columns if sector_labels.get(s, "Other") == sector
        ]
        if sector_stocks:
            rs_vs_sector[sector_stocks] = (
                rs_combined[sector_stocks].values
                - sector_member_rs_breadth[sector].values[:, None]
            )
    logger.info("RS vs Sector shape: %s", rs_vs_sector.shape)

    logger.info("Step 14: Applying triple confirmation filters...")
    logger.info("Filter 1: Strong sector (>70th percentile)")
    strong_sector_names = latest_sector_rank[latest_sector_rank > 0.7].index.tolist()
    sector_filter = pd.Series(
        [
            sector_labels.get(c, "Other") in strong_sector_names
            for c in rs_combined.columns
        ],
        index=rs_combined.columns,
    )
    logger.info("Stocks in strong sectors: %s", sector_filter.sum())

    logger.info("Filter 2: Stock stronger than sector (>0)")
    stock_filter = rs_vs_sector.iloc[-1] > 0
    logger.info("Stocks outperforming sector: %s", stock_filter.sum())

    logger.info("Filter 3: Absolute strength (>0.5)")
    absolute_filter = rs_combined.iloc[-1] > 0.5
    logger.info("Stocks with absolute strength: %s", absolute_filter.sum())

    logger.info("Final signal (all 3 filters):")
    final_signal_mask = sector_filter & stock_filter & absolute_filter
    final_count = final_signal_mask.sum()
    logger.info("Stocks meeting all criteria: %s", final_count)

    logger.info("Step 15: Getting top stocks...")
    logger.info("Top stocks meeting all criteria:")

    final_stocks = []
    latest_scores = rs_combined.iloc[-1]
    latest_sector_ranks = sector_rank.iloc[-1]
    latest_vs_sector = rs_vs_sector.iloc[-1]

    for sym in rs_combined.columns:
        if final_signal_mask[sym]:
            final_stocks.append(
                {
                    "Symbol": sym,
                    "Sector": sector_labels[sym],
                    "RS_Score": latest_scores[sym],
                    "Vs_Sector": latest_vs_sector[sym],
                    "Sector_Rank": latest_sector_ranks[sector_labels[sym]],
                }
            )

    if final_stocks:
        result_df = (
            pd.DataFrame(final_stocks)
            .sort_values("RS_Score", ascending=False)
            .copy(deep=True)
        )
        result_df.loc[:, "RS_Score"] = result_df["RS_Score"].round(3)
        result_df.loc[:, "Vs_Sector"] = result_df["Vs_Sector"].round(3)
        result_df.loc[:, "Sector_Rank"] = result_df["Sector_Rank"].round(1)
        logger.info("\n%s", result_df.head(50).to_string(index=False))
    else:
        logger.info("No stocks meet all criteria.")
        result_df = pd.DataFrame(final_stocks)

    logger.info("Step 16: Saving features...")
    output_dir = Path(feature_store_dir) / "all_symbols"
    output_dir.mkdir(parents=True, exist_ok=True)

    sector_rs_final.to_parquet(output_dir / "sector_rs.parquet", index=True)
    logger.info("Saved Sector RS v2 composite: %s", sector_rs_final.shape)

    sector_member_rs_breadth = sector_member_rs_breadth.dropna(how="all")
    sector_member_rs_breadth.to_parquet(
        output_dir / "sector_member_rs_breadth.parquet",
        index=True,
    )
    logger.info("Saved sector member RS breadth: %s", sector_member_rs_breadth.shape)

    ew_component.to_parquet(
        output_dir / "sector_ew_return_vs_universe.parquet",
        index=True,
    )
    logger.info("Saved sector EW return-vs-universe: %s", ew_component.shape)

    breadth_component.to_parquet(
        output_dir / "sector_breadth_above_ma.parquet",
        index=True,
    )
    logger.info("Saved sector breadth-above-MA: %s", breadth_component.shape)

    sector_ew_index.index = pd.to_datetime(sector_ew_index.index).normalize()
    sector_ew_index = sector_ew_index[~sector_ew_index.index.duplicated(keep="last")]
    sector_ew_index = sector_ew_index.reindex(columns=sector_member_rs_breadth.columns)
    sector_ew_index.to_parquet(output_dir / "sector_ew_index.parquet", index=True)
    logger.info("Saved sector EW index: %s", sector_ew_index.shape)

    rs_vs_sector.index = pd.to_datetime(rs_vs_sector.index).normalize()
    rs_vs_sector = rs_vs_sector[~rs_vs_sector.index.duplicated(keep="last")]
    rs_vs_sector = rs_vs_sector.dropna(how="all")
    rs_vs_sector.to_parquet(output_dir / "stock_vs_sector.parquet", index=True)
    logger.info("Saved stock vs sector RS: %s", rs_vs_sector.shape)

    ew_index_df = pd.DataFrame(
        {"timestamp": ew_index.index, "ew_index": ew_index.values}
    )
    ew_index_df.to_parquet(output_dir / "ew_index.parquet", index=False)
    logger.info("Saved EW index")

    logger.info("=" * 60)
    logger.info("Sector RS analysis complete for %s symbols!", len(all_symbols))
    logger.info("=" * 60)

    return result_df


def _write_empty_outputs(feature_store_dir: str = _DEFAULT_FEATURE_STORE):
    """Persist empty but schema-valid outputs so downstream consumers can degrade safely."""
    output_dir = Path(feature_store_dir) / "all_symbols"
    output_dir.mkdir(parents=True, exist_ok=True)

    pd.DataFrame().to_parquet(output_dir / "sector_rs.parquet", index=True)
    pd.DataFrame().to_parquet(output_dir / "stock_vs_sector.parquet", index=True)
    pd.DataFrame().to_parquet(
        output_dir / "sector_member_rs_breadth.parquet", index=True
    )
    pd.DataFrame().to_parquet(
        output_dir / "sector_ew_return_vs_universe.parquet", index=True
    )
    pd.DataFrame().to_parquet(
        output_dir / "sector_breadth_above_ma.parquet", index=True
    )
    pd.DataFrame().to_parquet(output_dir / "sector_ew_index.parquet", index=True)
    pd.DataFrame(columns=["timestamp", "ew_index"]).to_parquet(
        output_dir / "ew_index.parquet", index=False
    )
    return pd.DataFrame()


if __name__ == "__main__":
    compute_all_symbols_rs()
