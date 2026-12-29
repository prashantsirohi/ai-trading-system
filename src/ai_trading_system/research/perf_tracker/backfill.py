"""Backfill rank_cohort_performance from historical pipeline_runs.

Resolves promoted, hash-verified rank artifacts from completed attempts,
extracts (date, symbol, rank, composite, factor scores, sector), joins
``watchlist_buckets.csv`` from the publish stage when present, computes forward
5/10/20/60-day returns, and upserts into the tracker table.

Idempotent: re-running over the same data produces identical row counts (rows
keyed on run_date+symbol+exchange are replaced wholesale by the latest
attempt's data).
"""

from __future__ import annotations

import logging
import json
import re
from pathlib import Path

import pandas as pd

from ai_trading_system.platform.db.paths import get_domain_paths
from ai_trading_system.research.perf_tracker.constants import (
    FACTOR_COLUMNS,
    RANKED_TO_TRACKER,
)
from ai_trading_system.research.perf_tracker.forward_returns import compute_forward_returns
from ai_trading_system.research.perf_tracker.quality import annotate_return_quality
from ai_trading_system.research.perf_tracker.schema import open_research_db

logger = logging.getLogger(__name__)

PIPELINE_RUN_RE = re.compile(r"^pipeline-(\d{4}-\d{2}-\d{2})-.+$")
FIXTURE_SYMBOL_RE = re.compile(r"^(?:BASE|DRIFT|REC|OLD|R|T|SYM)\d+$|^(?:AAA|BBB|CCC)$")


def _latest_attempt_per_date(pipeline_runs_dir: Path, *, project_root=None, current_run_id=None):
    """Resolve promoted evidence from completed producers; never scan files.

    The cohort is ``ranked_universe``: ``ranked_signals`` is cut to the regime
    profile's ``rank_top_n``. Attempts without a universe artifact fall back to it.
    """
    import duckdb
    from ai_trading_system.platform.db.paths import resolve_artifact_path
    from ai_trading_system.pipeline.contracts import compute_file_hash

    registry_path = pipeline_runs_dir.parent / "control_plane.duckdb"
    if not registry_path.is_file():
        return {}
    with duckdb.connect(str(registry_path), read_only=True) as conn:
        rows = conn.execute(
            """SELECT CAST(r.run_date AS VARCHAR), a.run_id, a.stage_name,
                      a.attempt_number, a.uri, a.content_hash
               FROM pipeline_artifact a JOIN pipeline_run r ON r.run_id = a.run_id
               JOIN pipeline_stage_run s ON s.run_id = a.run_id
                    AND s.stage_name = a.stage_name AND s.attempt_number = a.attempt_number
               WHERE a.lifecycle_status = 'promoted' AND s.status = 'completed'
                 AND ((a.stage_name = 'rank' AND a.artifact_type IN ('ranked_universe', 'ranked_signals'))
                   OR (a.stage_name = 'publish' AND a.artifact_type = 'watchlist_buckets'))
                 AND (r.status IN ('completed', 'completed_with_dq_relaxations', 'completed_with_opportunity_errors')
                      OR (r.run_id = ? AND r.status = 'running'))
               ORDER BY r.run_date DESC, r.started_at DESC, a.attempt_number DESC,
                        (a.artifact_type = 'ranked_universe') DESC, a.created_at DESC""",
            [current_run_id],
        ).fetchall()
    result, buckets = {}, {}
    for run_date, run_id, stage, attempt, uri, digest in rows:
        path = Path(resolve_artifact_path(uri, project_root=project_root))
        receipt = {"run_id": run_id, "attempt": attempt, "path": str(path), "sha256": digest}
        if not path.is_file() or not digest or compute_file_hash(path) != digest:
            raise ValueError(f"Changed or missing promoted performance artifact: {path}")
        if stage == "publish":
            buckets.setdefault(run_id, (path, receipt))
        elif run_date not in result:
            result[run_date] = {"ranked": path, "buckets": None, "lineage": {"rank": receipt}}
    for files in result.values():
        run_id = files["lineage"]["rank"]["run_id"]
        if run_id in buckets:
            files["buckets"], files["lineage"]["publish"] = buckets[run_id]
    return result


def _operational_trading_dates(ohlcv_db_path: Path) -> set[str]:
    """Return exchange dates present in the operational OHLCV catalog."""
    import duckdb

    con = duckdb.connect(str(ohlcv_db_path), read_only=True)
    try:
        rows = con.execute(
            """
            SELECT DISTINCT CAST(timestamp AS DATE)
            FROM _catalog
            WHERE timestamp IS NOT NULL
              AND close IS NOT NULL
              AND close > 0
            """
        ).fetchall()
    finally:
        con.close()
    return {str(row[0]) for row in rows}


def _read_ranked(path: Path) -> pd.DataFrame | None:
    try:
        df = pd.read_csv(path)
    except (pd.errors.EmptyDataError, FileNotFoundError):
        return None
    if df.empty or "symbol_id" not in df.columns or "composite_score" not in df.columns:
        return None
    return df


def build_rows_from_ranked_frame(
    run_date: str,
    ranked: pd.DataFrame,
    *,
    buckets: pd.DataFrame | None = None,
    source_type: str = "unknown",
    source_run_id: str | None = None,
    source_artifact_path: str | None = None,
) -> pd.DataFrame:
    """Convert a ranked-signals DataFrame into rank_cohort_performance row form.

    Pure transform — no I/O. Shared by both backfill paths (operational CSVs
    via _build_rows_for_date, and historical research-loader frames via
    historical_backfill).
    """
    # Re-rank by composite_score_adjusted if present, else composite_score.
    # Don't trust input order — different rank_modes sort differently.
    score_col = (
        "composite_score_adjusted"
        if "composite_score_adjusted" in ranked.columns
        and ranked["composite_score_adjusted"].notna().any()
        else "composite_score"
    )
    ranked = ranked.sort_values(score_col, ascending=False).reset_index(drop=True)

    cols_present = {src: dst for src, dst in RANKED_TO_TRACKER.items() if src in ranked.columns}
    out = ranked[list(cols_present.keys())].rename(columns=cols_present).copy()
    out.insert(0, "run_date", run_date)
    out.insert(3, "rank_position", out.index + 1)
    if "exchange" not in out.columns:
        out.loc[:, "exchange"] = "NSE"

    if "watchlist_bucket" in ranked.columns:
        out.loc[:, "watchlist_bucket"] = ranked["watchlist_bucket"].reset_index(drop=True)
    if buckets is not None and not buckets.empty and "symbol_id" in buckets.columns:
        bucket_cols = ["symbol_id", "watchlist_bucket"]
        if "exchange" in buckets.columns:
            bucket_cols.append("exchange")
        bucket_col = buckets[bucket_cols].copy()
        if "exchange" not in bucket_col:
            identities = out[["symbol_id", "exchange"]].drop_duplicates()
            identities = identities[~identities.duplicated("symbol_id", keep=False)]
            bucket_col = bucket_col.merge(identities, on="symbol_id", how="inner")
        bucket_col = bucket_col.drop_duplicates(["symbol_id", "exchange"], keep="first")
        bucket_col = bucket_col.rename(columns={"watchlist_bucket": "_published_bucket"})
        out = out.merge(bucket_col, on=["symbol_id", "exchange"], how="left")
        out["watchlist_bucket"] = out["_published_bucket"].combine_first(
            out.get("watchlist_bucket", pd.Series(pd.NA, index=out.index)))
        out = out.drop(columns="_published_bucket")
    if "watchlist_bucket" not in out.columns:
        out.loc[:, "watchlist_bucket"] = pd.NA

    # Ensure all schema columns exist before insert; missing ones become NULL.
    for col in ("composite_score_adjusted", "rank_mode", "sector_name", *FACTOR_COLUMNS):
        if col not in out.columns:
            out.loc[:, col] = pd.NA
    if out["sector_name"].isna().all() and "sector" in ranked.columns:
        out.loc[:, "sector_name"] = ranked["sector"].reset_index(drop=True)
    out.loc[:, "config_id"] = pd.NA  # populated post-Phase-1
    out.loc[:, "source_type"] = source_type
    out.loc[:, "source_run_id"] = source_run_id
    out.loc[:, "source_artifact_path"] = source_artifact_path
    out.loc[:, "data_quality_status"] = "trusted"
    out.loc[:, "data_quality_reason"] = pd.NA
    return out


def _build_rows_for_date(
    run_date: str,
    ranked_path: Path,
    buckets_path: Path | None,
) -> pd.DataFrame | None:
    ranked = _read_ranked(ranked_path)
    if ranked is None:
        return None
    buckets_df: pd.DataFrame | None = None
    if buckets_path is not None and buckets_path.exists():
        try:
            buckets_df = pd.read_csv(buckets_path)
        except (pd.errors.EmptyDataError, FileNotFoundError):
            buckets_df = None
    return build_rows_from_ranked_frame(
        run_date,
        ranked,
        buckets=buckets_df,
        source_type="pipeline",
        source_run_id=ranked_path.parent.parent.parent.name,
        source_artifact_path=str(ranked_path),
    )


def _validate_operational_rows(rows: pd.DataFrame) -> None:
    """Reject fixture-like or duplicate rows before they reach the live table."""
    keys = ["run_date", "symbol_id", "exchange"]
    duplicates = rows.duplicated(keys, keep=False)
    if duplicates.any():
        sample = rows.loc[duplicates, keys].head(5).to_dict("records")
        raise ValueError(f"perf_tracker duplicate cohort keys: {sample}")

    symbols = rows["symbol_id"].astype(str)
    fixture_like = symbols.str.match(FIXTURE_SYMBOL_RE)
    if fixture_like.any():
        sample = sorted(symbols.loc[fixture_like].unique())[:10]
        raise ValueError(f"perf_tracker fixture-like operational symbols: {sample}")

    run_dates = pd.to_datetime(rows["run_date"], errors="coerce")
    weekend_dates = sorted({
        d.date().isoformat() for d in run_dates if pd.notna(d) and d.weekday() >= 5
    })
    if weekend_dates:
        logger.warning("perf_tracker operational cohorts include weekend dates: %s", weekend_dates)

    daily_sizes = rows.groupby("run_date").size()
    if len(daily_sizes) >= 2:
        median_size = float(daily_sizes.median())
        if median_size > 0:
            sharp_drops = daily_sizes[daily_sizes < median_size * 0.20]
            if not sharp_drops.empty:
                logger.warning(
                    "perf_tracker cohort-size drop below 20%% of median %.1f: %s",
                    median_size,
                    sharp_drops.to_dict(),
                )


def run_backfill(
    *,
    project_root: str | Path | None = None,
    only_dates: list[str] | None = None,
    current_run_id: str | None = None,
) -> dict[str, int]:
    """Walk all pipeline_runs and upsert rank cohort rows.

    Parameters
    ----------
    only_dates
        If provided, restrict to these run_date strings (YYYY-MM-DD).
        Useful for incremental top-up runs (e.g. yesterday only).

    Returns ``{"dates_processed": N, "rows_upserted": M}``.
    """
    paths = get_domain_paths(project_root=project_root, data_domain="operational")
    by_date = _latest_attempt_per_date(paths.pipeline_runs_dir, project_root=project_root, current_run_id=current_run_id)
    trading_dates = _operational_trading_dates(paths.ohlcv_db_path)
    skipped_dates = sorted(set(by_date) - trading_dates)
    if skipped_dates:
        logger.warning("perf_tracker skipped non-trading artifact dates: %s", skipped_dates)
    by_date = {d: value for d, value in by_date.items() if d in trading_dates}
    if only_dates:
        by_date = {d: v for d, v in by_date.items() if d in set(only_dates)}

    if not by_date:
        logger.info("perf_tracker backfill: no rank artifacts found")
        return {"dates_processed": 0, "rows_upserted": 0}

    frames: list[pd.DataFrame] = []
    for run_date in sorted(by_date.keys()):
        files = by_date[run_date]
        rows = _build_rows_for_date(
            run_date=run_date,
            ranked_path=files["ranked"],   # type: ignore[arg-type]
            buckets_path=files["buckets"],  # type: ignore[arg-type]
        )
        if rows is None or rows.empty:
            continue
        rows["source_run_id"] = files["lineage"]["rank"]["run_id"]
        rows["source_lineage_json"] = json.dumps(files["lineage"], sort_keys=True)
        frames.append(rows)

    if not frames:
        return {"dates_processed": 0, "rows_upserted": 0}

    frames = [frame.dropna(axis=1, how="all") for frame in frames if not frame.empty]
    combined = pd.concat(frames, ignore_index=True)
    logger.info("perf_tracker backfill: %d dates, %d raw rows", len(frames), len(combined))

    # Compute forward returns in one pass (helper batches by symbol internally).
    enriched = compute_forward_returns(combined, project_root=project_root)
    enriched = annotate_return_quality(enriched)
    _validate_operational_rows(enriched)

    # Align to schema column order before insert.
    schema_cols = [
        "run_date", "symbol_id", "exchange", "rank_position",
        "composite_score", "composite_score_adjusted", "rank_mode", "watchlist_bucket",
        "config_id",
        "fwd_5d_return", "fwd_10d_return", "fwd_20d_return", "fwd_60d_return",
        "fwd_5d_matured_at", "fwd_10d_matured_at", "fwd_20d_matured_at", "fwd_60d_matured_at",
        *FACTOR_COLUMNS,
        "sector_name",
        "fwd_5d_anomaly", "fwd_return_anomaly", "source_type", "source_run_id", "source_artifact_path",
        "data_quality_status", "data_quality_reason", "return_policy_version", "source_lineage_json",
    ]
    missing_cols = {col: pd.NA for col in schema_cols if col not in enriched.columns}
    if missing_cols:
        enriched = enriched.assign(**missing_cols)
    enriched = enriched[schema_cols]

    # Only rows that differ from the stored ones are archived and rewritten; the
    # stage reruns every date nightly, so replacing whole dates would copy the
    # entire table into history each time. Bulk-load via DuckDB's pandas
    # registration.
    dates_to_replace = sorted(enriched["run_date"].astype(str).unique())
    cols = ", ".join(schema_cols)
    keys = "(run_date, symbol_id, exchange)"
    unchanged_keys = "(SELECT run_date, symbol_id, exchange FROM unchanged_rows)"
    with open_research_db(project_root=project_root) as con:
        con.execute("BEGIN TRANSACTION")
        con.execute("CREATE TABLE IF NOT EXISTS rank_cohort_performance_history AS SELECT *, CURRENT_TIMESTAMP AS archived_at FROM rank_cohort_performance WHERE FALSE")
        con.register("incoming_frame", enriched)
        # Cast to the table's column types before comparing. Match by column
        # name, not position — on-disk column order drifts with ADD COLUMN.
        con.execute("CREATE TEMP TABLE incoming_rows AS SELECT * FROM rank_cohort_performance WHERE FALSE")
        con.execute("INSERT INTO incoming_rows BY NAME SELECT * FROM incoming_frame")
        con.execute(
            f"CREATE TEMP TABLE unchanged_rows AS SELECT {cols} FROM incoming_rows "
            f"INTERSECT SELECT {cols} FROM rank_cohort_performance"
        )
        if dates_to_replace:
            placeholders = ",".join("?" for _ in dates_to_replace)
            stale = f"CAST(run_date AS VARCHAR) IN ({placeholders}) AND {keys} NOT IN {unchanged_keys}"
            con.execute(
                f"INSERT INTO rank_cohort_performance_history BY NAME SELECT *, CURRENT_TIMESTAMP AS archived_at FROM rank_cohort_performance WHERE {stale}",
                list(dates_to_replace),
            )
            con.execute(f"DELETE FROM rank_cohort_performance WHERE {stale}", list(dates_to_replace))
        con.execute(
            "INSERT INTO rank_cohort_performance BY NAME "
            f"SELECT {cols}, CURRENT_TIMESTAMP AS inserted_at FROM incoming_rows "
            f"WHERE {keys} NOT IN {unchanged_keys}"
        )
        con.unregister("incoming_frame")
        con.execute("COMMIT")
        total = con.execute("SELECT COUNT(*) FROM rank_cohort_performance").fetchone()[0]

    logger.info("perf_tracker backfill complete: %d dates, %d rows in table", len(dates_to_replace), total)
    return {"dates_processed": len(dates_to_replace), "rows_upserted": int(len(enriched))}


def main() -> None:  # pragma: no cover - CLI entry
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    import argparse

    parser = argparse.ArgumentParser(description="Backfill rank_cohort_performance from pipeline_runs.")
    parser.add_argument("--date", action="append", help="Restrict to this date (repeatable, YYYY-MM-DD).")
    args = parser.parse_args()
    result = run_backfill(only_dates=args.date or None)
    print(f"Done: {result}")


if __name__ == "__main__":  # pragma: no cover
    main()
