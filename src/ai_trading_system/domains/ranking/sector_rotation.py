"""Rank-stage wrapper for sector rotation sidecar artifacts."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from ai_trading_system.analytics.sector_rotation import SectorRotationResult, compute_sector_rotation


# The history/index CSVs reach back to 2006. Their readers (dashboard rotation view,
# weekly PDF, latest-per-industry summaries) look back at most 120 sessions, so keep
# the last 260 sessions (one trading year).
ROTATION_HISTORY_SESSIONS = 260


def _last_sessions(history: pd.DataFrame) -> pd.DataFrame:
    if history is None or history.empty or "date" not in history.columns:
        return history
    keep = sorted(history["date"].dropna().unique())[-ROTATION_HISTORY_SESSIONS:]
    return history.loc[history["date"].isin(keep)]


def run_sector_rotation(
    *,
    ohlcv_db_path: str | Path,
    master_db_path: str | Path,
    run_date: str,
    output_dir: str | Path | None = None,
    ranked_df: pd.DataFrame | None = None,
    exchange: str = "NSE",
) -> dict[str, pd.DataFrame]:
    """Compute sector rotation and optionally write its JSON payload sidecar."""
    result: SectorRotationResult = compute_sector_rotation(
        ohlcv_db_path=ohlcv_db_path,
        master_db_path=master_db_path,
        run_date=run_date,
        ranked_df=ranked_df,
        exchange=exchange,
    )
    if output_dir is not None:
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        import json

        (output_path / "sector_rotation_payload.json").write_text(
            json.dumps(result.payload, indent=2, default=str),
            encoding="utf-8",
        )
    frames = {
        "sector_rotation": result.sector_rotation,
        "sector_rotation_history": _last_sessions(result.sector_rotation_history),
        "industry_rotation": result.industry_rotation,
        "industry_rotation_history": _last_sessions(result.industry_rotation_history),
        "stock_rotation": result.stock_rotation,
        "accumulation_distribution": result.accumulation_distribution,
        "rotation_indices": _last_sessions(result.rotation_indices),
        "sector_custom_indices": _last_sessions(result.sector_custom_indices),
        "__sector_rotation_payload__": result.payload,
    }
    for frame in frames.values():
        if isinstance(frame, pd.DataFrame):
            frame.attrs["sector_rotation_metadata"] = result.metadata
    return frames


__all__ = ["run_sector_rotation"]
