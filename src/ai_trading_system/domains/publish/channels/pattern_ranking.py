"""Research-only ``06_Pattern_Ranking`` tab: Late S1 / S2 + Base & 3W Continuation patterns.

Strictly observational: reads finished research artifacts (``pattern_lane_scan``,
``weekly_stock_stage_universe``, and optionally ``breakout_review_scan``,
``stage1_scan``, ``ranked_universe``) plus read-only ``ohlcv.duckdb`` bars to
measure true consolidation duration. Never alters ``core_v1`` ranking or paper
orders.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any, Mapping, Sequence

import duckdb
import pandas as pd

from ai_trading_system.domains.publish.channels.google_sheets import (
    OPERATOR_TAB_ORDER,
    PATTERN_RANKING_SHEET,
)
from ai_trading_system.domains.publish.channels.google_sheets_manager import (
    GoogleSheetsManager,
)
from ai_trading_system.platform.db.paths import get_domain_paths
from ai_trading_system.platform.logging.logger import logger
from ai_trading_system.platform.utils.env import load_project_env

SHEET = PATTERN_RANKING_SHEET
DEFAULT_TOP_N = 25
DEFAULT_MIN_PATTERN_SCORE = 45.0
DEFAULT_FOLLOW_THROUGH_SESSIONS = 10
DEFAULT_FOLLOW_THROUGH_CAP = 30
MAX_OHLCV_LOOKBACK_BARS = 260
HEADERS = [
    "Rank",
    "Symbol",
    "Sector",
    "Stage",
    "Tier",
    "Pattern",
    "State",
    "Base Wks",
    "Pat Days",
    "Score",
    "Close",
    "Breakout",
    "% to BO",
    "Stop / Inv",
    "Vol x",
    "Univ Rank",
]
FOLLOW_THROUGH_HEADERS = [
    "#",
    "Symbol",
    "Sector",
    "Stage",
    "Pattern",
    "Orig State",
    "First Seen",
    "Days",
    "Sig Close",
    "Today Close",
    "Chg %",
    "Breakout",
    "vs BO %",
    "Stop / Inv",
    "Peak %",
    "Status",
]
COLUMN_COUNT = len(HEADERS)

# family -> (tier, min_width_bars, family_bonus)
PATTERN_CONFIG: dict[str, tuple[str, int, float]] = {
    # Primary bases (O'Neil / Minervini / Weinstein)
    "cup_and_handle": ("Primary Base", 25, 10.0),
    "cup_handle": ("Primary Base", 25, 10.0),
    "vcp": ("Primary Base", 25, 9.0),
    "double_bottom": ("Primary Base", 25, 8.0),
    "round_bottom": ("Primary Base", 25, 8.0),
    "stage2_reclaim": ("Primary Base", 20, 8.0),
    "flat_base": ("Primary Base", 25, 7.0),
    "ipo_base": ("Primary Base", 15, 6.0),
    # Breakout review families (use OHLCV base_days >= 20 when width_bars absent)
    "consolidation_breakout": ("Primary Base", 20, 6.0),
    "high_52w_breakout": ("Primary Base", 20, 6.0),
    "resistance_breakout_50d": ("Primary Base", 20, 6.0),
    # 3-week continuation setups (explicitly included)
    "high_tight_flag": ("3W Continuation", 15, 6.0),
    "three_weeks_tight": ("3W Continuation", 15, 5.0),
    "darvas_box": ("3W Continuation", 15, 4.0),
}
BREAKOUT_FAMILIES = frozenset(
    {"consolidation_breakout", "high_52w_breakout", "resistance_breakout_50d"}
)
STAGE_META: dict[str, tuple[str, float]] = {
    "transition_1_to_2": ("Late S1→S2", 10.0),
    "stage_2_advancing": ("S2", 7.0),
    "stage_1_basing": ("Late S1", 5.0),
}


def _to_float(value: Any) -> float | None:
    try:
        if value is None or pd.isna(value):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _is_truthy(value: Any) -> bool:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return False
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


def _clamp(value: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, value))


def _round_or_blank(value: Any, digits: int = 2) -> Any:
    num = _to_float(value)
    if num is None:
        return ""
    return int(round(num)) if digits == 0 else round(num, digits)


def _base_maturity_score(base_weeks: float) -> float:
    """Piecewise-linear maturity bonus (0..20) plateauing at 26 weeks."""
    if base_weeks < 3.0:
        return 0.0
    if base_weeks < 5.0:
        return 4.0 + (base_weeks - 3.0) * 2.0
    if base_weeks < 13.0:
        return 8.0 + (base_weeks - 5.0) * 1.0
    if base_weeks < 26.0:
        return 16.0 + (base_weeks - 13.0) * (4.0 / 13.0)
    return 20.0


def _rs_rank_bonus(univ_rank: float | None) -> float:
    if univ_rank is None or univ_rank <= 0:
        return 0.0
    if univ_rank <= 50:
        return 5.0
    if univ_rank <= 150:
        return 3.0
    if univ_rank <= 300:
        return 1.0
    return 0.0


def compute_base_days_from_ohlcv(
    ohlcv_db_path: Path | str | None,
    *,
    symbols: Sequence[str],
    run_date: str | date,
    pivots: Mapping[str, float | None] | None = None,
    exchange: str = "NSE",
    max_bars: int = MAX_OHLCV_LOOKBACK_BARS,
) -> dict[str, int]:
    """Measure sideways consolidation length (trading days) below breakout pivot."""
    if ohlcv_db_path is None:
        return {}
    db_path = Path(ohlcv_db_path)
    if not db_path.exists():
        return {}
    cleaned = sorted({str(s).strip().upper() for s in symbols if str(s).strip()})
    if not cleaned:
        return {}
    run_iso = (
        run_date.isoformat()
        if isinstance(run_date, date)
        else date.fromisoformat(str(run_date)[:10]).isoformat()
    )
    pivot_map = {
        str(k).strip().upper(): _to_float(v) for k, v in (pivots or {}).items()
    }
    placeholders = ", ".join("?" for _ in cleaned)
    limit = max(20, int(max_bars))
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        rows = conn.execute(
            f"""
            SELECT symbol_id, high, low, close
            FROM (
                SELECT
                    symbol_id,
                    high,
                    low,
                    close,
                    ROW_NUMBER() OVER (PARTITION BY symbol_id ORDER BY timestamp DESC) AS rn
                FROM _catalog
                WHERE exchange = ?
                  AND CAST(timestamp AS DATE) <= ?
                  AND symbol_id IN ({placeholders})
                  AND validation_status IN ('trusted_primary', 'trusted_repaired', 'trusted_fallback')
                  AND high > 0 AND low > 0 AND close > 0
            )
            WHERE rn <= ?
            ORDER BY symbol_id ASC, rn ASC
            """,
            [exchange.upper(), run_iso, *cleaned, limit],
        ).fetchall()
    except duckdb.Error as exc:
        logger.warning("pattern_ranking: OHLCV base-length lookup failed: %s", exc)
        return {}
    finally:
        conn.close()

    by_sym: dict[str, list[tuple[float, float, float]]] = {}
    for sym, h, l, c in rows:
        by_sym.setdefault(str(sym).strip().upper(), []).append((float(h), float(l), float(c)))

    out: dict[str, int] = {}
    for sym, bars in by_sym.items():
        if not bars:
            continue
        pivot = pivot_map.get(sym)
        if pivot is None or pivot <= 0:
            prior = bars[1:21] if len(bars) > 1 else bars[:20]
            pivot = max(b[0] for b in prior) if prior else bars[0][0]
        if pivot <= 0:
            continue
        ceiling = pivot * 1.03
        floor = pivot * 0.78
        start_idx = 1 if len(bars) > 1 and bars[0][2] > pivot else 0
        count = 0
        for h, l, _ in bars[start_idx:]:
            if h <= ceiling and l >= floor:
                count += 1
            else:
                break
        out[sym] = count
    return out


def _index_by_symbol(df: pd.DataFrame | None) -> dict[str, dict[str, Any]]:
    if df is None or df.empty or "symbol_id" not in df.columns:
        return {}
    out: dict[str, dict[str, Any]] = {}
    for rec in df.to_dict("records"):
        sym = str(rec.get("symbol_id") or "").strip().upper()
        if sym and sym not in out:
            out[sym] = rec
    return out


def _qualifies_stage(
    raw_stage: str,
    *,
    tier: str,
    stage_conf: float | None,
    stage1_rec: Mapping[str, Any] | None,
) -> bool:
    if raw_stage in {"transition_1_to_2", "stage_2_advancing"}:
        return True
    if raw_stage != "stage_1_basing":
        return False
    if tier == "Primary Base":
        return True
    if stage_conf is not None and stage_conf >= 0.5:
        return True
    if stage1_rec:
        ea = _to_float(stage1_rec.get("early_accumulation_score"))
        reclaim = _to_float(stage1_rec.get("above_200dma_reclaim_score"))
        if (ea is not None and ea >= 55.0) or (reclaim is not None and reclaim > 0.0):
            return True
    return False


def build_pattern_ranking(
    *,
    run_date: str,
    pattern_lane_scan: pd.DataFrame | None,
    weekly_stage: pd.DataFrame | None,
    breakout_review_scan: pd.DataFrame | None = None,
    stage1_scan: pd.DataFrame | None = None,
    ranked_universe: pd.DataFrame | None = None,
    ohlcv_db_path: Path | str | None = None,
    top_n: int = DEFAULT_TOP_N,
    min_pattern_score: float = DEFAULT_MIN_PATTERN_SCORE,
    exchange: str = "NSE",
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Build ranked Late S1 / S2 + Base & 3W Continuation setups (1 row per symbol)."""
    ws_map = _index_by_symbol(weekly_stage)
    s1_map = _index_by_symbol(stage1_scan)
    ru_map = _index_by_symbol(ranked_universe)

    candidates: list[dict[str, Any]] = []

    if pattern_lane_scan is not None and not pattern_lane_scan.empty:
        for rec in pattern_lane_scan.to_dict("records"):
            sym = str(rec.get("symbol_id") or "").strip().upper()
            if not sym:
                continue
            origin = str(rec.get("evidence_origin") or "").strip().lower()
            if origin and origin != "fresh":
                continue
            ev_class = str(rec.get("r1a_evidence_class") or "").strip().lower()
            if ev_class == "suppression_only":
                continue
            family = str(rec.get("pattern_family") or "").strip().lower()
            cfg = PATTERN_CONFIG.get(family)
            if cfg is None:
                continue
            tier, min_bars, fam_bonus = cfg
            width_bars = _to_float(rec.get("width_bars"))
            if width_bars is None or width_bars < min_bars:
                continue
            ws_rec = ws_map.get(sym)
            raw_stage = str((ws_rec or {}).get("effective_stage") or "").strip().lower()
            if raw_stage not in STAGE_META:
                continue
            stage_conf = _to_float((ws_rec or {}).get("stage_confidence_score"))
            if not _qualifies_stage(raw_stage, tier=tier, stage_conf=stage_conf, stage1_rec=s1_map.get(sym)):
                continue
            raw_score = _to_float(rec.get("pattern_priority_score"))
            if raw_score is None:
                raw_score = _to_float(rec.get("pattern_score")) or 0.0
            if raw_score < float(min_pattern_score):
                continue
            state = str(rec.get("pattern_state") or "watchlist").strip().lower()
            pivot = _to_float(rec.get("breakout_level"))
            if pivot is None or pivot <= 0:
                pivot = _to_float(rec.get("watchlist_trigger_level"))
            candidates.append(
                {
                    "symbol": sym,
                    "raw_stage": raw_stage,
                    "tier": tier,
                    "family": family,
                    "fam_bonus": fam_bonus,
                    "state": state,
                    "width_bars": int(round(width_bars)),
                    "raw_score": _clamp(raw_score, 0.0, 100.0),
                    "pivot": pivot,
                    "stop": _to_float(rec.get("invalidation_price")),
                    "vol_ratio": _to_float(rec.get("breakout_volume_ratio"))
                    or _to_float(rec.get("volume_ratio_20")),
                    "volume_dry_up": _is_truthy(rec.get("volume_dry_up")),
                    "sector": str((ws_rec or {}).get("sector_name") or (ru_map.get(sym) or {}).get("sector_name") or ""),
                    "from_breakout": False,
                }
            )

    if breakout_review_scan is not None and not breakout_review_scan.empty:
        for rec in breakout_review_scan.to_dict("records"):
            sym = str(rec.get("symbol_id") or "").strip().upper()
            if not sym:
                continue
            family = str(rec.get("taxonomy_family") or rec.get("setup_family") or "").strip().lower()
            if family not in BREAKOUT_FAMILIES:
                continue
            tier, min_bars, fam_bonus = PATTERN_CONFIG[family]
            ws_rec = ws_map.get(sym)
            raw_stage = str((ws_rec or {}).get("effective_stage") or "").strip().lower()
            if raw_stage not in STAGE_META:
                continue
            stage_conf = _to_float((ws_rec or {}).get("stage_confidence_score"))
            if not _qualifies_stage(raw_stage, tier=tier, stage_conf=stage_conf, stage1_rec=s1_map.get(sym)):
                continue
            raw_score = _to_float(rec.get("breakout_score")) or 0.0
            if raw_score < float(min_pattern_score):
                continue
            candidates.append(
                {
                    "symbol": sym,
                    "raw_stage": raw_stage,
                    "tier": tier,
                    "family": family,
                    "fam_bonus": fam_bonus,
                    "state": "confirmed" if _is_truthy(rec.get("breakout_detected")) else "watchlist",
                    "width_bars": 0,
                    "min_bars": min_bars,
                    "raw_score": _clamp(raw_score, 0.0, 100.0),
                    "pivot": _to_float(rec.get("breakout_level")) or _to_float(rec.get("trigger_price")),
                    "stop": _to_float(rec.get("invalidation_price")) or _to_float(rec.get("stop_price")),
                    "vol_ratio": _to_float(rec.get("breakout_volume_ratio")) or _to_float(rec.get("volume_ratio")),
                    "volume_dry_up": False,
                    "sector": str(rec.get("sector") or (ws_rec or {}).get("sector_name") or (ru_map.get(sym) or {}).get("sector_name") or ""),
                    "from_breakout": True,
                }
            )

    if not candidates:
        empty = pd.DataFrame(columns=HEADERS)
        summary = {
            "run_date": run_date,
            "qualifying_symbols": 0,
            "shown_rows": 0,
            "primary_base_count": 0,
            "continuation_3w_count": 0,
            "confirmed_count": 0,
            "watchlist_count": 0,
            "late_s1_count": 0,
            "s2_count": 0,
        }
        return empty, summary

    pivots: dict[str, float | None] = {}
    for c in candidates:
        if c["symbol"] not in pivots or (pivots[c["symbol"]] is None and c["pivot"] is not None):
            pivots[c["symbol"]] = c["pivot"]

    base_days_map = compute_base_days_from_ohlcv(
        ohlcv_db_path,
        symbols=list(pivots.keys()),
        run_date=run_date,
        pivots=pivots,
        exchange=exchange,
    )

    scored_rows: list[dict[str, Any]] = []
    for c in candidates:
        sym = c["symbol"]
        base_days = int(base_days_map.get(sym, 0))
        if c["from_breakout"] and base_days < c["min_bars"]:
            continue
        effective_days = max(int(c["width_bars"]), base_days)
        base_weeks = round(effective_days / 5.0, 1)

        stage_label, stage_bonus = STAGE_META[c["raw_stage"]]
        ru_rec = ru_map.get(sym) or {}
        close = _to_float(ru_rec.get("close")) or _to_float((s1_map.get(sym) or {}).get("close"))
        univ_rank = _to_float(ru_rec.get("rank_position"))
        vol_ratio = c["vol_ratio"]

        state_vol = 6.0 if c["state"] == "confirmed" else 2.0
        if vol_ratio is not None and vol_ratio >= 1.5:
            state_vol += 4.0
        elif vol_ratio is not None and vol_ratio >= 1.2:
            state_vol += 2.0
        elif c["state"] == "watchlist" and c["volume_dry_up"]:
            state_vol += 2.0

        ws_rec = ws_map.get(sym) or {}
        rs_slope = _to_float(ws_rec.get("weekly_rs_slope"))
        rs_improving = _is_truthy(ws_rec.get("relative_strength_improving"))
        if rs_improving or (rs_slope is not None and rs_slope > 0.0):
            rs_momentum_adj = 4.0
        elif rs_slope is not None and rs_slope < 0.0:
            rs_momentum_adj = -6.0
        else:
            rs_momentum_adj = 0.0

        failed_bo = _to_float(ws_rec.get("failed_breakout_count")) or 0.0
        if failed_bo >= 3:
            failed_bo_penalty = -5.0
        elif failed_bo >= 2:
            failed_bo_penalty = -3.0
        else:
            failed_bo_penalty = 0.0

        score = (
            0.45 * c["raw_score"]
            + _base_maturity_score(base_weeks)
            + stage_bonus
            + c["fam_bonus"]
            + state_vol
            + _rs_rank_bonus(univ_rank)
            + rs_momentum_adj
            + failed_bo_penalty
        )
        score = round(_clamp(score, 0.0, 100.0), 1)

        pivot = c["pivot"]
        pct_to_bo = (
            round((pivot - close) / close * 100.0, 2)
            if pivot is not None and pivot > 0 and close is not None and close > 0
            else None
        )
        scored_rows.append(
            {
                "Symbol": sym,
                "Sector": c["sector"],
                "Stage": stage_label,
                "Tier": c["tier"],
                "Pattern": c["family"],
                "State": c["state"],
                "Base Wks": base_weeks,
                "Pat Days": int(c["width_bars"]) if c["width_bars"] else base_days,
                "Score": score,
                "Close": _round_or_blank(close, 2),
                "Breakout": _round_or_blank(pivot, 2),
                "% to BO": "" if pct_to_bo is None else pct_to_bo,
                "Stop / Inv": _round_or_blank(c["stop"], 2),
                "Vol x": _round_or_blank(vol_ratio, 2),
                "Univ Rank": _round_or_blank(univ_rank, 0),
                "_univ_sort": univ_rank if univ_rank is not None else 1e9,
            }
        )

    if not scored_rows:
        empty = pd.DataFrame(columns=HEADERS)
        summary = {
            "run_date": run_date,
            "qualifying_symbols": 0,
            "shown_rows": 0,
            "primary_base_count": 0,
            "continuation_3w_count": 0,
            "confirmed_count": 0,
            "watchlist_count": 0,
            "late_s1_count": 0,
            "s2_count": 0,
        }
        return empty, summary

    frame = pd.DataFrame(scored_rows)
    frame = frame.sort_values(
        ["Score", "Base Wks", "_univ_sort", "Symbol"],
        ascending=[False, False, True, True],
        kind="stable",
    )
    frame = frame.drop_duplicates(subset=["Symbol"], keep="first").reset_index(drop=True)

    summary = {
        "run_date": run_date,
        "qualifying_symbols": int(len(frame)),
        "primary_base_count": int((frame["Tier"] == "Primary Base").sum()),
        "continuation_3w_count": int((frame["Tier"] == "3W Continuation").sum()),
        "confirmed_count": int((frame["State"] == "confirmed").sum()),
        "watchlist_count": int((frame["State"] == "watchlist").sum()),
        "late_s1_count": int(frame["Stage"].isin(["Late S1", "Late S1→S2"]).sum()),
        "s2_count": int((frame["Stage"] == "S2").sum()),
    }
    capped = frame.head(max(1, int(top_n))).copy()
    capped.insert(0, "Rank", range(1, len(capped) + 1))
    capped = capped[HEADERS]
    summary["shown_rows"] = int(len(capped))
    return capped, summary


def _run_date_from_ranking_dir(run_dir: Path, attempt_dir: Path) -> str:
    summary_path = attempt_dir / "pattern_ranking_summary.json"
    if summary_path.exists():
        try:
            raw = json.loads(summary_path.read_text(encoding="utf-8"))
            d = str(raw.get("run_date") or "").strip()[:10]
            if len(d) == 10:
                return date.fromisoformat(d).isoformat()
        except Exception:
            pass
    parts = run_dir.name.split("-")
    if len(parts) >= 4:
        maybe = "-".join(parts[1:4])
        try:
            return date.fromisoformat(maybe).isoformat()
        except ValueError:
            pass
    return ""


def load_recent_pattern_picks(
    pipeline_runs_dir: Path | str,
    *,
    current_run_date: str,
    lookback_sessions: int = DEFAULT_FOLLOW_THROUGH_SESSIONS,
    exclude_symbols: set[str] | None = None,
) -> pd.DataFrame:
    """Load unique prior picks from the newest ``lookback_sessions`` dates before ``current_run_date``.

    Deduplicates chronologically oldest-first so each symbol retains its earliest
    ``First Seen`` date and ``Sig Close`` inside the lookback window.
    """
    runs_dir = Path(pipeline_runs_dir)
    if not runs_dir.exists() or lookback_sessions <= 0:
        return pd.DataFrame()
    current_iso = date.fromisoformat(str(current_run_date)[:10]).isoformat()
    excluded = {str(s).strip().upper() for s in (exclude_symbols or set()) if str(s).strip()}

    by_date: dict[str, tuple[float, Path]] = {}
    for run_dir in runs_dir.iterdir():
        if not run_dir.is_dir():
            continue
        csv_path = _latest_attempt_file(run_dir / "pattern_ranking", "pattern_ranking.csv")
        if csv_path is None:
            continue
        rdate = _run_date_from_ranking_dir(run_dir, csv_path.parent)
        if not rdate or rdate >= current_iso:
            continue
        mtime = csv_path.stat().st_mtime
        existing = by_date.get(rdate)
        if existing is None or mtime > existing[0]:
            by_date[rdate] = (mtime, csv_path)

    if not by_date:
        return pd.DataFrame()

    selected_dates = sorted(by_date.keys(), reverse=True)[: int(lookback_sessions)]
    frames: list[pd.DataFrame] = []
    # Oldest first so keep='first' preserves earliest First Seen in the window.
    for rdate in sorted(selected_dates):
        df = _read_csv_optional(by_date[rdate][1])
        if df is None or df.empty or "Symbol" not in df.columns:
            continue
        part = df.copy()
        part["Symbol"] = part["Symbol"].astype(str).str.strip().str.upper()
        part["First Seen"] = rdate
        frames.append(part)

    if not frames:
        return pd.DataFrame()
    combined = pd.concat(frames, ignore_index=True)
    combined = combined.drop_duplicates(subset=["Symbol"], keep="first")
    if excluded:
        combined = combined[~combined["Symbol"].isin(excluded)]
    return combined.reset_index(drop=True)


def build_follow_through(
    *,
    run_date: str,
    prior_picks: pd.DataFrame | None,
    ohlcv_db_path: Path | str | None,
    exchange: str = "NSE",
    max_rows: int = DEFAULT_FOLLOW_THROUGH_CAP,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Compute post-signal performance and status for prior pattern picks (read-only OHLCV)."""
    empty_stats = {
        "follow_through_total": 0,
        "follow_through_shown": 0,
        "follow_through_active": 0,
        "follow_through_stopped": 0,
    }
    if prior_picks is None or prior_picks.empty:
        return pd.DataFrame(columns=FOLLOW_THROUGH_HEADERS), empty_stats

    run_iso = date.fromisoformat(str(run_date)[:10]).isoformat()
    symbols = sorted({str(s).strip().upper() for s in prior_picks["Symbol"].tolist() if str(s).strip()})
    min_first_seen = min(str(d)[:10] for d in prior_picks["First Seen"].tolist())

    bars_by_sym: dict[str, list[tuple[str, float, float, float]]] = {}
    if ohlcv_db_path is not None and Path(ohlcv_db_path).exists() and symbols:
        placeholders = ", ".join("?" for _ in symbols)
        conn = duckdb.connect(str(ohlcv_db_path), read_only=True)
        try:
            rows = conn.execute(
                f"""
                SELECT symbol_id, CAST(timestamp AS DATE) AS d, high, low, close
                FROM _catalog
                WHERE exchange = ?
                  AND symbol_id IN ({placeholders})
                  AND CAST(timestamp AS DATE) > ?
                  AND CAST(timestamp AS DATE) <= ?
                  AND validation_status IN ('trusted_primary', 'trusted_repaired', 'trusted_fallback')
                  AND high > 0 AND low > 0 AND close > 0
                ORDER BY symbol_id ASC, d ASC
                """,
                [exchange.upper(), *symbols, min_first_seen, run_iso],
            ).fetchall()
            for sym, d, h, l, c in rows:
                bars_by_sym.setdefault(str(sym).strip().upper(), []).append(
                    (str(d)[:10], float(h), float(l), float(c))
                )
        except duckdb.Error as exc:
            logger.warning("pattern_ranking: follow-through OHLCV lookup failed: %s", exc)
        finally:
            conn.close()

    out_rows: list[dict[str, Any]] = []
    for rec in prior_picks.to_dict("records"):
        sym = str(rec.get("Symbol") or "").strip().upper()
        first_seen = str(rec.get("First Seen") or "").strip()[:10]
        if not sym or not first_seen:
            continue
        sig_close = _to_float(rec.get("Close"))
        breakout = _to_float(rec.get("Breakout"))
        stop = _to_float(rec.get("Stop / Inv"))
        orig_state = str(rec.get("State") or "watchlist").strip().lower()

        sym_bars = [b for b in bars_by_sym.get(sym, []) if b[0] > first_seen]
        days = len(sym_bars)
        if sym_bars:
            today_close = sym_bars[-1][3]
            max_high = max(b[1] for b in sym_bars)
            min_low = min(b[2] for b in sym_bars)
        else:
            today_close = sig_close
            max_high = sig_close
            min_low = sig_close

        chg_pct = (
            round((today_close - sig_close) / sig_close * 100.0, 2)
            if today_close is not None and sig_close is not None and sig_close > 0
            else None
        )
        vs_bo_pct = (
            round((today_close - breakout) / breakout * 100.0, 2)
            if today_close is not None and breakout is not None and breakout > 0
            else None
        )
        peak_pct = (
            round((max_high - sig_close) / sig_close * 100.0, 2)
            if max_high is not None and sig_close is not None and sig_close > 0
            else None
        )

        stopped = (
            stop is not None
            and stop > 0
            and (
                (min_low is not None and min_low <= stop)
                or (today_close is not None and today_close <= stop)
            )
        )
        if stopped:
            status = "Stopped Out"
        elif orig_state == "confirmed":
            if vs_bo_pct is not None and vs_bo_pct > 8.0:
                status = "Extended (>8%)"
            elif vs_bo_pct is not None and vs_bo_pct >= 0.0:
                status = "Above BO"
            else:
                status = "Below BO"
        else:
            if vs_bo_pct is not None and vs_bo_pct >= 0.0:
                status = "Broke Out"
            else:
                status = "Watchlist"

        out_rows.append(
            {
                "Symbol": sym,
                "Sector": str(rec.get("Sector") or ""),
                "Stage": str(rec.get("Stage") or ""),
                "Pattern": str(rec.get("Pattern") or ""),
                "Orig State": orig_state,
                "First Seen": first_seen,
                "Days": days,
                "Sig Close": _round_or_blank(sig_close, 2),
                "Today Close": _round_or_blank(today_close, 2),
                "Chg %": "" if chg_pct is None else chg_pct,
                "Breakout": _round_or_blank(breakout, 2),
                "vs BO %": "" if vs_bo_pct is None else vs_bo_pct,
                "Stop / Inv": _round_or_blank(stop, 2),
                "Peak %": "" if peak_pct is None else peak_pct,
                "Status": status,
                "_stopped_sort": 1 if status == "Stopped Out" else 0,
                "_chg_sort": -1e9 if chg_pct is None else chg_pct,
            }
        )

    if not out_rows:
        return pd.DataFrame(columns=FOLLOW_THROUGH_HEADERS), empty_stats

    ft = pd.DataFrame(out_rows)
    ft = ft.sort_values(
        ["_stopped_sort", "_chg_sort", "First Seen", "Symbol"],
        ascending=[True, False, False, True],
        kind="stable",
    ).reset_index(drop=True)
    stopped_count = int((ft["Status"] == "Stopped Out").sum())
    total = int(len(ft))
    capped = ft.head(max(1, int(max_rows))).copy()
    capped.insert(0, "#", range(1, len(capped) + 1))
    capped = capped[FOLLOW_THROUGH_HEADERS]
    stats = {
        "follow_through_total": total,
        "follow_through_shown": int(len(capped)),
        "follow_through_active": total - stopped_count,
        "follow_through_stopped": stopped_count,
    }
    return capped, stats


def build_pattern_ranking_grid(
    ranked_df: pd.DataFrame,
    summary: Mapping[str, Any],
    *,
    follow_through_df: pd.DataFrame | None = None,
    run_id: str = "",
) -> tuple[list[list[Any]], dict[str, Any]]:
    run_date = str(summary.get("run_date") or "")
    lookback = int(summary.get("follow_through_sessions") or DEFAULT_FOLLOW_THROUGH_SESSIONS)
    banner = (
        f"06 Pattern Ranking — {run_date} — RESEARCH ONLY "
        "(Late S1 / S2 + Base & 3W Continuation Patterns; does not drive core_v1 paper orders)"
    )
    strip = (
        f"Session: {run_date} | Qualifying: {summary.get('qualifying_symbols', 0)} "
        f"(top {summary.get('shown_rows', 0)} shown) | "
        f"Primary Base: {summary.get('primary_base_count', 0)} | "
        f"3W Continuation: {summary.get('continuation_3w_count', 0)} | "
        f"Confirmed: {summary.get('confirmed_count', 0)} | "
        f"Watchlist: {summary.get('watchlist_count', 0)} | "
        f"Follow-through: {summary.get('follow_through_total', 0)} "
        f"({summary.get('follow_through_stopped', 0)} stopped)"
        + (f" | Run: {run_id}" if run_id else "")
    )
    grid: list[list[Any]] = [
        [banner] + [""] * (COLUMN_COUNT - 1),
        [strip] + [""] * (COLUMN_COUNT - 1),
        [""] * COLUMN_COUNT,
        ["1. TODAY'S FRESH SETUPS"] + [""] * (COLUMN_COUNT - 1),
        list(HEADERS),
    ]
    s1_start = len(grid)
    if ranked_df is not None and not ranked_df.empty:
        for row in ranked_df[HEADERS].itertuples(index=False, name=None):
            grid.append(["" if (v is None or (isinstance(v, float) and pd.isna(v))) else v for v in row])
    else:
        grid.append(["No qualifying Late S1 / S2 pattern setups for this session."] + [""] * (COLUMN_COUNT - 1))
    s1_end = len(grid)

    grid.append([""] * COLUMN_COUNT)
    s2_title_row = len(grid)
    grid.append(
        [f"2. ACTIVE FOLLOW-THROUGH — PRIOR {lookback} SESSIONS (not in today's fresh list)"]
        + [""] * (COLUMN_COUNT - 1)
    )
    s2_header_row = len(grid)
    grid.append(list(FOLLOW_THROUGH_HEADERS))
    s2_start = len(grid)
    if follow_through_df is not None and not follow_through_df.empty:
        for row in follow_through_df[FOLLOW_THROUGH_HEADERS].itertuples(index=False, name=None):
            grid.append(["" if (v is None or (isinstance(v, float) and pd.isna(v))) else v for v in row])
    else:
        grid.append(["No prior pattern setups in the lookback window."] + [""] * (COLUMN_COUNT - 1))
    s2_end = len(grid)

    marks = {
        "section_rows": [3, s2_title_row],
        "header_rows": [4, s2_header_row],
        "s1_range": (s1_start, s1_end),
        "s2_range": (s2_start, s2_end),
    }
    return grid, marks


def _rgb(rgb: tuple[float, float, float]) -> dict[str, float]:
    return {"red": rgb[0], "green": rgb[1], "blue": rgb[2]}


def _format_requests(sheet_id: int, marks: Mapping[str, Any]) -> list[dict[str, Any]]:
    def rng(r0: int, r1: int, c0: int = 0, c1: int = COLUMN_COUNT) -> dict[str, int]:
        return {
            "sheetId": sheet_id,
            "startRowIndex": r0,
            "endRowIndex": r1,
            "startColumnIndex": c0,
            "endColumnIndex": c1,
        }

    def fmt(r0: int, r1: int, fill: tuple[float, float, float], *, bold: bool = True, white: bool = False, size: int | None = None) -> dict[str, Any]:
        text: dict[str, Any] = {"bold": bold, "foregroundColor": _rgb((1, 1, 1) if white else (0, 0, 0))}
        if size:
            text["fontSize"] = size
        return {
            "repeatCell": {
                "range": rng(r0, r1),
                "cell": {"userEnteredFormat": {"backgroundColor": _rgb(fill), "textFormat": text}},
                "fields": "userEnteredFormat(backgroundColor,textFormat)",
            }
        }

    reqs: list[dict[str, Any]] = [
        {"updateSheetProperties": {"properties": {"sheetId": sheet_id, "gridProperties": {"frozenRowCount": 1}}, "fields": "gridProperties.frozenRowCount"}},
        fmt(0, 1, (0.10, 0.20, 0.30), white=True, size=11),
        fmt(1, 2, (0.93, 0.95, 0.97), bold=False),
    ]
    for r in marks.get("section_rows", []):
        reqs.append(fmt(r, r + 1, (0.20, 0.32, 0.44), white=True))
    for r in marks.get("header_rows", []):
        reqs.append(fmt(r, r + 1, (0.88, 0.90, 0.93)))

    s1_r0, s1_r1 = marks.get("s1_range", (0, 0))
    if s1_r1 > s1_r0:
        for col_idx, pattern in (
            (0, "0"),      # Rank
            (7, "0.0"),    # Base Wks
            (8, "0"),      # Pat Days
            (9, "0.0"),    # Score
            (10, "0.00"),  # Close
            (11, "0.00"),  # Breakout
            (12, "0.00"),  # % to BO
            (13, "0.00"),  # Stop / Inv
            (14, "0.00"),  # Vol x
            (15, "0"),     # Univ Rank
        ):
            reqs.append(
                {
                    "repeatCell": {
                        "range": rng(s1_r0, s1_r1, col_idx, col_idx + 1),
                        "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": pattern}}},
                        "fields": "userEnteredFormat.numberFormat",
                    }
                }
            )

    s2_r0, s2_r1 = marks.get("s2_range", (0, 0))
    if s2_r1 > s2_r0:
        for col_idx, pattern in (
            (0, "0"),      # #
            (7, "0"),      # Days
            (8, "0.00"),   # Sig Close
            (9, "0.00"),   # Today Close
            (10, "0.00"),  # Chg %
            (11, "0.00"),  # Breakout
            (12, "0.00"),  # vs BO %
            (13, "0.00"),  # Stop / Inv
            (14, "0.00"),  # Peak %
        ):
            reqs.append(
                {
                    "repeatCell": {
                        "range": rng(s2_r0, s2_r1, col_idx, col_idx + 1),
                        "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": pattern}}},
                        "fields": "userEnteredFormat.numberFormat",
                    }
                }
            )
    return reqs


def publish_pattern_ranking(
    ranked_df: pd.DataFrame,
    summary: Mapping[str, Any],
    *,
    follow_through_df: pd.DataFrame | None = None,
    run_id: str = "",
) -> dict[str, Any]:
    """Rewrite the ``06_Pattern_Ranking`` tab without deleting any sheets."""
    grid, marks = build_pattern_ranking_grid(
        ranked_df,
        summary,
        follow_through_df=follow_through_df,
        run_id=run_id,
    )
    manager = GoogleSheetsManager()
    if not manager.open_spreadsheet():
        raise RuntimeError(f"Could not authenticate workbook for {SHEET}: {manager.last_error}")
    sheet = manager.get_or_create_sheet(SHEET, rows=max(80, len(grid) + 10), cols=COLUMN_COUNT)
    if sheet is None:
        raise RuntimeError(f"Could not open/create sheet {SHEET}")
    if sheet.row_count < len(grid) + 5 or sheet.col_count < COLUMN_COUNT:
        manager._execute_with_backoff(
            lambda: sheet.resize(rows=max(sheet.row_count, len(grid) + 5), cols=max(sheet.col_count, COLUMN_COUNT)),
            is_write=True,
        )
    manager._execute_with_backoff(lambda: sheet.clear(), is_write=True)
    last_col = chr(ord("A") + COLUMN_COUNT - 1)
    manager.update_worksheet_values(sheet, grid, range_name=f"A1:{last_col}{len(grid)}")
    manager.batch_update({"requests": _format_requests(int(sheet.id), marks)})
    if hasattr(manager, "reorder_worksheets"):
        manager.reorder_worksheets(OPERATOR_TAB_ORDER)
    logger.info(
        "Published %s (%d fresh, %d follow-through) for run_id=%s",
        SHEET,
        len(ranked_df),
        0 if follow_through_df is None else len(follow_through_df),
        run_id or "unknown",
    )
    quota = manager.quota_metadata() if hasattr(manager, "quota_metadata") else {}
    return {
        "sheet": SHEET,
        "rows_written": len(grid),
        "ranked_rows": len(ranked_df),
        "follow_through_rows": 0 if follow_through_df is None else len(follow_through_df),
        **quota,
    }


def _read_csv_optional(path: Path) -> pd.DataFrame | None:
    if not path.exists():
        return None
    try:
        return pd.read_csv(path)
    except (FileNotFoundError, pd.errors.EmptyDataError):
        return None


def _latest_attempt_file(stage_dir: Path, filename: str) -> Path | None:
    if not stage_dir.exists():
        return None
    attempts = sorted(
        (p for p in stage_dir.iterdir() if p.is_dir() and p.name.startswith("attempt_")),
        key=lambda p: int(p.name.split("_", 1)[1]) if p.name.split("_", 1)[1].isdigit() else 0,
        reverse=True,
    )
    for att in attempts:
        candidate = att / filename
        if candidate.exists():
            return candidate
    return None


def _find_latest_run_id(pipeline_runs_dir: Path) -> str | None:
    if not pipeline_runs_dir.exists():
        return None
    candidates = [
        p
        for p in pipeline_runs_dir.iterdir()
        if p.is_dir() and _latest_attempt_file(p / "pattern_lane_scan", "pattern_lane_scan.csv") is not None
    ]
    if not candidates:
        return None
    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    return candidates[0].name


def run_for_pipeline_run(
    *,
    run_id: str | None = None,
    top_n: int = DEFAULT_TOP_N,
    follow_through_sessions: int = DEFAULT_FOLLOW_THROUGH_SESSIONS,
    local_publish: bool = False,
    project_root: Path | str | None = None,
    data_domain: str = "operational",
) -> dict[str, Any]:
    paths = get_domain_paths(project_root=project_root, data_domain=data_domain)
    resolved_run_id = run_id or _find_latest_run_id(paths.pipeline_runs_dir)
    if not resolved_run_id:
        raise FileNotFoundError("No pipeline run found with pattern_lane_scan.csv")

    run_dir = paths.pipeline_runs_dir / resolved_run_id
    pls_path = _latest_attempt_file(run_dir / "pattern_lane_scan", "pattern_lane_scan.csv")
    ws_path = _latest_attempt_file(run_dir / "weekly_stage", "weekly_stock_stage_universe.csv")
    if pls_path is None or ws_path is None:
        raise FileNotFoundError(
            f"Run {resolved_run_id} is missing pattern_lane_scan.csv or weekly_stock_stage_universe.csv"
        )

    pls_df = _read_csv_optional(pls_path)
    ws_df = _read_csv_optional(ws_path)
    br_path = _latest_attempt_file(run_dir / "rank", "breakout_review_scan.csv")
    s1_path = _latest_attempt_file(run_dir / "rank", "stage1_scan.csv")
    ru_path = _latest_attempt_file(run_dir / "rank", "ranked_universe.csv")

    run_date = ""
    if pls_df is not None and not pls_df.empty and "as_of_date" in pls_df.columns:
        run_date = str(pls_df["as_of_date"].dropna().iloc[0])[:10]
    if not run_date and ws_df is not None and not ws_df.empty and "as_of" in ws_df.columns:
        run_date = str(ws_df["as_of"].dropna().iloc[0])[:10]
    if not run_date:
        parts = resolved_run_id.split("-")
        if len(parts) >= 4:
            run_date = "-".join(parts[1:4])

    ranked_df, summary = build_pattern_ranking(
        run_date=run_date,
        pattern_lane_scan=pls_df,
        weekly_stage=ws_df,
        breakout_review_scan=_read_csv_optional(br_path) if br_path else None,
        stage1_scan=_read_csv_optional(s1_path) if s1_path else None,
        ranked_universe=_read_csv_optional(ru_path) if ru_path else None,
        ohlcv_db_path=paths.ohlcv_db_path,
        top_n=top_n,
    )
    summary["run_id"] = resolved_run_id
    summary["follow_through_sessions"] = int(follow_through_sessions)

    today_symbols = set(ranked_df["Symbol"].astype(str).str.upper()) if not ranked_df.empty else set()
    prior_picks = load_recent_pattern_picks(
        paths.pipeline_runs_dir,
        current_run_date=run_date,
        lookback_sessions=follow_through_sessions,
        exclude_symbols=today_symbols,
    )
    follow_through_df, ft_stats = build_follow_through(
        run_date=run_date,
        prior_picks=prior_picks,
        ohlcv_db_path=paths.ohlcv_db_path,
    )
    summary.update(ft_stats)

    out_dir = run_dir / "pattern_ranking" / "attempt_1"
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = out_dir / "pattern_ranking.csv"
    ft_csv_path = out_dir / "pattern_follow_through.csv"
    json_path = out_dir / "pattern_ranking_summary.json"
    ranked_df.to_csv(csv_path, index=False)
    follow_through_df.to_csv(ft_csv_path, index=False)

    publish_meta: dict[str, Any] | None = None
    if not local_publish:
        publish_meta = publish_pattern_ranking(
            ranked_df,
            summary,
            follow_through_df=follow_through_df,
            run_id=resolved_run_id,
        )
        summary["publish"] = publish_meta
    else:
        summary["publish"] = {"status": "skipped_local_publish"}

    json_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return {
        "summary": summary,
        "csv_path": str(csv_path),
        "follow_through_csv_path": str(ft_csv_path),
        "json_path": str(json_path),
        "top_rows": ranked_df.to_dict("records"),
        "follow_through_rows": follow_through_df.to_dict("records"),
    }


def main(argv: Sequence[str] | None = None) -> int:
    load_project_env()
    parser = argparse.ArgumentParser(description="Build and publish research-only 06_Pattern_Ranking tab.")
    parser.add_argument("--run-id", default=None, help="Pipeline run ID (defaults to latest with pattern_lane_scan).")
    parser.add_argument("--top-n", type=int, default=DEFAULT_TOP_N, help="Max ranked rows to display.")
    parser.add_argument(
        "--follow-through-sessions",
        type=int,
        default=DEFAULT_FOLLOW_THROUGH_SESSIONS,
        help="Prior trading sessions to track in Section 2.",
    )
    parser.add_argument("--local-publish", action="store_true", help="Write local artifacts only; skip Google Sheets.")
    parser.add_argument("--json", action="store_true", help="Print JSON summary.")
    args = parser.parse_args(argv)

    result = run_for_pipeline_run(
        run_id=args.run_id,
        top_n=args.top_n,
        follow_through_sessions=args.follow_through_sessions,
        local_publish=args.local_publish,
    )
    if args.json:
        print(json.dumps(result["summary"], indent=2))
    else:
        s = result["summary"]
        print(
            f"[pattern-ranking] run_id={s['run_id']} date={s['run_date']} "
            f"qualifying={s['qualifying_symbols']} shown={s['shown_rows']} "
            f"primary={s['primary_base_count']} cont_3w={s['continuation_3w_count']} "
            f"confirmed={s['confirmed_count']} watchlist={s['watchlist_count']} "
            f"follow_through={s['follow_through_total']} (stopped={s['follow_through_stopped']}) "
            f"publish={s['publish']}"
        )
        print("  --- Section 1: Today's Fresh Setups ---")
        for row in result["top_rows"][:15]:
            print(
                f"  {row['Rank']:2d}. {row['Symbol']:12s} {row['Stage']:10s} {row['Tier']:15s} "
                f"{row['Pattern']:18s} {row['State']:9s} base={row['Base Wks']:4.1f}w score={row['Score']:5.1f}"
            )
        if result["follow_through_rows"]:
            print(f"  --- Section 2: Active Follow-Through (prior {s['follow_through_sessions']} sessions) ---")
            for row in result["follow_through_rows"][:20]:
                chg = f"{row['Chg %']:+.2f}%" if row['Chg %'] != "" else "n/a"
                bo = f"{row['vs BO %']:+.2f}%" if row['vs BO %'] != "" else "n/a"
                print(
                    f"  {row['#']:2d}. {row['Symbol']:12s} {row['Pattern']:16s} {row['First Seen']} "
                    f"d={row['Days']:2d} chg={chg:>7s} bo={bo:>7s} {row['Status']}"
                )
    return 0


if __name__ == "__main__":
    sys.exit(main())
