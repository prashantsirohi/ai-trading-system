"""Deterministic M2 outcome maturation and separated secondary diagnostics (AI-3)."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import math
from pathlib import Path
import re
from statistics import mean, median
from typing import Any, Iterable, Mapping

import duckdb
import numpy as np
import pandas as pd

from ai_trading_system.domains.strategy_agent.spec import canonical_json
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore

M2_HORIZONS: tuple[int, ...] = (5, 10, 20)
M2_PRIMARY_HORIZON = 20
M2_SLIPPAGE_BPS = 5.0
M2_BENCHMARK_SYMBOL = "NIFTY_50"
M2_JUMP_THRESHOLD = 0.40
M2_BLOCK_LEN = 20
M2_BOOTSTRAP_DRAWS = 1000

# Frozen M2 gate minimums & thresholds (docs/development/m2_measurement_contract.md).
M2_MIN_EPISODES = 120
M2_MIN_ANCHOR_SESSIONS = 60
M2_MIN_COHORT_MATURED = 20
M2_MIN_REGIMES = 2
M2_MIN_IMPROVEMENT_PP = 2.0
M2_MAX_MAE_WORSENING_PP = 1.5
M2_MAX_COVERAGE_DROP_PP = 5.0
M2_STOPPING_ANCHOR_SESSIONS = 120

DIAGNOSTIC_LIQUID_UNIVERSE_SIZE = 1000
_TERMINAL_M2_STATES = frozenset({"MATURED", "PARTIAL_MATURED"})
_USABLE_M2_STATES = frozenset({"MATURED"})


def _to_date(value: Any) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value.date()
    return date.fromisoformat(str(value)[:10])


def _finite_pos(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if (math.isfinite(num) and num > 0.0) else None


def _valid_ohlc(bar: Mapping[str, Any]) -> bool:
    o = _finite_pos(bar.get("open"))
    h = _finite_pos(bar.get("high"))
    low = _finite_pos(bar.get("low"))
    c = _finite_pos(bar.get("close"))
    if o is None or h is None or low is None or c is None:
        return False
    return low <= min(o, c) and max(o, c) <= h


def _return_pct(end_price: float | None, start_price: float | None) -> float | None:
    if end_price is None or start_price is None or start_price <= 0:
        return None
    return round((end_price / start_price - 1.0) * 100.0, 6)


def parse_invalidation_price(text: str | None) -> float | None:
    """Extract an explicit price level from invalidation text, ignoring MA labels/percents."""
    if not text:
        return None
    cleaned = re.sub(r"\b\d+(?:\.\d+)?(?:\s*(?:DMA|WMA|EMA|SMA)\b|\s*%)", " ", str(text), flags=re.I)
    cleaned = re.sub(r"\b\d+\s*[- ]?(?:day|week|session)s?\b", " ", cleaned, flags=re.I)
    matches = re.findall(r"\b(\d+(?:\.\d+)?)\b", cleaned)
    for raw in matches:
        try:
            val = float(raw)
        except ValueError:
            continue
        if math.isfinite(val) and val > 0:
            return val
    return None


def _has_unverified_jump(
    ordered_bars: list[Mapping[str, Any]],
    required_dates: set[date],
    jump_threshold: float = M2_JUMP_THRESHOLD,
) -> bool:
    for idx in range(1, len(ordered_bars)):
        cur_date = _to_date(ordered_bars[idx]["session_date"])
        if cur_date not in required_dates:
            continue
        prev_c = _finite_pos(ordered_bars[idx - 1].get("close"))
        cur_c = _finite_pos(ordered_bars[idx].get("close"))
        if prev_c is not None and cur_c is not None:
            if abs(cur_c / prev_c - 1.0) > jump_threshold:
                return True
    return False


def _index_return(
    index_bars: list[Mapping[str, Any]],
    anchor_session: date,
    target_session: date,
) -> float | None:
    by_day: dict[date, list[Mapping[str, Any]]] = defaultdict(list)
    for row in index_bars:
        by_day[_to_date(row["session_date"])].append(row)
    a_rows = by_day.get(anchor_session, [])
    t_rows = by_day.get(target_session, [])
    if len(a_rows) != 1 or len(t_rows) != 1:
        return None
    a_open = _finite_pos(a_rows[0].get("open"))
    t_close = _finite_pos(t_rows[0].get("close"))
    return _return_pct(t_close, a_open)


def compute_m2_outcome_for_decision(
    decision_session: str | date,
    horizon: int,
    *,
    stock_bars: list[Mapping[str, Any]],
    index_bars: list[Mapping[str, Any]],
    calendar: list[date],
    invalidation_price: float | None = None,
) -> dict[str, Any]:
    """Compute one M2 next-open+5bps outcome with exact convergence-v2 parity."""
    dec_date = _to_date(decision_session)
    base: dict[str, Any] = {
        "horizon": int(horizon),
        "entry_anchor_date": None,
        "entry_price": None,
        "terminal_date": None,
        "raw_return_pct": None,
        "nifty_excess_pct": None,
        "mfe_pct": None,
        "mae_pct": None,
        "invalidation_touched": None,
        "status": "PENDING",
    }

    future_cal = [d for d in calendar if d > dec_date]
    if not future_cal:
        return base

    anchor_session = future_cal[0]
    base["entry_anchor_date"] = anchor_session.isoformat()

    by_day: dict[date, list[Mapping[str, Any]]] = defaultdict(list)
    for bar in stock_bars:
        by_day[_to_date(bar["session_date"])].append(bar)

    anchor_rows = by_day.get(anchor_session, [])
    if len(anchor_rows) != 1 or not _valid_ohlc(anchor_rows[0]):
        return {**base, "status": "INSUFFICIENT_PRICE_DATA"}

    anchor_open = _finite_pos(anchor_rows[0].get("open"))
    if anchor_open is None:
        return {**base, "status": "INSUFFICIENT_PRICE_DATA"}
    entry_price = round(anchor_open * (1.0 + M2_SLIPPAGE_BPS / 10000.0), 6)
    base["entry_price"] = entry_price

    expected = [d for d in future_cal if d > anchor_session][: int(horizon)]
    if len(expected) < int(horizon):
        # Check whether already-elapsed required bars already failed OHLC validity.
        for day in [anchor_session, *expected]:
            rows = by_day.get(day, [])
            if len(rows) != 1 or not _valid_ohlc(rows[0]):
                return {**base, "status": "INSUFFICIENT_PRICE_DATA"}
        return base

    required = [anchor_session, *expected]
    for day in required:
        rows = by_day.get(day, [])
        if len(rows) != 1 or not _valid_ohlc(rows[0]):
            return {
                **base,
                "terminal_date": expected[-1].isoformat(),
                "status": "INSUFFICIENT_PRICE_DATA",
            }

    ordered_stock = sorted(
        (by_day[d][0] for d in sorted(by_day) if len(by_day[d]) == 1),
        key=lambda r: _to_date(r["session_date"]),
    )
    if _has_unverified_jump(ordered_stock, set(expected)):
        return {
            **base,
            "terminal_date": expected[-1].isoformat(),
            "status": "JUMP_EXCLUDED",
        }

    risk_bars = [by_day[day][0] for day in required]
    target_session = expected[-1]
    target_close = _finite_pos(by_day[target_session][0].get("close"))
    raw_ret = _return_pct(target_close, entry_price)
    if raw_ret is None:
        return {
            **base,
            "terminal_date": target_session.isoformat(),
            "status": "INSUFFICIENT_PRICE_DATA",
        }

    highs = [_finite_pos(b.get("high")) for b in risk_bars]
    lows = [_finite_pos(b.get("low")) for b in risk_bars]
    valid_highs = [h for h in highs if h is not None]
    valid_lows = [low for low in lows if low is not None]
    mfe_pct = _return_pct(max(valid_highs), entry_price) if valid_highs else None
    mae_pct = _return_pct(min(valid_lows), entry_price) if valid_lows else None

    bench_ret = _index_return(index_bars, anchor_session, target_session)
    nifty_excess = (
        round(raw_ret - bench_ret, 6) if bench_ret is not None else None
    )
    inv_touched = (
        (min(valid_lows) <= float(invalidation_price))
        if (invalidation_price is not None and valid_lows)
        else None
    )

    return {
        "horizon": int(horizon),
        "entry_anchor_date": anchor_session.isoformat(),
        "entry_price": entry_price,
        "terminal_date": target_session.isoformat(),
        "raw_return_pct": raw_ret,
        "nifty_excess_pct": nifty_excess,
        "mfe_pct": mfe_pct,
        "mae_pct": mae_pct,
        "invalidation_touched": inv_touched,
        "status": "MATURED" if bench_ret is not None else "PARTIAL_MATURED",
    }


def deduplicate_independent_episodes(
    rows: Iterable[Mapping[str, Any]],
    *,
    window_sessions: int = M2_BLOCK_LEN,
) -> list[dict[str, Any]]:
    """Keep first qualifying observation per listing/version/source within window_sessions."""
    ordered = sorted(
        (dict(r) for r in rows),
        key=lambda r: (
            str(r.get("entry_anchor_date") or r.get("session") or ""),
            str(r.get("exchange") or ""),
            str(r.get("symbol") or ""),
            str(r.get("decision_id") or ""),
        ),
    )
    last_seen: dict[tuple[str, str, str, str, str], date] = {}
    kept: list[dict[str, Any]] = []
    for row in ordered:
        anchor_raw = row.get("entry_anchor_date") or row.get("session")
        if not anchor_raw:
            continue
        anchor_day = _to_date(anchor_raw)
        key = (
            str(row.get("exchange") or ""),
            str(row.get("symbol") or ""),
            str(row.get("agent_version") or ""),
            str(row.get("selection_source") or ""),
            str(row.get("action") or ""),
        )
        prev = last_seen.get(key)
        # Approximate trading-session window safely using >= ~1.4x calendar spacing when calendar absent.
        if prev is not None and (anchor_day - prev).days < int(window_sessions):
            continue
        last_seen[key] = anchor_day
        kept.append(row)
    return kept


def moving_block_bootstrap_diff_ci(
    cohort_a: list[Mapping[str, Any]],
    cohort_b: list[Mapping[str, Any]],
    *,
    block_len: int = M2_BLOCK_LEN,
    draws: int = M2_BOOTSTRAP_DRAWS,
    seed: int = 0,
) -> tuple[float | None, float | None]:
    """95% moving-block bootstrap CI for mean(A.nifty_excess_pct) - mean(B.nifty_excess_pct)."""
    by_session_a: dict[str, list[float]] = defaultdict(list)
    by_session_b: dict[str, list[float]] = defaultdict(list)
    for row in cohort_a:
        val = row.get("nifty_excess_pct")
        anchor = row.get("entry_anchor_date")
        if anchor and val is not None and math.isfinite(float(val)):
            by_session_a[str(anchor)].append(float(val))
    for row in cohort_b:
        val = row.get("nifty_excess_pct")
        anchor = row.get("entry_anchor_date")
        if anchor and val is not None and math.isfinite(float(val)):
            by_session_b[str(anchor)].append(float(val))

    sessions = sorted(set(by_session_a) | set(by_session_b))
    n = len(sessions)
    if n < 3 or not by_session_a or not by_session_b:
        return None, None

    eff_block = max(1, min(int(block_len), n))
    num_blocks = math.ceil(n / eff_block)
    max_start = max(1, n - eff_block + 1)
    rng = np.random.default_rng(seed)

    diffs: list[float] = []
    for _ in range(int(draws)):
        starts = rng.integers(0, max_start, size=num_blocks)
        sampled_sessions: list[str] = []
        for s in starts:
            sampled_sessions.extend(sessions[int(s) : int(s) + eff_block])
        sampled_sessions = sampled_sessions[:n]
        vals_a = [v for sess in sampled_sessions for v in by_session_a.get(sess, ())]
        vals_b = [v for sess in sampled_sessions for v in by_session_b.get(sess, ())]
        if not vals_a or not vals_b:
            continue
        diffs.append(float(np.mean(vals_a) - np.mean(vals_b)))

    if len(diffs) < 20:
        return None, None
    return (
        round(float(np.percentile(diffs, 2.5)), 4),
        round(float(np.percentile(diffs, 97.5)), 4),
    )


def evaluate_m2_evidence_gate(
    cohort_rows_20d: list[Mapping[str, Any]],
    control_rows_20d: list[Mapping[str, Any]],
) -> dict[str, Any]:
    """Evaluate frozen M2 promotion minimums, improvement, guardrails, and stopping rule."""
    indep_a = deduplicate_independent_episodes(cohort_rows_20d)
    indep_b = deduplicate_independent_episodes(control_rows_20d)

    matured_a = [
        r for r in indep_a
        if str(r.get("status")) == "MATURED" and r.get("nifty_excess_pct") is not None
    ]
    matured_b = [
        r for r in indep_b
        if str(r.get("status")) == "MATURED" and r.get("nifty_excess_pct") is not None
    ]

    anchor_sessions_a = sorted(
        {str(r["entry_anchor_date"]) for r in cohort_rows_20d if r.get("entry_anchor_date")}
    )
    anchor_sessions_all = sorted(
        {
            str(r["entry_anchor_date"])
            for r in (*cohort_rows_20d, *control_rows_20d)
            if r.get("entry_anchor_date")
        }
    )
    regimes = sorted(
        {
            str(r.get("market_regime") or "").lower()
            for r in matured_a
            if str(r.get("market_regime") or "").strip() not in {"", "unknown"}
        }
    )

    cov_a = (len(matured_a) / len(indep_a) * 100.0) if indep_a else 0.0
    cov_b = (len(matured_b) / len(indep_b) * 100.0) if indep_b else 0.0
    cov_drop_pp = round(cov_b - cov_a, 4)

    minimums = {
        "episodes_a": len(indep_a),
        "anchor_sessions": len(anchor_sessions_all),
        "matured_a": len(matured_a),
        "matured_b": len(matured_b),
        "regimes": regimes,
        "episodes_met": len(indep_a) >= M2_MIN_EPISODES,
        "anchor_sessions_met": len(anchor_sessions_all) >= M2_MIN_ANCHOR_SESSIONS,
        "matured_a_met": len(matured_a) >= M2_MIN_COHORT_MATURED,
        "matured_b_met": len(matured_b) >= M2_MIN_COHORT_MATURED,
        "regimes_met": len(regimes) >= M2_MIN_REGIMES,
    }
    minimums_ok = all(
        (
            minimums["episodes_met"],
            minimums["anchor_sessions_met"],
            minimums["matured_a_met"],
            minimums["matured_b_met"],
            minimums["regimes_met"],
        )
    )

    mean_a = round(mean(float(r["nifty_excess_pct"]) for r in matured_a), 4) if matured_a else None
    mean_b = round(mean(float(r["nifty_excess_pct"]) for r in matured_b), 4) if matured_b else None
    diff_pp = (
        round(mean_a - mean_b, 4) if (mean_a is not None and mean_b is not None) else None
    )
    ci_low, ci_high = moving_block_bootstrap_diff_ci(matured_a, matured_b)

    maes_a = [float(r["mae_pct"]) for r in matured_a if r.get("mae_pct") is not None]
    maes_b = [float(r["mae_pct"]) for r in matured_b if r.get("mae_pct") is not None]
    med_mae_a = round(median(maes_a), 4) if maes_a else None
    med_mae_b = round(median(maes_b), 4) if maes_b else None
    # MAE is negative (e.g. -6% vs -4% means 2pp worse).
    mae_worsening_pp = (
        round(med_mae_b - med_mae_a, 4)
        if (med_mae_a is not None and med_mae_b is not None)
        else None
    )

    improvement_ok = (
        diff_pp is not None
        and diff_pp >= M2_MIN_IMPROVEMENT_PP
        and ci_low is not None
        and ci_low > 0.0
    )
    mae_ok = mae_worsening_pp is not None and mae_worsening_pp <= M2_MAX_MAE_WORSENING_PP
    cov_ok = cov_drop_pp <= M2_MAX_COVERAGE_DROP_PP

    if not minimums_ok:
        if len(anchor_sessions_a) >= M2_STOPPING_ANCHOR_SESSIONS:
            status = "STOP_INSUFFICIENT_EVIDENCE"
        else:
            status = "INSUFFICIENT_EVIDENCE"
        passed_all = False
    elif improvement_ok and mae_ok and cov_ok:
        status = "PROMOTION_ELIGIBLE"
        passed_all = True
    else:
        status = "BELOW_THRESHOLD_OR_GUARDRAIL"
        passed_all = False

    return {
        "evidence_status": status,
        "passed_all": passed_all,
        "minimums": minimums,
        "metrics": {
            "mean_nifty_excess_a_pct": mean_a,
            "mean_nifty_excess_b_pct": mean_b,
            "improvement_pp": diff_pp,
            "ci_95_low_pp": ci_low,
            "ci_95_high_pp": ci_high,
            "median_mae_a_pct": med_mae_a,
            "median_mae_b_pct": med_mae_b,
            "mae_worsening_pp": mae_worsening_pp,
            "coverage_a_pct": round(cov_a, 2),
            "coverage_b_pct": round(cov_b, 2),
            "coverage_drop_pp": cov_drop_pp,
        },
        "checks": {
            "minimums_ok": minimums_ok,
            "improvement_ok": improvement_ok,
            "mae_guardrail_ok": mae_ok,
            "coverage_guardrail_ok": cov_ok,
        },
    }


def _load_market_history_for_maturation(
    ohlcv_db_path: Path | None,
    *,
    as_of_session: str,
    symbols: list[str],
    min_session: date,
) -> tuple[
    dict[tuple[str, str], list[dict[str, Any]]],
    list[dict[str, Any]],
    list[date],
    pd.DataFrame,
]:
    if ohlcv_db_path is None or not ohlcv_db_path.is_file():
        return {}, [], [], pd.DataFrame()

    as_of_date = _to_date(as_of_session)
    warmup_start = min_session - timedelta(days=45)
    conn = duckdb.connect(str(ohlcv_db_path), read_only=True)
    try:
        tables = {
            str(r[0])
            for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
            ).fetchall()
        }
        if "_catalog" not in tables or "_index_catalog" not in tables:
            return {}, [], [], pd.DataFrame()

        cols = {
            str(r[0])
            for r in conn.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'main' AND table_name = '_catalog'"
            ).fetchall()
        }
        use_adj = {"adjusted_open", "adjusted_high", "adjusted_low", "adjusted_close"} <= cols
        o_expr = "COALESCE(adjusted_open, open)" if use_adj else "open"
        h_expr = "COALESCE(adjusted_high, high)" if use_adj else "high"
        l_expr = "COALESCE(adjusted_low, low)" if use_adj else "low"
        c_expr = "COALESCE(adjusted_close, close)" if use_adj else "close"
        bench_filter = "AND COALESCE(is_benchmark, FALSE) = FALSE" if "is_benchmark" in cols else ""

        index_cur = conn.execute(
            """
            SELECT index_code, CAST(date AS DATE) AS session_date, open, high, low, close
            FROM _index_catalog
            WHERE index_code = ?
              AND CAST(date AS DATE) >= CAST(? AS DATE)
              AND CAST(date AS DATE) <= CAST(? AS DATE)
            ORDER BY session_date
            """,
            [M2_BENCHMARK_SYMBOL, min_session.isoformat(), as_of_date.isoformat()],
        )
        idx_names = [c[0] for c in index_cur.description]
        index_bars = [dict(zip(idx_names, r, strict=True)) for r in index_cur.fetchall()]
        calendar = sorted({_to_date(r["session_date"]) for r in index_bars})

        prices: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        if symbols:
            sym_marks = ", ".join("?" for _ in symbols)
            stock_cur = conn.execute(
                f"""
                SELECT UPPER(exchange) AS exchange, UPPER(symbol_id) AS symbol_id,
                       CAST(timestamp AS DATE) AS session_date,
                       {o_expr} AS open, {h_expr} AS high, {l_expr} AS low, {c_expr} AS close
                FROM _catalog
                WHERE UPPER(symbol_id) IN ({sym_marks})
                  AND CAST(timestamp AS DATE) >= CAST(? AS DATE)
                  AND CAST(timestamp AS DATE) <= CAST(? AS DATE)
                  {bench_filter}
                ORDER BY exchange, symbol_id, session_date
                """,
                [*symbols, warmup_start.isoformat(), as_of_date.isoformat()],
            )
            st_names = [c[0] for c in stock_cur.description]
            for raw in stock_cur.fetchall():
                rec = dict(zip(st_names, raw, strict=True))
                prices[(str(rec["exchange"]), str(rec["symbol_id"]))].append(rec)

        # Separate universe close-to-close bars for secondary diagnostic scoreboard.
        diag_frame = conn.execute(
            f"""
            SELECT UPPER(symbol_id) AS symbol_id,
                   CAST(timestamp AS DATE) AS d,
                   {c_expr} AS adjusted_close,
                   close,
                   volume
            FROM _catalog
            WHERE UPPER(exchange) = 'NSE'
              AND CAST(timestamp AS DATE) >= CAST(? AS DATE)
              AND CAST(timestamp AS DATE) <= CAST(? AS DATE)
              {bench_filter}
              AND {c_expr} > 0
            """,
            [warmup_start.isoformat(), as_of_date.isoformat()],
        ).df()
        if not diag_frame.empty:
            diag_frame["d"] = pd.to_datetime(diag_frame["d"])
    finally:
        conn.close()

    return prices, index_bars, calendar, diag_frame


def _compute_secondary_diagnostics(
    decisions: list[dict[str, Any]],
    diag_bars: pd.DataFrame,
) -> list[dict[str, Any]]:
    """Compute secondary decision-close / liquid-universe-median diagnostics (never mixed with M2)."""
    if diag_bars.empty or not decisions:
        return []
    b = diag_bars.sort_values(["symbol_id", "d"]).copy()
    g = b.groupby("symbol_id", sort=False)
    b["turnover20"] = g.apply(
        lambda x: (x["close"] * x["volume"]).rolling(20, min_periods=20).mean(),
        include_groups=False,
    ).reset_index(level=0, drop=True)
    b["jump"] = (g["adjusted_close"].pct_change().abs() > M2_JUMP_THRESHOLD).astype(int)
    b["jump_cum"] = b.groupby("symbol_id", sort=False)["jump"].cumsum()
    b["liquid"] = (
        b.groupby("d")["turnover20"].rank(ascending=False, method="first")
        <= DIAGNOSTIC_LIQUID_UNIVERSE_SIZE
    )

    pieces = []
    for h in M2_HORIZONS:
        gh = b.groupby("symbol_id", sort=False)
        fwd = gh["adjusted_close"].shift(-h)
        piece = b[["symbol_id", "d", "adjusted_close", "liquid"]].copy()
        piece["horizon"] = h
        piece["raw_return_pct"] = (fwd / b["adjusted_close"] - 1.0) * 100.0
        piece["jump_excluded"] = (gh["jump_cum"].shift(-h) - b["jump_cum"]) > 0
        pieces.append(piece)

    panel = pd.concat(pieces, ignore_index=True)
    clean = panel[panel["liquid"] & ~panel["jump_excluded"] & panel["raw_return_pct"].notna()]
    baseline = clean.groupby(["d", "horizon"])["raw_return_pct"].median().rename("universe_median_pct")
    panel = panel.join(baseline, on=["d", "horizon"])
    lookup = {
        (str(row["symbol_id"]).upper(), row["d"].strftime("%Y-%m-%d"), int(row["horizon"])): row
        for row in panel.to_dict("records")
    }

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    diag_rows: list[dict[str, Any]] = []
    for dec in decisions:
        if dec.get("exchange") != "NSE" or dec.get("decision_kind") == "POSITION_ACTION":
            continue
        sym = str(dec["symbol"]).upper()
        sess = str(dec["session"])[:10]
        for h in M2_HORIZONS:
            match = lookup.get((sym, sess, h))
            if match is None:
                diag_rows.append(
                    {
                        "decision_id": dec["decision_id"],
                        "horizon": h,
                        "decision_close_date": sess,
                        "decision_close_price": None,
                        "terminal_date": None,
                        "raw_return_pct": None,
                        "universe_median_pct": None,
                        "universe_excess_pct": None,
                        "status": "PENDING",
                        "evaluated_at": now,
                    }
                )
                continue
            if bool(match.get("jump_excluded")):
                diag_rows.append(
                    {
                        "decision_id": dec["decision_id"],
                        "horizon": h,
                        "decision_close_date": sess,
                        "decision_close_price": float(match["adjusted_close"]),
                        "terminal_date": None,
                        "raw_return_pct": None,
                        "universe_median_pct": None,
                        "universe_excess_pct": None,
                        "status": "JUMP_EXCLUDED",
                        "evaluated_at": now,
                    }
                )
                continue
            raw_ret = match.get("raw_return_pct")
            u_med = match.get("universe_median_pct")
            if raw_ret is None or not math.isfinite(float(raw_ret)):
                status = "PENDING"
                raw_val, med_val, ex_val = None, None, None
            else:
                raw_val = round(float(raw_ret), 6)
                med_val = round(float(u_med), 6) if (u_med is not None and math.isfinite(float(u_med))) else None
                ex_val = round(raw_val - med_val, 6) if med_val is not None else None
                status = "MATURED"
            diag_rows.append(
                {
                    "decision_id": dec["decision_id"],
                    "horizon": h,
                    "decision_close_date": sess,
                    "decision_close_price": float(match["adjusted_close"]),
                    "terminal_date": None,
                    "raw_return_pct": raw_val,
                    "universe_median_pct": med_val,
                    "universe_excess_pct": ex_val,
                    "status": status,
                    "evaluated_at": now,
                }
            )
    return diag_rows


def _summarize_cohort_outcomes(rows: list[dict[str, Any]]) -> dict[str, Any]:
    by_group: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        src = str(row.get("selection_source") or "UNKNOWN")
        h = int(row["horizon"])
        by_group[(src, h)].append(row)

    summary: list[dict[str, Any]] = []
    for (src, h) in sorted(by_group):
        grp = by_group[(src, h)]
        indep = deduplicate_independent_episodes(grp)
        matured = [r for r in indep if str(r.get("status")) in _TERMINAL_M2_STATES]
        full = [r for r in matured if str(r.get("status")) in _USABLE_M2_STATES and r.get("nifty_excess_pct") is not None]
        raw_rets = [float(r["raw_return_pct"]) for r in matured if r.get("raw_return_pct") is not None]
        ex_rets = [float(r["nifty_excess_pct"]) for r in full]
        maes = [float(r["mae_pct"]) for r in matured if r.get("mae_pct") is not None]
        mfes = [float(r["mfe_pct"]) for r in matured if r.get("mfe_pct") is not None]
        summary.append(
            {
                "selection_source": src,
                "horizon": h,
                "raw_rows": len(grp),
                "independent_episodes": len(indep),
                "matured_count": len(matured),
                "nifty_matured_count": len(full),
                "pending_count": sum(1 for r in indep if r.get("status") == "PENDING"),
                "jump_excluded_count": sum(1 for r in indep if r.get("status") == "JUMP_EXCLUDED"),
                "insufficient_data_count": sum(1 for r in indep if r.get("status") == "INSUFFICIENT_PRICE_DATA"),
                "mean_raw_return_pct": round(mean(raw_rets), 4) if raw_rets else None,
                "mean_nifty_excess_pct": round(mean(ex_rets), 4) if ex_rets else None,
                "median_nifty_excess_pct": round(median(ex_rets), 4) if ex_rets else None,
                "beat_nifty_pct": round(sum(1 for x in ex_rets if x > 0) / len(ex_rets) * 100.0, 2) if ex_rets else None,
                "median_mfe_pct": round(median(mfes), 4) if mfes else None,
                "median_mae_pct": round(median(maes), 4) if maes else None,
            }
        )
    return {"cohorts": summary}


def _summarize_diagnostics(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_group: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_group[(str(row.get("selection_source") or "UNKNOWN"), int(row["horizon"]))].append(row)
    out = []
    for (src, h) in sorted(by_group):
        grp = by_group[(src, h)]
        matured = [r for r in grp if r.get("status") == "MATURED" and r.get("universe_excess_pct") is not None]
        ex = [float(r["universe_excess_pct"]) for r in matured]
        out.append(
            {
                "selection_source": src,
                "horizon": h,
                "rows": len(grp),
                "matured": len(matured),
                "pending": sum(1 for r in grp if r.get("status") == "PENDING"),
                "jump_excluded": sum(1 for r in grp if r.get("status") == "JUMP_EXCLUDED"),
                "median_universe_excess_pct": round(median(ex), 4) if ex else None,
                "beat_universe_pct": round(sum(1 for v in ex if v > 0) / len(ex) * 100.0, 2) if ex else None,
            }
        )
    return out


def _extract_highlights(m2_rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    usable = [
        r for r in m2_rows
        if int(r["horizon"]) == M2_PRIMARY_HORIZON
        and r.get("status") == "MATURED"
        and r.get("nifty_excess_pct") is not None
    ]
    ai_picks = [r for r in usable if r.get("selection_source") == "AI_RECOMMENDED"]
    cf_rows = [r for r in usable if r.get("selection_source") == "CODE_COUNTERFACTUAL"]

    def _slim(r: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "session": r.get("session"),
            "exchange": r.get("exchange"),
            "symbol": r.get("symbol"),
            "action": r.get("action"),
            "lane_confluence": r.get("lane_confluence"),
            "raw_return_pct": r.get("raw_return_pct"),
            "nifty_excess_pct": r.get("nifty_excess_pct"),
            "mfe_pct": r.get("mfe_pct"),
            "mae_pct": r.get("mae_pct"),
        }

    top_winners = [_slim(r) for r in sorted(ai_picks, key=lambda x: float(x["nifty_excess_pct"]), reverse=True)[:5]]
    top_losers = [_slim(r) for r in sorted(ai_picks, key=lambda x: float(x["nifty_excess_pct"]))[:5]]
    top_missed = [_slim(r) for r in sorted(cf_rows, key=lambda x: float(x["nifty_excess_pct"]), reverse=True)[:5]]
    return {
        "top_winners_20d": top_winners,
        "top_losers_20d": top_losers,
        "top_missed_winners_20d": top_missed,
    }


def mature_outcomes(
    *,
    store: AgentStrategyStore,
    ohlcv_db_path: Path | None,
    as_of_session: str,
    strategy_hash: str | None = None,
    persist: bool = True,
) -> dict[str, Any]:
    """Mature M2 and secondary diagnostic outcomes as of ``as_of_session`` and build scoreboard."""
    decisions = store.list_decisions_for_maturation(
        as_of_session=as_of_session,
        strategy_hash=strategy_hash,
    )
    trackable = [
        d for d in decisions
        if d.get("decision_kind") in {"RECOMMENDATION", "COUNTERFACTUAL", "QUEUE_CONTROL"}
    ]
    if not trackable:
        empty_gate = evaluate_m2_evidence_gate([], [])
        scoreboard = {
            "as_of_session": as_of_session,
            "strategy_hash": strategy_hash,
            "m2_primary": {"cohorts": []},
            "m2_gate": empty_gate,
            "secondary_diagnostics": {
                "label": "DIAGNOSTIC_ONLY_NOT_FOR_M2_ACCEPTANCE",
                "cohorts": [],
            },
            "highlights": {
                "top_winners_20d": [],
                "top_losers_20d": [],
                "top_missed_winners_20d": [],
            },
            "decisions_evaluated": 0,
            "m2_rows_written": 0,
            "diagnostic_rows_written": 0,
        }
        scoreboard["scoreboard_hash"] = sha256(canonical_json(scoreboard).encode("utf-8")).hexdigest()
        return scoreboard

    symbols = sorted({str(d["symbol"]).upper() for d in trackable})
    min_session = min(_to_date(d["session"]) for d in trackable)
    prices, index_bars, calendar, diag_bars = _load_market_history_for_maturation(
        ohlcv_db_path,
        as_of_session=as_of_session,
        symbols=symbols,
        min_session=min_session,
    )

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    m2_updates: list[dict[str, Any]] = []
    computed_m2_joined: list[dict[str, Any]] = []
    for dec in trackable:
        key = (str(dec["exchange"]).upper(), str(dec["symbol"]).upper())
        stock_bars = prices.get(key, [])
        inv_price = parse_invalidation_price(dec.get("invalidation_text"))
        for h in M2_HORIZONS:
            res = compute_m2_outcome_for_decision(
                dec["session"],
                h,
                stock_bars=stock_bars,
                index_bars=index_bars,
                calendar=calendar,
                invalidation_price=inv_price,
            )
            row = {"decision_id": dec["decision_id"], **res, "evaluated_at": now}
            m2_updates.append(row)
            computed_m2_joined.append({**dec, **row})

    diag_updates = _compute_secondary_diagnostics(trackable, diag_bars)
    m2_written = 0
    diag_written = 0
    if persist:
        m2_written = store.upsert_m2_outcomes(m2_updates)
        diag_written = store.upsert_diagnostic_outcomes(diag_updates)
        persisted_m2 = store.get_m2_outcomes(strategy_hash=strategy_hash, as_of_session=as_of_session)
        persisted_diag = store.get_diagnostic_outcomes(strategy_hash=strategy_hash, as_of_session=as_of_session)
    else:
        persisted_m2 = computed_m2_joined
        dec_map = {d["decision_id"]: d for d in trackable}
        persisted_diag = [{**dec_map[r["decision_id"]], **r} for r in diag_updates if r["decision_id"] in dec_map]

    ai_20d = [
        r for r in persisted_m2
        if int(r["horizon"]) == M2_PRIMARY_HORIZON and r.get("selection_source") == "AI_RECOMMENDED"
    ]
    ctrl_20d = [
        r for r in persisted_m2
        if int(r["horizon"]) == M2_PRIMARY_HORIZON
        and r.get("selection_source") == "QUEUE_CONTROL"
        and r.get("queue_source") == "ENTRY_REVIEW"
    ]
    if not ctrl_20d:
        ctrl_20d = [
            r for r in persisted_m2
            if int(r["horizon"]) == M2_PRIMARY_HORIZON and r.get("selection_source") == "QUEUE_CONTROL"
        ]

    m2_gate = evaluate_m2_evidence_gate(ai_20d, ctrl_20d)
    scoreboard: dict[str, Any] = {
        "as_of_session": as_of_session,
        "strategy_hash": strategy_hash,
        "m2_primary": _summarize_cohort_outcomes(persisted_m2),
        "m2_gate": m2_gate,
        "secondary_diagnostics": {
            "label": "DIAGNOSTIC_ONLY_NOT_FOR_M2_ACCEPTANCE",
            "cohorts": _summarize_diagnostics(persisted_diag),
        },
        "highlights": _extract_highlights(persisted_m2),
        "decisions_evaluated": len(trackable),
        "m2_rows_written": m2_written,
        "diagnostic_rows_written": diag_written,
    }
    scoreboard["scoreboard_hash"] = sha256(canonical_json(scoreboard).encode("utf-8")).hexdigest()
    return scoreboard


__all__ = [
    "M2_BENCHMARK_SYMBOL",
    "M2_BLOCK_LEN",
    "M2_BOOTSTRAP_DRAWS",
    "M2_HORIZONS",
    "M2_JUMP_THRESHOLD",
    "M2_MAX_COVERAGE_DROP_PP",
    "M2_MAX_MAE_WORSENING_PP",
    "M2_MIN_ANCHOR_SESSIONS",
    "M2_MIN_COHORT_MATURED",
    "M2_MIN_EPISODES",
    "M2_MIN_IMPROVEMENT_PP",
    "M2_MIN_REGIMES",
    "M2_PRIMARY_HORIZON",
    "M2_SLIPPAGE_BPS",
    "M2_STOPPING_ANCHOR_SESSIONS",
    "compute_m2_outcome_for_decision",
    "deduplicate_independent_episodes",
    "evaluate_m2_evidence_gate",
    "mature_outcomes",
    "moving_block_bootstrap_diff_ci",
    "parse_invalidation_price",
]
