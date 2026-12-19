"""Parity of the set-based valuation bands query with the original pandas logic."""

from __future__ import annotations

import numpy as np
import pandas as pd
import duckdb
import pytest

from ai_trading_system.domains.features import stock_valuation_bands as new
from ai_trading_system.domains.features.valuation_schema import ensure_valuation_schema


def _reference(source: pd.DataFrame, min3: int, min5: int) -> pd.DataFrame:
    """Copy of the pre-SQL pandas implementation (windows over all history)."""

    def last_pct(values: pd.Series) -> float:
        valid = pd.to_numeric(values, errors="coerce").dropna()
        valid = valid.loc[valid.gt(0)]
        if valid.empty:
            return float("nan")
        current = pd.to_numeric(pd.Series([values.iloc[-1]]), errors="coerce").iloc[0]
        if pd.isna(current) or current <= 0:
            return float("nan")
        return float(valid.le(current).mean() * 100.0)

    frame = source.copy()
    frame["date"] = pd.to_datetime(frame["date"]).dt.date
    for column in ("pe_ttm", "ps_ttm", "pb"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
        frame.loc[~frame[column].gt(0), column] = pd.NA
    frame = frame.sort_values(["universe_id", "symbol", "date"], kind="stable").reset_index(drop=True)
    parts = []
    for _, out in frame.groupby(["universe_id", "symbol"], sort=False):
        out = out[["universe_id", "date", "symbol", "sector_name", "pe_ttm", "ps_ttm", "pb"]].copy()
        n = pd.Series(range(1, len(out) + 1), index=out.index)
        out["observations_3y"] = n.clip(upper=new.WINDOW_3Y)
        out["observations_5y"] = n.clip(upper=new.WINDOW_5Y)
        for prefix, column in {"pe": "pe_ttm", "ps": "ps_ttm", "pb": "pb"}.items():
            v = pd.to_numeric(out[column], errors="coerce")
            for y, w in (("3y", new.WINDOW_3Y), ("5y", new.WINDOW_5Y)):
                out[f"{prefix}_median_{y}"] = v.rolling(w, min_periods=1).median()
                out[f"{prefix}_pctile_{y}"] = v.rolling(w, min_periods=1).apply(last_pct, raw=False)
                out[f"{prefix}_vs_{y}_median_pct"] = new._vs_median(v, out[f"{prefix}_median_{y}"])
        scored = out.apply(
            lambda r: new._score_row(r, min_history_days_3y=min3, min_history_days_5y=min5),
            axis=1,
            result_type="expand",
        )
        out["valuation_history_score"] = scored["score"]
        out["valuation_history_bucket"] = scored["bucket"]
        out["valuation_reason"] = scored["reason"]
        parts.append(out)
    return pd.concat(parts, ignore_index=True)


def _make_source() -> pd.DataFrame:
    rng = np.random.default_rng(7)
    frames = []
    for symbol, n in (("LONG", 1400), ("MID", 800), ("SHORT", 40), ("TIES", 300)):
        dates = pd.bdate_range("2020-01-01", periods=n)
        pe = rng.uniform(5, 50, n).round(1)
        ps = rng.uniform(1, 10, n).round(1)
        pb = rng.uniform(0.5, 6, n).round(1)
        if symbol == "TIES":
            pe = np.full(n, 12.0)
            ps = np.tile([2.0, 3.0], n // 2)
        pe[::17] = np.nan
        pe[5::23] = -4.0
        ps[::29] = 0.0
        pb[3::31] = -1.0
        pb[-1] = np.nan  # current null on the last day
        frames.append(
            pd.DataFrame(
                {"universe_id": "UNIV_T", "date": dates.date, "symbol": symbol, "sector_name": "IT",
                 "pe_ttm": pe, "ps_ttm": ps, "pb": pb}
            )
        )
    return pd.concat(frames, ignore_index=True)


def _seed(path, source: pd.DataFrame) -> None:
    conn = duckdb.connect(str(path))
    try:
        ensure_valuation_schema(conn)
        conn.register("_src", source)
        conn.execute(
            """
            INSERT INTO stock_valuation_daily (universe_id, date, symbol, sector_name, pe_ttm, ps_ttm, pb)
            SELECT universe_id, date, symbol, sector_name, pe_ttm, ps_ttm, pb FROM _src
            """
        )
    finally:
        conn.close()


def _stored(path) -> pd.DataFrame:
    conn = duckdb.connect(str(path), read_only=True)
    try:
        return conn.execute("SELECT * FROM stock_valuation_bands ORDER BY symbol, date").df()
    finally:
        conn.close()


def _compare(actual: pd.DataFrame, expected: pd.DataFrame) -> None:
    actual = actual.sort_values(["symbol", "date"]).reset_index(drop=True)
    expected = expected.sort_values(["symbol", "date"]).reset_index(drop=True)
    assert len(actual) == len(expected)
    for col in new._columns():
        if col == "created_at":
            continue
        a, e = actual[col], expected[col]
        if col == "date":
            assert (pd.to_datetime(a) == pd.to_datetime(e)).all()
        elif pd.api.types.is_numeric_dtype(e) or col in {"pe_ttm", "ps_ttm", "pb"}:
            np.testing.assert_allclose(
                a.astype(float).to_numpy(), e.astype(float).to_numpy(), rtol=1e-9, atol=1e-9, equal_nan=True, err_msg=col
            )
        else:
            assert a.tolist() == e.tolist(), col


@pytest.mark.parametrize("from_date,to_date", [(None, None), ("2024-06-03", "2024-06-07"), ("2025-01-02", None)])
def test_sql_matches_reference(tmp_path, from_date, to_date) -> None:
    source = _make_source()
    db = tmp_path / "o.duckdb"
    _seed(db, source)
    result = new.refresh_stock_valuation_bands(
        ohlcv_db_path=db, universe_id="UNIV_T", from_date=from_date, to_date=to_date,
        min_history_days_3y=100, min_history_days_5y=300,
    )
    expected = _reference(source, 100, 300)
    d = pd.to_datetime(expected["date"])
    if from_date:
        expected = expected[d >= pd.Timestamp(from_date)]
    if to_date:
        expected = expected[pd.to_datetime(expected["date"]) <= pd.Timestamp(to_date)]
    assert result.status == "completed"
    assert result.rows == len(expected)
    _compare(_stored(db), expected)


def test_window_excludes_rows_after_to_date(tmp_path) -> None:
    source = _make_source()
    db = tmp_path / "o.duckdb"
    _seed(db, source)
    new.refresh_stock_valuation_bands(
        ohlcv_db_path=db, universe_id="UNIV_T", from_date="2023-03-01", to_date="2023-03-03",
        min_history_days_3y=100, min_history_days_5y=300,
    )
    cutoff = source[pd.to_datetime(source["date"]) <= pd.Timestamp("2023-03-03")]
    expected = _reference(cutoff, 100, 300)
    expected = expected[pd.to_datetime(expected["date"]) >= pd.Timestamp("2023-03-01")]
    _compare(_stored(db), expected)
