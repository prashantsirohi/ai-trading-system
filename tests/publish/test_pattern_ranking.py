"""Offline unit tests for the research-only ``06_Pattern_Ranking`` tab."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from ai_trading_system.domains.publish.channels import pattern_ranking as pr
from ai_trading_system.domains.publish.channels.google_sheets_manager import GoogleSheetsManager
from ai_trading_system.domains.publish.dashboard import _retire_operator_tabs
from test_today_workbook import FakeBook


def _make_ohlcv(db_path: Path, bars_by_symbol: dict[str, list[tuple[date, float, float, float]]]) -> None:
    conn = duckdb.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE _catalog (
                symbol_id VARCHAR,
                exchange VARCHAR,
                timestamp TIMESTAMP,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                volume BIGINT,
                validation_status VARCHAR
            )
            """
        )
        rows = []
        for sym, bars in bars_by_symbol.items():
            for d, h, l, c in bars:
                rows.append((sym, "NSE", d, c, h, l, c, 100000, "trusted_primary"))
        conn.executemany("INSERT INTO _catalog VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    finally:
        conn.close()


def _sideways_bars(end: date, count: int, pivot: float = 100.0) -> list[tuple[date, float, float, float]]:
    out = []
    cur = end
    for i in range(count):
        while cur.weekday() >= 5:
            cur -= timedelta(days=1)
        # Keep inside [0.85 * pivot, 0.99 * pivot] except breakout on latest day
        if i == 0:
            out.append((cur, pivot * 1.02, pivot * 0.98, pivot * 1.01))
        else:
            out.append((cur, pivot * 0.99, pivot * 0.88, pivot * 0.95))
        cur -= timedelta(days=1)
    return out


def _pls_row(sym: str, family: str, *, width: int = 30, state: str = "confirmed", origin: str = "fresh", ev_class: str = "evidence_supported", score: float = 65.0, pivot: float = 100.0, vol_ratio: float = 1.8) -> dict:
    return {
        "symbol_id": sym,
        "pattern_family": family,
        "pattern_state": state,
        "width_bars": width,
        "evidence_origin": origin,
        "r1a_evidence_class": ev_class,
        "pattern_priority_score": score,
        "pattern_score": score,
        "breakout_level": pivot,
        "watchlist_trigger_level": pivot,
        "invalidation_price": pivot * 0.92,
        "breakout_volume_ratio": vol_ratio,
        "volume_ratio_20": vol_ratio,
        "volume_dry_up": False,
    }


def _ws_row(sym: str, stage: str, *, conf: float = 0.7, sector: str = "IT") -> dict:
    return {"symbol_id": sym, "effective_stage": stage, "stage_confidence_score": conf, "sector_name": sector}


def test_stage_and_pattern_filtering_keeps_primary_and_3w_drops_noise() -> None:
    pls = pd.DataFrame(
        [
            _pls_row("CUP_S2", "cup_and_handle", width=40),
            _pls_row("T12_REC", "stage2_reclaim", width=20),
            _pls_row("S1_VCP", "vcp", width=30),
            _pls_row("S1_LOW_DARVAS", "darvas_box", width=15),  # excluded: S1 without late-S1 evidence for 3W
            _pls_row("S2_DARVAS", "darvas_box", width=15),      # kept: S2 + 3W continuation
            _pls_row("S2_TWT", "three_weeks_tight", width=15),  # kept: S2 + 3W continuation
            _pls_row("S4_CUP", "cup_and_handle", width=40),     # dropped: stage 4
            _pls_row("S3_VCP", "vcp", width=30),                # dropped: stage 3
            _pls_row("S2_FLAG", "flag", width=25),              # dropped: negative-evidence flag
            _pls_row("S2_HS", "head_shoulders", width=30, ev_class="suppression_only"),
            _pls_row("S2_CARRY", "flat_base", width=30, origin="carry_forward"),
            _pls_row("S2_SHORT", "flat_base", width=15),        # dropped: below flat_base 25d floor
        ]
    )
    ws = pd.DataFrame(
        [
            _ws_row("CUP_S2", "stage_2_advancing"),
            _ws_row("T12_REC", "transition_1_to_2"),
            _ws_row("S1_VCP", "stage_1_basing", conf=0.3),
            _ws_row("S1_LOW_DARVAS", "stage_1_basing", conf=0.3),
            _ws_row("S2_DARVAS", "stage_2_advancing"),
            _ws_row("S2_TWT", "stage_2_advancing"),
            _ws_row("S4_CUP", "stage_4_declining"),
            _ws_row("S3_VCP", "stage_3_topping"),
            _ws_row("S2_FLAG", "stage_2_advancing"),
            _ws_row("S2_HS", "stage_2_advancing"),
            _ws_row("S2_CARRY", "stage_2_advancing"),
            _ws_row("S2_SHORT", "stage_2_advancing"),
        ]
    )

    df, summary = pr.build_pattern_ranking(
        run_date="2026-12-21",
        pattern_lane_scan=pls,
        weekly_stage=ws,
    )
    assert set(df["Symbol"]) == {"CUP_S2", "T12_REC", "S1_VCP", "S2_DARVAS", "S2_TWT"}
    assert summary["primary_base_count"] == 3
    assert summary["continuation_3w_count"] == 2
    assert summary["late_s1_count"] == 2  # T12_REC + S1_VCP
    assert summary["s2_count"] == 3


def test_longer_ohlcv_base_scores_higher_and_plateaus_at_26_weeks(tmp_path: Path) -> None:
    db_path = tmp_path / "ohlcv.duckdb"
    end = date(2026, 12, 21)
    _make_ohlcv(
        db_path,
        {
            "SHORT_BASE": _sideways_bars(end, 26, pivot=100.0),    # 25 pre-BO bars = 5.0 wks
            "LONG_BASE": _sideways_bars(end, 131, pivot=100.0),    # 130 pre-BO bars = 26.0 wks
            "VERY_LONG": _sideways_bars(end, 221, pivot=100.0),    # 220 pre-BO bars = 44.0 wks (plateaus at 26w)
        },
    )
    pls = pd.DataFrame(
        [
            _pls_row("SHORT_BASE", "flat_base", width=25, score=60.0),
            _pls_row("LONG_BASE", "flat_base", width=25, score=60.0),
            _pls_row("VERY_LONG", "flat_base", width=25, score=60.0),
        ]
    )
    ws = pd.DataFrame([_ws_row(s, "stage_2_advancing") for s in ("SHORT_BASE", "LONG_BASE", "VERY_LONG")])

    df, _ = pr.build_pattern_ranking(
        run_date="2026-12-21",
        pattern_lane_scan=pls,
        weekly_stage=ws,
        ohlcv_db_path=db_path,
    )
    scores = dict(zip(df["Symbol"], df["Score"]))
    assert scores["LONG_BASE"] > scores["SHORT_BASE"]
    assert scores["VERY_LONG"] == scores["LONG_BASE"]


def test_deduplication_and_top_n_cap() -> None:
    rows = [_pls_row("DUP", "flat_base", width=25, score=50.0), _pls_row("DUP", "cup_and_handle", width=40, score=75.0)]
    rows += [_pls_row(f"S{i:02d}", "flat_base", width=25, score=50.0 + i) for i in range(30)]
    ws = pd.DataFrame([_ws_row(r["symbol_id"], "stage_2_advancing") for r in rows]).drop_duplicates("symbol_id")

    df, summary = pr.build_pattern_ranking(
        run_date="2026-12-21",
        pattern_lane_scan=pd.DataFrame(rows),
        weekly_stage=ws,
        top_n=25,
    )
    assert len(df) == 25
    assert summary["qualifying_symbols"] == 31
    assert df["Symbol"].nunique() == 25
    assert df.iloc[0]["Symbol"] == "DUP"
    assert df.iloc[0]["Pattern"] == "cup_and_handle"
    assert df["Rank"].tolist() == list(range(1, 26))


def test_fake_workbook_publish_and_survives_retire_tabs(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeBook()
    fake.add("00_Today", [["today"]])
    fake.add("00_Decision", [["old"]])
    monkeypatch.setenv("GOOGLE_SPREADSHEET_ID", "fake-workbook")

    def fake_init(self, *args, **kwargs):
        self.spreadsheet = fake
        self.client = object()
        self.last_error = None
        self.max_retries = 0
        self.write_interval_seconds = 0.0
        self.requests_attempted = 0
        self.rows_written = 0
        self.quota_limited = False
        self.retry_recommended_after_seconds = None
        self.last_retryable_error = None

    monkeypatch.setattr(GoogleSheetsManager, "__init__", fake_init)
    monkeypatch.setattr(GoogleSheetsManager, "open_spreadsheet", lambda self, spreadsheet_id=None: fake)

    df, summary = pr.build_pattern_ranking(
        run_date="2026-12-21",
        pattern_lane_scan=pd.DataFrame([_pls_row("ENGINERSIN", "flat_base", width=25)]),
        weekly_stage=pd.DataFrame([_ws_row("ENGINERSIN", "stage_2_advancing")]),
    )
    meta = pr.publish_pattern_ranking(df, summary, run_id="shadow-2026-12-21-193036")
    assert meta["sheet"] == "06_Pattern_Ranking"
    assert meta["ranked_rows"] == 1
    assert fake.deleted == []
    grid = fake.worksheet("06_Pattern_Ranking").values
    assert "RESEARCH ONLY" in grid[0][0]
    assert grid[3][0].startswith("1. TODAY'S FRESH SETUPS")
    assert grid[4] == pr.HEADERS
    assert grid[5][1] == "ENGINERSIN"
    assert any(str(r[0]).startswith("2. ACTIVE FOLLOW-THROUGH") for r in grid)

    # Core's retire_operator_tabs must NOT hide 06_Pattern_Ranking
    manager = GoogleSheetsManager()
    _retire_operator_tabs(manager)
    assert not fake.worksheet("06_Pattern_Ranking").hidden
    assert fake.worksheet("00_Decision").hidden


def test_tightened_base_floor_min_score_and_rs_penalties(tmp_path: Path) -> None:
    db_path = tmp_path / "ohlcv.duckdb"
    end = date(2026, 12, 22)
    bars = _sideways_bars(end, 40, pivot=100.0)
    # Inject a 30% pullback at bar 10 (low=70.0 < 0.78*100)
    bars[10] = (bars[10][0], 85.0, 70.0, 75.0)
    _make_ohlcv(db_path, {"DEEP_PB": bars})
    base_days = pr.compute_base_days_from_ohlcv(
        db_path, symbols=["DEEP_PB"], run_date="2026-12-22", pivots={"DEEP_PB": 100.0}
    )
    # Only bars 1..9 count (bar 0 skipped as breakout > 100, bar 10 breaches 0.78 floor)
    assert base_days["DEEP_PB"] == 9

    pls = pd.DataFrame(
        [
            _pls_row("LOW_SCORE", "vcp", width=40, score=40.8),          # dropped: < 45
            _pls_row("RISING_RS", "flat_base", width=25, score=60.0),    # +4 RS bonus
            _pls_row("FADING_RS", "flat_base", width=25, score=60.0),    # -6 RS penalty
            _pls_row("CHOPPY_BO", "flat_base", width=25, score=60.0),    # -6 RS - 3 failed BO
        ]
    )
    ws = pd.DataFrame(
        [
            {**_ws_row("LOW_SCORE", "stage_2_advancing"), "weekly_rs_slope": 2.0, "relative_strength_improving": True, "failed_breakout_count": 0},
            {**_ws_row("RISING_RS", "stage_2_advancing"), "weekly_rs_slope": 5.0, "relative_strength_improving": True, "failed_breakout_count": 0},
            {**_ws_row("FADING_RS", "stage_2_advancing"), "weekly_rs_slope": -1.5, "relative_strength_improving": False, "failed_breakout_count": 0},
            {**_ws_row("CHOPPY_BO", "stage_2_advancing"), "weekly_rs_slope": -1.5, "relative_strength_improving": False, "failed_breakout_count": 2},
        ]
    )
    df, _ = pr.build_pattern_ranking(run_date="2026-12-22", pattern_lane_scan=pls, weekly_stage=ws)
    assert "LOW_SCORE" not in set(df["Symbol"])
    scores = dict(zip(df["Symbol"], df["Score"]))
    assert scores["RISING_RS"] - scores["FADING_RS"] == pytest.approx(10.0)
    assert scores["FADING_RS"] - scores["CHOPPY_BO"] == pytest.approx(3.0)


def test_load_recent_pattern_picks_and_build_follow_through(tmp_path: Path) -> None:
    runs_dir = tmp_path / "pipeline_runs"
    for rid, rdate, rows in [
        (
            "shadow-2026-12-21-190000",
            "2026-12-21",
            [
                {"Symbol": "EXT", "Sector": "IT", "Stage": "S2", "Pattern": "vcp", "State": "confirmed", "Close": 100.0, "Breakout": 100.0, "Stop / Inv": 90.0},
                {"Symbol": "STOPPED", "Sector": "IT", "Stage": "S2", "Pattern": "flat_base", "State": "confirmed", "Close": 100.0, "Breakout": 99.0, "Stop / Inv": 95.0},
                {"Symbol": "IN_TODAY", "Sector": "IT", "Stage": "S2", "Pattern": "vcp", "State": "confirmed", "Close": 100.0, "Breakout": 98.0, "Stop / Inv": 90.0},
            ],
        ),
        (
            "shadow-2026-12-22-190000",
            "2026-12-22",
            [
                {"Symbol": "EXT", "Sector": "IT", "Stage": "S2", "Pattern": "vcp", "State": "confirmed", "Close": 105.0, "Breakout": 100.0, "Stop / Inv": 90.0},
                {"Symbol": "WATCH_BO", "Sector": "Pharma", "Stage": "S2", "Pattern": "darvas_box", "State": "watchlist", "Close": 99.0, "Breakout": 100.0, "Stop / Inv": 92.0},
                {"Symbol": "BELOW_BO", "Sector": "Auto", "Stage": "S2", "Pattern": "flat_base", "State": "confirmed", "Close": 101.0, "Breakout": 100.0, "Stop / Inv": 92.0},
            ],
        ),
        (
            "shadow-2026-12-23-190000",
            "2026-12-23",
            [
                {"Symbol": "CURRENT_DAY", "Sector": "IT", "Stage": "S2", "Pattern": "vcp", "State": "confirmed", "Close": 100.0, "Breakout": 99.0, "Stop / Inv": 90.0},
            ],
        ),
    ]:
        att = runs_dir / rid / "pattern_ranking" / "attempt_1"
        att.mkdir(parents=True)
        pd.DataFrame(rows).to_csv(att / "pattern_ranking.csv", index=False)
        (att / "pattern_ranking_summary.json").write_text(f'{{"run_date": "{rdate}"}}', encoding="utf-8")

    prior = pr.load_recent_pattern_picks(
        runs_dir,
        current_run_date="2026-12-23",
        lookback_sessions=10,
        exclude_symbols={"IN_TODAY"},
    )
    assert set(prior["Symbol"]) == {"EXT", "STOPPED", "WATCH_BO", "BELOW_BO"}
    # EXT keeps earliest First Seen (12-21) and Sig Close (100.0)
    ext_row = prior[prior["Symbol"] == "EXT"].iloc[0]
    assert ext_row["First Seen"] == "2026-12-21"
    assert ext_row["Close"] == 100.0

    db_path = tmp_path / "ohlcv.duckdb"
    _make_ohlcv(
        db_path,
        {
            "EXT": [(date(2026, 12, 22), 107.0, 102.0, 106.0), (date(2026, 12, 23), 112.0, 105.0, 110.0)],
            "STOPPED": [(date(2026, 12, 22), 101.0, 94.0, 98.0), (date(2026, 12, 23), 103.0, 97.0, 102.0)],
            "WATCH_BO": [(date(2026, 12, 23), 104.0, 99.0, 103.0)],
            "BELOW_BO": [(date(2026, 12, 23), 100.0, 96.0, 97.0)],
        },
    )
    ft, stats = pr.build_follow_through(run_date="2026-12-23", prior_picks=prior, ohlcv_db_path=db_path)
    assert stats == {
        "follow_through_total": 4,
        "follow_through_shown": 4,
        "follow_through_active": 3,
        "follow_through_stopped": 1,
    }
    by_sym = ft.set_index("Symbol")
    assert by_sym.loc["EXT", "Status"] == "Extended (>8%)"
    assert by_sym.loc["EXT", "Days"] == 2
    assert by_sym.loc["EXT", "Peak %"] == 12.0
    assert by_sym.loc["WATCH_BO", "Status"] == "Broke Out"
    assert by_sym.loc["BELOW_BO", "Status"] == "Below BO"
    assert by_sym.loc["STOPPED", "Status"] == "Stopped Out"
    # Stopped row sorts last even though its close recovered above sig close
    assert ft.iloc[-1]["Symbol"] == "STOPPED"
