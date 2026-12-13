"""Tests for AI-3 M2 outcome maturation, parity, separation, and evidence gates."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb

from ai_trading_system.domains.opportunities.convergence_performance import _mature_horizon
from ai_trading_system.domains.strategy_agent.outcomes import (
    M2_SLIPPAGE_BPS,
    compute_m2_outcome_for_decision,
    evaluate_m2_evidence_gate,
    mature_outcomes,
    parse_invalidation_price,
)
from ai_trading_system.domains.strategy_agent.spec import load_strategy_spec
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _trading_days(start: date, count: int) -> list[date]:
    days: list[date] = []
    cur = start
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur)
        cur += timedelta(days=1)
    return days


def _build_ohlcv_db(
    path: Path,
    sessions: list[date],
    *,
    jump_on_index: int | None = None,
) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute(
            """
            CREATE TABLE _catalog (
                exchange VARCHAR,
                symbol_id VARCHAR,
                timestamp TIMESTAMP,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                adjusted_open DOUBLE,
                adjusted_high DOUBLE,
                adjusted_low DOUBLE,
                adjusted_close DOUBLE,
                volume DOUBLE,
                is_benchmark BOOLEAN
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE _index_catalog (
                index_code VARCHAR,
                date DATE,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE
            )
            """
        )
        for idx, day in enumerate(sessions):
            idx_open = 20000.0 + idx * 10.0
            idx_close = idx_open + 12.0
            conn.execute(
                "INSERT INTO _index_catalog VALUES ('NIFTY_50', ?, ?, ?, ?, ?)",
                [day, idx_open, idx_open + 25.0, idx_open - 15.0, idx_close],
            )
            for sym_idx in range(1, 5):
                sym = f"SYM{sym_idx}"
                base = 100.0 + sym_idx * 20.0 + idx * (1.2 if sym_idx == 1 else 0.3)
                if sym_idx == 2 and jump_on_index is not None and idx >= jump_on_index:
                    base *= 2.0  # >40% jump on jump_on_index
                o = base
                c = base + (0.8 if sym_idx == 1 else 0.1)
                h = max(o, c) + 2.0
                low = min(o, c) - 1.5
                conn.execute(
                    "INSERT INTO _catalog VALUES ('NSE', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, FALSE)",
                    [sym, day, o, h, low, c, o, h, low, c, 100000.0 + sym_idx * 1000.0],
                )
    finally:
        conn.close()


def test_parse_invalidation_price_ignores_ma_and_pct() -> None:
    assert parse_invalidation_price("Close below 20DMA or 5% stop") is None
    assert parse_invalidation_price("Close below 286.5") == 286.5
    assert parse_invalidation_price("Below 20DMA / 195") == 195.0


def test_m2_parity_with_convergence_performance_to_six_decimals() -> None:
    days = _trading_days(date(2026, 9, 1), 30)
    decision_day = days[0]
    anchor_day = days[1]
    stock_bars = []
    index_bars = []
    for i, d in enumerate(days):
        o = 100.0 + i * 0.5
        c = o + 1.0
        h = c + 2.0 - (0.5 if i == 1 else 0.0)
        low = o - 1.5
        stock_bars.append({"session_date": d, "open": o, "high": h, "low": low, "close": c})
        io = 22000.0 + i * 15.0
        ic = io + 20.0
        index_bars.append({"session_date": d, "open": io, "high": io + 30.0, "low": io - 10.0, "close": ic})

    entry_price = round(stock_bars[1]["open"] * (1.0 + M2_SLIPPAGE_BPS / 10000.0), 6)
    res_agent = compute_m2_outcome_for_decision(
        decision_day,
        20,
        stock_bars=stock_bars,
        index_bars=index_bars,
        calendar=days,
        invalidation_price=99.5,
    )
    res_conv = _mature_horizon(
        {
            "anchor_id": "a1",
            "observation_id": "o1",
            "anchor_session_date": anchor_day,
            "anchor_price": entry_price,
            "anchor_type": "DISCOVERY_NEXT_OPEN_FILL",
            "invalidation_price": 99.5,
        },
        20,
        observations={"o1": {"exchange": "NSE", "symbol_id": "TEST", "sector_name": "IT"}},
        prices={("NSE", "TEST"): stock_bars},
        indices={"NIFTY_50": index_bars, "NIFTY_IT": index_bars},
        sector_map={"it": "NIFTY_IT"},
    )

    assert res_agent["status"] == res_conv["data_quality_status"] == "MATURED"
    assert res_agent["entry_price"] == entry_price
    assert res_agent["raw_return_pct"] == res_conv["return_pct"]
    assert res_agent["nifty_excess_pct"] == res_conv["benchmark_relative_return_pct"]
    assert res_agent["mfe_pct"] == res_conv["maximum_favourable_excursion_pct"]
    assert res_agent["mae_pct"] == res_conv["maximum_adverse_excursion_pct"]
    assert res_agent["invalidation_touched"] == (res_conv["days_to_stop"] is not None)


def test_mature_outcomes_cutoff_pending_jump_exclusion_and_diagnostic_separation(
    tmp_path: Path,
) -> None:
    sessions = _trading_days(date(2026, 8, 3), 50)
    ohlcv_db = tmp_path / "ohlcv.duckdb"
    _build_ohlcv_db(ohlcv_db, sessions, jump_on_index=30)

    store = AgentStrategyStore(db_path=tmp_path / "agent_strategy.duckdb")
    spec, raw_yaml, policy_hash = load_strategy_spec(project_root=_repo_root())
    store.register_or_verify_strategy(spec, raw_yaml, policy_hash)

    dec_session = sessions[25].isoformat()  # anchor = sessions[26]
    # Only 12 sessions exist after anchor at sessions[38] -> 5d/10d MATURED, 20d PENDING.
    as_of_early = sessions[38].isoformat()
    store.record_daily_run(
        {
            "agent_run_id": "arun1",
            "pipeline_run_id": "prun1",
            "session": dec_session,
            "strategy_hash": policy_hash,
            "agent_version": "av1",
            "model_id": "z-ai/glm-5.4",
            "prompt_template_hash": "pth",
            "decoding_params_json": "{}",
            "role": "CHAMPION",
            "market_regime": "bull",
            "new_buys_allowed": True,
            "data_trust_status": "trusted",
            "validation_status": "VALID",
            "llm_status": "completed",
            "dossier_artifact_hash": "dh",
        },
        [
            {
                "decision_id": "d_ai",
                "pipeline_run_id": "prun1",
                "session": dec_session,
                "strategy_hash": policy_hash,
                "role": "CHAMPION",
                "exchange": "NSE",
                "symbol": "SYM1",
                "portfolio_scope": "WATCHLIST",
                "decision_kind": "RECOMMENDATION",
                "selection_source": "AI_RECOMMENDED",
                "in_dossier": True,
                "action": "BUY_CANDIDATE",
                "queue_source": "ENTRY_REVIEW",
                "confidence": "HIGH",
                "trigger_text": "120",
                "invalidation_text": "Close below 110",
                "lane_confluence": "F+P",
                "decision_json": "{}",
            },
            {
                "decision_id": "d_jump",
                "pipeline_run_id": "prun1",
                "session": dec_session,
                "strategy_hash": policy_hash,
                "role": "CHAMPION",
                "exchange": "NSE",
                "symbol": "SYM2",
                "portfolio_scope": "COUNTERFACTUAL",
                "decision_kind": "COUNTERFACTUAL",
                "selection_source": "CODE_COUNTERFACTUAL",
                "in_dossier": True,
                "action": "WATCH_PULLBACK",
                "queue_source": "ENTRY_REVIEW",
                "confidence": "MED",
                "trigger_text": "",
                "invalidation_text": "",
                "lane_confluence": "I",
                "decision_json": "{}",
            },
        ],
    )

    early_board = mature_outcomes(
        store=store,
        ohlcv_db_path=ohlcv_db,
        as_of_session=as_of_early,
        strategy_hash=policy_hash,
        persist=True,
    )
    m2_rows = store.get_m2_outcomes(strategy_hash=policy_hash, as_of_session=as_of_early)
    by_key = {(r["decision_id"], int(r["horizon"])): r for r in m2_rows}

    # Point-in-time cutoff respected: 20d stays PENDING despite later bars existing in DB!
    assert by_key[("d_ai", 5)]["status"] == "MATURED"
    assert by_key[("d_ai", 10)]["status"] == "MATURED"
    assert by_key[("d_ai", 20)]["status"] == "PENDING"
    assert by_key[("d_ai", 20)]["raw_return_pct"] is None

    # Unverified jump (>40%) excluded cleanly for SYM2.
    assert by_key[("d_jump", 5)]["status"] == "JUMP_EXCLUDED"
    assert by_key[("d_jump", 5)]["raw_return_pct"] is None

    # Secondary diagnostics live separately and are clearly labelled.
    assert early_board["secondary_diagnostics"]["label"] == "DIAGNOSTIC_ONLY_NOT_FOR_M2_ACCEPTANCE"
    diag_rows = store.get_diagnostic_outcomes(strategy_hash=policy_hash, as_of_session=as_of_early)
    assert any(r["decision_id"] == "d_ai" and int(r["horizon"]) == 5 and r["status"] == "MATURED" for r in diag_rows)
    assert any(r["decision_id"] == "d_jump" and int(r["horizon"]) == 5 and r["status"] == "JUMP_EXCLUDED" for r in diag_rows)

    # Advancing as_of_session past 20 sessions matures d_ai 20d.
    late_board = mature_outcomes(
        store=store,
        ohlcv_db_path=ohlcv_db,
        as_of_session=sessions[49].isoformat(),
        strategy_hash=policy_hash,
        persist=True,
    )
    late_m2 = {(r["decision_id"], int(r["horizon"])): r for r in store.get_m2_outcomes(strategy_hash=policy_hash)}
    assert late_m2[("d_ai", 20)]["status"] == "MATURED"
    assert late_board["m2_gate"]["evidence_status"] == "INSUFFICIENT_EVIDENCE"


def test_m2_evidence_gate_enforces_minimums_improvement_guardrails_and_stopping() -> None:
    # Thin cohort -> INSUFFICIENT_EVIDENCE.
    thin = [
        {
            "decision_id": f"a{i}",
            "exchange": "NSE",
            "symbol": f"S{i}",
            "agent_version": "v1",
            "selection_source": "AI_RECOMMENDED",
            "action": "BUY_CANDIDATE",
            "entry_anchor_date": f"2026-08-{(i % 20) + 1:02d}",
            "market_regime": "bull",
            "status": "MATURED",
            "nifty_excess_pct": 5.0,
            "mae_pct": -2.0,
        }
        for i in range(10)
    ]
    assert evaluate_m2_evidence_gate(thin, thin)["evidence_status"] == "INSUFFICIENT_EVIDENCE"

    # Full 120 episodes across 60 anchor sessions and 2 regimes beating control by +4.0 pp -> PROMOTION_ELIGIBLE.
    sessions = _trading_days(date(2026, 1, 1), 65)
    cohort_a = []
    cohort_b = []
    for i in range(120):
        sess = sessions[i % 60].isoformat()
        regime = "bull" if (i % 60) < 30 else "neutral"
        cohort_a.append(
            {
                "decision_id": f"a{i}",
                "exchange": "NSE",
                "symbol": f"SYM{i}",
                "agent_version": "v1",
                "selection_source": "AI_RECOMMENDED",
                "action": "BUY_CANDIDATE",
                "entry_anchor_date": sess,
                "market_regime": regime,
                "status": "MATURED",
                "nifty_excess_pct": 5.0 + (i % 3) * 0.2,
                "mae_pct": -2.5,
            }
        )
        cohort_b.append(
            {
                "decision_id": f"b{i}",
                "exchange": "NSE",
                "symbol": f"SYM{i}",
                "agent_version": "v1",
                "selection_source": "QUEUE_CONTROL",
                "action": "ENTRY_REVIEW",
                "entry_anchor_date": sess,
                "market_regime": regime,
                "status": "MATURED",
                "nifty_excess_pct": 1.0 + (i % 3) * 0.2,
                "mae_pct": -2.0,
            }
        )
    res_pass = evaluate_m2_evidence_gate(cohort_a, cohort_b)
    assert res_pass["evidence_status"] == "PROMOTION_ELIGIBLE"
    assert res_pass["passed_all"] is True
    assert res_pass["checks"]["improvement_ok"] is True

    # 120 anchor sessions with < 120 episodes -> STOP_INSUFFICIENT_EVIDENCE.
    sessions_125 = _trading_days(date(2025, 1, 1), 125)
    sparse_120 = [
        {
            "decision_id": f"sp{i}",
            "exchange": "NSE",
            "symbol": f"SP{i}",
            "agent_version": "v1",
            "selection_source": "AI_RECOMMENDED",
            "action": "BUY_CANDIDATE",
            "entry_anchor_date": sessions_125[i].isoformat(),
            "market_regime": "bull" if i < 60 else "neutral",
            "status": "MATURED",
            "nifty_excess_pct": 3.0,
            "mae_pct": -2.0,
        }
        for i in range(120)
    ]
    res_stop = evaluate_m2_evidence_gate(sparse_120[:119], sparse_120[:119])
    # Wait: 119 < 120 anchor sessions; test 120 anchor sessions with duplicate listing collapsed < 120 episodes:
    dup_120 = [
        {**sparse_120[i], "symbol": "SAME_ONE" if i < 2 else f"SP{i}", "entry_anchor_date": sessions_125[i].isoformat()}
        for i in range(120)
    ]
    # Make first two within 20 calendar days so independent episodes = 119 while anchor_sessions = 120.
    res_stop = evaluate_m2_evidence_gate(dup_120, dup_120)
    assert res_stop["minimums"]["anchor_sessions"] == 120
    assert res_stop["minimums"]["episodes_a"] == 119
    assert res_stop["evidence_status"] == "STOP_INSUFFICIENT_EVIDENCE"
