"""Tests for verified artifact loading, read-only journal separation, and dossier building."""

from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from ai_trading_system.domains.strategy_agent.dossier import (
    build_decision_dossier,
    extract_queue_controls,
    load_actual_journal_positions,
    load_verified_run_inputs,
)
from ai_trading_system.domains.strategy_agent.spec import (
    compute_dossier_selection_rule_hash,
    load_strategy_spec,
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _write_synthetic_run(
    root: Path,
    run_id: str = "shadow-2026-10-16-183000",
    session: str = "2026-10-16",
    *,
    corrupt_hash_in_cp: bool = False,
) -> tuple[Path, Path]:
    runs_dir = root / "pipeline_runs"
    dr_dir = runs_dir / run_id / "daily_review" / "attempt_1"
    rank_dir = runs_dir / run_id / "rank" / "attempt_1"
    insight_dir = runs_dir / run_id / "insight" / "attempt_1"
    for d in (dr_dir, rank_dir, insight_dir):
        d.mkdir(parents=True, exist_ok=True)

    review_rows = [
        {
            "priority": 1,
            "exchange": "NSE",
            "symbol": "POS1",
            "session": session,
            "queue": "POSITION_ATTENTION",
            "change": "UNCHANGED",
            "sources_json": json.dumps(["POSITION"]),
            "attention_reasons_json": json.dumps(["OPEN_POSITION_REVIEW", "SMA20_BREAK"]),
            "evidence_status": "COMPLETE",
            "stage": "stage_2_advancing",
            "sector": "Capital Goods",
            "rank_score": 82.0,
            "rank_shortlisted": "True",
            "investigator_state": "",
            "investigator_score": "",
            "fundamental_state": "",
            "fundamental_thesis": "",
            "pattern_state": "",
            "convergence_cohort": "",
            "final_review_selected": "False",
            "final_review_priority": "",
            "readiness": "NOT_EVALUATED",
            "trigger": "",
            "invalidation": "Close below 180",
            "extension_pct": 2.0,
            "near_high_state": "",
            "above_sma20_state": "BELOW",
            "sma20_break_state": "MET",
            "tracker_status": "ACTIVE",
            "has_position": "True",
            "position_mode": "PAPER",
            "position_status": "OPEN",
            "blockers_json": "[]",
        },
        {
            "priority": 2,
            "exchange": "NSE",
            "symbol": "ENT1",
            "session": session,
            "queue": "ENTRY_REVIEW",
            "change": "NEW",
            "sources_json": json.dumps(["FUNDAMENTAL", "PATTERN", "FINAL_REVIEW"]),
            "attention_reasons_json": json.dumps(["SHADOW_FINAL_SETUP_REVIEW"]),
            "evidence_status": "COMPLETE",
            "stage": "stage_2_advancing",
            "sector": "Defence",
            "rank_score": 88.5,
            "rank_shortlisted": "True",
            "investigator_state": "",
            "investigator_score": "",
            "fundamental_state": "QUALIFIED",
            "fundamental_thesis": "MARGIN_EXPANSION",
            "pattern_state": "KNOWN",
            "convergence_cohort": "F+P",
            "final_review_selected": "True",
            "final_review_priority": 1,
            "readiness": "SETUP_REVIEW",
            "trigger": "Breakout above 305",
            "invalidation": "Close below 286",
            "extension_pct": 4.2,
            "near_high_state": "NEAR_HIGH",
            "above_sma20_state": "ABOVE",
            "sma20_break_state": "NOT_MET",
            "tracker_status": "WATCHING",
            "has_position": "False",
            "position_mode": "",
            "position_status": "",
            "blockers_json": "[]",
        },
        {
            "priority": 3,
            "exchange": "NSE",
            "symbol": "INV1",
            "session": session,
            "queue": "INVESTIGATE",
            "change": "NEW",
            "sources_json": json.dumps(["INVESTIGATOR"]),
            "attention_reasons_json": json.dumps(["DISCOVERY_REVIEW"]),
            "evidence_status": "COMPLETE",
            "stage": "stage_2_advancing",
            "sector": "Chemicals",
            "rank_score": 76.0,
            "rank_shortlisted": "False",
            "investigator_state": "ACTIVE",
            "investigator_score": 72.0,
            "fundamental_state": "",
            "fundamental_thesis": "",
            "pattern_state": "",
            "convergence_cohort": "I",
            "final_review_selected": "False",
            "final_review_priority": "",
            "readiness": "NOT_EVALUATED",
            "trigger": "",
            "invalidation": "",
            "extension_pct": 5.5,
            "near_high_state": "",
            "above_sma20_state": "ABOVE",
            "sma20_break_state": "NOT_MET",
            "tracker_status": "",
            "has_position": "False",
            "position_mode": "",
            "position_status": "",
            "blockers_json": "[]",
        },
    ]
    list_path = dr_dir / "daily_review_list.csv"
    pd.DataFrame(review_rows).to_csv(list_path, index=False)

    changes_path = dr_dir / "daily_review_changes.csv"
    pd.DataFrame(
        [
            {
                "exchange": "NSE",
                "symbol": "ENT1",
                "session": session,
                "change": "NEW",
                "previous_queue": "",
                "queue": "ENTRY_REVIEW",
                "reason": "NEW",
            }
        ]
    ).to_csv(changes_path, index=False)

    summary_path = dr_dir / "daily_review_summary.json"
    summary_path.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "session": session,
                "status": "complete",
                "calendar": {"status": "PASS"},
            }
        ),
        encoding="utf-8",
    )

    dash_path = rank_dir / "dashboard_payload.json"
    dash_path.write_text(
        json.dumps(
            {
                "summary": {
                    "market_regime": "bull",
                    "regime_phase_label": "Stage 2 Bull",
                    "new_buys_allowed": True,
                    "allowed_exposure": 0.85,
                    "pct_above_200dma": 0.62,
                    "top_sector": "Defence",
                    "data_trust_status": "trusted",
                }
            }
        ),
        encoding="utf-8",
    )

    brief_path = insight_dir / "analyst_brief.json"
    brief_path.write_text(
        json.dumps(
            {
                "run_id": run_id,
                "run_date": session,
                "market_intel_status": "fresh",
                "symbol_cards": [
                    {
                        "symbol": "ENT1",
                        "event_summary": {"event_hash": "ev123", "event_count": 1},
                        "scores": {
                            "event_vs_price_alignment": "aligned",
                            "event_confluence_score": 81.0,
                            "event_risk_score": 10.0,
                        },
                    }
                ],
                "sector_reason_cards": [{"sector": "Defence", "strength": "LEADING"}],
            }
        ),
        encoding="utf-8",
    )

    cp_path = root / "control_plane.duckdb"
    conn = duckdb.connect(str(cp_path))
    try:
        conn.execute(
            "CREATE TABLE pipeline_run (run_id VARCHAR, run_date VARCHAR, started_at TIMESTAMP)"
        )
        conn.execute(
            "CREATE TABLE pipeline_stage_run (run_id VARCHAR, stage_name VARCHAR, attempt_number INTEGER, status VARCHAR, ended_at TIMESTAMP)"
        )
        conn.execute(
            "CREATE TABLE pipeline_artifact (run_id VARCHAR, stage_name VARCHAR, attempt_number INTEGER, artifact_type VARCHAR, uri VARCHAR, content_hash VARCHAR, row_count INTEGER, metadata_json VARCHAR, created_at TIMESTAMP, promoted_at TIMESTAMP, lifecycle_status VARCHAR)"
        )
        conn.execute(
            "INSERT INTO pipeline_run VALUES (?, ?, CURRENT_TIMESTAMP)",
            [run_id, session],
        )
        for stage in ("daily_review", "rank", "insight"):
            conn.execute(
                "INSERT INTO pipeline_stage_run VALUES (?, ?, 1, 'completed', CURRENT_TIMESTAMP)",
                [run_id, stage],
            )
        artifacts = [
            ("daily_review", "daily_review_list", list_path, len(review_rows)),
            ("daily_review", "daily_review_changes", changes_path, 1),
            ("daily_review", "daily_review_summary", summary_path, None),
            ("rank", "dashboard_payload", dash_path, None),
            ("insight", "analyst_brief", brief_path, None),
        ]
        for idx, (stage, kind, p, row_cnt) in enumerate(artifacts):
            digest = sha256(p.read_bytes()).hexdigest()
            if corrupt_hash_in_cp and idx == 0:
                digest = "0" * 64
            conn.execute(
                """
                INSERT INTO pipeline_artifact
                VALUES (?, ?, 1, ?, ?, ?, ?, '{}', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 'promoted')
                """,
                [run_id, stage, kind, str(p), digest, row_cnt],
            )
    finally:
        conn.close()
    return cp_path, runs_dir


def _create_journal_db(path: Path, *, accounts: tuple[str, ...] = ("ACC1",)) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute(
            "CREATE TABLE journal_schema (schema_name VARCHAR PRIMARY KEY, schema_version VARCHAR, applied_at TIMESTAMP)"
        )
        conn.execute(
            "INSERT INTO journal_schema VALUES ('trade_journal', '002', CURRENT_TIMESTAMP)"
        )
        conn.execute("CREATE TABLE journal_import_file (import_id VARCHAR, account_ref VARCHAR)")
        conn.execute(
            "CREATE TABLE journal_analysis_run (analysis_run_id VARCHAR, account_ref VARCHAR, analysis_type VARCHAR, status VARCHAR, started_at TIMESTAMP, completed_at TIMESTAMP)"
        )
        conn.execute(
            "CREATE TABLE portfolio_reconstruction (analysis_run_id VARCHAR, account_ref VARCHAR, instrument_id VARCHAR, as_of_at TIMESTAMP, quantity DOUBLE, fifo_cost DOUBLE, weighted_average_cost DOUBLE, trust_status VARCHAR)"
        )
        conn.execute(
            "CREATE TABLE instrument_alias (instrument_id VARCHAR, symbol VARCHAR, exchange VARCHAR, valid_from DATE, valid_to DATE, created_at TIMESTAMP)"
        )
        for idx, acc in enumerate(accounts, start=1):
            run_id = f"jrun_{idx}"
            conn.execute("INSERT INTO journal_import_file VALUES (?, ?)", [f"imp_{idx}", acc])
            conn.execute(
                "INSERT INTO journal_analysis_run VALUES (?, ?, 'reconstruction', 'COMPLETED', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
                [run_id, acc],
            )
            conn.execute(
                "INSERT INTO portfolio_reconstruction VALUES (?, ?, 'INST_ENT1', TIMESTAMP '2026-10-16 15:30:00', 25.0, 290.0, 290.0, 'TRUSTED')",
                [run_id, acc],
            )
        conn.execute(
            "INSERT INTO instrument_alias VALUES ('INST_ENT1', 'ENT1', 'NSE', DATE '2020-01-01', NULL, CURRENT_TIMESTAMP)"
        )
    finally:
        conn.close()


def test_load_verified_run_inputs_and_detect_hash_mismatch(tmp_path: Path) -> None:
    cp_path, runs_dir = _write_synthetic_run(tmp_path)
    loaded = load_verified_run_inputs(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
    )
    assert len(loaded["daily_review_list"]) == 3
    assert loaded["dashboard_payload"]["summary"]["market_regime"] == "bull"
    assert "daily_review.daily_review_list" in loaded["source_hashes"]

    bad_dir = tmp_path / "corrupt"
    bad_cp, bad_runs = _write_synthetic_run(bad_dir, corrupt_hash_in_cp=True)
    with pytest.raises(ValueError, match="ARTIFACT_HASH_MISMATCH"):
        load_verified_run_inputs(
            run_id="shadow-2026-10-16-183000",
            project_root=_repo_root(),
            control_plane_path=bad_cp,
            pipeline_runs_dir=bad_runs,
        )


def test_load_actual_journal_positions_and_dossier_selection_hash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("AI_TRADING_JOURNAL_MCP_ACCOUNT_REF", raising=False)
    missing_pos, missing_status = load_actual_journal_positions(
        project_root=_repo_root(),
        session="2026-10-16",
        journal_db_path=tmp_path / "missing.duckdb",
    )
    assert missing_pos == []
    assert missing_status == "UNAVAILABLE"

    multi_db = tmp_path / "multi_journal.duckdb"
    _create_journal_db(multi_db, accounts=("ACC1", "ACC2"))
    _, multi_status = load_actual_journal_positions(
        project_root=_repo_root(),
        session="2026-10-16",
        journal_db_path=multi_db,
    )
    assert multi_status == "MULTI_ACCOUNT_UNPINNED"

    single_db = tmp_path / "journal.duckdb"
    _create_journal_db(single_db, accounts=("ACC1",))
    actual_pos, status = load_actual_journal_positions(
        project_root=_repo_root(),
        session="2026-10-16",
        journal_db_path=single_db,
    )
    assert status == "LOADED"
    assert len(actual_pos) == 1
    assert actual_pos[0]["portfolio_scope"] == "ACTUAL"
    assert actual_pos[0]["symbol"] == "ENT1"

    cp_path, runs_dir = _write_synthetic_run(tmp_path)
    inputs = load_verified_run_inputs(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
    )
    spec, _, policy_hash = load_strategy_spec(project_root=_repo_root())
    dossier, dossier_hash = build_decision_dossier(
        run_id="shadow-2026-10-16-183000",
        daily_review_rows=inputs["daily_review_list"],
        daily_review_changes=inputs["daily_review_changes"],
        daily_review_summary=inputs["daily_review_summary"],
        dashboard_payload=inputs["dashboard_payload"],
        analyst_brief=inputs["analyst_brief"],
        actual_positions=actual_pos,
        actual_journal_status=status,
        source_hashes=inputs["source_hashes"],
        spec=spec,
        policy_hash=policy_hash,
    )
    assert len(dossier_hash) == 64
    assert dossier["strategy"]["dossier_selection_rule_hash"] == compute_dossier_selection_rule_hash(spec)
    assert len(dossier["paper_positions"]) == 1
    assert dossier["paper_positions"][0]["symbol"] == "POS1"
    assert len(dossier["actual_positions"]) == 1
    assert dossier["actual_positions"][0]["symbol"] == "ENT1"
    assert [c["symbol"] for c in dossier["candidates"]] == ["ENT1", "INV1"]

    controls = extract_queue_controls(
        inputs["daily_review_list"], dossier, analyst_brief=inputs["analyst_brief"]
    )
    assert [(c["symbol"], c["queue"], c["in_dossier"]) for c in controls] == [
        ("ENT1", "ENTRY_REVIEW", True),
        ("INV1", "INVESTIGATE", True),
    ]
