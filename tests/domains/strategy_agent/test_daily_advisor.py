"""End-to-end integration tests for daily_advisor (AI-1 contract) and CLI."""

from __future__ import annotations

from hashlib import sha256
import json
import os
from pathlib import Path

import duckdb
import pandas as pd

from ai_trading_system.domains.strategy_agent import cli
from ai_trading_system.domains.strategy_agent.daily_advisor import run_daily_advisor
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore
from tests.domains.strategy_agent.test_dossier import (
    _create_journal_db,
    _write_synthetic_run,
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _mock_valid_llm_response(include_actual: bool):
    def _caller(dossier, spec, route):
        pos_actions = [
            {
                "exchange": "NSE",
                "symbol": "POS1",
                "portfolio_scope": "PAPER",
                "action": "EXIT_WATCH",
                "reason": "SMA20_BREAK active",
                "invalidation": "Close below 180",
                "evidence_refs": ["daily_review:NSE:POS1"],
            }
        ]
        if include_actual:
            pos_actions.append(
                {
                    "exchange": "NSE",
                    "symbol": "ENT1",
                    "portfolio_scope": "ACTUAL",
                    "action": "HOLD",
                    "reason": "Trend intact",
                    "invalidation": "Close below 286",
                    "evidence_refs": ["trade_journal:NSE:ENT1"],
                }
            )
        return (
            {
                "market_stance": {
                    "regime": "bull",
                    "breadth_read": "62% above 200DMA",
                    "sector_focus": ["Defence"],
                    "risk_posture": "Selective buys",
                    "data_trust_note": "trusted",
                },
                "position_actions": pos_actions,
                "recommendations": [
                    {
                        "exchange": "NSE",
                        "symbol": "ENT1",
                        "action": "BUY_CANDIDATE",
                        "setup_type": "FINAL_REVIEW_SETUP",
                        "lane_confluence": "F+P",
                        "thesis": "Stage 2 setup with aligned event catalyst.",
                        "valuation_and_catalyst_read": "Aligned F+P.",
                        "trigger": "Breakout above 305",
                        "invalidation": "Close below 286",
                        "risk_flags": [],
                        "confidence": "HIGH",
                        "strategy_rules_matched": ["stage_eligible", "lane_confirmed"],
                        "evidence_refs": ["daily_review:NSE:ENT1", "event:ev123"],
                    }
                ],
                "rejection_reasons": [
                    {
                        "exchange": "NSE",
                        "symbol": "INV1",
                        "rejection_reason": "Investigator-only without pattern confirmation.",
                        "strategy_rules_failed": ["investigator_only"],
                    }
                ],
            },
            {
                "model_id": "z-ai/glm-5.4",
                "prompt_hash": "p1",
                "response_hash": "r1",
                "tokens_prompt": 200,
                "tokens_completion": 120,
                "cost_usd": 0.002,
                "latency_ms": 350,
            },
        )

    return _caller


def test_run_daily_advisor_default_paper_only_counterfactuals_and_cache(tmp_path: Path) -> None:
    cp_path, runs_dir = _write_synthetic_run(tmp_path)
    journal_db = tmp_path / "trade_journal.duckdb"
    _create_journal_db(journal_db, accounts=("ACC1",))
    strategy_db = tmp_path / "agent_strategy.duckdb"

    call_counter = {"count": 0}
    base_caller = _mock_valid_llm_response(include_actual=False)

    def _counting_llm(dossier, spec, route):
        call_counter["count"] += 1
        # Default Decision 2: actual holdings MUST NOT be in the dossier.
        assert dossier["actual_positions"] == []
        assert dossier["market_context"]["actual_journal_status"] == "DISABLED"
        return base_caller(dossier, spec, route)

    res1 = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        journal_db_path=journal_db,
        db_path=strategy_db,
        llm_caller=_counting_llm,
    )

    assert call_counter["count"] == 1
    assert res1.llm_status == "completed"
    assert res1.validation_status == "VALID"
    assert res1.cache_hit is False
    assert res1.counts["buy_candidates"] == 1
    assert res1.counts["position_actions"] == 1
    assert res1.counts["code_counterfactuals"] == 1  # INV1 recorded deterministically by code
    assert res1.counts["queue_controls"] == 2  # ENT1 + INV1 recorded as controls

    csv_df = pd.read_csv(res1.output_dir / "agent_recommendations.csv")
    assert set(csv_df["decision_kind"]) == {"POSITION_ACTION", "RECOMMENDATION", "COUNTERFACTUAL"}

    store = AgentStrategyStore(db_path=strategy_db)
    decisions = store.get_decisions_for_run(res1.agent_run_id)
    sources = {d["selection_source"] for d in decisions}
    assert sources == {"AI_RECOMMENDED", "CODE_COUNTERFACTUAL", "QUEUE_CONTROL"}

    # Retry with identical dossier & agent_version must hit response cache (0 LLM calls).
    res2 = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        journal_db_path=journal_db,
        db_path=strategy_db,
        llm_caller=_counting_llm,
    )
    assert call_counter["count"] == 1
    assert res2.cache_hit is True
    assert res2.llm_status == "completed_cached"
    assert res2.validation_status == "VALID"
    assert (res2.output_dir / "agent_recommendations.csv").read_text() == (
        res1.output_dir / "agent_recommendations.csv"
    ).read_text()


def test_explicit_actual_journal_opt_in(tmp_path: Path) -> None:
    cp_path, runs_dir = _write_synthetic_run(tmp_path)
    journal_db = tmp_path / "trade_journal.duckdb"
    _create_journal_db(journal_db, accounts=("ACC1",))
    strategy_db = tmp_path / "agent_strategy.duckdb"

    res = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        journal_db_path=journal_db,
        db_path=strategy_db,
        include_actual_journal=True,
        llm_caller=_mock_valid_llm_response(include_actual=True),
    )
    assert res.validation_status == "VALID"
    assert res.counts["position_actions"] == 2


def test_post_run_gate_records_skipped_without_calling_llm(tmp_path: Path) -> None:
    cp_path, runs_dir = _write_synthetic_run(tmp_path)
    strategy_db = tmp_path / "agent_strategy.duckdb"
    called = {"count": 0}

    def _never_called(dossier, spec, route):
        called["count"] += 1
        raise AssertionError("LLM must not be called when post-run gate skips")

    # 1. Non-zero pipeline exit code
    res_fail = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        pipeline_exit_code=1,
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        db_path=strategy_db,
        llm_caller=_never_called,
    )
    assert res_fail.validation_status == "SKIPPED"
    assert "PIPELINE_FAILED" in (res_fail.skip_reason or "")
    assert called["count"] == 0

    # 2. Corrupt artifact hash
    bad_dir = tmp_path / "corrupt"
    bad_cp, bad_runs = _write_synthetic_run(bad_dir, corrupt_hash_in_cp=True)
    res_corrupt = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=bad_cp,
        pipeline_runs_dir=bad_runs,
        db_path=strategy_db,
        llm_caller=_never_called,
    )
    assert res_corrupt.validation_status == "SKIPPED"
    assert "ARTIFACT_HASH_MISMATCH" in (res_corrupt.skip_reason or "")

    # 3. Non-PASS calendar status
    summary_path = runs_dir / "shadow-2026-10-16-183000" / "daily_review" / "attempt_1" / "daily_review_summary.json"
    summary_obj = json.loads(summary_path.read_text(encoding="utf-8"))
    summary_obj["calendar"]["status"] = "FAIL"
    summary_path.write_text(json.dumps(summary_obj), encoding="utf-8")
    conn = duckdb.connect(str(cp_path))
    try:
        conn.execute(
            "UPDATE pipeline_artifact SET content_hash = ? WHERE stage_name = 'daily_review' AND artifact_type = 'daily_review_summary'",
            [sha256(summary_path.read_bytes()).hexdigest()],
        )
    finally:
        conn.close()

    res_cal = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        db_path=strategy_db,
        llm_caller=_never_called,
    )
    assert res_cal.validation_status == "SKIPPED"
    assert "CALENDAR_NOT_PASS" in (res_cal.skip_reason or "")
    assert called["count"] == 0


def test_budget_breach_and_invalid_llm_trigger_fallback(tmp_path: Path) -> None:
    cp_path, runs_dir = _write_synthetic_run(tmp_path)
    strategy_db = tmp_path / "agent_strategy.duckdb"

    # Budget breach (cost_usd > 0.50 or tokens_prompt > 32000) triggers FALLBACK.
    def _expensive_llm(dossier, spec, route):
        payload, meta = _mock_valid_llm_response(include_actual=False)(dossier, spec, route)
        meta["cost_usd"] = 1.25
        return payload, meta

    res_budget = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        db_path=strategy_db,
        use_cache=False,
        llm_caller=_expensive_llm,
    )
    assert res_budget.llm_status == "budget_fallback"
    assert res_budget.validation_status == "FALLBACK"

    def _huge_prompt_llm(dossier, spec, route):
        payload, meta = _mock_valid_llm_response(include_actual=False)(dossier, spec, route)
        meta["tokens_prompt"] = 40000
        return payload, meta

    res_prompt_budget = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        db_path=strategy_db,
        use_cache=False,
        llm_caller=_huge_prompt_llm,
    )
    assert res_prompt_budget.llm_status == "budget_fallback"
    assert res_prompt_budget.validation_status == "FALLBACK"

    # Invalid LLM payload in NO NEW BUYS regime triggers validation_fallback.
    dash_path = runs_dir / "shadow-2026-10-16-183000" / "rank" / "attempt_1" / "dashboard_payload.json"
    dash_payload = json.loads(dash_path.read_text(encoding="utf-8"))
    dash_payload["summary"]["new_buys_allowed"] = False
    dash_path.write_text(json.dumps(dash_payload), encoding="utf-8")
    conn = duckdb.connect(str(cp_path))
    try:
        conn.execute(
            "UPDATE pipeline_artifact SET content_hash = ? WHERE stage_name = 'rank' AND artifact_type = 'dashboard_payload'",
            [sha256(dash_path.read_bytes()).hexdigest()],
        )
    finally:
        conn.close()

    def _bad_llm(dossier, spec, route):
        return (
            {
                "market_stance": {
                    "regime": "bull",
                    "breadth_read": "x",
                    "sector_focus": [],
                    "risk_posture": "x",
                    "data_trust_note": "trusted",
                },
                "position_actions": [],
                "recommendations": [
                    {
                        "exchange": "NSE",
                        "symbol": "HALLUCINATED",
                        "action": "BUY_CANDIDATE",
                        "setup_type": "x",
                        "lane_confluence": "F+P",
                        "thesis": "x",
                        "valuation_and_catalyst_read": "x",
                        "trigger": "100",
                        "invalidation": "90",
                        "risk_flags": [],
                        "confidence": "HIGH",
                        "strategy_rules_matched": [],
                        "evidence_refs": ["daily_review"],
                    }
                ],
                "rejection_reasons": [],
            },
            {"model_id": "mock-bad", "prompt_hash": "p", "response_hash": "r"},
        )

    res_val = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        db_path=strategy_db,
        use_cache=False,
        llm_caller=_bad_llm,
    )
    assert res_val.llm_status == "validation_fallback"
    assert res_val.validation_status == "FALLBACK"
    assert res_val.counts["buy_candidates"] == 0
    assert res_val.counts["watch_pullback"] == 1
    audit = json.loads((res_val.output_dir / "agent_audit.json").read_text(encoding="utf-8"))
    assert audit["raw_validation_report"]["passed"] is False
    assert audit["raw_llm_output"] is not None


def test_cli_deterministic_only_smoke(tmp_path: Path, capsys) -> None:
    _write_synthetic_run(tmp_path)
    out_dir = tmp_path / "cli_out"
    db_path = tmp_path / "cli_strategy.duckdb"
    prev = os.environ.get("DATA_ROOT")
    os.environ["DATA_ROOT"] = str(tmp_path)
    try:
        rc = cli.main(
            [
                "--run-id",
                "shadow-2026-10-16-183000",
                "--project-root",
                str(_repo_root()),
                "--output-dir",
                str(out_dir),
                "--db-path",
                str(db_path),
                "--deterministic-only",
                "--json",
            ]
        )
    finally:
        if prev is None:
            os.environ.pop("DATA_ROOT", None)
        else:
            os.environ["DATA_ROOT"] = prev

    assert rc == 0
    captured = json.loads(capsys.readouterr().out)
    assert captured["llm_status"] == "skipped_deterministic"
    assert captured["validation_status"] == "FALLBACK"
    assert captured["counts"]["buy_candidates"] == 1
    assert captured["counts"]["code_counterfactuals"] == 1
    assert captured["counts"]["queue_controls"] == 2


def test_fallback_model_recomputes_agent_version_and_isolates_cache(tmp_path: Path) -> None:
    cp_path, runs_dir = _write_synthetic_run(tmp_path)
    strategy_db = tmp_path / "agent_strategy.duckdb"
    calls = {"count": 0}

    def _fallback_model_llm(dossier, spec, route):
        calls["count"] += 1
        payload, meta = _mock_valid_llm_response(include_actual=False)(dossier, spec, route)
        meta["model_id"] = "qwen/qwen3-235b-a22b-2507"
        return payload, meta

    res1 = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        db_path=strategy_db,
        llm_caller=_fallback_model_llm,
    )
    assert calls["count"] == 1
    assert res1.validation_status == "VALID"

    # A primary-model run must not falsely cache-hit the fallback model's entry.
    def _primary_model_llm(dossier, spec, route):
        calls["count"] += 1
        return _mock_valid_llm_response(include_actual=False)(dossier, spec, route)

    res2 = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        db_path=strategy_db,
        llm_caller=_primary_model_llm,
    )
    assert calls["count"] == 2
    assert res2.cache_hit is False
    assert res1.agent_version != res2.agent_version

    store = AgentStrategyStore(db_path=strategy_db)
    assert store.get_daily_run(res1.agent_run_id)["agent_version"] == res1.agent_version
    assert store.get_daily_run(res2.agent_run_id)["agent_version"] == res2.agent_version


def test_non_buy_recommendations_only_in_code_counterfactual(tmp_path: Path) -> None:
    cp_path, runs_dir = _write_synthetic_run(tmp_path)
    strategy_db = tmp_path / "agent_strategy.duckdb"

    def _mixed_llm(dossier, spec, route):
        payload, meta = _mock_valid_llm_response(include_actual=False)(dossier, spec, route)
        payload["rejection_reasons"] = []
        payload["recommendations"].append(
            {
                "exchange": "NSE",
                "symbol": "INV1",
                "action": "WATCH_PULLBACK",
                "setup_type": "INVESTIGATE",
                "lane_confluence": "I",
                "thesis": "Waiting for pattern confirmation.",
                "valuation_and_catalyst_read": "n/a",
                "trigger": "Breakout above 220",
                "invalidation": "Close below 200",
                "risk_flags": ["INVESTIGATOR_ONLY"],
                "confidence": "LOW",
                "strategy_rules_matched": [],
                "evidence_refs": ["daily_review:NSE:INV1"],
            }
        )
        return payload, meta

    res = run_daily_advisor(
        run_id="shadow-2026-10-16-183000",
        project_root=_repo_root(),
        control_plane_path=cp_path,
        pipeline_runs_dir=runs_dir,
        db_path=strategy_db,
        llm_caller=_mixed_llm,
    )
    assert res.validation_status == "VALID"

    store = AgentStrategyStore(db_path=strategy_db)
    decisions = store.get_decisions_for_run(res.agent_run_id)
    ai_recs = [
        d for d in decisions
        if d["selection_source"] == "AI_RECOMMENDED" and d["decision_kind"] == "RECOMMENDATION"
    ]
    assert [d["symbol"] for d in ai_recs] == ["ENT1"]

    cf_rows = [d for d in decisions if d["selection_source"] == "CODE_COUNTERFACTUAL"]
    assert len(cf_rows) == 1
    assert cf_rows[0]["symbol"] == "INV1"
    assert cf_rows[0]["action"] == "WATCH_PULLBACK"
    assert cf_rows[0]["trigger_text"] == "Breakout above 220"
    assert cf_rows[0]["invalidation_text"] == "Close below 200"
    assert cf_rows[0]["confidence"] == "LOW"


def test_openrouter_payload_includes_reasoning_effort_and_hashes_agent_version(
    monkeypatch,
) -> None:
    from ai_trading_system.domains.strategy_agent.daily_advisor import (
        DEFAULT_ADVISOR_ROUTE,
        _call_openrouter_advisor,
        _compute_agent_version,
    )
    from ai_trading_system.domains.strategy_agent.spec import load_strategy_spec

    spec, _, policy_hash = load_strategy_spec(project_root=_repo_root())
    captured: dict = {}

    class _FakeResp:
        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return {
                "model": "z-ai/glm-5.4",
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "market_stance": {
                                        "regime": "bull",
                                        "breadth_read": "ok",
                                        "sector_focus": [],
                                        "risk_posture": "ok",
                                        "data_trust_note": "trusted",
                                    },
                                    "position_actions": [],
                                    "recommendations": [],
                                    "rejection_reasons": [],
                                }
                            )
                        }
                    }
                ],
                "usage": {"prompt_tokens": 10, "completion_tokens": 20, "cost": 0.001},
            }

    def _fake_post(url, *, headers, json, timeout):
        captured["url"] = url
        captured["payload"] = json
        captured["timeout"] = timeout
        return _FakeResp()

    monkeypatch.setattr("requests.post", _fake_post)
    dossier = {"market_context": {}, "paper_positions": [], "actual_positions": [], "candidates": []}
    _, meta = _call_openrouter_advisor(dossier, spec, DEFAULT_ADVISOR_ROUTE, api_key="test-key")

    assert captured["payload"]["model"] == "z-ai/glm-5.4"
    assert captured["payload"]["max_tokens"] == 10000
    assert captured["payload"]["temperature"] == 0.0
    assert captured["payload"]["reasoning"] == {"effort": "low"}
    assert meta["model_id"] == "z-ai/glm-5.4"

    v_low = _compute_agent_version(
        policy_hash=policy_hash,
        model_id="z-ai/glm-5.4",
        decoding_params={"temperature": 0.0, "reasoning_effort": "low"},
    )
    v_med = _compute_agent_version(
        policy_hash=policy_hash,
        model_id="z-ai/glm-5.4",
        decoding_params={"temperature": 0.0, "reasoning_effort": "medium"},
    )
    assert v_low != v_med
