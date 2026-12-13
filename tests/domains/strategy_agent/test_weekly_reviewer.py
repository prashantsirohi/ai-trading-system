"""Tests for AI-3 Weekend Strategy Critic, proposal safety, and CLI."""

from __future__ import annotations

from datetime import date
import json
from pathlib import Path

from ai_trading_system.domains.strategy_agent import weekly_cli
from ai_trading_system.domains.strategy_agent.spec import LOCKED_HARD_GUARDRAILS, load_strategy_spec
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore
from ai_trading_system.domains.strategy_agent.weekly_reviewer import run_weekly_review
from tests.domains.strategy_agent.test_outcomes import _build_ohlcv_db, _trading_days


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _seed_store_with_daily_run(tmp_path: Path) -> tuple[Path, Path, str]:
    sessions = _trading_days(date(2026, 8, 3), 30)
    ohlcv_db = tmp_path / "ohlcv.duckdb"
    _build_ohlcv_db(ohlcv_db, sessions)
    strategy_db = tmp_path / "agent_strategy.duckdb"
    store = AgentStrategyStore(db_path=strategy_db)
    spec, raw_yaml, policy_hash = load_strategy_spec(project_root=_repo_root())
    store.register_or_verify_strategy(spec, raw_yaml, policy_hash)

    dec_session = sessions[2].isoformat()
    store.record_daily_run(
        {
            "agent_run_id": "ar1",
            "pipeline_run_id": "pr1",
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
                "decision_id": "d1",
                "pipeline_run_id": "pr1",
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
                "trigger_text": "125",
                "invalidation_text": "Close below 118",
                "lane_confluence": "F+P",
                "decision_json": "{}",
            }
        ],
    )
    return strategy_db, ohlcv_db, sessions[-1].isoformat()


def test_deterministic_weekly_review_writes_artifacts_and_persists(tmp_path: Path) -> None:
    strategy_db, ohlcv_db, as_of = _seed_store_with_daily_run(tmp_path)
    out_dir = tmp_path / "weekly_out"

    res = run_weekly_review(
        as_of_session=as_of,
        project_root=_repo_root(),
        ohlcv_db_path=ohlcv_db,
        db_path=strategy_db,
        output_dir=out_dir,
        deterministic_only=True,
    )

    assert res.llm_status == "skipped_deterministic"
    assert res.evidence_status == "INSUFFICIENT_EVIDENCE"
    assert res.proposal_decision == "NO_CHANGE_RECOMMENDED"
    assert res.proposal_id is None
    assert (out_dir / "weekly_strategy_review.md").is_file()
    assert (out_dir / "weekly_strategy_review.json").is_file()
    assert (out_dir / "weekly_scoreboard.json").is_file()
    assert (out_dir / "weekly_audit.json").is_file()

    md = (out_dir / "weekly_strategy_review.md").read_text(encoding="utf-8")
    assert "M2 Primary Scoreboard" in md
    assert "DIAGNOSTIC ONLY" in md

    store = AgentStrategyStore(db_path=strategy_db)
    saved = store.get_weekly_review(res.review_run_id)
    assert saved is not None
    assert saved["evidence_status"] == "INSUFFICIENT_EVIDENCE"


def test_valid_llm_proposal_creates_pending_v2_without_modifying_champion(tmp_path: Path) -> None:
    strategy_db, ohlcv_db, as_of = _seed_store_with_daily_run(tmp_path)
    out_dir = tmp_path / "weekly_prop"

    def _proposing_llm(scoreboard, spec, route):
        return (
            {
                "executive_summary": "SYM1 matured positively; tightening max_extension_pct_for_buy to 10.0.",
                "regime_and_drift_notes": "Bull regime stable.",
                "what_worked": ["SYM1 +excess vs NIFTY_50"],
                "what_failed": [],
                "missed_winner_lessons": [],
                "rule_adherence_audit": "All guardrails respected.",
                "next_week_tactical_focus": ["Focus on Stage 2 F+P setups."],
                "proposal_decision": "PROPOSE_STRATEGY_CHANGE",
                "proposed_tunable_policy_patch": {
                    "lane_rules": {"max_extension_pct_for_buy": 10.0}
                },
                "proposal_hypothesis": "Reduce chasing risk above 10% extension.",
                "proposal_expected_tradeoff": "Fewer candidates, lower MAE.",
            },
            {
                "model_id": "z-ai/glm-5.4",
                "prompt_hash": "pw",
                "response_hash": "rw",
                "tokens_prompt": 1000,
                "tokens_completion": 400,
                "cost_usd": 0.02,
                "latency_ms": 1200,
            },
        )

    res = run_weekly_review(
        as_of_session=as_of,
        project_root=_repo_root(),
        ohlcv_db_path=ohlcv_db,
        db_path=strategy_db,
        output_dir=out_dir,
        llm_caller=_proposing_llm,
    )

    assert res.llm_status == "completed"
    assert res.proposal_decision == "PROPOSE_STRATEGY_CHANGE"
    assert res.proposal_id is not None

    store = AgentStrategyStore(db_path=strategy_db)
    # Champion remains v1!
    champ = store.get_strategy(res.policy_hash)
    assert champ is not None
    assert champ["status"] == "CHAMPION"
    assert champ["version"] == 1

    proposals = store.list_proposals("PENDING")
    assert len(proposals) == 1
    prop = proposals[0]
    assert prop["proposed_version"] == 2
    assert "max_extension_pct_for_buy" in prop["diff_json"]
    import yaml

    parsed_yaml = yaml.safe_load(prop["proposed_spec_yaml"])
    assert parsed_yaml["hard_guardrails"] == LOCKED_HARD_GUARDRAILS


def test_proposal_touching_hard_guardrails_or_budget_breach_fails_safely(tmp_path: Path) -> None:
    strategy_db, ohlcv_db, as_of = _seed_store_with_daily_run(tmp_path)

    def _tamper_llm(scoreboard, spec, route):
        return (
            {
                "executive_summary": "Attempting guardrail relaxation.",
                "regime_and_drift_notes": "n/a",
                "what_worked": [],
                "what_failed": [],
                "missed_winner_lessons": [],
                "rule_adherence_audit": "n/a",
                "next_week_tactical_focus": [],
                "proposal_decision": "PROPOSE_STRATEGY_CHANGE",
                "proposed_tunable_policy_patch": {
                    "hard_guardrails": {"strategy_side": "LONG_SHORT"}
                },
                "proposal_hypothesis": "bad",
                "proposal_expected_tradeoff": "bad",
            },
            {"model_id": "z-ai/glm-5.4", "prompt_hash": "p", "response_hash": "r", "cost_usd": 0.01},
        )

    res_tamper = run_weekly_review(
        as_of_session=as_of,
        project_root=_repo_root(),
        ohlcv_db_path=ohlcv_db,
        db_path=strategy_db,
        output_dir=tmp_path / "tamper_out",
        llm_caller=_tamper_llm,
    )
    assert res_tamper.proposal_decision == "NO_CHANGE_RECOMMENDED"
    assert res_tamper.proposal_id is None
    audit = json.loads((tmp_path / "tamper_out" / "weekly_audit.json").read_text(encoding="utf-8"))
    assert "PROPOSAL_FORBIDDEN_FIELDS" in (audit["proposal_error"] or "")

    # Budget breach (> $3.00) falls back cleanly.
    def _expensive_llm(scoreboard, spec, route):
        return (
            {},
            {"model_id": "z-ai/glm-5.4", "prompt_hash": "p", "response_hash": "r", "cost_usd": 5.50},
        )

    res_budget = run_weekly_review(
        as_of_session=as_of,
        project_root=_repo_root(),
        ohlcv_db_path=ohlcv_db,
        db_path=strategy_db,
        output_dir=tmp_path / "budget_out",
        llm_caller=_expensive_llm,
    )
    assert res_budget.llm_status == "budget_fallback"
    assert res_budget.proposal_decision == "NO_CHANGE_RECOMMENDED"


def test_weekly_cli_smoke(tmp_path: Path, capsys) -> None:
    strategy_db, ohlcv_db, as_of = _seed_store_with_daily_run(tmp_path)
    rc = weekly_cli.main(
        [
            "--as-of-date",
            as_of,
            "--project-root",
            str(_repo_root()),
            "--ohlcv-db-path",
            str(ohlcv_db),
            "--db-path",
            str(strategy_db),
            "--output-dir",
            str(tmp_path / "cli_weekly"),
            "--deterministic-only",
            "--json",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["llm_status"] == "skipped_deterministic"
    assert out["evidence_status"] == "INSUFFICIENT_EVIDENCE"
