"""Unit tests for deterministic guardrail validator."""

from __future__ import annotations

from pathlib import Path

import pytest

from ai_trading_system.domains.strategy_agent.spec import load_strategy_spec
from ai_trading_system.domains.strategy_agent.validator import validate_advisory_response


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _sample_dossier(
    *, new_buys_allowed: bool = True, trust: str = "trusted", calendar: str = "PASS"
) -> dict:
    return {
        "run_id": "shadow-2026-10-16-183000",
        "session": "2026-10-16",
        "market_context": {
            "market_regime": "bull",
            "new_buys_allowed": new_buys_allowed,
            "data_trust_status": trust,
            "calendar_status": calendar,
        },
        "paper_positions": [
            {"exchange": "NSE", "symbol": "POS1", "portfolio_scope": "PAPER"}
        ],
        "actual_positions": [
            {"exchange": "NSE", "symbol": "ACT1", "portfolio_scope": "ACTUAL"}
        ],
        "candidates": [
            {
                "exchange": "NSE",
                "symbol": "ENT1",
                "queue": "ENTRY_REVIEW",
                "stage": "stage_2_advancing",
                "lane_confluence": "F+P",
                "final_review_selected": True,
                "extension_pct": 4.0,
            },
            {
                "exchange": "NSE",
                "symbol": "INV1",
                "queue": "INVESTIGATE",
                "stage": "stage_2_advancing",
                "lane_confluence": "I",
                "final_review_selected": False,
                "extension_pct": 5.0,
            },
            {
                "exchange": "NSE",
                "symbol": "EXT1",
                "queue": "ENTRY_REVIEW",
                "stage": "stage_2_advancing",
                "lane_confluence": "I+F+P",
                "final_review_selected": True,
                "extension_pct": 18.0,
            },
            {
                "exchange": "NSE",
                "symbol": "S4SYM",
                "queue": "INVESTIGATE",
                "stage": "stage_4_declining",
                "lane_confluence": "F+P",
                "final_review_selected": False,
                "extension_pct": 3.0,
            },
        ],
    }


def _valid_response() -> dict:
    return {
        "market_stance": {
            "regime": "bull",
            "breadth_read": "Healthy breadth",
            "sector_focus": ["Defence"],
            "risk_posture": "Selective Stage 2 breakouts",
            "data_trust_note": "trusted",
        },
        "position_actions": [
            {
                "exchange": "NSE",
                "symbol": "POS1",
                "portfolio_scope": "PAPER",
                "action": "HOLD",
                "reason": "Above stop",
                "invalidation": "Close below 180",
                "evidence_refs": ["daily_review:NSE:POS1"],
            },
            {
                "exchange": "NSE",
                "symbol": "ACT1",
                "portfolio_scope": "ACTUAL",
                "action": "HOLD",
                "reason": "Intact trend",
                "invalidation": "Close below 20DMA",
                "evidence_refs": ["trade_journal:NSE:ACT1"],
            },
        ],
        "recommendations": [
            {
                "exchange": "NSE",
                "symbol": "ENT1",
                "action": "BUY_CANDIDATE",
                "setup_type": "FINAL_REVIEW_SETUP",
                "lane_confluence": "F+P",
                "thesis": "Strong Stage 2 breakout with F+P convergence.",
                "valuation_and_catalyst_read": "Earnings acceleration aligned.",
                "trigger": "Breakout above 305",
                "invalidation": "Close below 286",
                "risk_flags": [],
                "confidence": "HIGH",
                "strategy_rules_matched": ["stage_eligible", "lane_confirmed"],
                "evidence_refs": ["daily_review:NSE:ENT1"],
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
    }


def test_valid_response_passes() -> None:
    spec, _, _ = load_strategy_spec(project_root=_repo_root())
    res = validate_advisory_response(_valid_response(), _sample_dossier(), spec)
    assert res["passed"] is True
    assert res["errors"] == []


def test_rejects_hallucinated_symbol_and_missing_position() -> None:
    spec, _, _ = load_strategy_spec(project_root=_repo_root())
    resp = _valid_response()
    resp["position_actions"] = resp["position_actions"][:1]
    resp["recommendations"][0]["symbol"] = "FAKE_TICKER"

    res = validate_advisory_response(resp, _sample_dossier(), spec)
    assert res["passed"] is False
    joined = "\n".join(res["errors"])
    assert "GUARDRAIL_MISSING_POSITION_ACTION" in joined
    assert "GUARDRAIL_HALLUCINATED_CANDIDATE" in joined


@pytest.mark.parametrize("trust", ["degraded", "legacy", "blocked", "unknown", ""])
def test_rejects_buy_when_trust_is_not_trusted_while_allowing_positions(trust: str) -> None:
    spec, _, _ = load_strategy_spec(project_root=_repo_root())
    res = validate_advisory_response(_valid_response(), _sample_dossier(trust=trust), spec)
    assert res["passed"] is False
    assert any("GUARDRAIL_BUY_BLOCKED" in err for err in res["errors"])

    # Position-only response with zero BUY_CANDIDATE rows is allowed even when non-trusted.
    pos_only = _valid_response()
    pos_only["recommendations"] = []
    pos_only_res = validate_advisory_response(pos_only, _sample_dossier(trust=trust), spec)
    assert pos_only_res["passed"] is True


def test_rejects_buy_when_no_new_buys_or_calendar_fail() -> None:
    spec, _, _ = load_strategy_spec(project_root=_repo_root())
    for dossier in (
        _sample_dossier(new_buys_allowed=False),
        _sample_dossier(calendar="FAIL"),
    ):
        res = validate_advisory_response(_valid_response(), dossier, spec)
        assert res["passed"] is False
        assert any("GUARDRAIL_BUY_BLOCKED" in err for err in res["errors"])


def test_rejects_investigator_only_overextended_and_stage4_buys() -> None:
    spec, _, _ = load_strategy_spec(project_root=_repo_root())
    resp = _valid_response()
    resp["rejection_reasons"] = []
    resp["recommendations"] = [
        {**resp["recommendations"][0], "symbol": "INV1", "lane_confluence": "I"},
        {**resp["recommendations"][0], "symbol": "EXT1", "lane_confluence": "I+F+P"},
        {**resp["recommendations"][0], "symbol": "S4SYM", "lane_confluence": "F+P"},
    ]
    res = validate_advisory_response(resp, _sample_dossier(), spec)
    assert res["passed"] is False
    joined = "\n".join(res["errors"])
    assert "GUARDRAIL_INVESTIGATOR_ONLY_BUY" in joined
    assert "GUARDRAIL_OVEREXTENDED_BUY" in joined
    assert "GUARDRAIL_STAGE_INELIGIBLE_BUY" in joined


def test_rejects_missing_invalidation_and_banned_phrases() -> None:
    spec, _, _ = load_strategy_spec(project_root=_repo_root())
    resp = _valid_response()
    resp["recommendations"][0]["invalidation"] = "  "
    resp["recommendations"][0]["thesis"] = "This is a guaranteed buy right now."
    res = validate_advisory_response(resp, _sample_dossier(), spec)
    assert res["passed"] is False
    joined = "\n".join(res["errors"])
    assert "GUARDRAIL_MISSING_INVALIDATION" in joined
    assert "GUARDRAIL_BANNED_PHRASE" in joined
