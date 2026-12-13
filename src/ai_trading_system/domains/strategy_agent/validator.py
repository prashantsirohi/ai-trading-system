"""Deterministic guardrail validator for AI Strategy Agent responses."""

from __future__ import annotations

from math import isfinite
import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ai_trading_system.domains.strategy_agent.spec import AgentStrategySpec

BANNED_PHRASES: tuple[str, ...] = (
    "guaranteed buy",
    "must buy",
    "sure shot",
    "risk-free",
    "certain multibagger",
    "sell short",
    "short sell",
)


class MarketStance(BaseModel):
    model_config = ConfigDict(extra="forbid")

    regime: str
    breadth_read: str
    sector_focus: list[str] = Field(default_factory=list)
    risk_posture: str
    data_trust_note: str


class PositionAction(BaseModel):
    model_config = ConfigDict(extra="forbid")

    exchange: str
    symbol: str
    portfolio_scope: Literal["PAPER", "ACTUAL"]
    action: Literal["HOLD", "TRIM_WATCH", "EXIT_WATCH"]
    reason: str
    invalidation: str
    evidence_refs: list[str] = Field(default_factory=list)


class RecommendationItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    exchange: str
    symbol: str
    action: Literal["BUY_CANDIDATE", "WATCH_PULLBACK", "INVESTIGATE", "REJECT"]
    setup_type: str
    lane_confluence: str
    thesis: str
    valuation_and_catalyst_read: str
    trigger: str
    invalidation: str
    risk_flags: list[str] = Field(default_factory=list)
    confidence: Literal["LOW", "MED", "HIGH"]
    strategy_rules_matched: list[str] = Field(default_factory=list)
    evidence_refs: list[str] = Field(default_factory=list)


class RejectionReason(BaseModel):
    """Diagnostic rejection text for a candidate; counterfactual membership is code-defined."""

    model_config = ConfigDict(extra="forbid")

    exchange: str
    symbol: str
    rejection_reason: str
    strategy_rules_failed: list[str] = Field(default_factory=list)


class AdvisoryResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    market_stance: MarketStance
    position_actions: list[PositionAction] = Field(default_factory=list)
    recommendations: list[RecommendationItem] = Field(default_factory=list)
    rejection_reasons: list[RejectionReason] = Field(default_factory=list)


def _norm_key(exchange: str, symbol: str) -> tuple[str, str]:
    return (str(exchange or "").strip().upper(), str(symbol or "").strip().upper())


def _contains_banned_phrase(text: str) -> str | None:
    lowered = text.lower()
    for phrase in BANNED_PHRASES:
        if re.search(rf"\b{re.escape(phrase)}\b", lowered):
            return phrase
    return None


def validate_advisory_response(
    payload: dict[str, Any],
    dossier: dict[str, Any],
    spec: AgentStrategySpec,
) -> dict[str, Any]:
    """Validate an LLM or fallback response against schema and hard strategy guardrails."""
    errors: list[str] = []
    warnings: list[str] = []

    try:
        parsed = AdvisoryResponse.model_validate(payload)
    except ValidationError as exc:
        return {
            "passed": False,
            "errors": [f"SCHEMA_VALIDATION_ERROR: {exc}"],
            "warnings": [],
            "parsed": None,
        }

    candidates_by_key = {
        _norm_key(item["exchange"], item["symbol"]): item
        for item in list(dossier.get("candidates") or [])
    }
    positions_by_scope_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    for scope, key_name in (("PAPER", "paper_positions"), ("ACTUAL", "actual_positions")):
        for item in list(dossier.get(key_name) or []):
            ex, sym = _norm_key(item["exchange"], item["symbol"])
            positions_by_scope_key[(scope, ex, sym)] = item

    # 1. Validate position_actions cover every dossier holding without hallucination or duplicates.
    seen_pos: set[tuple[str, str, str]] = set()
    for pos_act in parsed.position_actions:
        ex, sym = _norm_key(pos_act.exchange, pos_act.symbol)
        scope_key = (pos_act.portfolio_scope, ex, sym)
        if scope_key not in positions_by_scope_key:
            errors.append(
                f"GUARDRAIL_UNKNOWN_POSITION: {pos_act.portfolio_scope}:{ex}:{sym} is not in dossier positions"
            )
            continue
        if scope_key in seen_pos:
            errors.append(
                f"GUARDRAIL_DUPLICATE_POSITION_ACTION: {pos_act.portfolio_scope}:{ex}:{sym}"
            )
            continue
        seen_pos.add(scope_key)
        for text_val in (pos_act.reason, pos_act.invalidation):
            phrase = _contains_banned_phrase(text_val)
            if phrase:
                errors.append(
                    f"GUARDRAIL_BANNED_PHRASE: '{phrase}' in position action for {ex}:{sym}"
                )

    for scope_key in sorted(positions_by_scope_key):
        if scope_key not in seen_pos:
            errors.append(
                f"GUARDRAIL_MISSING_POSITION_ACTION: {scope_key[0]}:{scope_key[1]}:{scope_key[2]} omitted"
            )

    # 2. Validate recommendations & buy guardrails.
    market_ctx = dossier.get("market_context") or {}
    new_buys_allowed = market_ctx.get("new_buys_allowed") is True
    data_trust_status = str(market_ctx.get("data_trust_status") or "unknown").strip().lower()
    calendar_status = str(market_ctx.get("calendar_status") or "UNKNOWN").strip().upper()
    market_regime = str(market_ctx.get("market_regime") or "unknown").strip().lower()
    posture = spec.posture_for_regime(market_regime)

    # Only literal "trusted" permits new buys; degraded/legacy/blocked/unknown block buys.
    trust_ok = data_trust_status == "trusted"
    buys_permitted = (
        new_buys_allowed
        and trust_ok
        and calendar_status == "PASS"
        and posture.allow_new_buys
        and posture.max_buy_candidates > 0
    )

    allowed_stages_lower = {
        s.strip().lower() for s in spec.tunable_policy.lane_rules.allowed_buy_stages
    }
    max_ext = float(spec.tunable_policy.lane_rules.max_extension_pct_for_buy)
    allow_inv_only = bool(spec.tunable_policy.lane_rules.allow_investigator_only_buy)

    seen_recs: set[tuple[str, str]] = set()
    accepted_buy_keys: set[tuple[str, str]] = set()
    buy_count = 0

    for rec in parsed.recommendations:
        key = _norm_key(rec.exchange, rec.symbol)
        if key not in candidates_by_key:
            errors.append(
                f"GUARDRAIL_HALLUCINATED_CANDIDATE: {key[0]}:{key[1]} is not in dossier candidates"
            )
            continue
        if key in seen_recs:
            errors.append(f"GUARDRAIL_DUPLICATE_RECOMMENDATION: {key[0]}:{key[1]}")
            continue
        seen_recs.add(key)

        for text_val in (
            rec.thesis,
            rec.valuation_and_catalyst_read,
            rec.trigger,
            rec.invalidation,
        ):
            phrase = _contains_banned_phrase(text_val)
            if phrase:
                errors.append(
                    f"GUARDRAIL_BANNED_PHRASE: '{phrase}' in recommendation for {key[0]}:{key[1]}"
                )

        if rec.action == "BUY_CANDIDATE":
            buy_count += 1
            accepted_buy_keys.add(key)
            if not buys_permitted:
                errors.append(
                    f"GUARDRAIL_BUY_BLOCKED: BUY_CANDIDATE emitted for {key[0]}:{key[1]} "
                    f"when new_buys_allowed={new_buys_allowed}, trust={data_trust_status}, "
                    f"calendar={calendar_status}, regime_allow={posture.allow_new_buys}"
                )
            if not rec.trigger.strip():
                errors.append(
                    f"GUARDRAIL_MISSING_TRIGGER: BUY_CANDIDATE {key[0]}:{key[1]} requires trigger"
                )
            if not rec.invalidation.strip():
                errors.append(
                    f"GUARDRAIL_MISSING_INVALIDATION: BUY_CANDIDATE {key[0]}:{key[1]} requires invalidation"
                )
            if not [r for r in rec.evidence_refs if r.strip()]:
                errors.append(
                    f"GUARDRAIL_MISSING_EVIDENCE: BUY_CANDIDATE {key[0]}:{key[1]} requires evidence_refs"
                )

            cand = candidates_by_key[key]
            lane_conf = str(cand.get("lane_confluence") or "").strip().upper()
            if not allow_inv_only and lane_conf == "I" and not cand.get("final_review_selected"):
                errors.append(
                    f"GUARDRAIL_INVESTIGATOR_ONLY_BUY: {key[0]}:{key[1]} has Investigator-only evidence"
                )

            ext = cand.get("extension_pct")
            if isinstance(ext, (int, float)) and isfinite(float(ext)) and float(ext) > max_ext:
                errors.append(
                    f"GUARDRAIL_OVEREXTENDED_BUY: {key[0]}:{key[1]} extension_pct={ext:.2f} > {max_ext:.2f}"
                )

            stage = str(cand.get("stage") or "").strip().lower()
            if stage and stage not in allowed_stages_lower:
                errors.append(
                    f"GUARDRAIL_STAGE_INELIGIBLE_BUY: {key[0]}:{key[1]} stage='{cand.get('stage')}' not allowed"
                )

    if buy_count > posture.max_buy_candidates:
        errors.append(
            f"GUARDRAIL_MAX_BUY_EXCEEDED: emitted {buy_count} BUY_CANDIDATE items > limit {posture.max_buy_candidates}"
        )

    # 3. Validate diagnostic rejection_reasons against dossier candidates.
    seen_rej: set[tuple[str, str]] = set()
    for rej in parsed.rejection_reasons:
        key = _norm_key(rej.exchange, rej.symbol)
        if key not in candidates_by_key:
            errors.append(
                f"GUARDRAIL_UNKNOWN_REJECTED: {key[0]}:{key[1]} is not in dossier candidates"
            )
            continue
        if key in accepted_buy_keys:
            errors.append(
                f"GUARDRAIL_CONFLICTING_DECISION: {key[0]}:{key[1]} appears as BUY_CANDIDATE and in rejection_reasons"
            )
        if key in seen_rej:
            errors.append(f"GUARDRAIL_DUPLICATE_REJECTED: {key[0]}:{key[1]}")
            continue
        seen_rej.add(key)
        phrase = _contains_banned_phrase(rej.rejection_reason)
        if phrase:
            errors.append(
                f"GUARDRAIL_BANNED_PHRASE: '{phrase}' in rejection_reason for {key[0]}:{key[1]}"
            )

    for text_val in (
        parsed.market_stance.breadth_read,
        parsed.market_stance.risk_posture,
        parsed.market_stance.data_trust_note,
    ):
        phrase = _contains_banned_phrase(text_val)
        if phrase:
            errors.append(f"GUARDRAIL_BANNED_PHRASE: '{phrase}' in market_stance")

    if not trust_ok and "trust" not in parsed.market_stance.data_trust_note.lower():
        warnings.append("market_stance.data_trust_note should reference non-trusted state")

    return {
        "passed": len(errors) == 0,
        "errors": errors,
        "warnings": warnings,
        "parsed": parsed if len(errors) == 0 else None,
    }


__all__ = [
    "AdvisoryResponse",
    "BANNED_PHRASES",
    "MarketStance",
    "PositionAction",
    "RecommendationItem",
    "RejectionReason",
    "validate_advisory_response",
]
