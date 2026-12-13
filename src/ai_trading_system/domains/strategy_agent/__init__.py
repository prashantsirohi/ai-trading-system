"""Central AI Strategy Agent domain (AI-1 Daily Advisory & AI-3 Weekly M2 Review)."""

from __future__ import annotations

from ai_trading_system.domains.strategy_agent.daily_advisor import (
    AdvisorRunResult,
    BudgetBreachError,
    PROMPT_TEMPLATE_HASH,
    PROMPT_TEMPLATE_VERSION,
    build_deterministic_fallback,
    run_daily_advisor,
)
from ai_trading_system.domains.strategy_agent.dossier import extract_queue_controls
from ai_trading_system.domains.strategy_agent.outcomes import (
    evaluate_m2_evidence_gate,
    mature_outcomes,
)
from ai_trading_system.domains.strategy_agent.spec import (
    AgentStrategySpec,
    LOCKED_HARD_GUARDRAILS,
    compute_dossier_selection_rule_hash,
    compute_policy_hash,
    load_strategy_spec,
)
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore
from ai_trading_system.domains.strategy_agent.validator import validate_advisory_response
from ai_trading_system.domains.strategy_agent.weekly_reviewer import (
    WeeklyReviewResult,
    run_weekly_review,
)

__all__ = [
    "AdvisorRunResult",
    "AgentStrategySpec",
    "AgentStrategyStore",
    "BudgetBreachError",
    "LOCKED_HARD_GUARDRAILS",
    "PROMPT_TEMPLATE_HASH",
    "PROMPT_TEMPLATE_VERSION",
    "WeeklyReviewResult",
    "build_deterministic_fallback",
    "compute_dossier_selection_rule_hash",
    "compute_policy_hash",
    "evaluate_m2_evidence_gate",
    "extract_queue_controls",
    "load_strategy_spec",
    "mature_outcomes",
    "run_daily_advisor",
    "run_weekly_review",
    "validate_advisory_response",
]
