"""Central AI Strategy Agent domain (AI-1: Daily Advisory & Ledger)."""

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
from ai_trading_system.domains.strategy_agent.spec import (
    AgentStrategySpec,
    LOCKED_HARD_GUARDRAILS,
    compute_dossier_selection_rule_hash,
    compute_policy_hash,
    load_strategy_spec,
)
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore
from ai_trading_system.domains.strategy_agent.validator import validate_advisory_response

__all__ = [
    "AdvisorRunResult",
    "AgentStrategySpec",
    "AgentStrategyStore",
    "BudgetBreachError",
    "LOCKED_HARD_GUARDRAILS",
    "PROMPT_TEMPLATE_HASH",
    "PROMPT_TEMPLATE_VERSION",
    "build_deterministic_fallback",
    "compute_dossier_selection_rule_hash",
    "compute_policy_hash",
    "extract_queue_controls",
    "load_strategy_spec",
    "run_daily_advisor",
    "validate_advisory_response",
]
