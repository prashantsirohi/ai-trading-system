"""Unit tests for declarative AgentStrategySpec validation and hashing."""

from __future__ import annotations

from pathlib import Path

from pydantic import ValidationError
import pytest
import yaml

from ai_trading_system.domains.strategy_agent.spec import (
    AgentStrategySpec,
    LOCKED_HARD_GUARDRAILS,
    compute_dossier_selection_rule_hash,
    compute_policy_hash,
    load_strategy_spec,
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def test_load_default_strategy_v1_is_deterministic_and_paper_only() -> None:
    spec1, raw1, hash1 = load_strategy_spec(project_root=_repo_root())
    spec2, raw2, hash2 = load_strategy_spec(project_root=_repo_root())

    assert spec1.strategy_id == "central_swing_advisor"
    assert spec1.version == 1
    assert raw1 == raw2
    assert hash1 == hash2
    assert len(hash1) == 64
    assert compute_policy_hash(spec1) == hash1
    assert spec1.hard_guardrails.model_dump(mode="json") == LOCKED_HARD_GUARDRAILS
    # Decision 2: paper-only by default.
    assert spec1.tunable_policy.dossier_limits.include_actual_journal is False


def test_dossier_selection_rule_hash_tracks_limits_and_sort_order() -> None:
    spec, _, _ = load_strategy_spec(project_root=_repo_root())
    h1 = compute_dossier_selection_rule_hash(spec)
    mutated = spec.model_copy(deep=True)
    mutated.tunable_policy.dossier_limits.investigate_sort_order = [
        "rank_score",
        "priority",
    ]
    h2 = compute_dossier_selection_rule_hash(mutated)
    assert len(h1) == 64
    assert h1 != h2


def test_load_strategy_spec_rejects_hard_guardrail_tampering(tmp_path: Path) -> None:
    payload = yaml.safe_load(
        (_repo_root() / "config" / "strategies" / "agent" / "strategy_v1.yaml").read_text()
    )
    payload["hard_guardrails"]["strategy_side"] = "LONG_SHORT"
    bad_yaml = tmp_path / "bad_strategy.yaml"
    bad_yaml.write_text(yaml.safe_dump(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="HARD_GUARDRAILS_MISMATCH"):
        load_strategy_spec(bad_yaml)


def test_unknown_field_is_rejected() -> None:
    payload = yaml.safe_load(
        (_repo_root() / "config" / "strategies" / "agent" / "strategy_v1.yaml").read_text()
    )
    payload["unexpected_key"] = True
    with pytest.raises(ValidationError):
        AgentStrategySpec.model_validate(payload)


@pytest.mark.parametrize(
    ("section", "field", "bad_value"),
    [
        ("hard_guardrails", "strategy_side", "LONG_SHORT"),
        ("hard_guardrails", "respect_new_buys_allowed", False),
        ("hard_guardrails", "require_trusted_dq", False),
        ("hard_guardrails", "require_invalidation_level", False),
        ("hard_guardrails", "execution_authority", "LIVE"),
    ],
)
def test_hard_guardrails_cannot_be_relaxed(section: str, field: str, bad_value: object) -> None:
    payload = yaml.safe_load(
        (_repo_root() / "config" / "strategies" / "agent" / "strategy_v1.yaml").read_text()
    )
    payload[section][field] = bad_value
    with pytest.raises(ValidationError):
        AgentStrategySpec.model_validate(payload)


def test_risk_off_must_forbid_new_buys() -> None:
    payload = yaml.safe_load(
        (_repo_root() / "config" / "strategies" / "agent" / "strategy_v1.yaml").read_text()
    )
    payload["tunable_policy"]["regime_posture"]["risk_off"]["allow_new_buys"] = True
    with pytest.raises(ValidationError):
        AgentStrategySpec.model_validate(payload)


def test_unrecognized_regime_fails_closed() -> None:
    spec, _, _ = load_strategy_spec(project_root=_repo_root())
    posture = spec.posture_for_regime("unknown_regime")
    assert posture.allow_new_buys is False
    assert posture.max_buy_candidates == 0
