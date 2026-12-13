"""Declarative, content-hashed strategy specification for the AI Strategy Agent."""

from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator
import yaml

from ai_trading_system.platform.db.paths import canonicalize_project_root

LOCKED_HARD_GUARDRAILS: dict[str, Any] = {
    "strategy_side": "LONG_ONLY",
    "respect_new_buys_allowed": True,
    "require_trusted_dq": True,
    "require_invalidation_level": True,
    "execution_authority": "ADVISORY_ONLY",
}


def canonical_json(payload: Any) -> str:
    """Serialize payload into deterministic canonical JSON."""
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
        allow_nan=False,
    )


class HardGuardrails(BaseModel):
    """Locked safety invariants that weekly proposals cannot relax."""

    model_config = ConfigDict(extra="forbid")

    strategy_side: Literal["LONG_ONLY"] = "LONG_ONLY"
    respect_new_buys_allowed: Literal[True] = True
    require_trusted_dq: Literal[True] = True
    require_invalidation_level: Literal[True] = True
    execution_authority: Literal["ADVISORY_ONLY"] = "ADVISORY_ONLY"


class RegimePosture(BaseModel):
    """Regime-specific recommendation ceiling and posture guidance."""

    model_config = ConfigDict(extra="forbid")

    max_buy_candidates: int = Field(ge=0, le=20)
    max_watchlist: int = Field(ge=0, le=30)
    allow_new_buys: bool
    posture_note: str = ""


class DossierLimits(BaseModel):
    """Bounds controlling how many rows enter the daily decision dossier."""

    model_config = ConfigDict(extra="forbid")

    max_investigate_rows: int = Field(default=20, ge=0, le=100)
    max_watch_rows: int = Field(default=5, ge=0, le=50)
    max_total_symbols: int = Field(default=40, ge=5, le=100)
    include_actual_journal: bool = False
    investigate_sort_order: list[str] = Field(
        default_factory=lambda: [
            "material_change",
            "final_review_selected",
            "lane_count",
            "allowed_stage",
            "rank_score",
            "priority",
        ]
    )


class LaneRules(BaseModel):
    """Stage, lane-confluence, and extension rules for entry candidates."""

    model_config = ConfigDict(extra="forbid")

    allowed_buy_stages: list[str] = Field(min_length=1)
    preferred_cohorts: list[str] = Field(min_length=1)
    require_final_review_or_multi_lane_for_buy: bool = True
    allow_investigator_only_buy: bool = False
    max_extension_pct_for_buy: float = Field(default=12.0, ge=0.0, le=50.0)


class PositionRules(BaseModel):
    """Trigger taxonomy for managing open paper and actual holdings."""

    model_config = ConfigDict(extra="forbid")

    exit_watch_triggers: list[str] = Field(default_factory=list)
    trim_watch_triggers: list[str] = Field(default_factory=list)


class TunablePolicy(BaseModel):
    """Version-bumpable strategy rules eligible for governed evolution."""

    model_config = ConfigDict(extra="forbid")

    regime_posture: dict[str, RegimePosture]
    dossier_limits: DossierLimits = Field(default_factory=DossierLimits)
    lane_rules: LaneRules
    position_rules: PositionRules = Field(default_factory=PositionRules)
    thesis_guidelines: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _validate_risk_off_posture(self) -> "TunablePolicy":
        normalized = {k.strip().lower(): v for k, v in self.regime_posture.items()}
        risk_off = normalized.get("risk_off")
        if risk_off is None:
            raise ValueError("regime_posture must define 'risk_off'")
        if risk_off.allow_new_buys or risk_off.max_buy_candidates != 0:
            raise ValueError(
                "risk_off posture must set allow_new_buys=false and max_buy_candidates=0"
            )
        self.regime_posture = normalized
        return self


class AgentStrategySpec(BaseModel):
    """Complete versioned strategy bundle driving the central AI Strategy Agent."""

    model_config = ConfigDict(extra="forbid")

    strategy_id: str = Field(min_length=1)
    version: int = Field(ge=1)
    description: str = ""
    hard_guardrails: HardGuardrails = Field(default_factory=HardGuardrails)
    tunable_policy: TunablePolicy

    def posture_for_regime(self, regime: str | None) -> RegimePosture:
        """Return posture for a regime, failing closed on unknown regimes."""
        key = str(regime or "").strip().lower()
        posture = self.tunable_policy.regime_posture.get(key)
        if posture is not None:
            return posture
        return RegimePosture(
            max_buy_candidates=0,
            max_watchlist=5,
            allow_new_buys=False,
            posture_note=f"Unrecognized regime '{key or 'unknown'}' fails closed to no new buys.",
        )


def compute_policy_hash(spec: AgentStrategySpec) -> str:
    """Return canonical SHA-256 hash of a validated AgentStrategySpec."""
    payload = spec.model_dump(mode="json")
    return sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def compute_dossier_selection_rule_hash(spec: AgentStrategySpec) -> str:
    """Return canonical SHA-256 hash of the dossier selection limits and ordering."""
    payload = spec.tunable_policy.dossier_limits.model_dump(mode="json")
    return sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def default_strategy_path(project_root: Path | str | None = None) -> Path:
    """Return the default v1 strategy YAML path under the repository root."""
    root = canonicalize_project_root(project_root)
    return root / "config" / "strategies" / "agent" / "strategy_v1.yaml"


def load_strategy_spec(
    path: Path | str | None = None,
    *,
    project_root: Path | str | None = None,
) -> tuple[AgentStrategySpec, str, str]:
    """Load, validate, and hash an AgentStrategySpec YAML file."""
    resolved = Path(path) if path is not None else default_strategy_path(project_root)
    raw_yaml = resolved.read_text(encoding="utf-8")
    loaded = yaml.safe_load(raw_yaml)
    if not isinstance(loaded, dict):
        raise ValueError(f"Strategy spec must be a YAML mapping: {resolved}")
    if "hard_guardrails" in loaded:
        raw_guardrails = loaded["hard_guardrails"]
        if not isinstance(raw_guardrails, dict) or raw_guardrails != LOCKED_HARD_GUARDRAILS:
            raise ValueError(
                "HARD_GUARDRAILS_MISMATCH: YAML hard_guardrails differs from code-locked constants"
            )
    spec = AgentStrategySpec.model_validate(loaded)
    return spec, raw_yaml, compute_policy_hash(spec)


__all__ = [
    "AgentStrategySpec",
    "DossierLimits",
    "HardGuardrails",
    "LOCKED_HARD_GUARDRAILS",
    "LaneRules",
    "PositionRules",
    "RegimePosture",
    "TunablePolicy",
    "canonical_json",
    "compute_dossier_selection_rule_hash",
    "compute_policy_hash",
    "default_strategy_path",
    "load_strategy_spec",
]
