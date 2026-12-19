"""Contracts shared across ranking domain services."""

from __future__ import annotations

from dataclasses import dataclass


RANK_INPUT_CONTRACT_VERSION = "point_in_time_multi_exchange_v4"


@dataclass(frozen=True)
class RankFactorDefinition:
    """Describe a raw factor input and its normalized score column."""

    weight_key: str
    raw_column: str
    score_column: str


PRIMARY_FACTORS: tuple[RankFactorDefinition, ...] = (
    RankFactorDefinition("relative_strength", "rel_strength", "rel_strength_score"),
    RankFactorDefinition("volume_intensity", "volume_intensity_normalized", "vol_intensity_score"),
    RankFactorDefinition("trend_persistence", "trend_score", "trend_score_score"),
    RankFactorDefinition("momentum_acceleration", "momentum_acceleration", "momentum_acceleration_score"),
    RankFactorDefinition("proximity_highs", "prox_high", "prox_high_score"),
    RankFactorDefinition("delivery_pct", "delivery_pct", "delivery_pct_score"),
    RankFactorDefinition("above_200dma", "above_200dma_pct", "above_200dma_score"),
)

# Composite weights are state-only: ranking answers "is this stock in a strong regime?"
# Volume and delivery are event signals — they belong in the breakout/pattern layer
# for confirmation, not in the daily cross-sectional rank. Kept at 0 here so the score
# columns are still emitted for downstream consumers.
DEFAULT_FACTOR_WEIGHTS: dict[str, float] = {
    "relative_strength": 0.38,
    "volume_intensity": 0.0,
    "trend_persistence": 0.22,
    "momentum_acceleration": 0.0,
    "proximity_highs": 0.18,
    "delivery_pct": 0.0,
    "sector_strength": 0.22,
    # above_200dma starts at 0.0 (registered but inactive) — matches the
    # dormant-factor pattern. Cross-section IC over 2022-2024 was the most
    # regime-robust of price-only factors; the ranking-weight optimiser
    # (planned) will set the live weight.
    "above_200dma": 0.0,
}

# TODO(Phase 2): fix RS/proximity overlap; define trend_persistence formally;
# add IC tracking; activate new weights only after IC/backtest evidence.

STAGE2_FRESH_BARS_MAX = 8
STAGE2_MID_BARS_MAX = 15
STAGE2_FRESHNESS_BONUS = 4.0
STAGE2_MID_FRESHNESS_BONUS = 2.0
STAGE2_TRANSITION_BONUS = 5.0
STAGE2_TRANSITION_BONUS_BARS_MAX = 8

RANK_MODES: tuple[str, ...] = (
    "default",
    "momentum",
    "breakout",
    "defensive",
    "watchlist",
    "stage2_breakout",  # Stage 2 uptrend filter + breakout focus
)

RANKED_SIGNAL_COLUMNS: tuple[str, ...] = (
    "symbol_id",
    "exchange",
    "close",
    "composite_score",
    "composite_score_adjusted",
    "rank_mode",
    "eligible_rank",
    "rank_position",
    "rejection_reasons",
    "penalty_score",
    "rank_confidence",
    "signal_age",
    "signal_decay_score",
    "previous_rank_position",
    "rank_delta",
    "score_delta",
    "rank_change_limit",
    "rel_strength_score",
    "vol_intensity_score",
    "trend_score_score",
    "momentum_acceleration_score",
    "prox_high_score",
    "delivery_pct_score",
    "sector_strength_score",
    "above_200dma_score",
    "rel_strength",
    "vol_intensity",
    "volume_intensity_normalized",
    "momentum_acceleration",
    "trend_score",
    "prox_high",
    "delivery_pct",
    "above_200dma_pct",
    "sector_rs_value",
    "stock_vs_sector_value",
    "sector_name",
    "high_52w",
    "prox_lookback_days",
    "is_short_history",
    "vol_20_avg",
    "adx_14",
    "sma_11",
    "sma_20",
    "sma_50",
    "sma_200",
    "sma50_slope_20d_pct",
    "sma150_slope_20d_pct",
    "sma50_sma200_gap_pct",
    "sma50_sma200_gap_delta_5d",
    "sma50_sma200_gap_delta_20d",
    "sma50_sma200_gap_delta_60d",
    "sma20_sma50_gap_pct",
    "sma20_sma50_gap_delta_10d",
    "golden_cross_days_since",
    "golden_cross_failed",
    "swing_low_20",
    "volume",
    "timestamp",
    "return_5",
    "return_10",
    "return_20",
    "return_60",
    "return_120",
    "volume_zscore_20",
    "exhaustion_penalty",
    "exhaustion_flag",
    "pivot_distance_penalty",
    "distance_from_pivot_atr",
    "sector_rank_within_sector",
    "sector_total_symbols",
    # Stage 2 uptrend enrichment columns (added in Sprint 1)
    "stage2_score",
    "is_stage2_structural",
    "is_stage2_candidate",
    "is_stage2_uptrend",
    "stage2_label",
    "stage2_hard_fail_reason",
    "stage2_fail_reason",
    "stage2_score_bonus",
    "stage2_freshness_bonus",
    "stage2_transition_bonus",
    "stage2_age_warning",
    "weekly_stage_label",
    "weekly_stage_confidence",
    "weekly_stage_transition",
    "bars_in_stage",
    "stage_entry_date",
    "weekly_stage_source",
    "weekly_stage_as_of",
    "weekly_stage_age_days",
    "weekly_stage_source_hash",
    "weekly_stage_fallback_reason",
    "rs_vs_nifty_5",
    "rs_vs_nifty_10",
    "rs_vs_nifty_20",
    "rs_vs_nifty_60",
    "rs_vs_nifty_120",
    "rs_vs_nifty_score",
    "sma200_slope_20d_pct",
    "sma_150",
    # Phase 1A persisted quant features (visibility only; not score inputs)
    "phase1_feature_date",
    "realized_vol_20",
    "realized_vol_60",
    "beta_to_nifty_60",
    "beta_to_nifty_60_obs",
    "max_drawdown_63",
    "max_drawdown_126",
    "atr_pct",
    "avg_value_traded_20",
    "liquidity_score",
    "delivery_pct_latest",
    "delivery_pct_5d_avg",
    "delivery_pct_20d_avg",
    "delivery_pct_change_5d",
    "delivery_pct_vs_20d",
    "delivery_trend_score",
)
