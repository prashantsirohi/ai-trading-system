"""Regime overlay helpers in the optimisation backtest adapter."""

import pandas as pd
import pytest

from ai_trading_system.analytics.regime import RegimeProfile
from ai_trading_system.domains.risk import RiskPolicyConfig
from ai_trading_system.research.optimization.backtest_adapter import (
    _filter_rank_frame,
    _risk_config_from_profile,
)


def _profile(**kw) -> RegimeProfile:
    base = dict(
        regime="neutral", min_score=72, rank_top_n=2, max_exposure=0.5, max_positions=6,
        max_sector_exposure=0.25, max_single_stock_weight=0.08, atr_stop_mult=2.3,
        breakout_mode="normal", allow_pyramiding=False, risk_per_trade_pct=0.40, name="p",
    )
    base.update(kw)
    return RegimeProfile(**base)


def test_filter_sorts_by_rank_position_not_boolean_eligible_rank():
    frame = pd.DataFrame(
        {
            "symbol_id": ["C", "A", "B"],
            "composite_score": [90.0, 95.0, 80.0],
            "eligible_rank": [True, True, True],
            "rank_position": [3, 1, 2],
        }
    )
    assert list(_filter_rank_frame(frame, _profile()).symbol_id) == ["A", "B"]


def test_filter_keeps_row_order_without_rank_position():
    frame = pd.DataFrame(
        {"symbol_id": ["C", "A", "B"], "composite_score": [90.0, 95.0, 80.0], "eligible_rank": [True] * 3}
    )
    assert list(_filter_rank_frame(frame, _profile()).symbol_id) == ["C", "A"]


def test_risk_config_from_profile_uses_regime_stop_and_limits():
    out = _risk_config_from_profile(RiskPolicyConfig(name="base"), _profile())
    assert out.name == "base_p_neutral"
    assert out.stop.atr_multiple == 2.3
    assert out.constraints.max_gross_exposure_pct == pytest.approx(50.0)
    assert out.sizing.risk_per_trade_pct == 0.40
