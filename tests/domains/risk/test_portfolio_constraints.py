"""Constraint tests."""

from dataclasses import replace

from ai_trading_system.domains.risk import PortfolioSnapshot
from ai_trading_system.domains.risk.portfolio_constraints import check_constraints


def test_allows_within_limits(candidate, market, empty_portfolio, base_config):
    # 100 shares * 100 close = 10_000 → 1% of 1M, well under 12% cap
    allowed, reasons = check_constraints(candidate, market, 100, empty_portfolio, base_config)
    assert allowed is True
    assert reasons == []


def test_blocks_when_stock_weight_exceeded(candidate, market, empty_portfolio, base_config):
    # 2000 shares * 100 = 200_000 → 20% of 1M, breaks 12% cap
    allowed, reasons = check_constraints(candidate, market, 2000, empty_portfolio, base_config)
    assert allowed is False
    assert "max_stock_weight_exceeded" in reasons


def test_blocks_when_sector_cap_exceeded(candidate, market, base_config):
    portfolio = PortfolioSnapshot(
        cash=1_000_000.0,
        equity=1_000_000.0,
        positions=(),
        sector_exposure={"TECH": 0.28},  # already 28%, adding 5% → 33% > 30%
    )
    allowed, reasons = check_constraints(candidate, market, 500, portfolio, base_config)
    assert allowed is False
    assert "max_sector_exposure_exceeded" in reasons


def test_blocks_when_max_positions_reached(candidate, market, base_config, make_position):
    portfolio = PortfolioSnapshot(
        cash=1_000_000.0,
        equity=1_000_000.0,
        positions=tuple(make_position(symbol_id=f"S{i}") for i in range(8)),
        sector_exposure={},
    )
    allowed, reasons = check_constraints(candidate, market, 50, portfolio, base_config)
    assert allowed is False
    assert "max_positions_reached" in reasons


def test_zero_equity_blocked(candidate, market, base_config):
    portfolio = PortfolioSnapshot(cash=0.0, equity=0.0)
    allowed, reasons = check_constraints(candidate, market, 100, portfolio, base_config)
    assert allowed is False
    assert "zero_equity" in reasons


def test_blocks_when_cash_insufficient(candidate, market, base_config):
    portfolio = PortfolioSnapshot(cash=5_000.0, equity=1_000_000.0)
    allowed, reasons = check_constraints(candidate, market, 100, portfolio, base_config)
    assert (allowed, reasons) == (False, ["insufficient_cash"])


def test_gross_exposure_only_enforced_when_set(candidate, market, base_config):
    portfolio = PortfolioSnapshot(cash=700_000.0, equity=1_000_000.0)  # 30% invested
    assert check_constraints(candidate, market, 500, portfolio, base_config)[0] is True
    capped = replace(base_config, constraints=replace(base_config.constraints, max_gross_exposure_pct=33.0))
    allowed, reasons = check_constraints(candidate, market, 500, portfolio, capped)
    assert (allowed, reasons) == (False, ["max_gross_exposure_exceeded"])


def test_heat_uses_stop_and_ten_percent_fallback(candidate, market, base_config, make_position):
    cfg = replace(base_config, constraints=replace(base_config.constraints, max_portfolio_heat_pct=1.0))
    # Existing position without a stop: 10% of 95 * 100 shares = 950 of the 10_000 budget.
    portfolio = PortfolioSnapshot(
        cash=900_000.0, equity=1_000_000.0, positions=(make_position(stop_price=None),)
    )
    # 100 shares with stop 98 add 200 -> 1_150 <= 10_000.
    assert check_constraints(candidate, market, 100, portfolio, cfg, initial_stop=98.0)[0] is True
    # 5_000 shares add 10_000 -> over budget.
    allowed, reasons = check_constraints(candidate, market, 5_000, portfolio, cfg, initial_stop=98.0)
    assert "max_portfolio_heat_exceeded" in reasons
    # No stop given: 10% of price = 10 per share, so 1_000 shares add 10_000 -> over budget.
    assert "max_portfolio_heat_exceeded" in check_constraints(candidate, market, 1_000, portfolio, cfg)[1]
    assert "max_portfolio_heat_exceeded" not in check_constraints(candidate, market, 900, portfolio, cfg)[1]
