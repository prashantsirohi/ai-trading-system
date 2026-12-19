"""Portfolio-level constraint checks (post-sizing)."""

from __future__ import annotations

from collections.abc import Iterable

from ai_trading_system.domains.risk.config import RiskPolicyConfig
from ai_trading_system.domains.risk.contracts import (
    CandidateSignal,
    MarketSnapshot,
    PortfolioSnapshot,
    PositionSnapshot,
)

_NO_CAP = 10**12
_NO_STOP_RISK_PCT = 0.10  # same fallback as execution.portfolio.check_heat_gate


def _floor(value: float) -> int:
    return max(int(value + 1e-9), 0)


def position_risk(entry_price: float, stop_price: float | None, shares: int) -> float:
    """Money lost if the stop is hit; 10% of entry when there is no stop."""
    distance = entry_price * _NO_STOP_RISK_PCT if stop_price is None else max(entry_price - stop_price, 0.0)
    return distance * shares


def open_heat(positions: Iterable[PositionSnapshot]) -> float:
    return sum(position_risk(p.entry_price, p.stop_price, p.shares) for p in positions)


def share_caps(
    price: float,
    stop_price: float | None,
    sector: str,
    portfolio: PortfolioSnapshot,
    config: RiskPolicyConfig,
) -> dict[str, int]:
    """Largest share count each limit allows for a new position, keyed by reason."""
    c = config.constraints
    equity = max(float(portfolio.equity), 0.0)
    sector_value = float(portfolio.sector_exposure.get(sector, 0.0)) * equity
    caps = {
        "max_positions_reached": 0 if portfolio.open_positions_count >= c.max_concurrent_positions else _NO_CAP,
        "max_stock_weight_exceeded": _floor(equity * c.max_stock_weight_pct / 100.0 / price),
        "max_sector_exposure_exceeded": _floor((equity * c.max_sector_exposure_pct / 100.0 - sector_value) / price),
        "insufficient_cash": _floor(portfolio.cash / price),
    }
    if c.max_gross_exposure_pct is not None:
        invested = max(equity - portfolio.cash, 0.0)
        caps["max_gross_exposure_exceeded"] = _floor((equity * c.max_gross_exposure_pct / 100.0 - invested) / price)
    if c.max_portfolio_heat_pct is not None:
        room = equity * c.max_portfolio_heat_pct / 100.0 - open_heat(portfolio.positions)
        per_share = position_risk(price, stop_price, 1)
        caps["max_portfolio_heat_exceeded"] = _floor(room / per_share) if per_share > 0 else _NO_CAP
    return caps


def max_fill_shares(
    price: float,
    stop_price: float | None,
    sector: str,
    portfolio: PortfolioSnapshot,
    config: RiskPolicyConfig,
) -> int:
    """Shares that satisfy every limit at ``price`` (0 when any limit blocks)."""
    if price <= 0 or portfolio.equity <= 0:
        return 0
    return min(share_caps(price, stop_price, sector, portfolio, config).values())


def check_constraints(
    candidate: CandidateSignal,
    market: MarketSnapshot,
    shares: int,
    portfolio: PortfolioSnapshot,
    config: RiskPolicyConfig,
    initial_stop: float | None = None,
) -> tuple[bool, list[str]]:
    """Return ``(allowed, reasons)`` after sizing is known."""
    if max(float(portfolio.equity), 0.0) <= 0 or market.close <= 0:
        return False, ["zero_equity"]
    caps = share_caps(market.close, initial_stop, candidate.sector, portfolio, config)
    reasons = [reason for reason, cap in caps.items() if shares > cap]
    return (not reasons), reasons
