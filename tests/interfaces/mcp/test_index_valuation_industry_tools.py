"""Tests for benchmark index, sectoral valuation, and industry RS MCP tools."""

from __future__ import annotations

import duckdb
import pytest

from ai_trading_system.domains.features.industry_rs import ensure_industry_rs_schema
from ai_trading_system.domains.features.universe_index import ensure_index_catalog_tables
from ai_trading_system.domains.features.valuation_schema import ensure_valuation_schema
from ai_trading_system.interfaces.mcp.context import McpContext
from ai_trading_system.interfaces.mcp.tools.indices import (
    get_benchmark_index,
    get_industry_rs,
    get_sector_valuation,
)


def _seed_indices_and_valuation(ctx: McpContext, connection_guard) -> None:
    with connection_guard.paused():
        ensure_index_catalog_tables(ctx.ohlcv_db)
        with duckdb.connect(str(ctx.ohlcv_db)) as conn:
            ensure_valuation_schema(conn)
            ensure_industry_rs_schema(conn)
            conn.execute(
                """
                INSERT INTO _index_catalog (index_code, date, open, high, low, close, volume, provider)
                VALUES
                    ('UNIV_TOP1000', DATE '2026-01-05', 100.0, 100.0, 100.0, 100.0, 0, 'derived'),
                    ('UNIV_TOP1000', DATE '2026-01-06', 102.0, 102.0, 102.0, 102.0, 0, 'derived'),
                    ('UNIV_TOP1000', DATE '2026-01-09', 105.0, 105.0, 105.0, 105.0, 0, 'derived')
                """
            )
            conn.execute(
                """
                INSERT INTO _universe_index_diagnostics (
                    index_code, date, rebalance_date, n_members, n_used, n_missing,
                    used_ratio, daily_return, index_level, quality_flag
                ) VALUES
                    ('UNIV_TOP1000', DATE '2026-01-05', DATE '2026-01-01', 1000, 990, 10, 0.99, 0.0, 100.0, 'ok'),
                    ('UNIV_TOP1000', DATE '2026-01-06', DATE '2026-01-01', 1000, 995, 5, 0.995, 0.02, 102.0, 'ok'),
                    ('UNIV_TOP1000', DATE '2026-01-09', DATE '2026-01-01', 1000, 998, 2, 0.998, 0.0294, 105.0, 'ok')
                """
            )
            conn.execute(
                """
                INSERT INTO universe_index_daily VALUES
                    ('UNIV_TOP1000_MCAP', 'equal_weight', DATE '2026-01-05', 1000.0, NULL, 1000, 1e6, 5e4, 20.0, 0.05),
                    ('UNIV_TOP1000_MCAP', 'equal_weight', DATE '2026-01-06', 1015.0, 0.015, 1000, 1.01e6, 5e4, 20.2, 0.0495)
                """
            )
            conn.execute(
                """
                INSERT INTO sector_valuation_daily (
                    universe_id, date, sector_name, constituent_count,
                    positive_earnings_count, loss_making_count, total_market_cap_cr,
                    total_ttm_profit_cr, pe_ttm, pe_ttm_profitable_only,
                    pe_median, pe_trimmed_avg, earnings_yield, loss_mcap_pct,
                    earnings_coverage_pct, quality_flag,
                    level_equal_weight, return_1d_ew, level_mcap_weight, return_1d_mcap
                ) VALUES
                    ('UNIV_TOP1000_MCAP', DATE '2026-01-05', 'IT', 20, 18, 2, 10000.0, 400.0, 25.0, 24.0, 26.0, 25.5, 0.04, 0.05, 0.95, 'ok', 1000.0, NULL, 1000.0, NULL),
                    ('UNIV_TOP1000_MCAP', DATE '2026-01-06', 'IT', 20, 18, 2, 10200.0, 400.0, 25.5, 24.5, 26.5, 26.0, 0.039, 0.05, 0.95, 'ok', 1020.0, 0.02, 1018.0, 0.018),
                    ('UNIV_TOP1000_MCAP', DATE '2026-01-06', 'Metals', 10, 8, 2, 5000.0, -50.0, NULL, 15.0, 14.0, 14.5, -0.01, 0.30, 0.90, 'negative_earnings', 990.0, -0.01, 992.0, -0.008)
                """
            )
            conn.execute(
                """
                INSERT INTO valuation_cycle_features (
                    entity_type, entity_id, date, pe_ttm, earnings_yield,
                    pe_pctile_3y, pe_pctile_5y, pe_pctile_10y,
                    pe_median_5y, pe_avg_5y, pe_200dma, pe_distance_from_200dma,
                    pe_zscore_3y, pe_zscore_5y, pe_zscore_10y,
                    valuation_zone, cycle_signal
                ) VALUES
                    ('sector', 'UNIV_TOP1000_MCAP:IT', DATE '2026-01-06', 25.5, 0.039, 55.0, 50.0, 48.0, 25.0, 25.2, 24.0, 6.25, 0.2, 0.1, 0.05, 'fair', 'neutral')
                """
            )
            conn.execute(
                """
                INSERT INTO industry_rs_daily VALUES
                    (DATE '2026-01-05', 'Private Banks', 'Financials', 10, FALSE, 100.0, 0.0, 0.80, 0.05, 0.70, 0.65, 0.72, 0.68),
                    (DATE '2026-01-06', 'Private Banks', 'Financials', 10, FALSE, 102.0, 0.02, 0.90, 0.06, 0.75, 0.70, 0.785, 0.71),
                    (DATE '2026-01-06', 'Insurance', 'Financials', 3, TRUE, 104.0, 0.03, NULL, 0.08, 0.80, 0.75, NULL, 0.71)
                """
            )


def test_get_benchmark_index_catalog_and_valuation_sources(ctx: McpContext, connection_guard) -> None:
    _seed_indices_and_valuation(ctx, connection_guard)

    cat = get_benchmark_index(ctx, as_of="2026-01-06")
    assert cat["meta"]["as_of_status"] == "EXACT"
    assert cat["meta"]["as_of_effective"] == "2026-01-06"
    assert [row["level"] for row in cat["data"]] == [100.0, 102.0]
    assert cat["data"][-1]["quality_flag"] == "ok"

    val = get_benchmark_index(ctx, index_code="UNIV_TOP1000_MCAP", source="valuation_index", as_of="2026-01-06")
    assert [row["level"] for row in val["data"]] == [1000.0, 1015.0]

    with pytest.raises(ValueError, match="Unsupported source"):
        get_benchmark_index(ctx, source="bad")
    with pytest.raises(ValueError, match="Unsupported index_type"):
        get_benchmark_index(ctx, source="valuation_index", index_type="bad")


def test_get_sector_valuation_cross_section_and_history(ctx: McpContext, connection_guard) -> None:
    _seed_indices_and_valuation(ctx, connection_guard)

    cs = get_sector_valuation(ctx, as_of="2026-01-06")
    assert cs["meta"]["as_of_status"] == "EXACT"
    assert [row["sector_name"] for row in cs["data"]] == ["IT", "Metals"]
    it_row = cs["data"][0]
    assert it_row["pe_200dma"] == 24.0
    assert it_row["level_equal_weight"] == 1020.0
    assert it_row["valuation_zone"] == "fair"
    metals_row = cs["data"][1]
    assert metals_row["pe_ttm"] is None
    assert metals_row["pe_ttm_profitable_only"] == 15.0
    assert metals_row["quality_flag"] == "negative_earnings"

    hist = get_sector_valuation(ctx, sector="IT", from_date="2026-01-05", as_of="2026-01-06")
    assert [row["date"] for row in hist["data"]] == ["2026-01-05", "2026-01-06"]


def test_get_industry_rs_filters_sparsity_and_history(ctx: McpContext, connection_guard) -> None:
    _seed_indices_and_valuation(ctx, connection_guard)

    active = get_industry_rs(ctx, system_sector="Financials", as_of="2026-01-06")
    assert [row["industry_group"] for row in active["data"]] == ["Private Banks"]
    assert active["data"][0]["industry_rs_final"] == pytest.approx(0.785)

    with_sparse = get_industry_rs(ctx, system_sector="Financials", include_sparse=True, as_of="2026-01-06")
    assert {row["industry_group"] for row in with_sparse["data"]} == {"Private Banks", "Insurance"}
    ins = [row for row in with_sparse["data"] if row["industry_group"] == "Insurance"][0]
    assert ins["sparse_industry"] is True
    assert ins["industry_rs_final"] is None
    assert ins["fallback_sector_rs"] == pytest.approx(0.71)

    hist = get_industry_rs(ctx, industry_group="Private Banks", as_of="2026-01-06")
    assert [row["date"] for row in hist["data"]] == ["2026-01-05", "2026-01-06"]


def test_new_tools_fail_closed_when_tables_missing(ctx: McpContext) -> None:
    assert get_benchmark_index(ctx, as_of="2026-01-06")["meta"]["as_of_status"] == "NO_DATA_AS_OF"
    assert get_sector_valuation(ctx, as_of="2026-01-06")["meta"]["as_of_status"] == "NO_DATA_AS_OF"
    assert get_industry_rs(ctx, as_of="2026-01-06")["meta"]["as_of_status"] == "NO_DATA_AS_OF"
