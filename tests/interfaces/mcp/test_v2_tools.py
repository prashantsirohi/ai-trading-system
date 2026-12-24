"""MCP v2 pattern, fundamental-discovery and full-universe contracts."""

from __future__ import annotations

import duckdb
import pytest

from ai_trading_system.interfaces.mcp.context import McpContext, McpProfile
from ai_trading_system.interfaces.mcp.envelope import FutureDataError, envelope
from ai_trading_system.interfaces.mcp.tools.fundamental_discovery import (
    get_fundamental_lane_overview,
    get_fundamental_thesis,
    get_fundamental_thesis_history,
    screen_fundamental_theses,
)
from ai_trading_system.interfaces.mcp.tools.patterns import (
    get_pattern_detail,
    get_pattern_history,
)
from ai_trading_system.interfaces.mcp.tools.screen import screen_universe
from ai_trading_system.interfaces.mcp.tools.governance import (
    get_artifact_lineage, get_data_freshness, get_data_quality_status, get_pipeline_run,
)
from ai_trading_system.interfaces.mcp.tools.lifecycle import (
    get_candidate_history, get_candidate_status, get_investigator_evidence,
    get_opportunity_episode,
)
from ai_trading_system.interfaces.mcp.tools.sector_leadership import get_sector_leadership


def test_pattern_detail_and_history_are_operational_and_point_in_time(ctx: McpContext) -> None:
    detail = get_pattern_detail(ctx, "AAA", as_of="2026-01-06")
    assert detail["data"][0]["trade_date"] == "2026-01-06"
    assert detail["meta"]["actionable"] is True
    assert detail["meta"]["shadow_pattern_lane_included"] is False
    history = get_pattern_history(ctx, "AAA", as_of="2026-01-07")
    assert [row["trade_date"] for row in history["data"]] == [
        "2026-01-05", "2026-01-06", "2026-01-07"
    ]


def test_fundamental_thesis_is_separate_and_has_all_seven_evaluations(ctx: McpContext) -> None:
    response = get_fundamental_thesis(ctx, "AAA", as_of="2026-01-09")
    assert response["data"]["classification"]["primary_thesis"] == "QUALITY_COMPOUNDER"
    assert response["data"]["projection"]["admission_eligible"] is True
    assert len(response["data"]["evaluations"]) == 7
    assert response["data"]["change"]["previous_source_data_hash"] == "hash-old"
    assert response["meta"]["lane"] == "fundamental_discovery"


def test_fundamental_history_and_cross_section_pin_the_cutoff(ctx: McpContext) -> None:
    history = get_fundamental_thesis_history(ctx, "AAA", as_of="2026-01-07")
    assert [row["projection"]["projection_date"] for row in history["data"]] == [
        "2026-01-05", "2026-01-06", "2026-01-07"
    ]
    screened = screen_fundamental_theses(
        ctx, as_of="2026-01-07", primary_thesis="QUALITY_COMPOUNDER",
        admission_eligible=True,
    )
    assert screened["meta"]["projection_date"] == "2026-01-07"
    assert [row["symbol_id"] for row in screened["data"]] == ["AAA"]
    overview = get_fundamental_lane_overview(ctx, as_of="2026-01-07")
    assert overview["data"]["primary_thesis_counts"]["QUALITY_COMPOUNDER"] == 1


def test_fundamental_future_created_or_available_rows_are_excluded(ctx: McpContext, connection_guard) -> None:
    with connection_guard.paused():
        with duckdb.connect(str(ctx.fundamentals_db)) as conn:
            conn.execute(
                """INSERT INTO fundamental_thesis_classification VALUES (
                    'future','AAA','NSE',CAST('2026-01-06' AS DATE),'hash-future','standalone',
                    CAST('2025-12-31' AS DATE),CAST('2026-01-08' AS DATE),
                    'CAPITAL_RETURN_INCOME','[]','QUALIFIED','[]','{}','taxonomy-v1','rules-v1',
                    'future',CAST('2026-01-08' AS TIMESTAMP))"""
            )
            conn.execute(
                """INSERT INTO fundamental_thesis_projection VALUES (
                    'future-p','AAA','NSE',CAST('2026-01-06' AS DATE),'hash-future',
                    'CAPITAL_RETURN_INCOME','[]','stage_2_advancing',TRUE,'[]','{}',
                    'taxonomy-v1','rules-v1','admission-v1','future',CAST('2026-01-08' AS TIMESTAMP))"""
            )
    response = get_fundamental_thesis(ctx, "AAA", as_of="2026-01-06")
    assert response["data"]["classification"]["source_data_hash"] == "hash-new"


def test_fundamental_cross_sections_accept_nullable_source_dates(
    ctx: McpContext, connection_guard
) -> None:
    with connection_guard.paused():
        with duckdb.connect(str(ctx.fundamentals_db)) as conn:
            conn.execute(
                """INSERT INTO fundamental_thesis_classification VALUES (
                    'nullable','BBB','NSE',CAST('2026-01-07' AS DATE),'hash-nullable',
                    'standalone',NULL,NULL,NULL,'[]','INELIGIBLE','[]','{}',
                    'taxonomy-v1','rules-v1','nullable',CAST('2026-01-07' AS TIMESTAMP))"""
            )
            conn.execute(
                """INSERT INTO fundamental_thesis_projection VALUES (
                    'nullable-p','BBB','NSE',CAST('2026-01-07' AS DATE),'hash-nullable',
                    NULL,'[]',NULL,FALSE,'[\"MISSING_SOURCE_EVIDENCE\"]','{}',
                    'taxonomy-v1','rules-v1','admission-v1','nullable',
                    CAST('2026-01-07' AS TIMESTAMP))"""
            )

    screened = screen_fundamental_theses(ctx, as_of="2026-01-07")
    assert {row["symbol_id"] for row in screened["data"]} == {"AAA", "BBB"}
    overview = get_fundamental_lane_overview(ctx, as_of="2026-01-07")
    assert overview["data"]["symbols_observed"] == 2


def test_missing_fundamental_tables_fail_closed_without_creating_schema(
    tmp_path, monkeypatch, connection_guard
) -> None:
    root = tmp_path / "empty-data"
    root.mkdir()
    db_path = root / "fundamentals.duckdb"
    with connection_guard.paused():
        duckdb.connect(str(db_path)).close()
    monkeypatch.setenv("DATA_ROOT", str(root))
    empty_ctx = McpContext.from_env(McpProfile.FIXTURE)
    response = get_fundamental_thesis(empty_ctx, "AAA")
    assert response["data"] is None
    with connection_guard.paused():
        with duckdb.connect(str(db_path), read_only=True) as conn:
            assert conn.execute(
                "SELECT COUNT(*) FROM information_schema.tables"
            ).fetchone()[0] == 0


def test_full_universe_scope_is_additive_and_shortlist_default_is_unchanged(ctx: McpContext) -> None:
    shortlist = screen_universe(ctx)
    full = screen_universe(ctx, scope="full_universe")
    assert [row["symbol_id"] for row in shortlist["data"]] == ["AAA", "BBB"]
    assert [row["symbol_id"] for row in full["data"]] == ["AAA", "BBB", "CCC"]
    assert full["meta"]["scope"] == "full_universe"
    assert full["meta"]["effective_top_n"] == 20
    assert full["meta"]["regime_freshness_status"] == "ALIGNED"


def test_screen_pattern_and_fundamental_filters_compose(ctx: McpContext) -> None:
    response = screen_universe(
        ctx, pattern_family="cup_handle", min_pattern_score=60,
        primary_thesis="QUALITY_COMPOUNDER", admission_eligible=True,
    )
    assert [row["symbol_id"] for row in response["data"]] == ["AAA"]


def test_latest_only_sector_leadership_never_substitutes_current_for_history(ctx: McpContext) -> None:
    response = get_sector_leadership(ctx, as_of="2026-01-07")
    assert response["data"] == []
    assert response["meta"]["as_of_status"] == "AS_OF_UNSUPPORTED"


def test_governance_and_lifecycle_tools_fail_closed_on_missing_optional_tables(ctx: McpContext) -> None:
    assert get_pipeline_run(ctx)["data"] == []
    assert get_data_quality_status(ctx)["data"] == []
    assert get_artifact_lineage(ctx)["data"] == []
    freshness = get_data_freshness(ctx, as_of="2026-01-09")
    assert {row["surface"] for row in freshness["data"]} >= {
        "rank_shortlist", "rank_full_universe", "operational_pattern",
        "weekly_stage", "fundamental_discovery",
    }
    assert get_candidate_status(ctx, "AAA")["data"] is None
    assert get_candidate_history(ctx, symbol="AAA")["data"] == []
    assert get_investigator_evidence(ctx, symbol="AAA")["data"] == []
    assert get_opportunity_episode(ctx, "missing")["data"] is None


def test_envelope_asserts_not_future_on_dict_payloads() -> None:
    with pytest.raises(FutureDataError):
        envelope(
            {"run": {"completed_at": "2026-01-10"}},
            source="test",
            as_of_status="EXACT",
            as_of_requested="2026-01-08",
            date_fields=("completed_at",),
        )


def test_get_pipeline_run_bounds_started_at_and_subquery_counts(
    ctx: McpContext, connection_guard
) -> None:
    with connection_guard.paused():
        with duckdb.connect(str(ctx.control_plane_db)) as conn:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS pipeline_run (
                    run_id VARCHAR, run_date DATE, status VARCHAR,
                    started_at TIMESTAMP, ended_at TIMESTAMP,
                    error_class VARCHAR, error_message VARCHAR,
                    current_stage VARCHAR, metadata_json VARCHAR
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS pipeline_stage_run (
                    stage_run_id VARCHAR, run_id VARCHAR, stage_name VARCHAR,
                    attempt_number INTEGER, status VARCHAR,
                    started_at TIMESTAMP, ended_at TIMESTAMP
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS pipeline_artifact (
                    artifact_id VARCHAR, run_id VARCHAR, stage_name VARCHAR,
                    attempt_number INTEGER, artifact_type VARCHAR, uri VARCHAR,
                    created_at TIMESTAMP
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS dq_result (
                    dq_id VARCHAR, run_id VARCHAR, stage_name VARCHAR,
                    status VARCHAR, severity VARCHAR, created_at TIMESTAMP
                )"""
            )
            conn.execute(
                """INSERT INTO pipeline_run VALUES
                   ('r-early', '2026-01-05', 'completed', '2026-01-05 09:00:00', '2026-01-09 10:00:00', NULL, NULL, NULL, NULL),
                   ('r-backfill', '2026-01-05', 'completed', '2026-01-09 09:00:00', '2026-01-09 10:00:00', NULL, NULL, NULL, NULL)"""
            )
            conn.execute(
                """INSERT INTO pipeline_stage_run VALUES
                   ('s1', 'r-early', 'ingest', 1, 'completed', '2026-01-05 09:05:00', '2026-01-05 09:10:00'),
                   ('s2', 'r-early', 'rank', 1, 'completed', '2026-01-09 09:05:00', '2026-01-09 09:10:00')"""
            )
            conn.execute(
                """INSERT INTO pipeline_artifact VALUES
                   ('a1', 'r-early', 'ingest', 1, 'x', '/tmp/x', '2026-01-05 09:10:00'),
                   ('a2', 'r-early', 'rank', 1, 'y', '/tmp/y', '2026-01-09 09:10:00')"""
            )
            conn.execute(
                """INSERT INTO dq_result VALUES
                   ('d1', 'r-early', 'ingest', 'FAIL', 'WARN', '2026-01-05 09:10:00'),
                   ('d2', 'r-early', 'rank', 'FAIL', 'CRIT', '2026-01-09 09:10:00')"""
            )
    rows = get_pipeline_run(ctx, as_of="2026-01-06")["data"]
    assert [row["run_id"] for row in rows] == ["r-early"]
    assert rows[0]["stage_attempt_count"] == 1
    assert rows[0]["artifact_count"] == 1
    assert rows[0]["dq_issue_count"] == 1
    assert rows[0]["status"] == "RUNNING_AS_OF"


def test_sector_leadership_handles_missing_fundamentals_db(
    ctx: McpContext, connection_guard
) -> None:
    if ctx.fundamentals_db.exists():
        with connection_guard.paused():
            ctx.fundamentals_db.unlink()
    response = get_sector_leadership(ctx)
    assert response["meta"]["as_of_status"] == "LATEST"
    assert any("fundamentals.duckdb is unavailable" in note for note in response["meta"]["notes"])


def test_data_freshness_reports_missing_when_projection_table_absent(
    tmp_path, monkeypatch, connection_guard
) -> None:
    root = tmp_path / "no-proj"
    root.mkdir()
    with connection_guard.paused():
        duckdb.connect(str(root / "control_plane.duckdb")).close()
        duckdb.connect(str(root / "fundamentals.duckdb")).close()
    monkeypatch.setenv("DATA_ROOT", str(root))
    empty_ctx = McpContext.from_env(McpProfile.FIXTURE)
    freshness = get_data_freshness(empty_ctx)["data"]
    fund = [row for row in freshness if row["surface"] == "fundamental_discovery"]
    assert len(fund) == 1
    assert fund[0]["freshness_status"] == "MISSING"


def test_growth_rows_fail_closed_without_available_at(
    tmp_path, monkeypatch, connection_guard
) -> None:
    from ai_trading_system.interfaces.mcp.tools.fundamentals import _growth_rows

    db_path = tmp_path / "fund.duckdb"
    with connection_guard.paused():
        with duckdb.connect(str(db_path)) as conn:
            conn.execute(
                "CREATE TABLE company_growth_features (symbol VARCHAR, report_date DATE, revenue_growth DOUBLE)"
            )
            conn.execute(
                "INSERT INTO company_growth_features VALUES ('AAA', '2026-01-01', 0.25)"
            )
    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert _growth_rows(conn, "AAA", "standalone", cutoff=None) != []
        assert _growth_rows(conn, "AAA", "standalone", cutoff=__import__("datetime").date(2026, 1, 5)) == []


def test_sector_leadership_reads_canonical_ohlcv_valuation_cycle_features(
    ctx: McpContext, connection_guard
) -> None:
    from ai_trading_system.domains.features.valuation_schema import ensure_valuation_schema

    with connection_guard.paused():
        with duckdb.connect(str(ctx.ohlcv_db)) as conn:
            ensure_valuation_schema(conn)
            conn.execute(
                """INSERT INTO valuation_cycle_features (
                    entity_type, entity_id, date, pe_ttm, earnings_yield,
                    pe_pctile_3y, pe_pctile_5y, pe_pctile_10y,
                    pe_median_5y, pe_avg_5y, pe_200dma, pe_distance_from_200dma,
                    pe_zscore_3y, pe_zscore_5y, pe_zscore_10y,
                    valuation_zone, cycle_signal
                ) VALUES (
                    'sector', 'UNIV_TOP1000_MCAP:IT', DATE '2026-01-09', 28.0, 0.035,
                    65.0, 60.0, 58.0, 26.0, 27.0, 25.0, 12.0, 0.5, 0.3, 0.2,
                    'fair', 'neutral'
                )"""
            )
    response = get_sector_leadership(ctx)
    assert "ohlcv.duckdb:valuation_cycle_features" in response["meta"]["source"]
    it_rows = [row for row in response["data"] if row.get("sector_name") == "IT"]
    assert len(it_rows) == 1
    assert it_rows[0]["valuation"]["entity_id"] == "UNIV_TOP1000_MCAP:IT"
    assert it_rows[0]["valuation"]["pe_200dma"] == 25.0
