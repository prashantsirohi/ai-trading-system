"""Tests for AgentStrategyStore DuckDB persistence, cache, and version immutability."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from ai_trading_system.domains.strategy_agent.spec import compute_policy_hash, load_strategy_spec
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def test_schema_contains_m2_and_diagnostic_outcome_tables_and_cache(tmp_path: Path) -> None:
    db_path = tmp_path / "agent_strategy.duckdb"
    store = AgentStrategyStore(db_path=db_path)
    store.ensure_schema()

    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
        assert {
            "strategy_version",
            "daily_agent_run",
            "daily_agent_decision",
            "decision_outcome",
            "decision_outcome_diagnostic",
            "llm_response_cache",
            "weekly_review_run",
            "strategy_change_proposal",
        }.issubset(tables)
        outcome_cols = {
            row[0] for row in conn.execute("DESCRIBE decision_outcome").fetchall()
        }
        assert "nifty_excess_pct" in outcome_cols
        assert "universe_excess_pct" not in outcome_cols
        diag_cols = {
            row[0]
            for row in conn.execute("DESCRIBE decision_outcome_diagnostic").fetchall()
        }
        assert {"universe_median_pct", "universe_excess_pct"}.issubset(diag_cols)
    finally:
        conn.close()

    store.put_cached_response(
        {
            "cache_key": "ck1",
            "dossier_hash": "dh1",
            "agent_version": "av1",
            "model_id": "deepseek/deepseek-v4-flash",
            "prompt_hash": "ph1",
            "response_hash": "rh1",
            "response_json": '{"ok":true}',
            "tokens_prompt": 10,
            "tokens_completion": 5,
            "cost_usd": 0.001,
            "latency_ms": 250,
        }
    )
    cached = store.get_cached_response("ck1")
    assert cached is not None
    assert cached["model_id"] == "deepseek/deepseek-v4-flash"
    assert cached["response_json"] == '{"ok":true}'


def test_strategy_registration_is_idempotent_and_content_enforced(tmp_path: Path) -> None:
    db_path = tmp_path / "agent_strategy.duckdb"
    store = AgentStrategyStore(db_path=db_path)
    spec, raw_yaml, policy_hash = load_strategy_spec(project_root=_repo_root())

    registered = store.register_or_verify_strategy(spec, raw_yaml, policy_hash)
    assert registered == policy_hash
    assert store.register_or_verify_strategy(spec, raw_yaml, policy_hash) == policy_hash

    row = store.get_strategy(policy_hash)
    assert row is not None
    assert row["strategy_id"] == spec.strategy_id
    assert row["status"] == "CHAMPION"

    mutated = spec.model_copy(deep=True)
    mutated.tunable_policy.lane_rules.max_extension_pct_for_buy = 15.0
    mutated_hash = compute_policy_hash(mutated)
    with pytest.raises(ValueError, match="STRATEGY_VERSION_CONTENT_MISMATCH"):
        store.register_or_verify_strategy(mutated, raw_yaml, mutated_hash)


def test_record_daily_run_and_decisions_atomically(tmp_path: Path) -> None:
    db_path = tmp_path / "agent_strategy.duckdb"
    store = AgentStrategyStore(db_path=db_path)
    spec, raw_yaml, policy_hash = load_strategy_spec(project_root=_repo_root())
    store.register_or_verify_strategy(spec, raw_yaml, policy_hash)

    agent_run_id = "run_abc123"
    store.record_daily_run(
        {
            "agent_run_id": agent_run_id,
            "pipeline_run_id": "shadow-2026-10-16-183000",
            "session": "2026-10-16",
            "strategy_hash": policy_hash,
            "agent_version": "av1",
            "model_id": "deepseek/deepseek-v4-flash",
            "prompt_template_hash": "pth1",
            "decoding_params_json": '{"temperature":0.0}',
            "role": "CHAMPION",
            "market_regime": "bull",
            "new_buys_allowed": True,
            "data_trust_status": "trusted",
            "prompt_hash": "phash",
            "response_hash": "rhash",
            "cache_hit": False,
            "tokens_prompt": 100,
            "tokens_completion": 50,
            "cost_usd": 0.001,
            "latency_ms": 400,
            "validation_status": "VALID",
            "llm_status": "completed",
            "skip_reason": None,
            "dossier_artifact_hash": "dhash",
            "output_dir": str(tmp_path / "out"),
        },
        [
            {
                "decision_id": "dec_1",
                "pipeline_run_id": "shadow-2026-10-16-183000",
                "session": "2026-10-16",
                "strategy_hash": policy_hash,
                "role": "CHAMPION",
                "exchange": "NSE",
                "symbol": "BEL",
                "portfolio_scope": "WATCHLIST",
                "decision_kind": "RECOMMENDATION",
                "selection_source": "AI_RECOMMENDED",
                "in_dossier": True,
                "action": "BUY_CANDIDATE",
                "queue_source": "ENTRY_REVIEW",
                "confidence": "HIGH",
                "trigger_text": "Breakout above 300",
                "invalidation_text": "Close below 282",
                "lane_confluence": "I+F+P",
                "decision_json": '{"symbol":"BEL"}',
            }
        ],
    )

    run = store.get_daily_run(agent_run_id)
    assert run is not None
    assert run["agent_version"] == "av1"
    assert run["validation_status"] == "VALID"
    decisions = store.get_decisions_for_run(agent_run_id)
    assert len(decisions) == 1
    assert decisions[0]["selection_source"] == "AI_RECOMMENDED"
    assert decisions[0]["in_dossier"] is True
    assert store.get_latest_daily_run()["agent_run_id"] == agent_run_id
