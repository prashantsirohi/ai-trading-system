"""Isolated DuckDB ledger for the AI Strategy Agent ($DATA_ROOT/agent_strategy.duckdb)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import duckdb

from ai_trading_system.domains.strategy_agent.spec import AgentStrategySpec
from ai_trading_system.platform.db.paths import agent_strategy_db_path

_SCHEMA_SQL = (
    """
    CREATE TABLE IF NOT EXISTS strategy_version (
        policy_hash VARCHAR PRIMARY KEY,
        strategy_id VARCHAR NOT NULL,
        version INTEGER NOT NULL,
        status VARCHAR NOT NULL,
        spec_yaml VARCHAR NOT NULL,
        parent_hash VARCHAR,
        created_at TIMESTAMP NOT NULL,
        approved_at TIMESTAMP,
        approval_note VARCHAR,
        UNIQUE (strategy_id, version)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS daily_agent_run (
        agent_run_id VARCHAR PRIMARY KEY,
        pipeline_run_id VARCHAR NOT NULL,
        session VARCHAR NOT NULL,
        strategy_hash VARCHAR NOT NULL,
        agent_version VARCHAR NOT NULL,
        model_id VARCHAR,
        prompt_template_hash VARCHAR,
        decoding_params_json VARCHAR,
        role VARCHAR NOT NULL,
        market_regime VARCHAR NOT NULL,
        new_buys_allowed BOOLEAN,
        data_trust_status VARCHAR,
        prompt_hash VARCHAR,
        response_hash VARCHAR,
        cache_hit BOOLEAN NOT NULL DEFAULT FALSE,
        tokens_prompt INTEGER,
        tokens_completion INTEGER,
        cost_usd DOUBLE,
        latency_ms INTEGER,
        validation_status VARCHAR NOT NULL,
        llm_status VARCHAR NOT NULL,
        skip_reason VARCHAR,
        dossier_artifact_hash VARCHAR NOT NULL,
        output_dir VARCHAR,
        created_at TIMESTAMP NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS daily_agent_decision (
        decision_id VARCHAR PRIMARY KEY,
        agent_run_id VARCHAR NOT NULL,
        pipeline_run_id VARCHAR NOT NULL,
        session VARCHAR NOT NULL,
        strategy_hash VARCHAR NOT NULL,
        role VARCHAR NOT NULL,
        exchange VARCHAR NOT NULL,
        symbol VARCHAR NOT NULL,
        portfolio_scope VARCHAR NOT NULL,
        decision_kind VARCHAR NOT NULL,
        selection_source VARCHAR NOT NULL,
        in_dossier BOOLEAN NOT NULL,
        action VARCHAR NOT NULL,
        queue_source VARCHAR,
        confidence VARCHAR,
        trigger_text VARCHAR,
        invalidation_text VARCHAR,
        lane_confluence VARCHAR,
        decision_json VARCHAR NOT NULL,
        created_at TIMESTAMP NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS decision_outcome (
        decision_id VARCHAR NOT NULL,
        horizon INTEGER NOT NULL,
        entry_anchor_date VARCHAR,
        entry_price DOUBLE,
        terminal_date VARCHAR,
        raw_return_pct DOUBLE,
        nifty_excess_pct DOUBLE,
        mfe_pct DOUBLE,
        mae_pct DOUBLE,
        invalidation_touched BOOLEAN,
        status VARCHAR NOT NULL,
        evaluated_at TIMESTAMP NOT NULL,
        PRIMARY KEY (decision_id, horizon)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS decision_outcome_diagnostic (
        decision_id VARCHAR NOT NULL,
        horizon INTEGER NOT NULL,
        decision_close_date VARCHAR,
        decision_close_price DOUBLE,
        terminal_date VARCHAR,
        raw_return_pct DOUBLE,
        universe_median_pct DOUBLE,
        universe_excess_pct DOUBLE,
        status VARCHAR NOT NULL,
        evaluated_at TIMESTAMP NOT NULL,
        PRIMARY KEY (decision_id, horizon)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS llm_response_cache (
        cache_key VARCHAR PRIMARY KEY,
        dossier_hash VARCHAR NOT NULL,
        agent_version VARCHAR NOT NULL,
        model_id VARCHAR NOT NULL,
        prompt_hash VARCHAR NOT NULL,
        response_hash VARCHAR NOT NULL,
        response_json VARCHAR NOT NULL,
        tokens_prompt INTEGER,
        tokens_completion INTEGER,
        cost_usd DOUBLE,
        latency_ms INTEGER,
        created_at TIMESTAMP NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS weekly_review_run (
        review_run_id VARCHAR PRIMARY KEY,
        as_of_session VARCHAR NOT NULL,
        strategy_hash VARCHAR NOT NULL,
        scoreboard_hash VARCHAR NOT NULL,
        evidence_status VARCHAR NOT NULL,
        report_path VARCHAR,
        model VARCHAR,
        prompt_hash VARCHAR,
        response_hash VARCHAR,
        created_at TIMESTAMP NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS strategy_change_proposal (
        proposal_id VARCHAR PRIMARY KEY,
        review_run_id VARCHAR NOT NULL,
        from_strategy_hash VARCHAR NOT NULL,
        proposed_version INTEGER NOT NULL,
        proposed_policy_hash VARCHAR NOT NULL,
        proposed_spec_yaml VARCHAR NOT NULL,
        diff_json VARCHAR NOT NULL,
        evidence_summary_json VARCHAR NOT NULL,
        evidence_status VARCHAR NOT NULL,
        decision VARCHAR NOT NULL,
        decided_at TIMESTAMP,
        decision_note VARCHAR,
        created_at TIMESTAMP NOT NULL
    )
    """,
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _rows_to_dicts(cursor: Any) -> list[dict[str, Any]]:
    names = [col[0] for col in (cursor.description or [])]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


class AgentStrategyStore:
    """Parameterized persistence store for AI Strategy Agent versions, cache, and runs."""

    def __init__(
        self,
        *,
        db_path: Path | str | None = None,
        project_root: Path | str | None = None,
        data_domain: str | None = "operational",
    ) -> None:
        self.db_path = (
            Path(db_path)
            if db_path is not None
            else agent_strategy_db_path(project_root=project_root, data_domain=data_domain)
        )

    @contextmanager
    def _writer(self) -> Iterator[duckdb.DuckDBPyConnection]:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = duckdb.connect(str(self.db_path))
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def _reader(self) -> Iterator[duckdb.DuckDBPyConnection]:
        if not self.db_path.exists():
            raise FileNotFoundError(f"Agent strategy store does not exist: {self.db_path}")
        conn = duckdb.connect(str(self.db_path), read_only=True)
        try:
            yield conn
        finally:
            conn.close()

    def ensure_schema(self) -> None:
        """Create all strategy-agent tables idempotently."""
        with self._writer() as conn:
            for statement in _SCHEMA_SQL:
                conn.execute(statement)

    def register_or_verify_strategy(
        self,
        spec: AgentStrategySpec,
        raw_yaml: str,
        policy_hash: str,
        *,
        status: str = "CHAMPION",
        parent_hash: str | None = None,
        approval_note: str | None = None,
    ) -> str:
        """Register an immutable strategy version or fail on content mismatch."""
        self.ensure_schema()
        now = _utc_now()
        approved_at = now if status in {"CHAMPION", "CHALLENGER"} else None
        with self._writer() as conn:
            existing = conn.execute(
                """
                SELECT policy_hash
                FROM strategy_version
                WHERE strategy_id = ? AND version = ?
                """,
                [spec.strategy_id, int(spec.version)],
            ).fetchone()
            if existing is not None:
                if str(existing[0]) != policy_hash:
                    raise ValueError(
                        f"STRATEGY_VERSION_CONTENT_MISMATCH: {spec.strategy_id} "
                        f"v{spec.version} already registered with a different policy_hash; "
                        "bump version."
                    )
                return policy_hash

            conn.execute(
                """
                INSERT INTO strategy_version (
                    policy_hash, strategy_id, version, status, spec_yaml,
                    parent_hash, created_at, approved_at, approval_note
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    policy_hash,
                    spec.strategy_id,
                    int(spec.version),
                    status,
                    raw_yaml,
                    parent_hash,
                    now,
                    approved_at,
                    approval_note,
                ],
            )
        return policy_hash

    def get_cached_response(self, cache_key: str) -> dict[str, Any] | None:
        """Look up a cached LLM response by (dossier_hash, agent_version) cache key."""
        if not self.db_path.exists():
            return None
        with self._reader() as conn:
            rows = _rows_to_dicts(
                conn.execute(
                    "SELECT * FROM llm_response_cache WHERE cache_key = ?",
                    [cache_key],
                )
            )
        return rows[0] if rows else None

    def put_cached_response(self, record: dict[str, Any]) -> None:
        """Store a validated LLM response in the deterministic response cache."""
        self.ensure_schema()
        now = _utc_now()
        with self._writer() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO llm_response_cache (
                    cache_key, dossier_hash, agent_version, model_id,
                    prompt_hash, response_hash, response_json,
                    tokens_prompt, tokens_completion, cost_usd, latency_ms, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    str(record["cache_key"]),
                    str(record["dossier_hash"]),
                    str(record["agent_version"]),
                    str(record["model_id"]),
                    str(record["prompt_hash"]),
                    str(record["response_hash"]),
                    str(record["response_json"]),
                    record.get("tokens_prompt"),
                    record.get("tokens_completion"),
                    record.get("cost_usd"),
                    record.get("latency_ms"),
                    record.get("created_at") or now,
                ],
            )

    def record_daily_run(
        self,
        run_record: dict[str, Any],
        decisions: list[dict[str, Any]],
    ) -> str:
        """Persist one daily agent run and all its decisions transactionally."""
        self.ensure_schema()
        now = _utc_now()
        agent_run_id = str(run_record["agent_run_id"])
        with self._writer() as conn:
            conn.execute("BEGIN TRANSACTION")
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO daily_agent_run (
                        agent_run_id, pipeline_run_id, session, strategy_hash,
                        agent_version, model_id, prompt_template_hash,
                        decoding_params_json, role, market_regime,
                        new_buys_allowed, data_trust_status, prompt_hash,
                        response_hash, cache_hit, tokens_prompt,
                        tokens_completion, cost_usd, latency_ms,
                        validation_status, llm_status, skip_reason,
                        dossier_artifact_hash, output_dir, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        agent_run_id,
                        str(run_record["pipeline_run_id"]),
                        str(run_record["session"]),
                        str(run_record["strategy_hash"]),
                        str(run_record["agent_version"]),
                        run_record.get("model_id"),
                        run_record.get("prompt_template_hash"),
                        run_record.get("decoding_params_json"),
                        str(run_record.get("role") or "CHAMPION"),
                        str(run_record["market_regime"]),
                        run_record.get("new_buys_allowed"),
                        run_record.get("data_trust_status"),
                        run_record.get("prompt_hash"),
                        run_record.get("response_hash"),
                        bool(run_record.get("cache_hit", False)),
                        run_record.get("tokens_prompt"),
                        run_record.get("tokens_completion"),
                        run_record.get("cost_usd"),
                        run_record.get("latency_ms"),
                        str(run_record["validation_status"]),
                        str(run_record["llm_status"]),
                        run_record.get("skip_reason"),
                        str(run_record["dossier_artifact_hash"]),
                        run_record.get("output_dir"),
                        run_record.get("created_at") or now,
                    ],
                )
                conn.execute(
                    "DELETE FROM daily_agent_decision WHERE agent_run_id = ?",
                    [agent_run_id],
                )
                for item in decisions:
                    conn.execute(
                        """
                        INSERT INTO daily_agent_decision (
                            decision_id, agent_run_id, pipeline_run_id, session,
                            strategy_hash, role, exchange, symbol, portfolio_scope,
                            decision_kind, selection_source, in_dossier, action,
                            queue_source, confidence, trigger_text, invalidation_text,
                            lane_confluence, decision_json, created_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        [
                            str(item["decision_id"]),
                            agent_run_id,
                            str(item["pipeline_run_id"]),
                            str(item["session"]),
                            str(item["strategy_hash"]),
                            str(item.get("role") or "CHAMPION"),
                            str(item["exchange"]),
                            str(item["symbol"]),
                            str(item["portfolio_scope"]),
                            str(item["decision_kind"]),
                            str(item["selection_source"]),
                            bool(item["in_dossier"]),
                            str(item["action"]),
                            item.get("queue_source"),
                            item.get("confidence"),
                            item.get("trigger_text"),
                            item.get("invalidation_text"),
                            item.get("lane_confluence"),
                            str(item["decision_json"]),
                            item.get("created_at") or now,
                        ],
                    )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        return agent_run_id

    def get_strategy(self, policy_hash: str) -> dict[str, Any] | None:
        """Fetch one registered strategy version by policy hash."""
        if not self.db_path.exists():
            return None
        with self._reader() as conn:
            rows = _rows_to_dicts(
                conn.execute(
                    "SELECT * FROM strategy_version WHERE policy_hash = ?",
                    [policy_hash],
                )
            )
        return rows[0] if rows else None

    def list_strategies(self, strategy_id: str | None = None) -> list[dict[str, Any]]:
        """List registered strategy versions ordered newest first."""
        if not self.db_path.exists():
            return []
        with self._reader() as conn:
            if strategy_id is not None:
                return _rows_to_dicts(
                    conn.execute(
                        """
                        SELECT * FROM strategy_version
                        WHERE strategy_id = ?
                        ORDER BY version DESC, created_at DESC
                        """,
                        [strategy_id],
                    )
                )
            return _rows_to_dicts(
                conn.execute(
                    """
                    SELECT * FROM strategy_version
                    ORDER BY strategy_id, version DESC, created_at DESC
                    """
                )
            )

    def get_daily_run(self, agent_run_id: str) -> dict[str, Any] | None:
        """Fetch one daily agent run record."""
        if not self.db_path.exists():
            return None
        with self._reader() as conn:
            rows = _rows_to_dicts(
                conn.execute(
                    "SELECT * FROM daily_agent_run WHERE agent_run_id = ?",
                    [agent_run_id],
                )
            )
        return rows[0] if rows else None

    def get_latest_daily_run(self, *, pipeline_run_id: str | None = None) -> dict[str, Any] | None:
        """Fetch the newest daily agent run, optionally filtered by pipeline_run_id."""
        if not self.db_path.exists():
            return None
        with self._reader() as conn:
            if pipeline_run_id is not None:
                rows = _rows_to_dicts(
                    conn.execute(
                        """
                        SELECT * FROM daily_agent_run
                        WHERE pipeline_run_id = ?
                        ORDER BY created_at DESC LIMIT 1
                        """,
                        [pipeline_run_id],
                    )
                )
            else:
                rows = _rows_to_dicts(
                    conn.execute(
                        """
                        SELECT * FROM daily_agent_run
                        ORDER BY session DESC, created_at DESC LIMIT 1
                        """
                    )
                )
        return rows[0] if rows else None

    def get_decisions_for_run(self, agent_run_id: str) -> list[dict[str, Any]]:
        """Return all persisted decision rows for one daily agent run."""
        if not self.db_path.exists():
            return []
        with self._reader() as conn:
            return _rows_to_dicts(
                conn.execute(
                    """
                    SELECT * FROM daily_agent_decision
                    WHERE agent_run_id = ?
                    ORDER BY decision_kind, selection_source, portfolio_scope, exchange, symbol
                    """,
                    [agent_run_id],
                )
            )

    def list_decisions_for_maturation(
        self,
        *,
        as_of_session: str | None = None,
        strategy_hash: str | None = None,
    ) -> list[dict[str, Any]]:
        """List non-skipped decisions joined with run metadata for outcome maturation."""
        if not self.db_path.exists():
            return []
        clauses = ["r.validation_status <> 'SKIPPED'"]
        params: list[Any] = []
        if as_of_session is not None:
            clauses.append("d.session <= ?")
            params.append(as_of_session)
        if strategy_hash is not None:
            clauses.append("d.strategy_hash = ?")
            params.append(strategy_hash)
        where_sql = " AND ".join(clauses)
        with self._reader() as conn:
            return _rows_to_dicts(
                conn.execute(
                    f"""
                    SELECT d.*, r.agent_version, r.market_regime,
                           r.validation_status, r.llm_status
                    FROM daily_agent_decision d
                    JOIN daily_agent_run r USING (agent_run_id)
                    WHERE {where_sql}
                    ORDER BY d.session ASC, d.exchange, d.symbol, d.decision_id
                    """,
                    params,
                )
            )

    def upsert_m2_outcomes(self, rows: list[dict[str, Any]]) -> int:
        """Persist M2 decision outcomes without repainting terminal matured rows."""
        if not rows:
            return 0
        self.ensure_schema()
        now = _utc_now()
        terminal = {"MATURED", "PARTIAL_MATURED", "JUMP_EXCLUDED"}
        written = 0
        with self._writer() as conn:
            conn.execute("BEGIN TRANSACTION")
            try:
                for row in rows:
                    existing = conn.execute(
                        """
                        SELECT status FROM decision_outcome
                        WHERE decision_id = ? AND horizon = ?
                        """,
                        [str(row["decision_id"]), int(row["horizon"])],
                    ).fetchone()
                    if existing is not None and str(existing[0]) in terminal:
                        continue
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO decision_outcome (
                            decision_id, horizon, entry_anchor_date, entry_price,
                            terminal_date, raw_return_pct, nifty_excess_pct,
                            mfe_pct, mae_pct, invalidation_touched, status, evaluated_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        [
                            str(row["decision_id"]),
                            int(row["horizon"]),
                            row.get("entry_anchor_date"),
                            row.get("entry_price"),
                            row.get("terminal_date"),
                            row.get("raw_return_pct"),
                            row.get("nifty_excess_pct"),
                            row.get("mfe_pct"),
                            row.get("mae_pct"),
                            row.get("invalidation_touched"),
                            str(row["status"]),
                            row.get("evaluated_at") or now,
                        ],
                    )
                    written += 1
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        return written

    def upsert_diagnostic_outcomes(self, rows: list[dict[str, Any]]) -> int:
        """Persist secondary universe-median diagnostics without repainting terminal rows."""
        if not rows:
            return 0
        self.ensure_schema()
        now = _utc_now()
        terminal = {"MATURED", "JUMP_EXCLUDED"}
        written = 0
        with self._writer() as conn:
            conn.execute("BEGIN TRANSACTION")
            try:
                for row in rows:
                    existing = conn.execute(
                        """
                        SELECT status FROM decision_outcome_diagnostic
                        WHERE decision_id = ? AND horizon = ?
                        """,
                        [str(row["decision_id"]), int(row["horizon"])],
                    ).fetchone()
                    if existing is not None and str(existing[0]) in terminal:
                        continue
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO decision_outcome_diagnostic (
                            decision_id, horizon, decision_close_date,
                            decision_close_price, terminal_date, raw_return_pct,
                            universe_median_pct, universe_excess_pct, status, evaluated_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        [
                            str(row["decision_id"]),
                            int(row["horizon"]),
                            row.get("decision_close_date"),
                            row.get("decision_close_price"),
                            row.get("terminal_date"),
                            row.get("raw_return_pct"),
                            row.get("universe_median_pct"),
                            row.get("universe_excess_pct"),
                            str(row["status"]),
                            row.get("evaluated_at") or now,
                        ],
                    )
                    written += 1
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        return written

    def get_m2_outcomes(
        self,
        *,
        strategy_hash: str | None = None,
        agent_version: str | None = None,
        as_of_session: str | None = None,
    ) -> list[dict[str, Any]]:
        """Query persisted M2 outcomes joined with decision and run context."""
        if not self.db_path.exists():
            return []
        clauses = ["1 = 1"]
        params: list[Any] = []
        if strategy_hash is not None:
            clauses.append("d.strategy_hash = ?")
            params.append(strategy_hash)
        if agent_version is not None:
            clauses.append("r.agent_version = ?")
            params.append(agent_version)
        if as_of_session is not None:
            clauses.append("d.session <= ?")
            params.append(as_of_session)
        where_sql = " AND ".join(clauses)
        with self._reader() as conn:
            return _rows_to_dicts(
                conn.execute(
                    f"""
                    SELECT o.*, d.session, d.exchange, d.symbol, d.portfolio_scope,
                           d.decision_kind, d.selection_source, d.in_dossier, d.action,
                           d.queue_source, d.confidence, d.lane_confluence,
                           d.strategy_hash, d.role, r.agent_version, r.market_regime,
                           r.validation_status
                    FROM decision_outcome o
                    JOIN daily_agent_decision d USING (decision_id)
                    JOIN daily_agent_run r USING (agent_run_id)
                    WHERE {where_sql}
                    ORDER BY o.horizon, d.session, d.exchange, d.symbol, d.decision_id
                    """,
                    params,
                )
            )

    def get_diagnostic_outcomes(
        self,
        *,
        strategy_hash: str | None = None,
        as_of_session: str | None = None,
    ) -> list[dict[str, Any]]:
        """Query secondary universe-median diagnostics joined with decision context."""
        if not self.db_path.exists():
            return []
        clauses = ["1 = 1"]
        params: list[Any] = []
        if strategy_hash is not None:
            clauses.append("d.strategy_hash = ?")
            params.append(strategy_hash)
        if as_of_session is not None:
            clauses.append("d.session <= ?")
            params.append(as_of_session)
        where_sql = " AND ".join(clauses)
        with self._reader() as conn:
            return _rows_to_dicts(
                conn.execute(
                    f"""
                    SELECT o.*, d.session, d.exchange, d.symbol, d.portfolio_scope,
                           d.decision_kind, d.selection_source, d.action,
                           d.strategy_hash, r.agent_version, r.market_regime
                    FROM decision_outcome_diagnostic o
                    JOIN daily_agent_decision d USING (decision_id)
                    JOIN daily_agent_run r USING (agent_run_id)
                    WHERE {where_sql}
                    ORDER BY o.horizon, d.session, d.exchange, d.symbol, d.decision_id
                    """,
                    params,
                )
            )

    def record_weekly_review(
        self,
        review_record: dict[str, Any],
        proposal_record: dict[str, Any] | None = None,
    ) -> str:
        """Persist one weekly review run and optional backlog change proposal."""
        self.ensure_schema()
        now = _utc_now()
        review_run_id = str(review_record["review_run_id"])
        with self._writer() as conn:
            conn.execute("BEGIN TRANSACTION")
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO weekly_review_run (
                        review_run_id, as_of_session, strategy_hash, scoreboard_hash,
                        evidence_status, report_path, model, prompt_hash,
                        response_hash, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        review_run_id,
                        str(review_record["as_of_session"]),
                        str(review_record["strategy_hash"]),
                        str(review_record["scoreboard_hash"]),
                        str(review_record["evidence_status"]),
                        review_record.get("report_path"),
                        review_record.get("model"),
                        review_record.get("prompt_hash"),
                        review_record.get("response_hash"),
                        review_record.get("created_at") or now,
                    ],
                )
                if proposal_record is not None:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO strategy_change_proposal (
                            proposal_id, review_run_id, from_strategy_hash,
                            proposed_version, proposed_policy_hash, proposed_spec_yaml,
                            diff_json, evidence_summary_json, evidence_status,
                            decision, decided_at, decision_note, created_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        [
                            str(proposal_record["proposal_id"]),
                            review_run_id,
                            str(proposal_record["from_strategy_hash"]),
                            int(proposal_record["proposed_version"]),
                            str(proposal_record["proposed_policy_hash"]),
                            str(proposal_record["proposed_spec_yaml"]),
                            str(proposal_record["diff_json"]),
                            str(proposal_record["evidence_summary_json"]),
                            str(proposal_record["evidence_status"]),
                            str(proposal_record["decision"]),
                            proposal_record.get("decided_at"),
                            proposal_record.get("decision_note"),
                            proposal_record.get("created_at") or now,
                        ],
                    )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        return review_run_id

    def get_weekly_review(self, review_run_id: str) -> dict[str, Any] | None:
        """Fetch one weekly review run record."""
        if not self.db_path.exists():
            return None
        with self._reader() as conn:
            rows = _rows_to_dicts(
                conn.execute(
                    "SELECT * FROM weekly_review_run WHERE review_run_id = ?",
                    [review_run_id],
                )
            )
        return rows[0] if rows else None

    def list_proposals(self, decision: str | None = None) -> list[dict[str, Any]]:
        """List strategy change proposals ordered newest first."""
        if not self.db_path.exists():
            return []
        with self._reader() as conn:
            if decision is not None:
                return _rows_to_dicts(
                    conn.execute(
                        """
                        SELECT * FROM strategy_change_proposal
                        WHERE decision = ?
                        ORDER BY created_at DESC
                        """,
                        [decision],
                    )
                )
            return _rows_to_dicts(
                conn.execute(
                    """
                    SELECT * FROM strategy_change_proposal
                    ORDER BY created_at DESC
                    """
                )
            )


__all__ = ["AgentStrategyStore"]
