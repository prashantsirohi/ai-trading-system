"""Daily paper-trading stage: advance the ``core_v1`` paper book by one session."""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from ai_trading_system.analytics.regime.profiles import REGIMES, load_regime_profile
from ai_trading_system.domains.execution.paper_book import (
    BOOK_ID,
    STARTING_CAPITAL,
    TodayRank,
    advance_book,
    entry_block_reason,
    universe_history,
)
from ai_trading_system.domains.execution.store import ExecutionStore
from ai_trading_system.domains.risk import load_profile
from ai_trading_system.domains.risk.config import apply_regime_limits
from ai_trading_system.pipeline.contracts import StageArtifact, StageContext, StageResult
from ai_trading_system.platform.db.paths import ensure_domain_layout


_logger = logging.getLogger(__name__)


def _extract_regime_overlay(dashboard_payload: dict) -> tuple[dict, dict, dict]:
    """Return rank-stage regime snapshot/profile/disagreement dictionaries.

    The third element is a structured disagreement payload (see
    ``regime_disagreement``) — present even when there's no divergence, with
    ``present=False`` / ``dangerous=False``.
    """
    market_regime = dashboard_payload.get("market_regime") or {}
    regime_profile = dashboard_payload.get("regime_profile") or {}
    disagreement = dashboard_payload.get("market_regime_disagreement") or {}
    return (
        market_regime if isinstance(market_regime, dict) else {},
        regime_profile if isinstance(regime_profile, dict) else {},
        disagreement if isinstance(disagreement, dict) else {},
    )


def _read_rank_csv(context: StageContext, artifact_type: str) -> pd.DataFrame | None:
    artifact = context.artifact_for("rank", artifact_type)
    if artifact is None:
        return None
    try:
        return pd.read_csv(artifact.uri)
    except (FileNotFoundError, pd.errors.EmptyDataError):
        return None


def _read_dashboard(context: StageContext) -> dict:
    artifact = context.artifact_for("rank", "dashboard_payload")
    try:
        return json.loads(Path(artifact.uri).read_text(encoding="utf-8")) if artifact else {}
    except FileNotFoundError:
        return {}


def _empty_summary(reason: str) -> dict[str, Any]:
    book = {
        key: None
        for key in (
            "session", "start_session", "cash", "equity", "return_pct", "market_return_pct", "vs_market_pct",
            "drawdown_pct", "gross_exposure_pct", "heat_pct", "regime",
        )
    }
    return {
        "paper_book": {
            "book_id": BOOK_ID, **book, "starting_capital": STARTING_CAPITAL, "entries_allowed": False,
            "entries_blocked_reason": reason, "sessions_processed": [], "positions": [], "pending_orders": [],
            "fills": [], "cancelled": [],
        },
        "trade_actions": [], "executed_orders": [], "execution_decisions": [], "executed_fills": [],
        "positions": [],
    }


class ExecuteStage:
    """Advance the paper book one session from the ingest, features and rank outputs."""

    name = "execute"
    EMPTY_COLUMNS = {
        "trade_actions": [
            "action",
            "symbol_id",
            "exchange",
            "side",
            "quantity",
            "requested_price",
            "strategy_mode",
            "reason",
        ],
        "executed_orders": [
            "symbol_id",
            "exchange",
            "side",
            "quantity",
            "requested_price",
            "strategy_mode",
            "reason",
        ],
        "execution_decisions": [
            "decision_id",
            "submission_scope",
            "symbol_id",
            "exchange",
            "planned_action",
            "execution_status",
            "reason_code",
            "correlation_id",
            "order_id",
            "decided_at",
        ],
        "executed_fills": [
            "fill_id",
            "order_id",
            "symbol_id",
            "exchange",
            "side",
            "quantity",
            "price",
        ],
        "positions": [
            "symbol_id",
            "exchange",
            "quantity",
            "avg_entry_price",
            "last_fill_price",
        ],
    }
    PARAMETER_KEYS = [
        "data_domain",
        "allow_untrusted_execution",
        "block_degraded_execution",
        "execution_raw_regime_overrides_on_disagreement",
    ]

    def run(self, context: StageContext) -> StageResult:
        params = context.params
        domain = str(params.get("data_domain", "operational"))
        paths = ensure_domain_layout(project_root=context.project_root, data_domain=domain)
        run_date = date.fromisoformat(str(context.run_date)[:10])

        signals = _read_rank_csv(context, "ranked_signals")
        if signals is not None and not signals.empty:
            from ai_trading_system.domains.ingest.onboarding_gate import exclude_pending, pending_identities

            signals = exclude_pending(
                signals,
                identities=pending_identities(project_root=context.project_root, data_domain=domain),
            )
        universe = _read_rank_csv(context, "ranked_universe")
        dashboard = _read_dashboard(context)
        trust_status = str((dashboard.get("summary") or {}).get("data_trust_status", "unknown"))
        rank_regime, rank_profile, disagreement = _extract_regime_overlay(dashboard)
        regime = str(rank_regime.get("regime") or "") or None
        profile = (
            load_regime_profile(regime, project_root=context.project_root) if regime in REGIMES else None
        )
        config = load_profile(BOOK_ID)
        if profile is not None:
            config = apply_regime_limits(config, profile)
        blocked_reason = entry_block_reason(
            signals=signals, trust_status=trust_status, regime_known=profile is not None,
            params=params, disagreement=disagreement,
        )
        if blocked_reason:
            _logger.warning("execute stage: entries blocked (%s); exits and stops still run", blocked_reason)

        # The store follows the run's data domain: a research run never opens the live ledger.
        store = ExecutionStore(context.project_root, db_path=paths.root_dir / "execution.duckdb")
        conn = duckdb.connect(str(context.db_path), read_only=True)
        try:
            with store.execution_batch_lock():
                payload = advance_book(
                    store, conn,
                    feature_store_dir=paths.feature_store_dir, run_id=context.run_id, run_date=run_date,
                    config=config,
                    today=TodayRank(signals, universe, regime, blocked_reason is None, blocked_reason),
                    history=universe_history(context.registry),
                )
        finally:
            conn.close()
        payload = payload or _empty_summary("not_a_trading_session")
        book = payload["paper_book"]

        output_dir = context.output_dir()
        artifacts = []
        for artifact_type in self.EMPTY_COLUMNS:
            df = pd.DataFrame(payload[artifact_type])
            if df.empty:
                df = pd.DataFrame(columns=self.EMPTY_COLUMNS[artifact_type])
            path = output_dir / f"{artifact_type}.csv"
            df.to_csv(path, index=False)
            artifacts.append(
                StageArtifact.from_file(
                    artifact_type, path, row_count=len(df), metadata={"columns": list(df.columns)},
                    attempt_number=context.attempt_number,
                )
            )

        metadata = {
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "execution_status": "completed",
            "execution_enabled": True,
            "preview_only": False,
            "strategy_mode": BOOK_ID,
            "book_id": BOOK_ID,
            "session": book["session"],
            "data_trust_status": trust_status,
            "detected_regime": regime,
            "market_regime": rank_regime,
            "market_regime_disagreement": disagreement,
            "regime_profile": rank_profile,
            "entries_allowed": book["entries_allowed"],
            "entries_blocked_reason": book["entries_blocked_reason"],
            "sessions_processed": book["sessions_processed"],
            "actions_count": len(payload["trade_actions"]),
            "order_count": len(payload["executed_orders"]),
            "decision_count": len(payload["execution_decisions"]),
            "fill_count": len(payload["executed_fills"]),
            "open_position_count": len(payload["positions"]),
            "equity": book["equity"],
            "portfolio_drawdown_pct": book["drawdown_pct"],
            "portfolio_heat": book["heat_pct"],
        }

        book_path = output_dir / "paper_book.json"
        book_path.write_text(json.dumps(book, indent=2, sort_keys=True), encoding="utf-8")
        artifacts.append(
            StageArtifact.from_file(
                "paper_book", book_path, row_count=len(book["positions"]),
                metadata={"book_id": BOOK_ID, "session": book["session"]}, attempt_number=context.attempt_number,
            )
        )
        summary_path = output_dir / "execute_summary.json"
        summary_path.write_text(
            json.dumps(
                {
                    "summary": metadata,
                    "run_date": context.run_date,
                    "parameters": {k: params.get(k) for k in self.PARAMETER_KEYS if k in params},
                    "positions_after": payload["positions"],
                },
                indent=2, sort_keys=True, default=str,
            ),
            encoding="utf-8",
        )
        artifacts.append(
            StageArtifact.from_file(
                "execute_summary", summary_path, row_count=metadata["actions_count"], metadata=metadata,
                attempt_number=context.attempt_number,
            )
        )
        return StageResult(artifacts=artifacts, metadata=metadata)
