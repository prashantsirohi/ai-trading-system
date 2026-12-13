"""CLI entrypoint for the AI-3 Weekly Strategy Review (`ai-trading-weekly-review`)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Sequence

from ai_trading_system.domains.strategy_agent.weekly_reviewer import run_weekly_review


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ai-trading-weekly-review",
        description="Mature M2 strategy-agent outcomes and run the Weekend Strategy Critic.",
    )
    parser.add_argument("--as-of-date", default=None, help="Cutoff session YYYY-MM-DD (defaults to newest run).")
    parser.add_argument("--strategy-path", type=Path, default=None, help="Path to AgentStrategySpec YAML.")
    parser.add_argument("--data-domain", default="operational", help="Data domain (operational or research).")
    parser.add_argument("--project-root", type=Path, default=None, help="Repository root override.")
    parser.add_argument("--ohlcv-db-path", type=Path, default=None, help="Override ohlcv.duckdb path.")
    parser.add_argument("--db-path", type=Path, default=None, help="Override agent_strategy.duckdb path.")
    parser.add_argument("--output-dir", type=Path, default=None, help="Override report output directory.")
    parser.add_argument(
        "--deterministic-only",
        action="store_true",
        help="Skip OpenRouter LLM critic and generate deterministic weekly review.",
    )
    parser.add_argument(
        "--include-actual-journal",
        action="store_true",
        help="Reserved explicit opt-in flag for actual journal visibility.",
    )
    parser.add_argument(
        "--no-persist",
        action="store_true",
        help="Do not write matured outcomes, weekly_review_run, or proposals to DuckDB.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print structured JSON summary instead of human-readable text.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    result = run_weekly_review(
        as_of_session=args.as_of_date,
        strategy_path=args.strategy_path,
        project_root=args.project_root,
        data_domain=args.data_domain,
        ohlcv_db_path=args.ohlcv_db_path,
        db_path=args.db_path,
        output_dir=args.output_dir,
        deterministic_only=bool(args.deterministic_only),
        include_actual_journal=bool(args.include_actual_journal),
        persist=not bool(args.no_persist),
    )
    summary = {
        "review_run_id": result.review_run_id,
        "as_of_session": result.as_of_session,
        "strategy_id": result.strategy_id,
        "strategy_version": result.strategy_version,
        "policy_hash": result.policy_hash,
        "scoreboard_hash": result.scoreboard_hash,
        "evidence_status": result.evidence_status,
        "llm_status": result.llm_status,
        "proposal_id": result.proposal_id,
        "proposal_decision": result.proposal_decision,
        "persisted": result.persisted,
        "db_path": str(result.db_path) if result.db_path else None,
        "output_dir": str(result.output_dir),
        "report_path": str(result.report_path),
    }
    if args.json:
        print(json.dumps(summary, indent=2))
    else:
        print(
            f"[weekly-review] as_of={result.as_of_session} strategy={result.strategy_id}@v{result.strategy_version} "
            f"evidence={result.evidence_status} llm={result.llm_status} "
            f"proposal={result.proposal_decision} ({result.proposal_id or 'none'})"
        )
        print(f"[weekly-review] report={result.report_path}")
    return 0


__all__ = ["build_parser", "main"]


if __name__ == "__main__":
    raise SystemExit(main())
