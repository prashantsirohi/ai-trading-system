"""CLI entrypoint for the Daily AI Strategy Advisor (`ai-trading-daily-advisor`)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Sequence

from ai_trading_system.domains.strategy_agent.daily_advisor import run_daily_advisor


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ai-trading-daily-advisor",
        description="Run the advisory AI Strategy Advisor over verified daily_review outputs.",
    )
    parser.add_argument("--run-id", default=None, help="Completed pipeline run_id (defaults to newest).")
    parser.add_argument(
        "--pipeline-exit-code",
        type=int,
        default=0,
        help="Exit code of the preceding pipeline run; non-zero records SKIPPED cleanly.",
    )
    parser.add_argument("--strategy-path", type=Path, default=None, help="Path to AgentStrategySpec YAML.")
    parser.add_argument("--data-domain", default="operational", help="Data domain (operational or research).")
    parser.add_argument("--project-root", type=Path, default=None, help="Repository root override.")
    parser.add_argument("--output-dir", type=Path, default=None, help="Override artifact output directory.")
    parser.add_argument("--db-path", type=Path, default=None, help="Override agent_strategy.duckdb path.")
    parser.add_argument(
        "--deterministic-only",
        action="store_true",
        help="Skip OpenRouter LLM call and run deterministic rule fallback.",
    )
    parser.add_argument(
        "--include-actual-journal",
        action="store_true",
        help="Explicitly opt in to reading trade_journal.duckdb holdings (sent to LLM when enabled).",
    )
    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="Bypass the (dossier_hash, agent_version) LLM response cache.",
    )
    parser.add_argument(
        "--no-persist",
        action="store_true",
        help="Write JSON/CSV artifacts without persisting to agent_strategy.duckdb.",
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
    result = run_daily_advisor(
        run_id=args.run_id,
        pipeline_exit_code=int(args.pipeline_exit_code),
        strategy_path=args.strategy_path,
        project_root=args.project_root,
        data_domain=args.data_domain,
        output_dir=args.output_dir,
        db_path=args.db_path,
        deterministic_only=bool(args.deterministic_only),
        include_actual_journal=True if args.include_actual_journal else None,
        use_cache=not bool(args.no_cache),
        persist=not bool(args.no_persist),
    )
    summary = {
        "agent_run_id": result.agent_run_id,
        "pipeline_run_id": result.pipeline_run_id,
        "session": result.session,
        "strategy_id": result.strategy_id,
        "strategy_version": result.strategy_version,
        "policy_hash": result.policy_hash,
        "agent_version": result.agent_version,
        "dossier_hash": result.dossier_hash,
        "llm_status": result.llm_status,
        "validation_status": result.validation_status,
        "cache_hit": result.cache_hit,
        "skip_reason": result.skip_reason,
        "persisted": result.persisted,
        "db_path": str(result.db_path) if result.db_path else None,
        "output_dir": str(result.output_dir),
        "counts": result.counts,
    }
    if args.json:
        print(json.dumps(summary, indent=2))
    else:
        print(
            f"[daily-advisor] run_id={result.pipeline_run_id} session={result.session} "
            f"strategy={result.strategy_id}@v{result.strategy_version} "
            f"llm={result.llm_status} validation={result.validation_status} "
            f"cache_hit={result.cache_hit} "
            f"buys={result.counts['buy_candidates']} watch={result.counts['watch_pullback']} "
            f"positions={result.counts['position_actions']} "
            f"counterfactuals={result.counts['code_counterfactuals']} "
            f"controls={result.counts['queue_controls']}"
        )
        if result.skip_reason:
            print(f"[daily-advisor] skipped={result.skip_reason}")
        print(f"[daily-advisor] artifacts={result.output_dir}")
    return 0


__all__ = ["build_parser", "main"]


if __name__ == "__main__":
    raise SystemExit(main())
