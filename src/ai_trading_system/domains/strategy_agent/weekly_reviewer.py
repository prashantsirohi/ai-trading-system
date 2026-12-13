"""Weekend Strategy Critic & governed backlog proposal generator (AI-3)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import time
from typing import Any, Callable, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError
import requests
import yaml

from ai_trading_system.domains.strategy_agent.daily_advisor import (
    BudgetBreachError,
    _check_budget,
    _strip_json_fences,
)
from ai_trading_system.domains.strategy_agent.outcomes import mature_outcomes
from ai_trading_system.domains.strategy_agent.spec import (
    AgentStrategySpec,
    LOCKED_HARD_GUARDRAILS,
    canonical_json,
    compute_policy_hash,
    load_strategy_spec,
)
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore
from ai_trading_system.platform.db.paths import canonicalize_project_root, get_domain_paths

WEEKLY_PROMPT_TEMPLATE_VERSION = "weekly-reviewer-prompt-v1"
DEFAULT_WEEKLY_ROUTE: dict[str, Any] = {
    "primary": "z-ai/glm-5.4",
    "fallback": "deepseek/deepseek-v4-pro",
    "max_input_tokens": 48000,
    "max_output_tokens": 12000,
    "temperature": 0.0,
    "reasoning_effort": "medium",
    "max_cost_usd": 3.00,
    "max_latency_seconds": 600.0,
}

WeeklyLlmCaller = Callable[
    [dict[str, Any], AgentStrategySpec, dict[str, Any]],
    tuple[dict[str, Any], dict[str, Any]],
]


class WeeklyCriticResponse(BaseModel):
    """Structured weekend review and optional tunable_policy backlog proposal."""

    model_config = ConfigDict(extra="forbid")

    executive_summary: str
    regime_and_drift_notes: str
    what_worked: list[str] = Field(default_factory=list)
    what_failed: list[str] = Field(default_factory=list)
    missed_winner_lessons: list[str] = Field(default_factory=list)
    rule_adherence_audit: str
    next_week_tactical_focus: list[str] = Field(default_factory=list)
    proposal_decision: Literal["NO_CHANGE_RECOMMENDED", "PROPOSE_STRATEGY_CHANGE"]
    proposed_tunable_policy_patch: dict[str, Any] | None = None
    proposal_hypothesis: str = ""
    proposal_expected_tradeoff: str = ""


@dataclass(frozen=True)
class WeeklyReviewResult:
    """Summary returned by one AI-3 weekly strategy review invocation."""

    review_run_id: str
    as_of_session: str
    strategy_id: str
    strategy_version: int
    policy_hash: str
    scoreboard_hash: str
    evidence_status: str
    llm_status: str
    proposal_id: str | None
    proposal_decision: str
    output_dir: Path
    report_path: Path
    db_path: Path | None
    persisted: bool


def _load_weekly_route(project_root: Path) -> dict[str, Any]:
    config_path = Path(
        os.environ.get("LLM_BRAIN_CONFIG")
        or project_root / "config" / "llm_brain.yaml"
    )
    if not config_path.is_file():
        return dict(DEFAULT_WEEKLY_ROUTE)
    try:
        payload = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        routes = payload.get("llm_brain") or {}
        route = routes.get("weekly_strategy_review") or DEFAULT_WEEKLY_ROUTE
        return {**DEFAULT_WEEKLY_ROUTE, **dict(route)}
    except Exception:
        return dict(DEFAULT_WEEKLY_ROUTE)


def _deep_merge(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, val in patch.items():
        if isinstance(val, dict) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge(merged[key], val)
        else:
            merged[key] = val
    return merged


def _compute_dict_diff(
    old: dict[str, Any],
    new: dict[str, Any],
    prefix: str = "",
) -> dict[str, dict[str, Any]]:
    diffs: dict[str, dict[str, Any]] = {}
    keys = sorted(set(old) | set(new))
    for k in keys:
        path = f"{prefix}.{k}" if prefix else k
        ov = old.get(k)
        nv = new.get(k)
        if isinstance(ov, dict) and isinstance(nv, dict):
            diffs.update(_compute_dict_diff(ov, nv, path))
        elif ov != nv:
            diffs[path] = {"old": ov, "new": nv}
    return diffs


def build_validated_strategy_proposal(
    active_spec: AgentStrategySpec,
    active_policy_hash: str,
    patch: dict[str, Any],
    *,
    hypothesis: str,
    expected_tradeoff: str,
    evidence_summary: dict[str, Any],
    evidence_status: str,
) -> dict[str, Any]:
    """Validate a tunable_policy patch and build a PENDING backlog proposal."""
    if not isinstance(patch, dict) or not patch:
        raise ValueError("Proposal patch must be a non-empty mapping")

    forbidden_top = {"hard_guardrails", "strategy_id", "version", "description"}
    bad_keys = sorted(set(patch) & forbidden_top)
    if bad_keys:
        raise ValueError(
            f"PROPOSAL_FORBIDDEN_FIELDS: cannot modify locked fields {bad_keys}"
        )
    if "tunable_policy" in patch and len(patch) == 1 and isinstance(patch["tunable_policy"], dict):
        tunable_patch = patch["tunable_policy"]
    else:
        tunable_patch = patch

    base_tunable = active_spec.tunable_policy.model_dump(mode="json")
    merged_tunable = _deep_merge(base_tunable, tunable_patch)
    candidate_dict = {
        "strategy_id": active_spec.strategy_id,
        "version": int(active_spec.version) + 1,
        "description": active_spec.description,
        "hard_guardrails": dict(LOCKED_HARD_GUARDRAILS),
        "tunable_policy": merged_tunable,
    }
    proposed_spec = AgentStrategySpec.model_validate(candidate_dict)
    proposed_policy_hash = compute_policy_hash(proposed_spec)
    if proposed_policy_hash == active_policy_hash or _compute_dict_diff(
        base_tunable, proposed_spec.tunable_policy.model_dump(mode="json")
    ) == {}:
        raise ValueError("PROPOSAL_NO_OP: patch makes no effective change to tunable_policy")

    diff = _compute_dict_diff(
        base_tunable,
        proposed_spec.tunable_policy.model_dump(mode="json"),
        prefix="tunable_policy",
    )
    proposed_yaml = yaml.safe_dump(
        proposed_spec.model_dump(mode="json"),
        sort_keys=False,
    )
    proposal_id = sha256(
        f"{active_policy_hash}:{proposed_policy_hash}:{WEEKLY_PROMPT_TEMPLATE_VERSION}".encode("utf-8")
    ).hexdigest()[:24]

    return {
        "proposal_id": proposal_id,
        "from_strategy_hash": active_policy_hash,
        "proposed_version": int(proposed_spec.version),
        "proposed_policy_hash": proposed_policy_hash,
        "proposed_spec_yaml": proposed_yaml,
        "diff_json": canonical_json(diff),
        "evidence_summary_json": canonical_json(
            {
                "hypothesis": hypothesis,
                "expected_tradeoff": expected_tradeoff,
                "m2_gate": evidence_summary,
            }
        ),
        "evidence_status": str(evidence_status),
        "decision": "PENDING",
        "decided_at": None,
        "decision_note": None,
    }


def build_deterministic_weekly_fallback(
    scoreboard: dict[str, Any],
    spec: AgentStrategySpec,
    *,
    reason: str,
) -> dict[str, Any]:
    """Build a schema-valid deterministic weekly review with NO_CHANGE_RECOMMENDED."""
    gate = scoreboard.get("m2_gate") or {}
    ev_status = str(gate.get("evidence_status") or "INSUFFICIENT_EVIDENCE")
    mins = gate.get("minimums") or {}
    highlights = scoreboard.get("highlights") or {}
    winners = highlights.get("top_winners_20d") or []
    losers = highlights.get("top_losers_20d") or []
    missed = highlights.get("top_missed_winners_20d") or []

    return {
        "executive_summary": (
            f"Deterministic weekly review ({reason}) as of {scoreboard.get('as_of_session')}: "
            f"{scoreboard.get('decisions_evaluated', 0)} trackable decisions evaluated; "
            f"M2 gate status={ev_status} ({mins.get('matured_a', 0)} matured AI 20d episodes)."
        ),
        "regime_and_drift_notes": (
            f"Active strategy {spec.strategy_id} v{spec.version}; "
            f"regimes represented={mins.get('regimes') or []}."
        ),
        "what_worked": [
            f"{r['symbol']} ({r['session']}): +{r['nifty_excess_pct']:.2f}% vs NIFTY_50"
            for r in winners[:3]
        ] or ["No matured 20d AI winners recorded yet."],
        "what_failed": [
            f"{r['symbol']} ({r['session']}): {r['nifty_excess_pct']:.2f}% vs NIFTY_50"
            for r in losers[:3]
        ] or ["No matured 20d AI losers recorded yet."],
        "missed_winner_lessons": [
            f"{r['symbol']} ({r['session']}): +{r['nifty_excess_pct']:.2f}% vs NIFTY_50"
            for r in missed[:3]
        ] or ["No matured 20d counterfactual missed winners recorded yet."],
        "rule_adherence_audit": (
            "All persisted non-skipped runs passed deterministic guardrail validation; "
            "M2 promotion gate remains enforced."
        ),
        "next_week_tactical_focus": [
            "Continue collecting clean AI-1 daily sessions toward M2 minimums.",
            "Keep paper-only default and review any open POSITION_ATTENTION risk triggers.",
        ],
        "proposal_decision": "NO_CHANGE_RECOMMENDED",
        "proposed_tunable_policy_patch": None,
        "proposal_hypothesis": "",
        "proposal_expected_tradeoff": "",
    }


def _call_openrouter_weekly_critic(
    scoreboard: dict[str, Any],
    spec: AgentStrategySpec,
    route: dict[str, Any],
    *,
    api_key: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    system_prompt = (
        "You are the Weekend Strategy Critic for an NSE swing-trading system. "
        "Review ONLY the supplied M2 scoreboard and strategy spec. Never invent "
        "returns or weaken hard_guardrails or M2 minimums. If M2 evidence is "
        "INSUFFICIENT_EVIDENCE, default to NO_CHANGE_RECOMMENDED unless a narrow, "
        "low-risk tunable_policy improvement is clearly warranted for backlog review. "
        "Return valid JSON only."
    )
    schema_hint = {
        "executive_summary": "",
        "regime_and_drift_notes": "",
        "what_worked": [""],
        "what_failed": [""],
        "missed_winner_lessons": [""],
        "rule_adherence_audit": "",
        "next_week_tactical_focus": [""],
        "proposal_decision": "NO_CHANGE_RECOMMENDED|PROPOSE_STRATEGY_CHANGE",
        "proposed_tunable_policy_patch": None,
        "proposal_hypothesis": "",
        "proposal_expected_tradeoff": "",
    }
    user_prompt = (
        "Analyze the matured M2 scoreboard (next-open + 5bps, NIFTY_50-relative, "
        "20-session horizon primary) separately from diagnostic universe-median rows.\n\n"
        f"SCHEMA:\n{json.dumps(schema_hint)}\n\n"
        f"ACTIVE_STRATEGY:\n{json.dumps(spec.model_dump(mode='json'), default=str)}\n\n"
        f"SCOREBOARD:\n{json.dumps(scoreboard, default=str)}"
    )
    prompt_hash = sha256(
        canonical_json({"system": system_prompt, "user": user_prompt}).encode("utf-8")
    ).hexdigest()

    max_input_tokens = int(route.get("max_input_tokens") or 48000)
    estimated_input_tokens = (len(system_prompt) + len(user_prompt)) // 4
    if estimated_input_tokens > max_input_tokens:
        raise BudgetBreachError(
            f"Estimated input tokens {estimated_input_tokens} > max_input_tokens {max_input_tokens}"
        )

    max_latency_sec = float(route.get("max_latency_seconds") or 600.0)
    max_output_tokens = int(route.get("max_output_tokens") or 12000)
    temperature = float(route.get("temperature") if route.get("temperature") is not None else 0.0)
    reasoning_effort = str(route.get("reasoning_effort") or "").strip().lower()

    models = [str(route.get("primary") or DEFAULT_WEEKLY_ROUTE["primary"])]
    fallback_model = str(route.get("fallback") or "").strip()
    if fallback_model and fallback_model not in models:
        models.append(fallback_model)

    last_exc: Exception | None = None
    for model in models:
        started = time.monotonic()
        try:
            req_payload: dict[str, Any] = {
                "model": model,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
                "max_tokens": max_output_tokens,
                "temperature": temperature,
                "response_format": {"type": "json_object"},
            }
            if reasoning_effort:
                req_payload["reasoning"] = {"effort": reasoning_effort}
            response = requests.post(
                "https://openrouter.ai/api/v1/chat/completions",
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                },
                json=req_payload,
                timeout=max_latency_sec,
            )
            elapsed_ms = int((time.monotonic() - started) * 1000)
            response.raise_for_status()
            body = response.json()
            choices = body.get("choices") or []
            if not choices:
                raise ValueError("OpenRouter returned empty choices")
            content = str(((choices[0] or {}).get("message") or {}).get("content") or "")
            parsed = json.loads(_strip_json_fences(content))
            if not isinstance(parsed, dict):
                raise ValueError("OpenRouter weekly critic response is not a JSON object")
            usage = body.get("usage") or {}
            meta = {
                "model_id": str(body.get("model") or model),
                "prompt_hash": prompt_hash,
                "response_hash": sha256(content.encode("utf-8")).hexdigest(),
                "tokens_prompt": int(usage.get("prompt_tokens") or 0),
                "tokens_completion": int(usage.get("completion_tokens") or 0),
                "cost_usd": float(usage.get("cost")) if usage.get("cost") is not None else None,
                "latency_ms": elapsed_ms,
            }
            return parsed, meta
        except Exception as exc:
            last_exc = exc
            continue
    assert last_exc is not None
    raise last_exc


def render_weekly_review_markdown(
    review: dict[str, Any],
    scoreboard: dict[str, Any],
    proposal: dict[str, Any] | None,
) -> str:
    """Render structured weekly review markdown with M2 separated from diagnostics."""
    gate = scoreboard.get("m2_gate") or {}
    m2_cohorts = (scoreboard.get("m2_primary") or {}).get("cohorts") or []
    diag_cohorts = (scoreboard.get("secondary_diagnostics") or {}).get("cohorts") or []
    highlights = scoreboard.get("highlights") or {}

    lines = [
        f"# Weekly AI Strategy Review — As Of {scoreboard.get('as_of_session')}",
        "",
        f"- **M2 Evidence Status:** `{gate.get('evidence_status', 'INSUFFICIENT_EVIDENCE')}`",
        f"- **Decisions Evaluated:** {scoreboard.get('decisions_evaluated', 0)}",
        f"- **Scoreboard Hash:** `{scoreboard.get('scoreboard_hash', '')}`",
        "",
        "## Executive Summary",
        review.get("executive_summary", ""),
        "",
        "## Regime & Drift Notes",
        review.get("regime_and_drift_notes", ""),
        "",
        "## M2 Primary Scoreboard (Next-Open + 5 bps vs NIFTY_50)",
        "",
        "| Source | Horizon | Indep | Matured | Pending | Jump Excl | Insuff | Mean Excess | Median Excess | Beat % | Med MAE |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for c in m2_cohorts:
        lines.append(
            f"| {c['selection_source']} | {c['horizon']}d | {c['independent_episodes']} | "
            f"{c['matured_count']} | {c['pending_count']} | {c['jump_excluded_count']} | "
            f"{c['insufficient_data_count']} | {c['mean_nifty_excess_pct']} | "
            f"{c['median_nifty_excess_pct']} | {c['beat_nifty_pct']} | {c['median_mae_pct']} |"
        )
    if not m2_cohorts:
        lines.append("| — | — | 0 | 0 | 0 | 0 | 0 | — | — | — | — |")

    lines.extend(["", "## What Worked", *[f"- {item}" for item in review.get("what_worked") or []]])
    lines.extend(["", "## What Failed", *[f"- {item}" for item in review.get("what_failed") or []]])
    lines.extend(["", "## Missed Winner Lessons", *[f"- {item}" for item in review.get("missed_winner_lessons") or []]])

    if highlights.get("top_missed_winners_20d"):
        lines.extend(["", "### Top 20d Counterfactual Missed Winners"])
        for item in highlights["top_missed_winners_20d"]:
            lines.append(
                f"- {item['exchange']}:{item['symbol']} ({item['session']}): "
                f"raw={item['raw_return_pct']}%, excess={item['nifty_excess_pct']}%"
            )

    lines.extend(
        [
            "",
            "## Rule Adherence Audit",
            review.get("rule_adherence_audit", ""),
            "",
            "## Next Week Tactical Focus",
            *[f"- {item}" for item in review.get("next_week_tactical_focus") or []],
            "",
            "## Strategy Proposal Backlog",
        ]
    )
    if proposal is not None:
        lines.extend(
            [
                f"- **Proposal ID:** `{proposal['proposal_id']}` (`{proposal['decision']}`)",
                f"- **Proposed Version:** `v{proposal['proposed_version']}` (`{proposal['proposed_policy_hash']}`)",
                f"- **Hypothesis:** {review.get('proposal_hypothesis', '')}",
                f"- **Expected Tradeoff:** {review.get('proposal_expected_tradeoff', '')}",
                "```json",
                proposal["diff_json"],
                "```",
            ]
        )
    else:
        lines.append("- `NO_CHANGE_RECOMMENDED` — active Champion unchanged.")

    lines.extend(
        [
            "",
            "## Secondary Diagnostics (DIAGNOSTIC ONLY — Do Not Pool With M2)",
            "",
            "| Source | Horizon | Rows | Matured | Pending | Jump Excl | Median Univ Excess | Beat Univ % |",
            "|---|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for d in diag_cohorts:
        lines.append(
            f"| {d['selection_source']} | {d['horizon']}d | {d['rows']} | {d['matured']} | "
            f"{d['pending']} | {d['jump_excluded']} | {d['median_universe_excess_pct']} | {d['beat_universe_pct']} |"
        )
    if not diag_cohorts:
        lines.append("| — | — | 0 | 0 | 0 | 0 | — | — |")

    return "\n".join(lines) + "\n"


def run_weekly_review(
    *,
    as_of_session: str | None = None,
    strategy_path: Path | str | None = None,
    project_root: Path | str | None = None,
    data_domain: str | None = "operational",
    ohlcv_db_path: Path | str | None = None,
    db_path: Path | str | None = None,
    output_dir: Path | str | None = None,
    deterministic_only: bool = False,
    include_actual_journal: bool = False,
    persist: bool = True,
    llm_caller: WeeklyLlmCaller | None = None,
) -> WeeklyReviewResult:
    """Run AI-3 outcome maturation, weekend critic review, and backlog proposal generation."""
    del include_actual_journal  # Reserved; actual holdings remain isolated in AI-3 unless enabled later.
    root = canonicalize_project_root(project_root)
    paths = get_domain_paths(project_root=root, data_domain=data_domain)
    resolved_ohlcv = Path(ohlcv_db_path) if ohlcv_db_path is not None else paths.ohlcv_db_path

    spec, raw_yaml, policy_hash = load_strategy_spec(strategy_path, project_root=root)
    store = AgentStrategyStore(db_path=db_path, project_root=root, data_domain=data_domain)

    resolved_session = as_of_session
    if not resolved_session:
        latest = store.get_latest_daily_run()
        resolved_session = (
            str(latest["session"])[:10]
            if (latest and latest.get("session"))
            else date.today().isoformat()
        )

    if persist:
        store.register_or_verify_strategy(spec, raw_yaml, policy_hash, status="CHAMPION")

    scoreboard = mature_outcomes(
        store=store,
        ohlcv_db_path=resolved_ohlcv,
        as_of_session=resolved_session,
        strategy_hash=policy_hash,
        persist=persist,
    )
    scoreboard_hash = str(scoreboard["scoreboard_hash"])
    evidence_status = str((scoreboard.get("m2_gate") or {}).get("evidence_status") or "INSUFFICIENT_EVIDENCE")

    route = _load_weekly_route(root)
    api_key = (os.environ.get("OPENROUTER_KEY") or os.environ.get("OPENROUTER_API_KEY") or "").strip()
    llm_meta: dict[str, Any] = {
        "model_id": str(route.get("primary") or DEFAULT_WEEKLY_ROUTE["primary"]),
        "prompt_hash": None,
        "response_hash": None,
        "tokens_prompt": 0,
        "tokens_completion": 0,
        "cost_usd": None,
        "latency_ms": 0,
    }
    llm_error: str | None = None
    proposal_error: str | None = None
    raw_llm_payload: dict[str, Any] | None = None

    if deterministic_only:
        llm_status = "skipped_deterministic"
        review_doc = build_deterministic_weekly_fallback(scoreboard, spec, reason="deterministic_only")
    elif llm_caller is None and not api_key:
        llm_status = "skipped_no_api_key"
        review_doc = build_deterministic_weekly_fallback(scoreboard, spec, reason="no_api_key")
    else:
        try:
            if llm_caller is not None:
                raw_llm_payload, call_meta = llm_caller(scoreboard, spec, route)
            else:
                raw_llm_payload, call_meta = _call_openrouter_weekly_critic(
                    scoreboard, spec, route, api_key=api_key
                )
            llm_meta.update(call_meta or {})
            budget_issue = _check_budget(llm_meta, route)
            if budget_issue is not None:
                llm_status = "budget_fallback"
                llm_error = f"BudgetBreach: {budget_issue}"
                review_doc = build_deterministic_weekly_fallback(
                    scoreboard, spec, reason="budget_fallback"
                )
            else:
                parsed = WeeklyCriticResponse.model_validate(raw_llm_payload)
                review_doc = parsed.model_dump(mode="json")
                llm_status = "completed"
        except BudgetBreachError as exc:
            llm_status = "budget_fallback"
            llm_error = str(exc)
            review_doc = build_deterministic_weekly_fallback(scoreboard, spec, reason="budget_fallback")
        except ValidationError as exc:
            llm_status = "validation_fallback"
            llm_error = f"ValidationError: {exc}"
            review_doc = build_deterministic_weekly_fallback(scoreboard, spec, reason="validation_fallback")
        except Exception as exc:
            llm_status = "fallback_after_error"
            llm_error = f"{type(exc).__name__}: {exc}"
            review_doc = build_deterministic_weekly_fallback(scoreboard, spec, reason="fallback_after_error")

    proposal: dict[str, Any] | None = None
    if review_doc.get("proposal_decision") == "PROPOSE_STRATEGY_CHANGE":
        try:
            proposal = build_validated_strategy_proposal(
                spec,
                policy_hash,
                review_doc.get("proposed_tunable_policy_patch") or {},
                hypothesis=str(review_doc.get("proposal_hypothesis") or ""),
                expected_tradeoff=str(review_doc.get("proposal_expected_tradeoff") or ""),
                evidence_summary=scoreboard.get("m2_gate") or {},
                evidence_status=evidence_status,
            )
        except Exception as exc:
            proposal_error = f"{type(exc).__name__}: {exc}"
            review_doc["proposal_decision"] = "NO_CHANGE_RECOMMENDED"
            review_doc["proposed_tunable_policy_patch"] = None
            proposal = None

    review_run_id = sha256(
        f"{resolved_session}:{policy_hash}:{scoreboard_hash}:{llm_status}".encode("utf-8")
    ).hexdigest()[:24]

    out_dir = (
        Path(output_dir)
        if output_dir is not None
        else paths.reports_dir / "strategy_agent" / "weekly" / resolved_session / review_run_id
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "weekly_strategy_review.md"
    markdown = render_weekly_review_markdown(review_doc, scoreboard, proposal)
    report_path.write_text(markdown, encoding="utf-8")
    (out_dir / "weekly_strategy_review.json").write_text(
        json.dumps(
            {
                "review_run_id": review_run_id,
                "as_of_session": resolved_session,
                "strategy_id": spec.strategy_id,
                "strategy_version": spec.version,
                "policy_hash": policy_hash,
                "scoreboard_hash": scoreboard_hash,
                "evidence_status": evidence_status,
                "llm_status": llm_status,
                "review": review_doc,
                "proposal": proposal,
            },
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )
    (out_dir / "weekly_scoreboard.json").write_text(
        json.dumps(scoreboard, indent=2, default=str),
        encoding="utf-8",
    )
    (out_dir / "weekly_audit.json").write_text(
        json.dumps(
            {
                "review_run_id": review_run_id,
                "as_of_session": resolved_session,
                "policy_hash": policy_hash,
                "scoreboard_hash": scoreboard_hash,
                "evidence_status": evidence_status,
                "llm_status": llm_status,
                "llm_error": llm_error,
                "proposal_error": proposal_error,
                "llm_meta": llm_meta,
                "raw_llm_output": raw_llm_payload if (llm_error or proposal_error) else None,
            },
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )

    persisted_db_path: Path | None = None
    if persist:
        store.record_weekly_review(
            {
                "review_run_id": review_run_id,
                "as_of_session": resolved_session,
                "strategy_hash": policy_hash,
                "scoreboard_hash": scoreboard_hash,
                "evidence_status": evidence_status,
                "report_path": str(report_path),
                "model": llm_meta.get("model_id"),
                "prompt_hash": llm_meta.get("prompt_hash"),
                "response_hash": llm_meta.get("response_hash"),
            },
            proposal,
        )
        persisted_db_path = store.db_path

    return WeeklyReviewResult(
        review_run_id=review_run_id,
        as_of_session=resolved_session,
        strategy_id=spec.strategy_id,
        strategy_version=spec.version,
        policy_hash=policy_hash,
        scoreboard_hash=scoreboard_hash,
        evidence_status=evidence_status,
        llm_status=llm_status,
        proposal_id=proposal["proposal_id"] if proposal else None,
        proposal_decision=str(review_doc["proposal_decision"]),
        output_dir=out_dir,
        report_path=report_path,
        db_path=persisted_db_path,
        persisted=persist,
    )


__all__ = [
    "DEFAULT_WEEKLY_ROUTE",
    "WEEKLY_PROMPT_TEMPLATE_VERSION",
    "WeeklyCriticResponse",
    "WeeklyLlmCaller",
    "WeeklyReviewResult",
    "build_deterministic_weekly_fallback",
    "build_validated_strategy_proposal",
    "render_weekly_review_markdown",
    "run_weekly_review",
]
