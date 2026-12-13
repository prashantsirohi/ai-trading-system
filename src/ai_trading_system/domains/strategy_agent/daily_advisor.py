"""Daily AI Strategy Advisor: synthesizes verified multi-lane dossiers into advisory actions."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from math import isfinite
import os
from pathlib import Path
import time
from typing import Any, Callable

import pandas as pd
import requests
import yaml

from ai_trading_system.domains.strategy_agent.dossier import (
    build_decision_dossier,
    extract_queue_controls,
    load_actual_journal_positions,
    load_verified_run_inputs,
    resolve_latest_daily_review_run_id,
)
from ai_trading_system.domains.strategy_agent.spec import (
    AgentStrategySpec,
    canonical_json,
    load_strategy_spec,
)
from ai_trading_system.domains.strategy_agent.store import AgentStrategyStore
from ai_trading_system.domains.strategy_agent.validator import validate_advisory_response
from ai_trading_system.platform.db.paths import canonicalize_project_root, get_domain_paths

PROMPT_TEMPLATE_VERSION = "daily-advisor-prompt-v1"
SYSTEM_PROMPT_TEMPLATE = (
    "You are the central AI Trading Strategy Advisor operating strictly in "
    "ADVISORY_ONLY, LONG_ONLY mode over verified post-pipeline evidence. "
    "Use ONLY symbols present in the supplied dossier. Never invent tickers, "
    "prices, or guarantees. Return valid JSON matching the exact schema."
)
SCHEMA_HINT: dict[str, Any] = {
    "market_stance": {
        "regime": "",
        "breadth_read": "",
        "sector_focus": [""],
        "risk_posture": "",
        "data_trust_note": "",
    },
    "position_actions": [
        {
            "exchange": "NSE",
            "symbol": "SYMBOL",
            "portfolio_scope": "PAPER|ACTUAL",
            "action": "HOLD|TRIM_WATCH|EXIT_WATCH",
            "reason": "",
            "invalidation": "",
            "evidence_refs": ["daily_review"],
        }
    ],
    "recommendations": [
        {
            "exchange": "NSE",
            "symbol": "SYMBOL",
            "action": "BUY_CANDIDATE|WATCH_PULLBACK|INVESTIGATE|REJECT",
            "setup_type": "",
            "lane_confluence": "I+F+P",
            "thesis": "",
            "valuation_and_catalyst_read": "",
            "trigger": "",
            "invalidation": "",
            "risk_flags": [],
            "confidence": "LOW|MED|HIGH",
            "strategy_rules_matched": [],
            "evidence_refs": ["daily_review"],
        }
    ],
    "rejection_reasons": [
        {
            "exchange": "NSE",
            "symbol": "SYMBOL",
            "rejection_reason": "",
            "strategy_rules_failed": [],
        }
    ],
}
USER_PROMPT_TEMPLATE = (
    "Evaluate the supplied Decision Dossier strictly according to the active "
    "AgentStrategySpec. Every symbol in paper_positions and actual_positions "
    "must appear in position_actions with matching portfolio_scope. "
    "If market_context.new_buys_allowed is false, data_trust_status is not trusted, "
    "calendar_status is not PASS, or regime_posture.allow_new_buys is false, "
    "emit ZERO BUY_CANDIDATE rows. For non-selected ENTRY_REVIEW or top INVESTIGATE "
    "names, record concise entries in rejection_reasons for weekly diagnostics.\n\n"
    "SCHEMA:\n{schema_json}\n\n"
    "STRATEGY_SPEC:\n{spec_json}\n\n"
    "DECISION_DOSSIER:\n{dossier_json}"
)
PROMPT_TEMPLATE_HASH = sha256(
    canonical_json(
        {
            "version": PROMPT_TEMPLATE_VERSION,
            "system": SYSTEM_PROMPT_TEMPLATE,
            "schema": SCHEMA_HINT,
            "user_template": USER_PROMPT_TEMPLATE,
        }
    ).encode("utf-8")
).hexdigest()

DEFAULT_ADVISOR_ROUTE: dict[str, Any] = {
    "primary": "z-ai/glm-5.4",
    "fallback": "deepseek/deepseek-v4-pro",
    "max_input_tokens": 32000,
    "max_output_tokens": 10000,
    "temperature": 0.0,
    "reasoning_effort": "low",
    "max_cost_usd": 0.50,
    "max_latency_seconds": 120.0,
}

LlmCaller = Callable[
    [dict[str, Any], AgentStrategySpec, dict[str, Any]],
    tuple[dict[str, Any], dict[str, Any]],
]


class BudgetBreachError(RuntimeError):
    """Raised when input/output token, cost, or latency budget is exceeded."""


@dataclass(frozen=True)
class AdvisorRunResult:
    """Summary returned by one Daily AI Strategy Advisor invocation."""

    agent_run_id: str
    pipeline_run_id: str
    session: str
    strategy_id: str
    strategy_version: int
    policy_hash: str
    agent_version: str
    dossier_hash: str
    llm_status: str
    validation_status: str
    cache_hit: bool
    skip_reason: str | None
    output_dir: Path
    db_path: Path | None
    persisted: bool
    counts: dict[str, int]
    response: dict[str, Any]


def _load_advisor_route(project_root: Path) -> dict[str, Any]:
    config_path = Path(
        os.environ.get("LLM_BRAIN_CONFIG")
        or project_root / "config" / "llm_brain.yaml"
    )
    if not config_path.is_file():
        return dict(DEFAULT_ADVISOR_ROUTE)
    try:
        payload = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        routes = payload.get("llm_brain") or {}
        route = routes.get("daily_strategy_advisor") or DEFAULT_ADVISOR_ROUTE
        return {**DEFAULT_ADVISOR_ROUTE, **dict(route)}
    except Exception:
        return dict(DEFAULT_ADVISOR_ROUTE)


def _strip_json_fences(raw_text: str) -> str:
    text = raw_text.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if len(lines) >= 3 and lines[-1].strip().startswith("```"):
            return "\n".join(lines[1:-1]).strip()
    return text


def _build_llm_messages(
    dossier: dict[str, Any],
    spec: AgentStrategySpec,
) -> tuple[str, str]:
    compact_spec = {
        "strategy_id": spec.strategy_id,
        "version": spec.version,
        "hard_guardrails": spec.hard_guardrails.model_dump(mode="json"),
        "tunable_policy": spec.tunable_policy.model_dump(mode="json"),
    }
    user_prompt = USER_PROMPT_TEMPLATE.format(
        schema_json=json.dumps(SCHEMA_HINT),
        spec_json=json.dumps(compact_spec, default=str),
        dossier_json=json.dumps(dossier, default=str),
    )
    return SYSTEM_PROMPT_TEMPLATE, user_prompt


def _compute_agent_version(
    *,
    policy_hash: str,
    model_id: str,
    decoding_params: dict[str, Any],
) -> str:
    return sha256(
        canonical_json(
            {
                "policy_hash": policy_hash,
                "model_id": model_id,
                "prompt_template_hash": PROMPT_TEMPLATE_HASH,
                "decoding_params": decoding_params,
            }
        ).encode("utf-8")
    ).hexdigest()


def _call_openrouter_advisor(
    dossier: dict[str, Any],
    spec: AgentStrategySpec,
    route: dict[str, Any],
    *,
    api_key: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    system_prompt, user_prompt = _build_llm_messages(dossier, spec)
    prompt_hash = sha256(
        canonical_json({"system": system_prompt, "user": user_prompt}).encode("utf-8")
    ).hexdigest()

    max_input_tokens = int(route.get("max_input_tokens") or 32000)
    estimated_input_tokens = (len(system_prompt) + len(user_prompt)) // 4
    if estimated_input_tokens > max_input_tokens:
        raise BudgetBreachError(
            f"Estimated input tokens {estimated_input_tokens} > max_input_tokens {max_input_tokens}"
        )

    max_latency_sec = float(route.get("max_latency_seconds") or 120.0)
    max_output_tokens = int(route.get("max_output_tokens") or 10000)
    temperature = float(route.get("temperature") if route.get("temperature") is not None else 0.0)
    reasoning_effort = str(route.get("reasoning_effort") or "").strip().lower()

    models = [str(route.get("primary") or DEFAULT_ADVISOR_ROUTE["primary"])]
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
                raise ValueError("OpenRouter response JSON is not an object")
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


def _check_budget(meta: dict[str, Any], route: dict[str, Any]) -> str | None:
    max_input_tokens = int(route.get("max_input_tokens") or 32000)
    max_output_tokens = int(route.get("max_output_tokens") or 10000)
    max_cost_usd = float(route.get("max_cost_usd") or 0.50)
    max_latency_ms = int(float(route.get("max_latency_seconds") or 120.0) * 1000)

    tokens_prompt = meta.get("tokens_prompt")
    if tokens_prompt is not None and int(tokens_prompt) > max_input_tokens:
        return f"tokens_prompt {tokens_prompt} > {max_input_tokens}"
    tokens_completion = meta.get("tokens_completion")
    if tokens_completion is not None and int(tokens_completion) > max_output_tokens:
        return f"tokens_completion {tokens_completion} > {max_output_tokens}"
    cost_usd = meta.get("cost_usd")
    if cost_usd is not None and float(cost_usd) > max_cost_usd:
        return f"cost_usd {cost_usd:.4f} > {max_cost_usd:.4f}"
    latency_ms = meta.get("latency_ms")
    if latency_ms is not None and int(latency_ms) > max_latency_ms:
        return f"latency_ms {latency_ms} > {max_latency_ms}"
    return None


def build_deterministic_fallback(
    dossier: dict[str, Any],
    spec: AgentStrategySpec,
    *,
    reason: str,
) -> dict[str, Any]:
    """Produce a schema-valid, guardrail-compliant advisory response without an LLM."""
    market_ctx = dossier.get("market_context") or {}
    market_regime = str(market_ctx.get("market_regime") or "unknown").lower()
    data_trust = str(market_ctx.get("data_trust_status") or "unknown").lower()
    calendar_status = str(market_ctx.get("calendar_status") or "UNKNOWN").upper()
    new_buys_allowed = market_ctx.get("new_buys_allowed") is True
    posture = spec.posture_for_regime(market_regime)

    buys_permitted = (
        new_buys_allowed
        and data_trust == "trusted"
        and calendar_status == "PASS"
        and posture.allow_new_buys
        and posture.max_buy_candidates > 0
    )

    exit_triggers = {
        t.strip().upper() for t in spec.tunable_policy.position_rules.exit_watch_triggers
    }
    trim_triggers = {
        t.strip().upper() for t in spec.tunable_policy.position_rules.trim_watch_triggers
    }

    position_actions: list[dict[str, Any]] = []
    for scope, key_name in (("PAPER", "paper_positions"), ("ACTUAL", "actual_positions")):
        for pos in list(dossier.get(key_name) or []):
            reasons_set = {
                str(r).strip().upper() for r in list(pos.get("attention_reasons") or [])
            }
            if str(pos.get("sma20_break_state") or "").upper() == "MET":
                reasons_set.add("SMA20_BREAK")
            tracker_st = str(pos.get("tracker_status") or "").upper()
            if tracker_st:
                reasons_set.add(tracker_st)

            exit_hits = sorted(reasons_set & exit_triggers)
            trim_hits = sorted(reasons_set & trim_triggers)
            if exit_hits:
                action = "EXIT_WATCH"
                why = f"Exit-watch triggers active: {', '.join(exit_hits)}."
            elif trim_hits:
                action = "TRIM_WATCH"
                why = f"Trim-watch triggers active: {', '.join(trim_hits)}."
            else:
                action = "HOLD"
                why = "No exit or trim triggers active in current daily review."

            position_actions.append(
                {
                    "exchange": pos["exchange"],
                    "symbol": pos["symbol"],
                    "portfolio_scope": scope,
                    "action": action,
                    "reason": f"{why} (Deterministic fallback: {reason})",
                    "invalidation": str(pos.get("invalidation") or "Close below 20DMA / structural stop"),
                    "evidence_refs": [
                        f"daily_review:{pos['exchange']}:{pos['symbol']}",
                        f"portfolio_scope:{scope}",
                    ],
                }
            )

    allowed_stages = {
        s.strip().lower() for s in spec.tunable_policy.lane_rules.allowed_buy_stages
    }
    max_ext = float(spec.tunable_policy.lane_rules.max_extension_pct_for_buy)
    allow_inv_only = bool(spec.tunable_policy.lane_rules.allow_investigator_only_buy)
    require_multi_or_final = bool(
        spec.tunable_policy.lane_rules.require_final_review_or_multi_lane_for_buy
    )

    recommendations: list[dict[str, Any]] = []
    rejection_reasons: list[dict[str, Any]] = []
    buy_count = 0
    watch_count = 0

    for cand in list(dossier.get("candidates") or []):
        ex = cand["exchange"]
        sym = cand["symbol"]
        queue = str(cand.get("queue") or "")
        stage = str(cand.get("stage") or "").strip()
        stage_ok = not stage or stage.lower() in allowed_stages
        lane_conf = str(cand.get("lane_confluence") or "-")
        lane_count = int(cand.get("lane_count") or 0)
        is_final = bool(cand.get("final_review_selected"))
        blockers = list(cand.get("blockers") or [])
        ext = cand.get("extension_pct")
        overextended = (
            isinstance(ext, (int, float))
            and isfinite(float(ext))
            and float(ext) > max_ext
        )
        inv_only = lane_conf == "I" and not is_final
        multi_ok = (not require_multi_or_final) or is_final or lane_count >= 2

        failed_rules: list[str] = []
        if blockers:
            failed_rules.append(f"blockers:{','.join(blockers[:3])}")
        if not stage_ok:
            failed_rules.append(f"stage_ineligible:{stage}")
        if inv_only and not allow_inv_only:
            failed_rules.append("investigator_only")
        if not multi_ok:
            failed_rules.append("single_lane_without_final_review")
        if overextended:
            failed_rules.append(f"extended>{max_ext:.1f}%")

        trigger = str(cand.get("trigger") or "").strip() or "Confirmed breakout above review pivot"
        invalidation = str(cand.get("invalidation") or "").strip() or "Close below 20DMA or base low"
        evidence_refs = [f"daily_review:{ex}:{sym}"]
        if cand.get("event_context"):
            ev_hash = str((cand["event_context"] or {}).get("event_hash") or "").strip()
            if ev_hash:
                evidence_refs.append(f"event:{ev_hash}")

        if not blockers and stage_ok and (not inv_only or allow_inv_only) and multi_ok:
            if overextended:
                if watch_count < posture.max_watchlist:
                    watch_count += 1
                    recommendations.append(
                        {
                            "exchange": ex,
                            "symbol": sym,
                            "action": "WATCH_PULLBACK",
                            "setup_type": queue or "PULLBACK_WATCH",
                            "lane_confluence": lane_conf,
                            "thesis": f"Stage/lane qualified ({lane_conf}) but extended ({ext:.1f}% > {max_ext:.1f}%).",
                            "valuation_and_catalyst_read": str(
                                (cand.get("event_context") or {}).get("alignment") or "no_event"
                            ),
                            "trigger": trigger,
                            "invalidation": invalidation,
                            "risk_flags": ["OVEREXTENDED"],
                            "confidence": "MED",
                            "strategy_rules_matched": ["stage_eligible", "lane_confluence"],
                            "evidence_refs": evidence_refs,
                        }
                    )
                else:
                    rejection_reasons.append(
                        {
                            "exchange": ex,
                            "symbol": sym,
                            "rejection_reason": "Overextended and watchlist cap reached.",
                            "strategy_rules_failed": failed_rules or ["watchlist_cap"],
                        }
                    )
                continue

            if buys_permitted and buy_count < posture.max_buy_candidates:
                buy_count += 1
                conf = "HIGH" if (is_final and lane_count >= 2) else "MED"
                recommendations.append(
                    {
                        "exchange": ex,
                        "symbol": sym,
                        "action": "BUY_CANDIDATE",
                        "setup_type": "FINAL_REVIEW_SETUP" if is_final else "MULTI_LANE_SETUP",
                        "lane_confluence": lane_conf,
                        "thesis": (
                            f"Deterministic match ({reason}): stage={stage or 'unspecified'}, "
                            f"lanes={lane_conf}, final_review={is_final}."
                        ),
                        "valuation_and_catalyst_read": (
                            f"fundamental={cand.get('fundamental_state') or 'n/a'}, "
                            f"event_align={(cand.get('event_context') or {}).get('alignment') or 'n/a'}"
                        ),
                        "trigger": trigger,
                        "invalidation": invalidation,
                        "risk_flags": [],
                        "confidence": conf,
                        "strategy_rules_matched": [
                            "regime_allows_buys",
                            "stage_eligible",
                            "lane_confirmed",
                        ],
                        "evidence_refs": evidence_refs,
                    }
                )
            elif watch_count < posture.max_watchlist:
                watch_count += 1
                risk_flags = [] if buys_permitted else ["REGIME_OR_TRUST_BUY_BLOCKED"]
                recommendations.append(
                    {
                        "exchange": ex,
                        "symbol": sym,
                        "action": "WATCH_PULLBACK",
                        "setup_type": queue or "WATCH",
                        "lane_confluence": lane_conf,
                        "thesis": (
                            "Qualified setup held on watch due to buy gate or daily buy cap "
                            f"({reason})."
                        ),
                        "valuation_and_catalyst_read": str(
                            cand.get("fundamental_state") or "n/a"
                        ),
                        "trigger": trigger,
                        "invalidation": invalidation,
                        "risk_flags": risk_flags,
                        "confidence": "MED" if is_final else "LOW",
                        "strategy_rules_matched": ["stage_eligible", "lane_confirmed"],
                        "evidence_refs": evidence_refs,
                    }
                )
            else:
                rejection_reasons.append(
                    {
                        "exchange": ex,
                        "symbol": sym,
                        "rejection_reason": "Daily buy and watchlist caps reached.",
                        "strategy_rules_failed": ["daily_cap_reached"],
                    }
                )
        else:
            rejection_reasons.append(
                {
                    "exchange": ex,
                    "symbol": sym,
                    "rejection_reason": (
                        f"Did not meet buy criteria ({', '.join(failed_rules) or 'unqualified'})."
                    ),
                    "strategy_rules_failed": failed_rules or ["unqualified"],
                }
            )

    top_sectors = [
        str(card.get("sector") or "").strip()
        for card in list(dossier.get("sector_reason_cards") or [])
        if str(card.get("sector") or "").strip()
    ][:5]
    if not top_sectors and market_ctx.get("top_sector"):
        top_sectors = [str(market_ctx["top_sector"])]

    return {
        "market_stance": {
            "regime": market_regime,
            "breadth_read": (
                f"Above 200DMA={market_ctx.get('pct_above_200dma')}, "
                f"new_buys_allowed={new_buys_allowed}, buys_permitted={buys_permitted}"
            ),
            "sector_focus": top_sectors,
            "risk_posture": posture.posture_note or ("BUY_PERMITTED" if buys_permitted else "NO_NEW_BUYS"),
            "data_trust_note": (
                f"data_trust={data_trust}, calendar={calendar_status}, "
                f"daily_review={market_ctx.get('daily_review_status')}, "
                f"actual_journal={market_ctx.get('actual_journal_status')}"
            ),
        },
        "position_actions": position_actions,
        "recommendations": recommendations,
        "rejection_reasons": rejection_reasons,
    }


def _next_attempt_dir(base_dir: Path) -> tuple[int, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    existing = []
    for child in base_dir.glob("attempt_*"):
        if child.is_dir():
            try:
                existing.append(int(child.name.split("_", 1)[1]))
            except (IndexError, ValueError):
                continue
    attempt_num = max(existing, default=0) + 1
    out = base_dir / f"attempt_{attempt_num}"
    out.mkdir(parents=True, exist_ok=True)
    return attempt_num, out


def _flatten_recommendations_csv(
    response: dict[str, Any],
    code_counterfactuals: list[dict[str, Any]],
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for pos in list(response.get("position_actions") or []):
        rows.append(
            {
                "decision_kind": "POSITION_ACTION",
                "exchange": pos.get("exchange", ""),
                "symbol": pos.get("symbol", ""),
                "portfolio_scope": pos.get("portfolio_scope", ""),
                "action": pos.get("action", ""),
                "confidence": "",
                "lane_confluence": "",
                "trigger": "",
                "invalidation": pos.get("invalidation", ""),
                "reason_or_thesis": pos.get("reason", ""),
                "evidence_refs": json.dumps(pos.get("evidence_refs") or []),
            }
        )
    for rec in list(response.get("recommendations") or []):
        rows.append(
            {
                "decision_kind": "RECOMMENDATION",
                "exchange": rec.get("exchange", ""),
                "symbol": rec.get("symbol", ""),
                "portfolio_scope": "WATCHLIST",
                "action": rec.get("action", ""),
                "confidence": rec.get("confidence", ""),
                "lane_confluence": rec.get("lane_confluence", ""),
                "trigger": rec.get("trigger", ""),
                "invalidation": rec.get("invalidation", ""),
                "reason_or_thesis": rec.get("thesis", ""),
                "evidence_refs": json.dumps(rec.get("evidence_refs") or []),
            }
        )
    for cf in code_counterfactuals:
        rows.append(
            {
                "decision_kind": "COUNTERFACTUAL",
                "exchange": cf.get("exchange", ""),
                "symbol": cf.get("symbol", ""),
                "portfolio_scope": "COUNTERFACTUAL",
                "action": cf.get("action", ""),
                "confidence": "",
                "lane_confluence": cf.get("lane_confluence", ""),
                "trigger": "",
                "invalidation": "",
                "reason_or_thesis": cf.get("rejection_reason", ""),
                "evidence_refs": json.dumps(cf.get("strategy_rules_failed") or []),
            }
        )
    cols = [
        "decision_kind",
        "exchange",
        "symbol",
        "portfolio_scope",
        "action",
        "confidence",
        "lane_confluence",
        "trigger",
        "invalidation",
        "reason_or_thesis",
        "evidence_refs",
    ]
    return pd.DataFrame(rows, columns=cols)


def _record_skipped_run(
    *,
    resolved_run_id: str,
    session: str,
    spec: AgentStrategySpec,
    raw_yaml: str,
    policy_hash: str,
    agent_version: str,
    model_id: str,
    decoding_params_json: str,
    role: str,
    skip_reason: str,
    output_dir: Path | str | None,
    runs_dir: Path,
    db_path: Path | str | None,
    root: Path,
    data_domain: str | None,
    persist: bool,
) -> AdvisorRunResult:
    if output_dir is not None:
        attempt_dir = Path(output_dir)
        attempt_dir.mkdir(parents=True, exist_ok=True)
        attempt_num = 1
    else:
        attempt_num, attempt_dir = _next_attempt_dir(runs_dir / resolved_run_id / "ai_advisor")

    agent_run_id = sha256(
        f"{resolved_run_id}:{role}:{agent_version}:SKIPPED:{skip_reason}:{attempt_num}".encode("utf-8")
    ).hexdigest()[:24]

    audit_doc = {
        "agent_run_id": agent_run_id,
        "pipeline_run_id": resolved_run_id,
        "session": session,
        "role": role,
        "strategy_id": spec.strategy_id,
        "strategy_version": spec.version,
        "policy_hash": policy_hash,
        "agent_version": agent_version,
        "validation_status": "SKIPPED",
        "llm_status": "skipped_post_run_gate",
        "skip_reason": skip_reason,
    }
    (attempt_dir / "agent_audit.json").write_text(
        json.dumps(audit_doc, indent=2, default=str),
        encoding="utf-8",
    )

    persisted_db_path: Path | None = None
    if persist:
        store = AgentStrategyStore(db_path=db_path, project_root=root, data_domain=data_domain)
        store.register_or_verify_strategy(spec, raw_yaml, policy_hash, status=role)
        store.record_daily_run(
            {
                "agent_run_id": agent_run_id,
                "pipeline_run_id": resolved_run_id,
                "session": session,
                "strategy_hash": policy_hash,
                "agent_version": agent_version,
                "model_id": model_id,
                "prompt_template_hash": PROMPT_TEMPLATE_HASH,
                "decoding_params_json": decoding_params_json,
                "role": role,
                "market_regime": "unknown",
                "new_buys_allowed": None,
                "data_trust_status": "unknown",
                "prompt_hash": None,
                "response_hash": None,
                "cache_hit": False,
                "tokens_prompt": 0,
                "tokens_completion": 0,
                "cost_usd": None,
                "latency_ms": 0,
                "validation_status": "SKIPPED",
                "llm_status": "skipped_post_run_gate",
                "skip_reason": skip_reason,
                "dossier_artifact_hash": "",
                "output_dir": str(attempt_dir),
            },
            [],
        )
        persisted_db_path = store.db_path

    return AdvisorRunResult(
        agent_run_id=agent_run_id,
        pipeline_run_id=resolved_run_id,
        session=session,
        strategy_id=spec.strategy_id,
        strategy_version=spec.version,
        policy_hash=policy_hash,
        agent_version=agent_version,
        dossier_hash="",
        llm_status="skipped_post_run_gate",
        validation_status="SKIPPED",
        cache_hit=False,
        skip_reason=skip_reason,
        output_dir=attempt_dir,
        db_path=persisted_db_path,
        persisted=persist,
        counts={
            "dossier_candidates": 0,
            "position_actions": 0,
            "buy_candidates": 0,
            "watch_pullback": 0,
            "recommendations_total": 0,
            "code_counterfactuals": 0,
            "queue_controls": 0,
        },
        response=audit_doc,
    )


def run_daily_advisor(
    *,
    run_id: str | None = None,
    pipeline_exit_code: int = 0,
    strategy_path: Path | str | None = None,
    project_root: Path | str | None = None,
    data_domain: str | None = "operational",
    control_plane_path: Path | str | None = None,
    pipeline_runs_dir: Path | None = None,
    journal_db_path: Path | str | None = None,
    output_dir: Path | str | None = None,
    db_path: Path | str | None = None,
    deterministic_only: bool = False,
    include_actual_journal: bool | None = None,
    use_cache: bool = True,
    persist: bool = True,
    role: str = "CHAMPION",
    llm_caller: LlmCaller | None = None,
) -> AdvisorRunResult:
    """Execute the daily AI Strategy Advisor over verified post-pipeline outputs."""
    root = canonicalize_project_root(project_root)
    paths = get_domain_paths(project_root=root, data_domain=data_domain)
    runs_dir = Path(pipeline_runs_dir) if pipeline_runs_dir is not None else paths.pipeline_runs_dir

    spec, raw_yaml, policy_hash = load_strategy_spec(strategy_path, project_root=root)
    route = _load_advisor_route(root)
    pinned_model_id = str(route.get("primary") or DEFAULT_ADVISOR_ROUTE["primary"])
    decoding_params = {
        "temperature": float(route.get("temperature") if route.get("temperature") is not None else 0.0),
        "max_input_tokens": int(route.get("max_input_tokens") or 32000),
        "max_output_tokens": int(route.get("max_output_tokens") or 10000),
        "reasoning_effort": str(route.get("reasoning_effort") or "").strip().lower() or None,
        "response_format": "json_object",
    }
    decoding_params_json = canonical_json(decoding_params)
    agent_version = _compute_agent_version(
        policy_hash=policy_hash,
        model_id=pinned_model_id,
        decoding_params=decoding_params,
    )

    # Post-run gate: pipeline must succeed, daily_review must be promoted/hash-verified, calendar PASS.
    if int(pipeline_exit_code) != 0:
        return _record_skipped_run(
            resolved_run_id=run_id or "unresolved",
            session="",
            spec=spec,
            raw_yaml=raw_yaml,
            policy_hash=policy_hash,
            agent_version=agent_version,
            model_id=pinned_model_id,
            decoding_params_json=decoding_params_json,
            role=role,
            skip_reason=f"PIPELINE_FAILED:exit_code={pipeline_exit_code}",
            output_dir=output_dir,
            runs_dir=runs_dir,
            db_path=db_path,
            root=root,
            data_domain=data_domain,
            persist=persist,
        )

    try:
        resolved_run_id = run_id or resolve_latest_daily_review_run_id(
            project_root=root,
            data_domain=data_domain,
            control_plane_path=control_plane_path,
            pipeline_runs_dir=runs_dir,
        )
    except FileNotFoundError as exc:
        return _record_skipped_run(
            resolved_run_id=run_id or "unresolved",
            session="",
            spec=spec,
            raw_yaml=raw_yaml,
            policy_hash=policy_hash,
            agent_version=agent_version,
            model_id=pinned_model_id,
            decoding_params_json=decoding_params_json,
            role=role,
            skip_reason=f"DAILY_REVIEW_UNAVAILABLE:{exc}",
            output_dir=output_dir,
            runs_dir=runs_dir,
            db_path=db_path,
            root=root,
            data_domain=data_domain,
            persist=persist,
        )

    try:
        inputs = load_verified_run_inputs(
            run_id=resolved_run_id,
            project_root=root,
            data_domain=data_domain,
            control_plane_path=control_plane_path,
            pipeline_runs_dir=runs_dir,
        )
    except (FileNotFoundError, ValueError) as exc:
        return _record_skipped_run(
            resolved_run_id=resolved_run_id,
            session="",
            spec=spec,
            raw_yaml=raw_yaml,
            policy_hash=policy_hash,
            agent_version=agent_version,
            model_id=pinned_model_id,
            decoding_params_json=decoding_params_json,
            role=role,
            skip_reason=f"VERIFICATION_FAILED:{exc}",
            output_dir=output_dir,
            runs_dir=runs_dir,
            db_path=db_path,
            root=root,
            data_domain=data_domain,
            persist=persist,
        )

    summary = inputs["daily_review_summary"]
    session = str(summary.get("session") or "")[:10]
    calendar_status = str((summary.get("calendar") or {}).get("status") or "UNKNOWN").strip().upper()
    if calendar_status != "PASS":
        return _record_skipped_run(
            resolved_run_id=resolved_run_id,
            session=session,
            spec=spec,
            raw_yaml=raw_yaml,
            policy_hash=policy_hash,
            agent_version=agent_version,
            model_id=pinned_model_id,
            decoding_params_json=decoding_params_json,
            role=role,
            skip_reason=f"CALENDAR_NOT_PASS:{calendar_status}",
            output_dir=output_dir,
            runs_dir=runs_dir,
            db_path=db_path,
            root=root,
            data_domain=data_domain,
            persist=persist,
        )

    use_journal = (
        spec.tunable_policy.dossier_limits.include_actual_journal
        if include_actual_journal is None
        else bool(include_actual_journal)
    )
    if use_journal:
        actual_positions, journal_status = load_actual_journal_positions(
            project_root=root,
            session=session,
            journal_db_path=journal_db_path,
        )
    else:
        actual_positions, journal_status = [], "DISABLED"

    dossier, dossier_hash = build_decision_dossier(
        run_id=resolved_run_id,
        daily_review_rows=inputs["daily_review_list"],
        daily_review_changes=inputs["daily_review_changes"],
        daily_review_summary=summary,
        dashboard_payload=inputs["dashboard_payload"],
        analyst_brief=inputs["analyst_brief"],
        combined_insight_packet=inputs.get("combined_insight_packet"),
        actual_positions=actual_positions,
        actual_journal_status=journal_status,
        source_hashes=inputs["source_hashes"],
        spec=spec,
        policy_hash=policy_hash,
    )
    queue_controls = extract_queue_controls(
        inputs["daily_review_list"],
        dossier,
        analyst_brief=inputs["analyst_brief"],
    )

    store = (
        AgentStrategyStore(db_path=db_path, project_root=root, data_domain=data_domain)
        if persist
        else None
    )
    cache_key = sha256(f"{dossier_hash}:{agent_version}".encode("utf-8")).hexdigest()
    effective_agent_version = agent_version
    effective_cache_key = cache_key
    api_key = (os.environ.get("OPENROUTER_KEY") or os.environ.get("OPENROUTER_API_KEY") or "").strip()

    raw_llm_payload: dict[str, Any] | None = None
    raw_validation: dict[str, Any] | None = None
    llm_meta: dict[str, Any] = {
        "model_id": pinned_model_id,
        "prompt_hash": None,
        "response_hash": None,
        "tokens_prompt": 0,
        "tokens_completion": 0,
        "cost_usd": None,
        "latency_ms": 0,
    }
    llm_error: str | None = None
    cache_hit = False

    if deterministic_only:
        llm_status = "skipped_deterministic"
        response = build_deterministic_fallback(dossier, spec, reason="deterministic_only")
        validation = validate_advisory_response(response, dossier, spec)
        validation_status = "FALLBACK"
    else:
        cached = store.get_cached_response(cache_key) if (use_cache and store is not None) else None
        if cached is not None:
            cached_payload = json.loads(str(cached["response_json"]))
            cached_validation = validate_advisory_response(cached_payload, dossier, spec)
            if cached_validation["passed"]:
                cache_hit = True
                llm_status = "completed_cached"
                response = cached_payload
                validation = cached_validation
                validation_status = "VALID"
                llm_meta.update(
                    {
                        "model_id": cached.get("model_id") or pinned_model_id,
                        "prompt_hash": cached.get("prompt_hash"),
                        "response_hash": cached.get("response_hash"),
                        "tokens_prompt": cached.get("tokens_prompt"),
                        "tokens_completion": cached.get("tokens_completion"),
                        "cost_usd": cached.get("cost_usd"),
                        "latency_ms": 0,
                    }
                )
            else:
                cached = None

        if not cache_hit:
            if llm_caller is None and not api_key:
                llm_status = "skipped_no_api_key"
                response = build_deterministic_fallback(dossier, spec, reason="no_api_key")
                validation = validate_advisory_response(response, dossier, spec)
                validation_status = "FALLBACK"
            else:
                try:
                    if llm_caller is not None:
                        raw_llm_payload, call_meta = llm_caller(dossier, spec, route)
                    else:
                        raw_llm_payload, call_meta = _call_openrouter_advisor(
                            dossier, spec, route, api_key=api_key
                        )
                    llm_meta.update(call_meta or {})
                    if "model" in llm_meta and "model_id" not in (call_meta or {}):
                        llm_meta["model_id"] = llm_meta.pop("model")
                    effective_model_id = str(llm_meta.get("model_id") or pinned_model_id)
                    effective_agent_version = _compute_agent_version(
                        policy_hash=policy_hash,
                        model_id=effective_model_id,
                        decoding_params=decoding_params,
                    )
                    effective_cache_key = sha256(
                        f"{dossier_hash}:{effective_agent_version}".encode("utf-8")
                    ).hexdigest()
                    budget_issue = _check_budget(llm_meta, route)
                    if budget_issue is not None:
                        llm_status = "budget_fallback"
                        llm_error = f"BudgetBreach: {budget_issue}"
                        response = build_deterministic_fallback(
                            dossier, spec, reason="budget_fallback"
                        )
                        validation = validate_advisory_response(response, dossier, spec)
                        validation_status = "FALLBACK"
                    else:
                        raw_validation = validate_advisory_response(raw_llm_payload, dossier, spec)
                        if raw_validation["passed"]:
                            llm_status = "completed"
                            response = raw_llm_payload
                            validation = raw_validation
                            validation_status = "VALID"
                            if use_cache and store is not None:
                                store.put_cached_response(
                                    {
                                        "cache_key": effective_cache_key,
                                        "dossier_hash": dossier_hash,
                                        "agent_version": effective_agent_version,
                                        "model_id": effective_model_id,
                                        "prompt_hash": str(llm_meta.get("prompt_hash") or ""),
                                        "response_hash": str(llm_meta.get("response_hash") or ""),
                                        "response_json": canonical_json(raw_llm_payload),
                                        "tokens_prompt": llm_meta.get("tokens_prompt"),
                                        "tokens_completion": llm_meta.get("tokens_completion"),
                                        "cost_usd": llm_meta.get("cost_usd"),
                                        "latency_ms": llm_meta.get("latency_ms"),
                                    }
                                )
                        else:
                            llm_status = "validation_fallback"
                            response = build_deterministic_fallback(
                                dossier, spec, reason="validation_fallback"
                            )
                            validation = validate_advisory_response(response, dossier, spec)
                            validation_status = "FALLBACK"
                except BudgetBreachError as exc:
                    llm_status = "budget_fallback"
                    llm_error = str(exc)
                    response = build_deterministic_fallback(
                        dossier, spec, reason="budget_fallback"
                    )
                    validation = validate_advisory_response(response, dossier, spec)
                    validation_status = "FALLBACK"
                except Exception as exc:
                    llm_status = "fallback_after_error"
                    llm_error = f"{type(exc).__name__}: {exc}"
                    response = build_deterministic_fallback(
                        dossier, spec, reason="fallback_after_error"
                    )
                    validation = validate_advisory_response(response, dossier, spec)
                    validation_status = "FALLBACK"

    if not validation["passed"]:
        raise RuntimeError(
            f"Deterministic advisory response failed guardrail validation: {validation['errors']}"
        )

    # Code-defined counterfactuals: every candidate in dossier not emitted as BUY_CANDIDATE.
    rec_by_key = {
        (str(r["exchange"]).upper(), str(r["symbol"]).upper()): r
        for r in list(response.get("recommendations") or [])
    }
    rej_by_key = {
        (str(r["exchange"]).upper(), str(r["symbol"]).upper()): r
        for r in list(response.get("rejection_reasons") or [])
    }
    accepted_buy_keys = {
        k for k, r in rec_by_key.items() if r.get("action") == "BUY_CANDIDATE"
    }

    code_counterfactuals: list[dict[str, Any]] = []
    for cand in list(dossier.get("candidates") or []):
        key = (str(cand["exchange"]).upper(), str(cand["symbol"]).upper())
        if key in accepted_buy_keys:
            continue
        rec_item = rec_by_key.get(key)
        rej_item = rej_by_key.get(key)
        action = str((rec_item or {}).get("action") or "NOT_SELECTED")
        reason_text = str(
            (rej_item or {}).get("rejection_reason")
            or (rec_item or {}).get("thesis")
            or "Not selected as BUY_CANDIDATE"
        )
        rules_failed = list((rej_item or {}).get("strategy_rules_failed") or [])
        code_counterfactuals.append(
            {
                "exchange": key[0],
                "symbol": key[1],
                "queue_source": cand.get("queue", ""),
                "lane_confluence": cand.get("lane_confluence", ""),
                "action": action,
                "confidence": str((rec_item or {}).get("confidence") or ""),
                "trigger": str((rec_item or {}).get("trigger") or ""),
                "invalidation": str((rec_item or {}).get("invalidation") or ""),
                "rejection_reason": reason_text,
                "strategy_rules_failed": rules_failed,
                "recommendation": rec_item,
            }
        )

    if output_dir is not None:
        attempt_dir = Path(output_dir)
        attempt_dir.mkdir(parents=True, exist_ok=True)
        attempt_num = 1
    else:
        attempt_num, attempt_dir = _next_attempt_dir(runs_dir / resolved_run_id / "ai_advisor")

    agent_run_id = sha256(
        f"{resolved_run_id}:{role}:{effective_agent_version}:{dossier_hash}:{attempt_num}".encode("utf-8")
    ).hexdigest()[:24]

    recommendations_doc = {
        "agent_run_id": agent_run_id,
        "pipeline_run_id": resolved_run_id,
        "session": session,
        "role": role,
        "strategy_id": spec.strategy_id,
        "strategy_version": spec.version,
        "policy_hash": policy_hash,
        "agent_version": effective_agent_version,
        "dossier_hash": dossier_hash,
        "llm_status": llm_status,
        "validation_status": validation_status,
        "cache_hit": cache_hit,
        **response,
        "code_counterfactuals": code_counterfactuals,
        "queue_controls_count": len(queue_controls),
    }
    audit_doc = {
        "agent_run_id": agent_run_id,
        "pipeline_run_id": resolved_run_id,
        "session": session,
        "role": role,
        "strategy_id": spec.strategy_id,
        "strategy_version": spec.version,
        "policy_hash": policy_hash,
        "agent_version": effective_agent_version,
        "prompt_template_version": PROMPT_TEMPLATE_VERSION,
        "prompt_template_hash": PROMPT_TEMPLATE_HASH,
        "decoding_params": decoding_params,
        "dossier_hash": dossier_hash,
        "cache_key": effective_cache_key,
        "cache_hit": cache_hit,
        "source_hashes": inputs["source_hashes"],
        "llm_status": llm_status,
        "validation_status": validation_status,
        "llm_error": llm_error,
        "llm_meta": llm_meta,
        "validation_report": {
            "passed": validation["passed"],
            "errors": validation["errors"],
            "warnings": validation["warnings"],
        },
        "raw_validation_report": {
            "passed": raw_validation["passed"],
            "errors": raw_validation["errors"],
            "warnings": raw_validation["warnings"],
        }
        if raw_validation is not None
        else None,
        "raw_llm_output": raw_llm_payload if llm_status == "validation_fallback" else None,
    }

    (attempt_dir / "agent_recommendations.json").write_text(
        json.dumps(recommendations_doc, indent=2, default=str),
        encoding="utf-8",
    )
    _flatten_recommendations_csv(response, code_counterfactuals).to_csv(
        attempt_dir / "agent_recommendations.csv",
        index=False,
    )
    (attempt_dir / "agent_audit.json").write_text(
        json.dumps(audit_doc, indent=2, default=str),
        encoding="utf-8",
    )
    (attempt_dir / "dossier_snapshot.json").write_text(
        json.dumps(dossier, indent=2, default=str),
        encoding="utf-8",
    )

    rec_selection_source = "AI_RECOMMENDED" if validation_status == "VALID" else "FALLBACK"
    decisions: list[dict[str, Any]] = []

    for pos in list(response.get("position_actions") or []):
        ex = str(pos["exchange"]).upper()
        sym = str(pos["symbol"]).upper()
        scope = str(pos["portfolio_scope"]).upper()
        decisions.append(
            {
                "decision_id": sha256(
                    f"{agent_run_id}:{rec_selection_source}:{scope}:{ex}:{sym}".encode("utf-8")
                ).hexdigest()[:24],
                "pipeline_run_id": resolved_run_id,
                "session": session,
                "strategy_hash": policy_hash,
                "role": role,
                "exchange": ex,
                "symbol": sym,
                "portfolio_scope": scope,
                "decision_kind": "POSITION_ACTION",
                "selection_source": rec_selection_source,
                "in_dossier": True,
                "action": pos["action"],
                "queue_source": "POSITION_ATTENTION" if scope == "PAPER" else "ACTUAL_JOURNAL",
                "confidence": "",
                "trigger_text": "",
                "invalidation_text": pos.get("invalidation", ""),
                "lane_confluence": "",
                "decision_json": canonical_json(pos),
            }
        )

    for rec in list(response.get("recommendations") or []):
        if rec.get("action") != "BUY_CANDIDATE":
            continue
        ex = str(rec["exchange"]).upper()
        sym = str(rec["symbol"]).upper()
        decisions.append(
            {
                "decision_id": sha256(
                    f"{agent_run_id}:{rec_selection_source}:WATCHLIST:{ex}:{sym}".encode("utf-8")
                ).hexdigest()[:24],
                "pipeline_run_id": resolved_run_id,
                "session": session,
                "strategy_hash": policy_hash,
                "role": role,
                "exchange": ex,
                "symbol": sym,
                "portfolio_scope": "WATCHLIST",
                "decision_kind": "RECOMMENDATION",
                "selection_source": rec_selection_source,
                "in_dossier": True,
                "action": rec["action"],
                "queue_source": rec.get("setup_type", ""),
                "confidence": rec.get("confidence", ""),
                "trigger_text": rec.get("trigger", ""),
                "invalidation_text": rec.get("invalidation", ""),
                "lane_confluence": rec.get("lane_confluence", ""),
                "decision_json": canonical_json(rec),
            }
        )

    for cf in code_counterfactuals:
        ex = cf["exchange"]
        sym = cf["symbol"]
        decisions.append(
            {
                "decision_id": sha256(
                    f"{agent_run_id}:CODE_COUNTERFACTUAL:COUNTERFACTUAL:{ex}:{sym}".encode("utf-8")
                ).hexdigest()[:24],
                "pipeline_run_id": resolved_run_id,
                "session": session,
                "strategy_hash": policy_hash,
                "role": role,
                "exchange": ex,
                "symbol": sym,
                "portfolio_scope": "COUNTERFACTUAL",
                "decision_kind": "COUNTERFACTUAL",
                "selection_source": "CODE_COUNTERFACTUAL",
                "in_dossier": True,
                "action": cf["action"],
                "queue_source": cf.get("queue_source", ""),
                "confidence": cf.get("confidence", ""),
                "trigger_text": cf.get("trigger", ""),
                "invalidation_text": cf.get("invalidation", ""),
                "lane_confluence": cf.get("lane_confluence", ""),
                "decision_json": canonical_json(cf),
            }
        )

    for ctrl in queue_controls:
        ex = ctrl["exchange"]
        sym = ctrl["symbol"]
        decisions.append(
            {
                "decision_id": sha256(
                    f"{agent_run_id}:QUEUE_CONTROL:CONTROL:{ex}:{sym}".encode("utf-8")
                ).hexdigest()[:24],
                "pipeline_run_id": resolved_run_id,
                "session": session,
                "strategy_hash": policy_hash,
                "role": role,
                "exchange": ex,
                "symbol": sym,
                "portfolio_scope": "CONTROL",
                "decision_kind": "QUEUE_CONTROL",
                "selection_source": "QUEUE_CONTROL",
                "in_dossier": bool(ctrl["in_dossier"]),
                "action": ctrl["queue"],
                "queue_source": ctrl["queue"],
                "confidence": "",
                "trigger_text": ctrl.get("trigger", ""),
                "invalidation_text": ctrl.get("invalidation", ""),
                "lane_confluence": ctrl.get("lane_confluence", ""),
                "decision_json": canonical_json(ctrl),
            }
        )

    persisted_db_path: Path | None = None
    if persist and store is not None:
        store.register_or_verify_strategy(spec, raw_yaml, policy_hash, status=role)
        market_ctx = dossier.get("market_context") or {}
        store.record_daily_run(
            {
                "agent_run_id": agent_run_id,
                "pipeline_run_id": resolved_run_id,
                "session": session,
                "strategy_hash": policy_hash,
                "agent_version": effective_agent_version,
                "model_id": llm_meta.get("model_id"),
                "prompt_template_hash": PROMPT_TEMPLATE_HASH,
                "decoding_params_json": decoding_params_json,
                "role": role,
                "market_regime": str(market_ctx.get("market_regime") or "unknown"),
                "new_buys_allowed": market_ctx.get("new_buys_allowed"),
                "data_trust_status": market_ctx.get("data_trust_status"),
                "prompt_hash": llm_meta.get("prompt_hash"),
                "response_hash": llm_meta.get("response_hash"),
                "cache_hit": cache_hit,
                "tokens_prompt": llm_meta.get("tokens_prompt"),
                "tokens_completion": llm_meta.get("tokens_completion"),
                "cost_usd": llm_meta.get("cost_usd"),
                "latency_ms": llm_meta.get("latency_ms"),
                "validation_status": validation_status,
                "llm_status": llm_status,
                "skip_reason": None,
                "dossier_artifact_hash": dossier_hash,
                "output_dir": str(attempt_dir),
            },
            decisions,
        )
        persisted_db_path = store.db_path

    buy_count = len(accepted_buy_keys)
    watch_count = sum(
        1 for r in list(response.get("recommendations") or []) if r.get("action") == "WATCH_PULLBACK"
    )
    counts = {
        "dossier_candidates": len(dossier.get("candidates") or []),
        "position_actions": len(response.get("position_actions") or []),
        "buy_candidates": buy_count,
        "watch_pullback": watch_count,
        "recommendations_total": len(response.get("recommendations") or []),
        "code_counterfactuals": len(code_counterfactuals),
        "queue_controls": len(queue_controls),
    }

    return AdvisorRunResult(
        agent_run_id=agent_run_id,
        pipeline_run_id=resolved_run_id,
        session=session,
        strategy_id=spec.strategy_id,
        strategy_version=spec.version,
        policy_hash=policy_hash,
        agent_version=effective_agent_version,
        dossier_hash=dossier_hash,
        llm_status=llm_status,
        validation_status=validation_status,
        cache_hit=cache_hit,
        skip_reason=None,
        output_dir=attempt_dir,
        db_path=persisted_db_path,
        persisted=persist,
        counts=counts,
        response=recommendations_doc,
    )


__all__ = [
    "AdvisorRunResult",
    "BudgetBreachError",
    "DEFAULT_ADVISOR_ROUTE",
    "LlmCaller",
    "PROMPT_TEMPLATE_HASH",
    "PROMPT_TEMPLATE_VERSION",
    "build_deterministic_fallback",
    "run_daily_advisor",
]
