# AI Strategy Agent Architecture and Delivery Plan

- **Purpose:** Proposed architecture, review findings, safety contracts, and phased delivery plan for a central daily AI recommendation agent with weekly performance review and governed strategy evolution.
- **Audience:** Operator (decision owner), developers, reviewers, and coding agents.
- **Last verified:** 2026-12-13
- **Source of truth:** Current boundaries in [System Guide](../SYSTEM_GUIDE.md), [daily review](../stages/daily_review.md), [narrative](../stages/narrative.md), [ADR-0006](../decisions/ADR-0006-entry-model-and-stage-policy-freeze.md), [ADR-0008](../decisions/ADR-0008-read-only-mcp-interface.md), [M2 measurement contract](m2_measurement_contract.md), and [decision ownership plan](decision_ownership_and_consolidation_plan.md). This document owns the proposed AI strategy-agent plan only and changes no current runtime behavior or execution authority.
- **Status:** AI-1 (`ai-trading-daily-advisor`) and AI-3 (M2 maturation, `decision_outcome_diagnostic`, M2 gate, and `ai-trading-weekly-review`) implemented and verified; `AI_ADVISOR_ENABLED=1` enabled in `scripts/com.aitradingsystem.evening_run.plist.template`; AI-2 gated behind Decision 5; AI-4 proposed.

---

## 1. Objective and Scope

The operator objective is to place a central AI agent above the completed daily pipeline to:

1. Consume verified multi-lane outputs produced after each daily run (ranking, weekly stage, pattern lanes, Investigator, fundamental discovery, convergence, events/catalysts, candidate tracker, and positions).
2. Apply an explicit, versioned trading strategy to generate structured daily trade and position-management recommendations.
3. Run a weekly review over matured performance outcomes and counterfactuals.
4. Evolve the strategy safely over time based on evidence rather than ad-hoc intuition.

**Scope boundary (planned workstream only):**

- This document specifies a **proposed** architecture. It introduces no current runtime change, pipeline stage, database table, or broker permission.
- The system starts strictly in **Advisory / Shadow Mode**: recommendations are logged for outcome evaluation and, only after AI-2 is approved, published to Google Sheets and Telegram for operator review. Paper execution remains the default; automated broker order placement remains disabled.
- Existing M1–M4 consolidation gates ([decision ownership plan](decision_ownership_and_consolidation_plan.md)), [stage-universe review work](stage_universe_final_review_plan.md), and Phase 4 readiness restrictions remain unchanged. To avoid collision with the project's existing phase numbering, this plan's delivery steps are named **AI-1 … AI-4** (Section 6).
- **Sequencing:** G1–G3 shadow gates, M2's G2, and the five outstanding operator reviews of `00_Daily_Review_Pilot` remain open. This plan must not compete with them for operator attention: AI-1 is ledger-only and adds no operator-facing surface.

---

## 2. Existing System Audit (Reusable Foundations)

The repository already implements most deterministic ingestion, cross-lane consolidation, read-only agent tooling, and outcome-scoring primitives required by this plan:

| Capability | Current Repo Implementation | Role in Proposed Architecture | Gap to Fill |
|---|---|---|---|
| **Multi-lane deterministic pipeline** | `scripts/run_daily_shadow.sh` driving `src/ai_trading_system/pipeline/orchestrator.py` (`PIPELINE_ORDER`, 19 logical stages). `pipeline/sync_supervisor.py` is the separate pre-pipeline auto-sync supervisor | Produces replayable, hash-verified daily lane evidence | No central AI consumer synthesizing all lanes under one strategy spec |
| **Cross-lane consolidation** | `src/ai_trading_system/domains/opportunities/daily_review.py` + `src/ai_trading_system/domains/publish/channels/decision.py` (`00_Decision`) | Supplies the verified 15-source union (`POSITION_ATTENTION`, `ENTRY_REVIEW`, `INVESTIGATE`, `WATCH`) | Purely deterministic presentation; does not synthesize valuation, catalysts, and stage into actionable trade plans |
| **LLM routing & agent audit patterns** | [narrative](../stages/narrative.md) (`event_llm_router.py`, `config/llm_brain.yaml`), `jcurve-agent-policy-v1`, `ai-trading-mcp` (38 read-only point-in-time tools; [ADR-0008](../decisions/ADR-0008-read-only-mcp-interface.md)), and `ai-trading-journal-mcp` ([ADR-0009](../decisions/ADR-0009-private-trade-journal-mcp.md)) | Reuses OpenRouter JSON validation, deterministic fallback, and strictly read-only point-in-time/journal readers | `narrative` sees only `insight` (`combined_insight_packet` + `analyst_brief`), not `daily_review`, fundamentals, Investigator, weekly stage, or pattern lanes |
| **Performance measurement** | [perf_tracker](../stages/perf_tracker.md) (5/10/20/60d), `opportunity-convergence-performance-v2` ([M2 contract](m2_measurement_contract.md)), and `src/ai_trading_system/research/daily_review_outcomes.py` | Reuses the M2 frozen primary evaluation as the **primary** method; `daily_review_outcomes.py` only as a **secondary** diagnostic (Section 5.4) | No recommendation ledger scoring AI picks against code-defined counterfactuals and deterministic controls |
| **Declarative strategy & walk-forward tuning** | `src/ai_trading_system/domains/strategy/` (`rule_pack.py`, `bounds.py`), `config/strategies/momentum_breakout_v1.yaml`, `config/strategies/regime/profile_C_cash_only.yaml`, and [optimization domain](../domains/optimization_domain.md) (`ai-trading-optimize`) | Reuses Pydantic strategy validation and walk-forward Optuna tuning for upstream quantitative knobs | No unified `AgentStrategySpec` governing how the AI weighs I/F/P lanes, valuation, catalysts, and position rules |

---

## 3. Architectural Review Findings (8 Risks Addressed by This Plan)

Reviewing the original idea ("daily AI recommendations + weekly strategy modification") against the codebase surfaces eight design risks that this plan explicitly resolves:

1. **Weekly auto-mutation overfits to short-sample noise.**
   - *Finding:* The frozen [M2 primary evaluation](m2_measurement_contract.md#frozen-primary-comparative-evaluation--accepted-2026-09-19) uses a 20-session horizon and requires at least 120 independent episodes, 60 distinct anchor sessions, 20 matured observations per compared cohort, and two market regimes. One Challenger evaluation therefore takes roughly four months of forward collection. [ADR-0006 D4](../decisions/ADR-0006-entry-model-and-stage-policy-freeze.md#d4--threshold-freeze-and-no-hand-tuning-frozen-via-amendment-a3) forbids hand-tuning between runs over short samples. A weekly reviewer that proposes and tests a new version each week would also search many variants until one looks lucky.
   - *Resolution:* The weekly review produces commentary and adds proposals to a **backlog**. At most one Challenger runs at a time, and it is judged only by the M2 minimum-evidence, improvement, guardrail, and stopping rules (Section 5.4).

2. **Putting an LLM inside the deterministic pipeline breaks replayability and lineage.**
   - *Finding:* Core stages are deterministic, point-in-time, and content-hashed under `policy_version_registry`. Placing a stochastic LLM upstream of `rank`, `opportunities`, or `execute` would make historical replays non-reproducible.
   - *Resolution:* The agent runs strictly **downstream** of a completed run, as a separate post-run job (Section 4), reading only promoted, SHA-256-verified `daily_review` and `insight` artifacts and bounded by non-overridable code guardrails.

3. **Editing free-text prompts destroys attribution and rollback.**
   - *Finding:* Unstructured prompt edits prevent attributing performance to a specific strategy version or rolling back regressions cleanly.
   - *Resolution:* Encode the strategy as a Pydantic-validated, SHA-256-hashed `AgentStrategySpec` YAML file split into code-locked `hard_guardrails` and version-bumpable `tunable_policy`. Every change emits an immutable `strategy_v(N+1)` rather than mutating `vN` in place.

4. **Letting the LLM choose its own counterfactuals introduces selection bias.**
   - *Finding:* Tracking only symbols the agent picks hides **false negatives**. If the LLM also decides which rejections are logged (`rejected_notables[]`), it chooses which of its own mistakes get scored. A bounded dossier (Top K `INVESTIGATE` of ~400) also leaves most queue members unscored.
   - *Resolution:* Counterfactuals are computed in **code**: every dossier row the agent did not recommend is recorded as `CODE_COUNTERFACTUAL`, and the full deterministic queue cohorts (`ENTRY_REVIEW` / `final_review_list`, and `INVESTIGATE`) are scored as controls. The LLM supplies only rejection reasons for diagnosis; it never decides membership.

5. **Two different measurement methods must not be blended.**
   - *Finding:* `daily_review_outcomes.py` anchors at the decision-session close, applies no slippage, and benchmarks against the same-date liquid-universe median ("not NIFTY_50"). The M2 primary evaluation anchors at the next-session open plus 5 bps, uses NIFTY_50-relative 20-session return as primary, takes MFE/MAE from bar highs/lows including the anchor session, and uses a 20-session moving-block bootstrap.
   - *Resolution:* M2 is the only method used for acceptance. `daily_review_outcomes.py` results are reported separately, labelled as diagnostics, and never combined with M2 metrics.

6. **LLM replay over historical packs is neither deterministic nor clean.**
   - *Finding:* LLM output is not reproducible without caching. A model whose training data postdates a historical `as_of` may already know what happened next, which biases replay results upward. Verified `daily_review` packs exist only from about October 2026, and weekly-stage history before 2026-04 is sparse, so the replay corpus is small.
   - *Resolution:* Historical replay is a **smoke test** (schema, guardrails, cost) only. It is never acceptance evidence. Forward shadow collection is the only evidence for promotion.

7. **Strategy hash alone does not pin agent behavior.**
   - *Finding:* OpenRouter routing can change the model behind a name, and prompt-template edits change outputs without any spec change.
   - *Resolution:* Agent version identity is `(policy_hash, model_id, prompt_template_hash, decoding_params)`. Any component change is a new version for measurement purposes. Daily runs use a pinned model ID and temperature 0, and responses are cached by `(dossier_hash, agent_version)` so same-run retries reproduce identical artifacts.

8. **Open shadow gates, privacy, and the Sheets-first operator workflow must be respected.**
   - *Finding:* Operator workflow uses Google Sheets for daily work and Telegram for summaries, while G1–G3 remain open. Sending actual brokerage holdings to an external LLM provider shares private portfolio data with a third party; ADR-0008 rejected position tools on the public MCP surface.
   - *Resolution:* AI-1 adds no operator surface. A clearly labelled advisory Sheets tab (`01_AI_Recommendations`) and Telegram brief arrive only in AI-2, after operator approval. Actual holdings are excluded unless the operator explicitly accepts the external-provider disclosure (Decision 2).

---

## 4. Target Architecture and Data Flow

```text
DAILY DETERMINISTIC PIPELINE (unchanged core, replayable & fail-closed; PIPELINE_ORDER)
  ingest -> features -> rank -> weekly_stage -> pattern_lane_scan -> scan_router
  -> investigator -> fundamentals -> fundamental_discovery -> opportunities
  -> candidates -> candidate_tracker -> events -> execute (paper) -> insight
  -> narrative -> daily_review -> publish -> perf_tracker
        |
        | pipeline exits; DuckDB write locks released
        v
  POST-RUN GATE (code): pipeline exit 0 AND daily_review attempt promoted
  AND calendar PASS AND source hashes verify -> else record SKIPPED, exit 0
        |
        v
+-----------------------------------------------------------------------------+
| 1. DAILY STRATEGY AGENT (src/ai_trading_system/domains/strategy_agent/)     |
|    daily_advisor.py  (separate post-run job, not a pipeline stage)          |
|  Inputs:                                                                    |
|   - Active `AgentStrategySpec` YAML (immutable version + SHA-256 hash)      |
|   - `daily_review_list.csv`, `daily_review_changes.csv`,                    |
|     `daily_review_summary.json`                                             |
|   - `rank/dashboard_payload.json`, `insight/combined_insight_packet.json`   |
|     & `insight/analyst_brief.json` (regime, `new_buys_allowed`,             |
|     `data_trust_status`, events)                                            |
|   - Bounded read-only lookups (fundamentals, stage history, technicals,     |
|     and, only if Decision 2 allows, read-only `trade_journal` holdings)     |
|  Deterministic Guardrail Validator:                                         |
|   - Enforces `new_buys_allowed`, trust status, long-only, max picks         |
|   - Rejects hallucinated symbols, missing invalidations, banned phrases     |
|  Code-defined counterfactuals: every non-recommended dossier row            |
|  Outputs:                                                                   |
|   - `agent_recommendations.json` / `.csv` + `agent_audit.json` (prompt,     |
|     response, model, tokens, cost hashes; deterministic fallback on error)  |
|   - Append-only records in `$DATA_ROOT/agent_strategy.duckdb`               |
+-----------------------------------------------------------------------------+
        |
        v (AI-2 only, after operator approval)
  ADVISORY PUBLISH (own channel, artifact-hash dedupe, failure non-blocking):
   - Google Sheets tab `01_AI_Recommendations` (operator notes preserved)
   - Concise Telegram recommendation & position-risk brief
        |
        v (Weekend schedule: Saturday / Sunday)
+-----------------------------------------------------------------------------+
| 2. WEEKLY REVIEW & STRATEGY EVOLUTION (weekly_reviewer.py)                  |
|  Step A — Deterministic Scoreboard (pure Python, zero LLM):                 |
|   - Primary: M2 evaluation (next-open + 5 bps anchor, 20-session            |
|     NIFTY_50-relative return, moving-block bootstrap)                       |
|   - Secondary diagnostics: 5/10-session M2 outcomes; separately labelled    |
|     `daily_review_outcomes.py` universe-median scoreboard                   |
|   - Compares: AI Picks vs. Code Counterfactuals vs. Deterministic Controls  |
|   - Actual `trade_journal` P&L kept strictly separate; never pooled         |
|   - Reports M2 evidence status (`INSUFFICIENT_EVIDENCE` until minimums met) |
|  Step B — LLM Weekly Strategy Critic:                                       |
|   - Diagnoses winners, losers, missed winners, rule adherence, regime drift |
|   - Produces structured `weekly_strategy_review.md` & `.json`               |
|  Step C — Governed Strategy Modification (Challenger-Champion):             |
|   - Adds structured YAML diff to the proposal backlog (`PROPOSED`)          |
|   - Cannot overwrite active Champion or weaken `hard_guardrails`            |
|   - At most one active Challenger; judged only by M2 rules (Section 5.4)    |
|   - Track 1 (agent selection/checklist/lane-weighting rules):               |
|     historical replay = smoke test only; forward Shadow Challenger decides  |
|   - Track 2 (upstream rank weights / ATR stops / exits):                    |
|     emits an Optuna recipe for `ai-trading-optimize` walk-forward testing   |
+-----------------------------------------------------------------------------+
```

**Placement rationale:** The agent is a post-run job invoked from the end of `scripts/run_daily_shadow.sh`, not a pipeline stage. A stage would run while the pipeline holds the `ohlcv.duckdb` write lock, which makes the existing read-only reader functions unable to open the store. Because the wrapper continues after a failed pipeline, the agent performs its own post-run gate and records `SKIPPED` rather than consuming another run's output. Its advisory publish uses its own channel with artifact-hash deduplication, so the existing `publish` stage, `00_Decision`, and `00_Daily_Review_Pilot` are untouched.

---

## 5. Core Contracts

### 5.1 Declarative Strategy Spec (`config/strategies/agent/strategy_v1.yaml`)

The `AgentStrategySpec` Pydantic model enforces strict schema validation (`extra="forbid"`) and splits policy into two compartments:

- **`hard_guardrails` (locked in code — weekly proposals cannot weaken or edit these):** The values are Python constants in `strategy_agent/spec.py`. The YAML carries a copy for readability only; if the YAML copy differs from the code constants in any way, the spec fails to load.
  - `strategy_side: LONG_ONLY`
  - `respect_new_buys_allowed: true` (when market regime sets `new_buys_allowed: false`, daily `BUY_CANDIDATE` count is clamped to `0`)
  - `require_trusted_dq: true` (only `data_trust_status == "trusted"` permits new buy recommendations; `degraded`, `legacy`, `blocked`, missing, or any unknown value blocks them, while position actions remain allowed)
  - `require_invalidation_level: true` (every new buy candidate must specify a concrete price/structural invalidation)
  - `execution_authority: ADVISORY_ONLY`

- **`tunable_policy` (evolvable only through versioned proposals):**
  - **Regime posture & daily caps:** per-regime recommendation ceilings (e.g., `strong_bull`/`bull`: up to 5; `cautious_bull`: up to 3; `neutral`: up to 2; `risk_off`: 0 new buys, position defense only).
  - **Stage & lane confluence preferences:** required Weinstein stage eligibility (e.g., Stage 2 or high-confidence provisional S1→S2), minimum lane agreement rules (e.g., `P+F` or `I+P+F` preferred; `Investigator`-only capped at `WATCH` unless pattern/base confirms).
  - **Fundamental & valuation comfort rules:** earnings/growth quality thresholds, valuation band preferences, and thesis blocker disqualifiers.
  - **Extension & entry-discipline filters:** maximum percentage extension above pivot or 20DMA before classifying as `WATCH_PULLBACK` instead of `BUY_CANDIDATE`.
  - **Position-attention triggers:** explicit criteria for `HOLD`, `TRIM_WATCH`, or `EXIT_WATCH` on SMA20 break, Investigator trap, tracker failure, or stage deterioration.
  - **Dossier selection rule:** the deterministic ordering and K used to pick `INVESTIGATE` rows (Section 5.2). Because it decides what the agent can see, it is part of the versioned policy.

Every spec is canonicalized and SHA-256-hashed into a `policy_hash`. Any modification creates a new immutable version (`v2`, `v3`, ...) with `parent_hash` lineage. For measurement, the agent version is `(policy_hash, model_id, prompt_template_hash, decoding_params)`; a change to any component starts a new measured version.

### 5.2 Daily Decision Dossier & Output Schema

To control token cost, latency, and attention dilution, the deterministic dossier builder never passes the full ~1,000-row `daily_review_list.csv` to the LLM. Instead, it constructs a bounded **Decision Dossier** (~25–40 listings maximum):

1. **100% of open positions:** all `POSITION_ATTENTION` paper rows from `daily_review_list.csv`, plus (only if Decision 2 allows) read-only actual holdings from `trade_journal.duckdb` explicitly tagged `portfolio_scope: ACTUAL` vs. `PAPER`.
2. **100% of `ENTRY_REVIEW` rows** from `daily_review_list.csv`.
3. **Top K (default 15–20) `INVESTIGATE` / material-change rows** selected by the versioned deterministic dossier selection rule, along with market regime/breadth summary, sector leadership, and `analyst_brief.json` catalyst cards. The selected IDs and the rule hash are written to `dossier_snapshot.json`.
4. **Targeted read-only enrichment** via existing point-in-time reader functions (fundamentals, governed stage history, technical extension/volatility metrics).

The LLM must return strict JSON matching:

- `market_stance`: `{regime, breadth_read, sector_focus[], risk_posture, data_trust_note}`
- `position_actions[]`: `{exchange, symbol, portfolio_scope, action (HOLD|TRIM_WATCH|EXIT_WATCH), reason, invalidation, evidence_refs[]}`
- `recommendations[]`: `{exchange, symbol, action (BUY_CANDIDATE|WATCH_PULLBACK|INVESTIGATE|REJECT), setup_type, lane_confluence, thesis, valuation_and_catalyst_read, trigger, invalidation, risk_flags[], confidence (LOW|MED|HIGH), strategy_rules_matched[], evidence_refs[]}`
- `rejection_reasons[]`: `{exchange, symbol, rejection_reason, strategy_rules_failed[]}` (diagnostic text only)

**Counterfactual set (code-defined):** After validation, code records every dossier row without an accepted `BUY_CANDIDATE` as `CODE_COUNTERFACTUAL`, attaching the LLM's rejection reason when one was given. The full deterministic queue cohorts for the session are recorded as `QUEUE_CONTROL`. Neither set depends on what the LLM chose to mention.

**Deterministic Validator & Fallback:**

- Verifies every returned `(exchange, symbol)` exists in the input dossier.
- Rejects `BUY_CANDIDATE` items if `new_buys_allowed` is `false` or `data_trust_status != "trusted"`.
- Rejects buy recommendations missing a numeric/structural trigger or invalidation, or containing banned guarantee phrasing (mirroring [narrative](../stages/narrative.md) validation).
- On OpenRouter error, timeout, missing API key, budget breach, or validation failure, emits a deterministic rule-based fallback summary and exits non-blocking so the operational pipeline is never disrupted. Fallback runs are recorded with `validation_status` and excluded from AI-pick cohorts.

**Determinism and budget:** pinned model ID, temperature 0, response cache keyed by `(dossier_hash, agent_version)`, and per-run ceilings on input tokens, output tokens, latency, and `cost_usd` (defaults set by Decision 6). Budget breaches trigger the fallback.

### 5.3 Storage and Lineage (`$DATA_ROOT/agent_strategy.duckdb`)

All new persistence lives in an isolated DuckDB store resolved through `src/ai_trading_system/platform/db/paths.py` and `$DATA_ROOT` (never hardcoded repo-local paths, all queries strictly parameterized):

| Table | Responsibility |
|---|---|
| `strategy_version` | Immutable strategy specs: `strategy_id`, `version`, `policy_hash`, `status` (`CHAMPION` / `CHALLENGER` / `PROPOSED` / `RETIRED`), `spec_yaml`, `parent_hash`, `created_at`, `approved_at`, `approval_note`. |
| `daily_agent_run` | Execution receipt per run: `agent_run_id`, `pipeline_run_id`, `session`, `strategy_hash`, `model_id`, `prompt_template_hash`, `decoding_params_json`, `role` (`CHAMPION` / `CHALLENGER`), `market_regime`, `prompt_hash`, `response_hash`, `cache_hit`, `tokens`, `cost_usd`, `latency_ms`, `validation_status` (`VALID` / `FALLBACK` / `SKIPPED`), `dossier_artifact_hash`. |
| `daily_agent_decision` | Row-level recommendations, position actions, code counterfactuals, and queue controls keyed by `(agent_run_id, exchange, symbol, session, portfolio_scope, selection_source)`, with `selection_source` (`AI_RECOMMENDED` / `FALLBACK` / `CODE_COUNTERFACTUAL` / `QUEUE_CONTROL`) and `in_dossier`. |
| `decision_outcome` | Deterministic M2 matured metrics: `entry_anchor_date`, `entry_price` (next-open + 5 bps), `horizon`, `terminal_date`, `raw_return_pct`, `nifty_excess_pct`, `mfe_pct`, `mae_pct`, `invalidation_touched`, `status` (`PENDING` / `MATURED` / `PARTIAL_MATURED` / `INSUFFICIENT_PRICE_DATA` / `JUMP_EXCLUDED`). Universe-median diagnostics live in a separate `decision_outcome_diagnostic` table. |
| `weekly_review_run` | Weekly critic execution metadata, matured-cohort scoreboard snapshot hash, M2 evidence status, and report artifact path. |
| `strategy_change_proposal` | Proposal backlog (`proposal_id`, `from_strategy_hash`, `proposed_spec_yaml`, `diff_json`, `evidence_summary_json`, `evidence_status`, `decision` [`PENDING` / `SHADOW_TESTING` / `APPROVED` / `REJECTED` / `SUPERSEDED`]). |

Per-run immutable artifacts (`agent_recommendations.json`, `agent_recommendations.csv`, `agent_audit.json`, `dossier_snapshot.json`) are written under `$DATA_ROOT/pipeline_runs/<run_id>/ai_advisor/attempt_<n>/` (or `$DATA_ROOT/reports/strategy_agent/` when invoked standalone). AI-1 to AI-3 make **zero** writes to `ohlcv.duckdb`, `control_plane.duckdb`, `execution.duckdb`, or `trade_journal.duckdb`.

### 5.4 Weekly Performance Maturation and Anti-Overfitting Governance

1. **Deterministic Maturation (primary method: [M2 frozen primary evaluation](m2_measurement_contract.md#frozen-primary-comparative-evaluation--accepted-2026-09-19)):**
   - Anchor: exact next NSE reference-session open after the decision session plus the existing 5 bps entry slippage. A missing exact open is `INSUFFICIENT_PRICE_DATA`; no later-bar substitution.
   - Primary outcome: 20th reference-session close, NIFTY_50-relative return. Raw return, MFE/MAE (bar highs/lows, including the anchor session), and 5/10-session outcomes are secondary.
   - Confidence: 95% moving-block bootstrap over 20 consecutive anchor sessions, keeping a listing's observations together within a block.
   - Exclusions: windows containing unverified adjusted-price jumps (`> 40%`) are excluded and counted; `PENDING` rows never enter matured averages and are never treated as zero or loss.
   - Deduplication: first qualifying observation per `(exchange, symbol, episode_or_window, agent_version)` so repeated daily mentions do not inflate sample counts.
   - Separate populations: AI picks, code counterfactuals, deterministic queue controls, and actual `trade_journal` P&L are never pooled.
   - Secondary diagnostic only: the `daily_review_outcomes.py` scoreboard (decision-close anchor, same-date liquid-universe median, no slippage) is reported in its own section and never combined with M2 metrics.

2. **Anti-Overfitting Modification Rules:**
   - **No automatic promotion:** The Weekly Critic adds a `strategy_change_proposal` to the backlog (or records `NO_CHANGE_RECOMMENDED`).
   - **One Challenger at a time:** Only one `CHALLENGER` runs. Other proposals wait in the backlog; a new Challenger starts only after the current one is promoted, rejected, or stopped.
   - **Promotion evidence (M2 rules, not weakened):** Promotion requires every M2 minimum (≥ 120 independent episodes, ≥ 60 distinct anchor sessions, ≥ 20 matured observations in each compared cohort, ≥ 2 represented market-regime labels, full 20-session windows), the M2 improvement threshold (mean 20-session NIFTY_50-relative return exceeds the comparison cohort by ≥ 2.0 percentage points with a 95% interval excluding zero), and the M2 risk guardrails (median 20-session MAE no more than 1.5 percentage points worse; coverage no more than 5 percentage points worse). Anything less is `INSUFFICIENT_EVIDENCE` and blocks promotion.
   - **Comparison cohorts:** Champion vs. the deterministic `ENTRY_REVIEW` / `final_review_list` control establishes whether the agent adds value at all. Challenger vs. Champion on identical dossiers decides promotion.
   - **Stopping rule:** M2's rule applies: evaluate at the first month-end after all minimums are met; if not met after 120 anchor sessions, stop the Challenger as insufficient evidence without tuning thresholds to observed returns.
   - **Non-alpha bug fixes:** Engineering, schema, or guardrail-bug fixes bump `agent_version` cleanly for measurement separation without requiring a four-month Challenger trial.
   - **Shadow Challenger isolation:** Only `CHAMPION` publishes to `01_AI_Recommendations`; `CHALLENGER` logs silently to `agent_strategy.duckdb`.
   - **Two-track evolution:**
     - *Track 1 (agent selection/checklist/lane-weighting rules):* historical pack replay (`as_of`) is a smoke test for schema, guardrails, and cost only, because LLM replay is non-deterministic and may carry post-`as_of` knowledge from model training. Forward Shadow Challenger evidence alone decides promotion via operator CLI (`ai-trading-strategy promote <version>`).
     - *Track 2 (upstream rank factor weights, ATR stops, or exit windows):* the weekly review emits a candidate Optuna recipe for `ai-trading-optimize` ([optimization domain](../domains/optimization_domain.md)) so walk-forward cross-validation and `acceptance.py` gates verify changes before touching upstream strategy YAML.

---

## 6. Delivery Roadmap and Acceptance Gates

| Step | Proposed Modules & CLI | Deliverables | Acceptance & Verification Criteria |
|---|---|---|---|
| **AI-1: Strategy Spec & Daily Advisor Ledger (no operator surface)** | `src/ai_trading_system/domains/strategy_agent/` (`spec.py`, `dossier.py`, `validator.py`, `daily_advisor.py`, `store.py`); `config/strategies/agent/strategy_v1.yaml`; CLI `ai-trading-daily-advisor` | Versioned `AgentStrategySpec` with code-locked guardrails, deterministic dossier builder, pinned OpenRouter structured call (via `llm_brain.yaml`) with response cache and budget, guardrail validator, code-defined counterfactuals, deterministic fallback, and `agent_strategy.duckdb` ledger. Non-blocking post-run hook at the end of `scripts/run_daily_shadow.sh` with its own post-run gate. | Unit tests for schema validation, YAML/code guardrail mismatch rejection, `new_buys_allowed=false` and each non-`trusted` status, hallucinated-symbol rejection, missing invalidation rejection, counterfactual completeness (every non-recommended dossier row recorded), post-run gate `SKIPPED` on failed pipeline, cache-hit retry reproducing identical artifacts, budget fallback, and offline fallback. Parameterized SQL tests with temporary directories. Copied-data replay on historical daily runs as a smoke test. |
| **AI-2: Operator Surface (Sheets + Telegram)** — starts only after operator approval (Decision 5) | `src/ai_trading_system/domains/publish/channels/ai_recommendations.py` + Telegram brief formatter | Publishes `01_AI_Recommendations` tab in `Stock_Analysis` (clearly tagged `ADVISORY / SHADOW`, preserving operator notes by `(exchange, symbol)`) and concise Telegram daily action brief, through its own channel with artifact-hash dedupe. | `--local-publish` preview verification, read-back integrity test for note preservation, and verification that `execute`, `00_Decision`, and `00_Daily_Review_Pilot` remain unchanged. |
| **AI-3: Outcome Evaluator & Weekly Strategy Critic (Implemented & Verified)** | `outcomes.py`, `weekly_reviewer.py`, `weekly_cli.py`, `store.py`; CLI `ai-trading-weekly-review` | M2-primary maturation job (`decision_outcome`: AI picks vs. code counterfactuals vs. queue controls), separately labelled `decision_outcome_diagnostic` universe-median table, M2 acceptance gate evaluation, optional read-only `trade_journal` summary (`--include-actual-journal`), and Weekend Critic LLM producing `weekly_strategy_review.md` + `PENDING` `strategy_change_proposal` backlog rows without mutating Champion `strategy_v1.yaml`. | Verified M2 parity against `convergence_performance._mature_horizon` to 6 decimals, strict point-in-time cutoffs (`PENDING` never treated as zero/loss), `>40%` jump exclusion, no mixing of M2 and diagnostic metrics, `INSUFFICIENT_EVIDENCE` gating, valid non-weakening `AgentStrategySpec` proposal validation, budget fallback, and CLI smoke tests (`pytest tests/domains/strategy_agent`). |
| **AI-4: Challenger-Champion Shadow Testing & Optimizer Bridge** | `challenger.py`, `replay.py`, `optimizer_bridge.py`; CLI `ai-trading-strategy` (`list`, `test-challenger`, `promote`, `rollback`) | Single active Challenger alongside Champion on identical dossiers, smoke-test replay across past `daily_review` packs, one-command promote/rollback gated on M2 evidence, and Optuna recipe emission for upstream rank/risk tuning. | Cache-based replay reproducibility tests, single-Challenger enforcement, promotion refused under `INSUFFICIENT_EVIDENCE`, head-to-head scorecard parity tests, rollback verification, and `scripts/check_docs.py` passing with updated canonical docs. |

---

## 7. Non-Goals and Safety Invariants

- **No live broker execution:** Advisory recommendations cannot dispatch orders to Zerodha, Dhan, or `execution.duckdb`.
- **No silent in-place strategy mutation:** Every strategy change creates an immutable versioned spec with SHA-256 `policy_hash`; model, prompt-template, or decoding changes start a new measured version.
- **No weakening of trust, DQ, or regime gates:** Locked `hard_guardrails` are enforced in deterministic Python code outside LLM control.
- **No weakening of M2 evidence rules:** promotion uses the frozen M2 minimums, threshold, guardrails, and stopping rule unchanged.
- **No blending of paper and actual portfolios:** If actual `trade_journal.duckdb` holdings are included for position advice, they remain tagged `ACTUAL` and are never pooled with paper execution or shadow cohort metrics.
- **No private holdings sent to an external provider without explicit operator acceptance** (Decision 2).
- **No violation of [ADR-0008](../decisions/ADR-0008-read-only-mcp-interface.md) or [ADR-0009](../decisions/ADR-0009-private-trade-journal-mcp.md):** Existing read-only MCP invariants remain untouched; `agent_strategy.duckdb` is owned solely by `strategy_agent`.
- **No unapproved modification to upstream pipeline stages:** Core `rank`, `opportunities`, `candidates`, and `execute` policies remain frozen unless modified separately through walk-forward validation (`ai-trading-optimize`) or an explicit ADR.

---

## 8. Operator Decisions (Accepted 2026-12-13)

| # | Decision | Options | Accepted Choice | Status |
|---|---|---|---|---|
| 1 | **Scope of strategy modifications (AI-1 to AI-3)** | (A) Weekly review modifies only `AgentStrategySpec` (lane confluence, stage/valuation/catalyst rules, exit-watch triggers, daily caps), keeping core pipeline frozen until AI-4; (B) Allow direct edits to upstream `config/strategies/` | **(A) Agent Strategy Spec only** | `ACCEPTED (2026-12-13)` |
| 2 | **Actual portfolio visibility** | (A) Read both paper positions (`execute.positions`) and actual Zerodha holdings (`trade_journal.duckdb`, read-only, strictly separated as `ACTUAL` vs `PAPER`), **accepting that actual holdings are sent to the external LLM provider (OpenRouter and its upstream model host)**; (B) Paper/watchlist only; actual holdings never leave the machine | **(B) Paper/watchlist only** (opt-in `--include-actual-journal` remains disabled by default) | `ACCEPTED (2026-12-13)` |
| 3 | **LLM backend & model routing** | (A) Extend existing OpenRouter routing in `config/llm_brain.yaml` with pinned model IDs (fast structured model daily + stronger reasoning model weekly); (B) Alternative provider/local model | **(A) OpenRouter via `llm_brain.yaml`, pinned `z-ai/glm-5.4` (`reasoning_effort: low` daily / `medium` weekly, fallback `deepseek/deepseek-v4-pro`), `temperature: 0.0`** | `ACCEPTED (2026-12-13)` |
| 4 | **Weekly change approval mode** | (A) Human-approved single Challenger → Champion via CLI (`test-challenger` / `promote`), gated on M2 evidence; (B) Auto-promote weekly without operator approval | **(A) Human-approved, M2-gated** | `ACCEPTED (2026-12-13)` |
| 5 | **Operator surface timing (AI-2)** | (A) Start AI-2 only after the five `00_Daily_Review_Pilot` operator reviews are complete and AI-1 has run cleanly for at least 20 sessions; (B) Start AI-2 immediately after AI-1 | **(A) Gated** | `ACCEPTED (2026-12-13)` |
| 6 | **Per-run cost and latency budget** | Daily and weekly ceilings for tokens, `cost_usd`, and latency; breach triggers deterministic fallback | **Daily ≤ USD 0.50 & ≤ 120 s (≤ 32k in / 10k out); Weekly ≤ USD 3.00 & ≤ 600 s (≤ 48k in / 12k out)** | `ACCEPTED (2026-12-13)` |
