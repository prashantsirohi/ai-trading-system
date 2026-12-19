# M2 measurement contract and correctness record

- **Purpose:** Define the corrected convergence measurement semantics, calculator boundaries, and outstanding M2 acceptance evidence.
- **Audience:** Operator, performance-evaluator maintainers, and reviewers.
- **Last verified:** 2026-09-19
- **Source of truth:** `src/ai_trading_system/domains/opportunities/convergence_performance.py`, `src/ai_trading_system/domains/opportunities/orchestration/convergence.py`, `src/ai_trading_system/domains/opportunities/policy_snapshot.py`, and the linked regression tests.

## Status and scope

M2 correctness repairs are implemented for the unified convergence path. The operator froze the primary comparison on 2026-09-19. **G2 remains open.** A complete copied-market replay, broader calculator/source reconciliation, matured forward collection, and the point-in-time source audit remain outstanding. This document implements part of [M2](decision_ownership_and_consolidation_plan.md#m2--establish-comparable-performance-evidence); it does not transfer lifecycle or execution authority.

The active successors are `opportunity-convergence-v1.3` for source interpretation and `opportunity-convergence-performance-v2` for measurement. `policy_snapshot.py` fingerprints their semantics. Existing policy labels are not reused. No table migration, live-store repair, historical backfill, or feature rebuild is required by this patch.

## Current convergence measurement contract

| Topic | Current rule |
|---|---|
| Observation identity | Exchange, symbol, evidence session, composite policy snapshot. Producer artifacts and hashes remain frozen. Duplicate retries cannot replace interpreted evidence |
| Pattern freshness | Computed stale, future, or unknown source-session status cannot be overridden by a producer's `FRESH` label. A current-session date also cannot upgrade an explicitly stale producer label |
| Calendar | NSE uses the observed NIFTY 50 index-session series from `_index_catalog`. A missing calendar, duplicate calendar dates, or absent anchor session blocks maturation. No stock-row fallback. BSE has no approved calendar in this implementation and remains insufficient-data |
| Horizon | Target is the 3rd, 5th, 10th, or 20th reference session strictly after the anchor session. Missing or duplicate stock bars cannot move that target to a later session. `observed_sessions` counts elapsed reference sessions, not usable stock rows |
| Absent/suspended stocks | Required missing stock sessions produce `INSUFFICIENT_PRICE_DATA`; no forward-fill, suspension-return assumption, or synthetic bar. Restored data may advance nonterminal outcomes |
| Price source | Stock open/high/low/close from configured operational `_catalog`; index open/close from `_index_catalog`. This patch does not introduce another adjustment algorithm or silently mix `adjusted_close` with differently based OHLC. Corporate-action basis and quarantine propagation require the separate source audit below |
| Discovery close | Append only after a positive finite close exists on a unique decision-session bar. Missing prices remain an observation with failed anchor coverage, not a permanently null immutable anchor |
| Discovery next-open fill | Exact next reference-session open plus the existing 5 bps entry slippage, rounded to six decimals. Missing next-session stock open defers the anchor; no later-bar substitution |
| Canonical anchors | Confirmation and executable anchors require linked immutable Investigator performance events with positive finite prices. Candidate linkage starts from same listing/session discovery events. They are shadow evidence, not broker fills |
| Entry-session risk | Next-open and executable shadow-fill anchors include the anchor session's high/low in MFE, MAE, target-touch, and stop-touch calculations. Touch on that day is day 0; close anchors start on the next session at day 1. The terminal horizon date is still anchor plus N sessions |
| OHLC validity | Required bars must have finite positive prices and ordered low/open/close/high bounds. Invalid or incomplete risk bars cannot yield an accepted return |
| Return and risk | Percentage change to horizon close; MFE/MAE use maximum high/minimum low over the holding window. Stop touch is an observation, not a simulated stop execution. Daily bars cannot resolve ordering when stop and profit levels touch in the same session |
| Benchmark/sector | Same anchor and target sessions; open basis for open-fill anchors, close basis otherwise. Unique endpoint rows required. Sector aliases resolve through the existing primary mapping. Missing relative evidence is explicit `PARTIAL_MATURED`, not zero; window stability requires benchmark coverage for every sample |
| Costs | Discovery next-open applies the existing 5 bps entry slippage only. Brokerage, taxes, exit costs, liquidity/impact, and actual execution latency are not modelled; results are not net strategy P&L |
| Maturity | Not enough future reference sessions: `PENDING`, with optional partial diagnostic return. Elapsed horizon but missing/invalid required data: `INSUFFICIENT_PRICE_DATA`. Usable stock outcome with missing relative data: `PARTIAL_MATURED`. Complete evidence: `MATURED` |
| Corrections | Pending/insufficient outcomes may advance. Existing anchors and terminal horizons are frozen; later corrected prices do not repaint them. Re-evaluation under corrected source evidence requires a separately governed version/reconstruction, not an in-place repair |
| Aggregation | Separate policy snapshot and exchange before mutually exclusive I/F/P cohorts, lane marginals, windows, and readiness. No implicit cross-version or cross-snapshot pooling |
| Sample dependence | Retain raw, unique-listing, observation, episode, and overlap counts. Existing confidence bands are descriptive sample-count labels; they are not statistical confidence intervals or proof of independent samples |
| Stability windows | Fixed groups of ten reference-market discovery sessions per policy snapshot/exchange; pending samples and observations without anchors participate in boundaries. Require all ten sessions represented in the scope, every required discovery anchor present, every included sample matured, and complete benchmark coverage before positive means can mark a window stable |
| Window overlap | Discovery-date groups do not overlap; their 20-session holding periods can overlap. They must not be treated as three independent economic trials |
| Recording time | Observation session and recorded observation time remain separate. Market outcomes use data available when evaluation runs; this is not a point-in-time historical data-vintage reconstruction. Copied historical replays must be labelled retrospective |

## Legacy and consumer boundaries

The v2 evaluator accepts v1.3 observations only. It reads/matures/reports that version from the existing tables. Older observations, anchors (including legacy null anchors), and pending/terminal horizons remain stored unchanged and are excluded from v2 aggregates. Readiness includes `OPPORTUNITY_CONVERGENCE_LEGACY_HISTORY_EXCLUDED` with the excluded observation count. Restarting collection under a successor policy therefore does not inherit legacy sample eligibility.

| Calculator / consumer | Reconciliation disposition |
|---|---|
| Convergence discovery-close vs `performance_evaluation._mature_horizon` | An identical complete-price fixture matches target date, return, MFE/MAE, touch timing, and benchmark/sector-relative returns to six-decimal output precision |
| Legacy Investigator event evaluator | Unchanged. It still uses its existing symbol-row horizons and event-risk semantics. Incomplete-session and open-fill calculations are **not** interchangeable with v2; successor migration remains outstanding |
| Rank-cohort research tracker / backtests | Different selection populations, costs, and portfolio semantics. No pooling or claim of full parity. Source, calendar, adjustment and recording-time reconciliation remains outstanding |
| Actual trading journal / execution ledger | Own actual or paper fills and account/mode scope. V2 does not import actual fills or use them as shadow anchors |
| Opportunity stage / publish projections | Retain shadow-only status. Artifact rows carry policy and snapshot strata; display/report consumers must preserve those dimensions rather than sum incompatible cohorts |

There was no extraction of a shared calculator merely to reduce duplication: the verified common close-anchor subset agrees, while the remaining lifecycle, fill and population semantics differ. Broader reuse needs the remaining consumer audit.

## Five finding dispositions and validation

Regression evidence is in `tests/domains/opportunities/test_convergence_performance.py`, `tests/domains/opportunities/orchestration/test_convergence.py`, and the service integration tests.

| Finding | Disposition / regression |
|---|---|
| Producer FRESH overrides stale pattern date | Fixed; stale and absent dates exclude membership |
| Stock-row horizon hides missing sessions | Fixed against reference calendar; missing/duplicate/invalid bars cannot shift maturity, and restored bars can complete the original target |
| Entry-day risk omitted | Fixed for open-fill anchors; entry-day stop and profit touch reported at day 0 |
| Null immutable discovery anchor cannot recover | Fixed for new observations by deferring anchor creation; retry after real price arrival appends once. Legacy null anchors are preserved and excluded |
| Partial window counted stable | Fixed; 10/10/1 sessions yields only two complete stable windows, and pending rows or another policy snapshot cannot complete the first window |

Additional tests cover nonfinite/negative/missing OHLC, policy-stratum separation, unsupported exchanges, terminal-result preservation, and common-input parity. Unit fixtures are isolated test data and are not forward market evidence.

## Frozen primary comparative evaluation — accepted 2026-09-19

The comparison was frozen before inspecting comparative outcomes. It asks whether the Stage 2/late Stage 1 P-or-F final-review policy improves selection over the current daily operational review list at the same decision cutoff. Review efficiency is evaluated separately under M3 against the M1 baseline; it is not combined with market outcome into one score.

| Design field | Frozen rule |
|---|---|
| Primary population | NSE listings on the final review list under `stage-universe-review-v2` and `final-review-adapter-v3` (the current policy snapshot). BSE remains excluded until an approved calendar exists |
| Control | The completed/promoted `rank.ranked_signals` artifact captured at the same cutoff and policy snapshot. Report a second comparison inside the common eligible Stage 2/late Stage 1 universe to separate universe filtering from ordering. The broader Sheets/Telegram display population is workload evidence under M3, not the economic control |
| Primary anchor | Exact next NSE reference-session open after the decision session, with the existing 5 bps entry slippage. A missing exact open remains insufficient data; no later-bar substitution |
| Primary horizon and outcome | 20th NSE reference-session close; benchmark-relative return versus NIFTY_50 is primary. Raw return, MFE, MAE, 5-session and 10-session outcomes are secondary |
| Material-improvement threshold | Mean 20-session benchmark-relative return must exceed control by at least 2.0 percentage points, and its 95% block-bootstrap interval must exclude zero |
| Risk guardrails | Median 20-session MAE may be no more than 1.5 percentage points worse than control; matured/partial/invalid coverage may be no more than 5 percentage points worse; position coverage permits zero unexplained omissions |
| Costs | Existing 5 bps entry slippage only. Brokerage, taxes, exit costs, market impact, and execution latency remain unmodelled, so results are selection evidence rather than net strategy P&L |
| Independent sample | First qualifying observation per `(exchange, symbol, governed episode, policy snapshot)`. Later daily appearances of that episode are workload observations, not additional economic samples; a later episode retains the listing cluster identity |
| Confidence method | 95% moving-block bootstrap over 20 consecutive NSE anchor sessions. All observations from a listing cluster inside a sampled time block stay together. Report raw rows, unique listings, episodes, anchor sessions, and effective block counts |
| Minimum evidence | At least 120 independent episodes, 60 distinct anchor sessions, 20 matured observations in each compared cohort, and two represented market-regime labels. Every primary outcome must have the full 20-session window |
| Stratification | Preserve policy snapshot, sector, regime, lane combination, rank availability, non-selection reason, and missingness. P+F, P-only, and F-only remain mutually exclusive cohorts; lane marginals are secondary |
| Stopping rule | First month-end after all minimum-evidence conditions and 20-session maturation are satisfied. If they are not satisfied after 120 anchor sessions, report insufficient evidence and review the design without tuning thresholds to observed returns |
| Source audit | Point-in-time availability, corporate-action basis, quarantine state, exact calendar coverage, and artifact hashes must pass before a sample is accepted |

### Population change under `stage-universe-review-v2` / `final-review-adapter-v3`

Three changes alter who is in the primary population, so the frozen comparison restarts under the new labels:

- **Quarantine cutoff fix.** The `MARKET_VERSION_AFTER_CUTOFF` check on quarantine `created_at`/`resolved_at` is now limited to the same symbol and `trade_date` window as the unresolved-quarantine check. A late-resolved row for another symbol or older than the 220-bar metric window no longer blocks a listing.
- **15-row cap.** The final review list is cut to `max_review_rows = 15` after ordering. Names beyond the cap stay in `final_review_universe` (still `selected`, `review_priority` empty) and are counted in the summary's `truncated_rows`. They are not part of the primary population. `selected_rows` can therefore exceed `ordered_rows`.
- **Order.** Within a readiness group the list is ordered by `rank_position` (1..N in the final `ranked_universe` row order, missing last), then exchange and symbol. `rank_score` is not an ordering key: top names tie at 100.

Counting restarts from zero under the new labels. The 39 earlier anchor sessions are archived and were **not** compared; they do not count toward the 60-anchor-session minimum. Replays dated before the one-time quarantine reconcile must use the pre-reconcile quarantine backup: the reconcile stamped `resolved_at` after the cutoff, so the current table would put those rows after the decision cutoff.

The primary acceptance result requires the improvement threshold and every guardrail. Failure to meet a minimum or source requirement yields `INSUFFICIENT_EVIDENCE`; it does not become a negative return or authorize a threshold change. Secondary horizons and cohorts explain the result but cannot override the primary decision.

## Forward collection and G2 evidence log

| Date | Evidence | Status |
|---|---|---|
| 2026-09-09 | Five defect regressions and complete-input calculator parity | Implemented; validation results recorded in the consolidation plan |
| 2026-09-09 | Real OHLCV read for copied-market validation | Blocked by an existing Python writer lock (PID 14226); no process terminated and no live store changed |
| 2026-09-09 | Retained September 7 source artifacts, 1,626 observations, two retries in a temporary store | Passed cardinality/hash and missing-price exclusion checks; no market-price or economic result claimed |
| 2026-09-09 | Forward v1.3/v2 sessions accepted for comparative evaluation | None claimed; historical artifact checks are retrospective |

G2 stays open until the market replay and remaining source/calculator checks pass and the comparative design is accepted. G1's five operator reviews can continue independently. No profitability, production readiness, or automatic promotion follows from these engineering repairs.

The reference-calendar contract assumes the NIFTY 50 session series is complete for the interval. It does not independently certify an exchange holiday calendar or detect a session missing from both index and stock sources. That source-completeness audit remains a G2 requirement; benchmark-row availability alone is not production certification.
