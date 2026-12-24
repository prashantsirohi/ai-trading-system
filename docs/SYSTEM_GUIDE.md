# AI Trading System Guide

- **Purpose:** Canonical orientation and operating contract for the current AI Trading System.
- **Audience:** Operators, developers, reviewers, and coding agents.
- **Last verified:** 2026-10-20
- **Source of truth:** Current code, primarily `src/ai_trading_system/pipeline/orchestrator.py`, `src/ai_trading_system/platform/db/paths.py`, `src/ai_trading_system/pipeline/registry.py`, `src/ai_trading_system/domains/execution/store.py`, and `pyproject.toml`.

---

This is the single starting point for understanding the system. Code is authoritative for runtime behavior; this guide is the canonical human-readable summary. Follow its links instead of searching the repository or relying on older summaries.

## System purpose and boundaries

The repository contains a single-operator, NSE-led trading and research system with combined NSE+BSE operational analytics for mastered securities. The operational domain ingests trusted market data, computes features, ranks opportunities, prepares and tracks candidates, optionally enriches them, dispatches paper or explicitly authorized live orders, and publishes operator views. Execution remains NSE-only by default. The research domain runs isolated backtests, optimizations, model training, and performance tracking.

The main surfaces are:

- The Python pipeline and domain packages under `src/ai_trading_system/`.
- The FastAPI operator backend under `src/ai_trading_system/ui/execution_api/`.
- The React operator console under `web/execution-console-v2/ai-trading-dashboard-starter/`.
- The strictly read-only market MCP under `src/ai_trading_system/interfaces/mcp/` and private journal MCP under `src/ai_trading_system/interfaces/journal_mcp/`.
- External runtime storage resolved from `.env`, normally through `DATA_ROOT`.

The MCP server (`ai-trading-mcp`) exposes OHLCV, technical features, weekly
stage, operational patterns, shortlist and full-universe ranking, sector
structure/leadership, fundamentals, the shadow fundamental-discovery lane,
pipeline/DQ/lineage evidence, and canonical opportunity lifecycle context to
an AI agent over stdio. It is read-only by construction: every DuckDB handle
opens `read_only=True`, every SQLite handle uses a `mode=ro` URI, and it never
imports execution, trade-journal, broker, or pipeline-orchestration code. Its
`operator` profile requires an explicit external `DATA_ROOT` and refuses the
repo-local fallback. Point-in-time reads never return data published after the
requested date; a surface that cannot answer historically returns no rows
rather than substituting the present. See
[ADR-0008](decisions/ADR-0008-read-only-mcp-interface.md) and the
[MCP tool catalog](reference/mcp_tools.md).

MCP v2.1 adds bounded evidence composition without adding analytics or storage:
`summarize_universe` aggregates the complete filtered match set before the
screen response cap; `explain_symbol` distinguishes full-universe evidence from
same-date shortlist selection and reports recorded exclusion evidence;
`compare_symbols` applies one cutoff to at most ten listings; and
`get_market_snapshot` composes universe, shortlist, regime, fundamental-lane,
sector, freshness, pipeline-run, and DQ orientation. These surfaces are
evidence-only and cannot recommend, publish, execute, or mutate state.

MCP financial line items can use an earlier Screener sync date as an observation
bound when the stored filing-lag estimate is later. This does not establish the
issuer's announcement date; growth retains its estimate and can lag. See the
[MCP tool catalog](reference/mcp_tools.md).

MCP v2.2 adds read-only performance evidence. `get_market_winners` computes a
bounded adjusted close-to-close hindsight return over a named calendar window;
it is explicitly separate from strategy results. Ranked-cohort tools read only
trusted, matured 5/10/20/60-session outcomes from
`research.duckdb:rank_cohort_performance_trusted`, including recording-time
cutoffs. Strategy-backtest tools read completed run, fold, and simulated-trade
evidence from the control plane. They do not run a backtest, promote a rule
pack, or treat pending outcomes as losses.

The full analytical rank cross-section is persisted append-oriented in
`rank_universe_history` before regime `top_n` truncation. The existing
`rank_history` and `ranked_signals` remain the actionable shortlist and remain
the only rank inputs to candidates, publishing, and execution. Rank persistence
also records `rank_regime_freshness_v1` DQ evidence using the observed regime
date and calculated calendar age; MCP reports stale or inconsistent evidence
without reinterpreting policy.

The `features_sector_rs` substage incrementally refreshes the existing
`UNIV_TOP1000` benchmark (adjusted-close, max-gap-guarded) through the decision
date before sector RS and Level 2 `industry_group` RS (`ohlcv.duckdb:industry_rs_daily`).
The refresh uses point-in-time monthly turnover membership and appends missing sessions;
missing source sessions or insufficient price coverage fail before a fresh
benchmark bar is written. Initial benchmark bootstrap remains an explicit offline
build. This liquidity benchmark is separate from valuation universe indices.
MCP exposes point-in-time `get_benchmark_index`, `get_sector_valuation`, and
`get_industry_rs` over these operational `ohlcv.duckdb` tables.

Operational ranking now enforces the same market-regime age boundary before
using a snapshot: the newest source row must be within
`rank_regime_stale_days` calendar days of the decision date (default 30),
including after any research compatibility fallback. A stale snapshot fails
rank before it can select a regime profile or publish exposure guidance; the
decision-history DQ row remains audit evidence rather than the enforcement
mechanism.

When the market stage is S4 and breadth velocity is positive, the displayed
phase label includes improving breadth and the separate regime label. The
underlying phase and S4 risk routing are unchanged.

Rank market-stage routing reads the latest correction-aware NSE stock-stage
breadth from governed `weekly_stock_stage_history` as of the decision date. The
legacy mutable `ohlcv.weekly_stage_snapshot` is compatibility fallback only and
cannot route the market when its newest source row is more than ten calendar
days old. The same source choice now owns each NSE security's weekly-stage
label, confidence, age bonus, and weekly gate inside ranking; row-level source,
as-of, age, hash, and fallback lineage are retained in rank artifacts. A fresh
S4 classification keeps the operational breakout output disabled, while a
separate `breakout_review_scan.csv` records uncapped, review-only detections
in every market stage for each configured exchange when the requested session
exists. The review score retains the raw breakout-v2 evidence score before
market-stage adjustment; operational stage gates remain in force. Google Sheets can display that evidence with pattern-lane observations
in `10_Breakout_Pattern_Review`; neither evidence stream feeds execution through
that tab. `ranked_universe` keeps
ineligible rows for audit, while `ranked_signals` applies `eligible_rank` before
score thresholding and `top_n`, so a hard eligibility failure cannot enter the
actionable shortlist. When
breakouts are active, the detector receives the complete per-exchange
`ranked_universe` for relative-strength and sector-percentile context; its
output remains separate from the actionable `ranked_signals` shortlist.

The on-demand [Actual Trading Journal](architecture/trade_journal.md) is a separate bounded domain. It owns `$DATA_ROOT/trade_journal.duckdb`, is not a daily-pipeline stage, never writes `execution.duckdb`, and reads trusted operational market data only for point-in-time enrichment. Its authenticated mutation routes live under the execution API; Phase 4 `/api/v1` remains GET-only. Loopback development uses a server-side Vite/API handshake when no operator key is configured, while non-loopback execution-API startup requires an explicit key. The separate `ai-trading-journal-mcp` process exposes an account-pinned, allowlisted read surface without importing the journal domain or weakening the general market MCP boundary. It distinguishes economic `portfolio_as_of` from recording-time `known_at`, never enumerates accounts, and exposes no mutation tool. See [ADR-0009](decisions/ADR-0009-private-trade-journal-mcp.md), the [journal MCP catalog](reference/journal_mcp_tools.md), and the [operator runbook](runbooks/trade_journal.md).

The canonical, persistence-free vocabulary for future opportunity management is
owned by `src/ai_trading_system/domains/opportunities/`. It keeps ranking
opportunity, Investigator evidence, candidate lifecycle, and stock/sector
structural stage as separate axes; its policy guards are pure and are not wired
to execution. See [opportunity lifecycle contracts](architecture/opportunity_lifecycle_contracts.md).

Phase 1 is [Canonical Opportunity Contracts](architecture/opportunity_lifecycle_contracts.md).
Phase 2 [Persistent Candidate Registry](architecture/opportunity_registry.md) adds an
append-oriented, historically reconstructable control-plane store. The optional
Phase 3A [Shadow Lifecycle Orchestration](architecture/opportunity_shadow_orchestration.md)
writes that history when explicitly enabled; execution does not consume it. The
existing candidate tracker remains the current pipeline's operational lifecycle store.
Phase 3B adds optional full-universe [weekly structural coverage](stages/weekly_stage.md)
and [shadow scan routing](stages/scan_router.md). Phase 4A adds an isolated,
strictly read-only `/api/v1` service over governed Phase 3 state; development is
allowed while production deployment remains blocked by the published Phase
3C-5 limitations. Phase 4A-1 completes operator projections from registered
Phase 3C artifacts, conflict aggregation, semantic lineage/freshness, and
low-cardinality API telemetry without adding routes or writes. See the
[Phase 4A runbook](runbooks/phase4a_read_only_api.md).
Phase 4B adds the [read-only operator dashboard](runbooks/phase4b_operator_dashboard.md)
in the existing React/Vite console. Its production bundle consumes only Phase
4A `/api/v1` GET endpoints, keeps credentials in page memory, renders API-owned
freshness, lineage, and limitations, and exposes no mutation controls.
Phase 4A permits credential-header CORS preflight only for configured origins;
the subsequent GET remains authenticated, and local development should prefer
the dashboard's same-origin Vite proxy.
Protected Phase 4A requests are process-limited by direct client address before
credential validation and by credential after successful authentication;
deployment remains responsible for proxy-aware distributed limiting.
Phase 3C-1 adds append-only [sector-membership and stage-correction
governance](stages/weekly_stage.md) without changing execution, publishing, or the
Phase 3B history payloads. Phase 3C-1A hardens that governance with explicit
correction-authority precedence, supersession-cycle rejection, and quarantined
legacy correction-impact link statuses; the operator store may still contain no
real Phase 3B weekly-stage rows until Phase 3B has run. Phase 3C-2 hardens scan
routing with policy-v2 reason-to-tier precedence, row-level validation,
structural new-long blocks separated from active-position structural risk, and
fail-closed provisional early-entry sector checks; execution and publish remain
unchanged.
Phase 3C-3 makes fill-derived active-position coverage explicit: a position is
fully monitored only when it has one validated `POSITION_MONITOR` route, a
valid cycle identity, and complete current market/structural data. Missing or
stale data opens a deduplicated critical control-plane incident and suppresses
positive shadow action evidence. Position-to-episode attachment now requires
setup/lifecycle timing compatibility. Position-only recovery defaults to
`report_only`, records deterministic proposals, never fabricates pre-entry
history, and does not affect execution or broker state.

Phase 3C-4 adds advisory performance and operational instrumentation around the
Phase 3B–3C shadow path. It records monotonic stage/operation timings, normalized
process peak RSS, row/symbol throughput, database work, and artifact size/hash
metadata under policy `phase3c4-performance-policy-v1`. Functional and
performance status remain separate; threshold failures do not block the pipeline
by default. See the [performance benchmark runbook](runbooks/phase3c4_performance_benchmark.md).

Phase 3C-5 adds an offline, immutable calibration-eligibility and Phase 4
readiness evidence layer under policy `phase3c5-calibration-policy-v1`. It
fails closed on post-decision inputs, unresolved stage or correction
governance, non-point-in-time membership, incomplete outcome windows,
survivorship gaps, recovered-position-only history, identity defects, and
sample-quality failures. Eligible, excluded, quarantined, and pending samples
remain separately auditable. It does not calibrate thresholds, alter scoring or
routing, write operator databases, or implement Phase 4. See the
[calibration and readiness runbook](runbooks/phase3c5_calibration_and_readiness.md).
Copied-realistic builds derive migration status from the copied schema and real
Phase 3B history from completed weekly-stage lineage. They also project
point-in-time membership, correction governance, decision/admission policy
snapshot IDs, completed-week sector-gate cohorts, and structured evaluate-all
admission records into calibration rows. The immutable manifest records policy
snapshot coverage, and the Phase 4 API exposes snapshot and primary-admission
coverage alongside readiness, health, and response limitations.

Phase 3.5B freezes Investigator attribution under
`investigator-attribution-policy-v1`: `WEEKLY_MOMENTUM` with score 65 or above
is the only primary review cohort, daily gainers are conditional evidence, and
stealth accumulation remains research-only. Stage, pattern, setup, and breakout
evidence is retained point-in-time but cannot create primary eligibility.
Migration 043 adds complete evidence lineage/states, deterministic next-session
shadow-fill events, append-only evaluation transitions, and daily coverage
receipts. The readiness builder consumes those receipts from copied stores.
This path remains shadow-only and never dispatches a broker order.

Phase 3.5C corrects shadow source ownership under immutable successor
`investigator-attribution-policy-v2` and `admission-rules-v1.2`. Full
`investigator_scores` is authoritative for attribution; routed Investigator
artifacts are diagnostic/routing sidecars only. Weekly sector structure and
rank sector RS/quadrant are merged as complementary evidence, and explicit
`NONE` classifications are preserved. A qualifying primary onset opens an
independent `investigator_primary` shadow episode even when structural context
would block a new-long admission; it remains non-executable. Sampling capture,
source fidelity, 20-session coverage, discovery-session count, 20-session
maturation, and three-window stability are fail-closed readiness inputs.
Sector-index aliases are separately frozen under
`investigator-sector-index-taxonomy-v1.1`; aliases resolve only to an existing
primary mapping. The successor corrects the Minerals/Mining target and governs
the observed healthcare, industrial, infrastructure-adjacent, logistics, and
power variants. Unresolved Consumer, chemicals, textiles, and other ambiguous
comparisons remain fail-closed.

Phase 3.5D introduces immutable successor
`investigator-attribution-policy-v3`. New discovery evaluations derive
lifecycle eligibility from the candidate-scoped, ordered transition history at
the three-session horizon instead of freezing eligibility at discovery time. A
discovery that never enters canonical pending follow-through closes as
`INELIGIBLE_LIFECYCLE_SEQUENCE`; legacy v1/v2 events retain their original
evaluation semantics. Investigator sector name and relative-strength context
now fall back to the authoritative full-score fields, and completed no-pattern
scans retain explicit `NONE` receipts through opportunity assembly. Opportunity
summaries distinguish missing scan artifacts from successful zero-row scans.

Phase 3.5E introduces immutable successor
`investigator-attribution-policy-v4`. Investigator now tracks every symbol
with a five-session return strictly above 5%, including names whose weekly move
contains an earlier 5% or larger daily spike. A qualifying volume-backed spike
on the current session keeps `DAILY_GAINER` label precedence; otherwise the
symbol is retained as `WEEKLY_GAINER`. The threshold and overlap semantics are
policy-fingerprinted. Weekly trigger source, rather than an overwriteable
contextual move tag, owns primary eligibility. Every evaluated symbol receives
an immutable inclusion/exclusion receipt with stable reason codes, and active
weekly observations may carry through Stage 2 until a trap, pattern, structure,
or lifecycle termination. The primary review score remains 65, and the lane
remains shadow-only and non-executable.

Phase 3.5 operational integrity now fails closed for Phase 4 readiness without
blocking the main pipeline. Each opportunity attempt reconciles declared source
row counts, terminal bundle outcomes, persisted snapshot/transition deltas, and
transition artifact rows. It also emits a current-session registry freshness
receipt and compares canonical snapshot sessions with observed OHLCV sessions.
Missing historical sessions remain explicit continuity failures; the stage does
not reconstruct or repaint them. Dry runs label persistence-dependent checks
`NOT_APPLICABLE`. These checks feed the existing Investigator readiness artifact
and have no execution, candidate-tracker, ranking, or broker consumer.

Position reconciliation now counts distinct exchange/symbol/position cycles before repeated lane work can inflate monitoring or recovery counts. The additive `position-reconciliation-v2` artifacts and read-only Phase 4 views distinguish router/data coverage from canonical episode attachment; old artifacts retain unknown attachment status. Compatibility and recovery permissions are unchanged. See the [opportunities contract](stages/opportunities.md#position-reconciliation-grain).

Phase 3.5 P1 separates Investigator evidence ownership from rank ownership and
introduces immutable `setup-family-v1.3` lane-aware matching. Investigator rows
outside `ranked_signals` receive rank context only when they carry an explicit
rank score; otherwise they remain evidence-only and cannot manufacture rank
position, percentile, velocity, or admission. Weekly gainers below the review
threshold therefore remain tracked evidence instead of adapter failures.
Technical progression, `investigator_primary`, `fundamental_thesis`, manual, and
position-recovery episodes match within their own lanes, so a parallel thesis
cannot create a false technical ambiguity. Genuine same-lane ambiguity remains
fail-closed with a stable conflict reason code. This policy is shadow-only and
does not change factor weights, the score-65 review threshold, or execution.

Phase 3.5 P1.5 adds the immutable `opportunity-convergence-v1.1` operator
projection. A registered opportunity attempt emits one row per
exchange/symbol/session/policy snapshot across the Investigator, fundamental,
and normalized pattern-assessment sources. Source-specific states, freshness,
artifact/evidence hashes, and explicit missing/error states remain separate;
fresh membership maps to exactly one I/F/P combination cohort. Contract and
coverage checks append to the existing Investigator readiness evidence. The
projection is shadow-only and cannot alter ranking, admission, lifecycle,
candidates, execution, or broker state.

Phase 3.5 P2 registers successor `opportunity-convergence-v1.2` plus
`opportunity-convergence-performance-v1`. It persists the unified lane snapshot
once, then records independent discovery-close, discovery-next-open shadow-fill,
canonical confirmation-close, and canonical executable-fill anchors when each
becomes available. Outcomes mature at 3/5/10/20 market sessions; incomplete
horizons retain a partial diagnostic return but remain `PENDING` and never enter
cohort performance as zero or failure. Mutually exclusive I/F/P cohorts,
overlapping lane diagnostics, insufficient-sample research views, and
ten-session non-overlapping windows feed the existing readiness evidence. This
layer remains shadow-only and has no admission, lifecycle, ranking, candidate,
execution, or broker authority.

M2 introduces `opportunity-convergence-v1.3` and
`opportunity-convergence-performance-v2`: pattern dates cannot be upgraded by a
producer freshness label; convergence horizons use NSE reference-market sessions,
open-fill risk includes entry day, missing anchors defer, and stability requires
complete windows. Outputs separate policy snapshots/exchanges. Legacy convergence
history remains stored and is excluded from successor maturation and samples.
BSE maturation awaits a verified calendar. This changes shadow measurement only;
see the [M2 contract and open acceptance evidence](development/m2_measurement_contract.md).

Migration 046 adds the independent `near-high-20dma-shadow-v1` evidence lane.
The opportunities stage records one neutral exchange/symbol/session observation.
Point-in-time adjusted OHLCV owns the decision-session price, 20-session SMA,
and 252-session closing high, while full Investigator output owns the independent
weekly-gainer state. Separate fundamental and Investigator episodes
may reference the same observation ID, but neither lane can use the other's
labels for admission or lifecycle authority. The evidence is shadow-only and
has no execution, publish, or candidate-tracker consumer.

ADR-0007 R0 is a separate research-only calibration harness for the proposed
four-lane pattern evidence classifier. `ai-trading-pattern-r0-calibrate` reads
`_catalog` and `weekly_stage_snapshot` point-in-time through read-only DuckDB
connections, dispatches the exact lane/history-band detector allowlist before
detector execution, and writes only to an explicit immutable research output
directory. It never writes `pattern_scan.csv`, pattern cache, pipeline
artifacts, operator databases, router evidence, lifecycle state, candidates,
opportunities, or execution state. Policy and dataset hashes make an exact
replay verifiable; wall-clock telemetry is observational and excluded from
equality hashes. See the [rank contract](stages/rank.md#offline-r0-pattern-lane-calibration).

Technical EMA/MACD and Supertrend share recursive calculations across batch and
per-symbol feature paths. Tail reads retain full seed history. Existing
partitions require a full technical rebuild after the 2026-09-12 formula
correction, followed by snapshot/DQ and ranking refresh; see the
[feature-stage contract](stages/features.md#recursive-technical-indicators).

Cached fundamental discovery re-evaluates admission dates under
`fundamental-thesis-admission-v1.1`; corrections append versioned projections.
Fundamental-discovery failures are non-blocking optional-stage failures, while
core-stage and DQ failure behavior remains unchanged. Pattern-only shadow scans
also enable their weekly-coverage dependency. Delivery updates/failure and
benchmark writes invalidate downstream reuse; delivery refresh includes all
catalogued NSE listings in the feature changed-symbol handoff. See
[fundamental discovery](stages/fundamental_discovery.md),
[weekly coverage](stages/weekly_stage.md), and [ingest](stages/ingest.md).

## Safety and operating invariants

Execution exit counters persist at most once per decision date; previews and disabled execution do not persist counter changes. The candidate tracker resolves its ledger within the selected operational or research data domain, and research runs reject overrides targeting the canonical operational tracker ledger.

- Resolve live data through the existing path helpers and `$DATA_ROOT`; never hardcode a repo-local `data/...` path in application code.
- The local operator setting is `DATA_ROOT=/Volumes/MacData/Trading/data`. If `DATA_ROOT` is unset, code retains a legacy repo-local fallback; operational work must load `.env` and use the configured external root.
- NSE bhavcopy is the operational OHLC source of record for NSE securities.
  Official BSE cash-market bhavcopies are the source of record for explicitly
  mastered BSE-only securities. The BSE collector validates and normalizes the
  legacy equity ZIP, standardized T0 ZIP, and current UDiFF CSV schemas, maps
  rows by BSE security code, and isolates canonical caches under
  `$DATA_ROOT/raw/BSE_EQ/`. The normal operational `ingest` stage incrementally
  refreshes mastered BSE-only rows after its NSE-primary update and merges BSE
  row counts, changed symbols, source sessions, and unresolved-session evidence
  into the ingest summary. NSE close validation and NSE corporate-action
  normalization remain scoped to NSE symbols. The daily `features_technical`
  and `features_phase1` substages then refresh both NSE and BSE partitions, and
  `rank` scores the combined `NSE+BSE` universe while retaining exchange on
  every ranked row. Breakout and pattern scans run once per ranked exchange;
  candidates and publishing inherit the combined rank artifacts. Execution
  remains restricted to NSE unless `execution_exchanges` is explicitly widened,
  so analytical coverage does not silently widen broker placement. Historical collection
  prefers the standard NSE equity bhavcopy ZIP before the security-full report;
  collector-owned canonical caches are isolated from legacy generic archives so
  a stale fallback file cannot override that order. Provider fallback and
  quarantine behavior are defined in [data sources](reference/data_sources.md)
  and [trust and DQ](architecture/data_trust_and_dq.md).
  Recent unresolved gaps remain active only while a symbol is inside the
  critical universe and within the configured stale-symbol grace period.
  Longer-running symbol gaps remain recorded as `observed` evidence without
  degrading the current trust summary. Quarantine is maintained as one current
  lifecycle row per symbol, exchange, trade date, and reason; ingest retries
  replace that state instead of appending duplicates.
- Synthetic smoke data is disabled. Canary runs use a reduced real symbol universe.
- Critical trust or DQ failures block downstream execution.
- Historical OHLCV repair and research-to-operational backfill project candidate
  rows together with adjacent retained observations before writing. A proposed
  batch with at least 10 symbols showing simultaneous raw-close gaps of 30% or
  more is rejected before delete, upsert, or insert. The corresponding ingest
  DQ result records the affected dates and a JSON symbol sample.
- Daily raw-catalog refresh completes before split/bonus normalization. Refreshed
  symbols with active split/bonus history have adjusted OHLC reapplied even when
  no action definition changed, so incremental tail rewrites cannot silently
  reset valid adjustment factors without forcing a full-catalog rewrite.
- Historical ranking is point-in-time: market, return, volume, delivery, sector,
  stage, benchmark, and persisted feature inputs cannot read observations after
  the requested run date. One immutable `RankInputSnapshot` owns that cutoff and
  caches repeated factor reads for the decision.
- The operational `UNIV_TOP1000` benchmark lives in the operational OHLCV
  `_index_catalog`. Rank rejects a benchmark snapshot older than
  `rank_regime_stale_days` (30 calendar days by default), including a stale
  research compatibility fallback, so old breadth cannot drive a current
  market decision.
- Default artifact resolution promotes only outputs whose exact producing stage
  attempt completed. Failed-attempt files remain immutable forensic evidence but
  cannot feed retries, execution, or publishing. Registered artifacts advance
  through `written` → `dq_passed` → `promoted` lifecycle states.
- Phase 3 policy content is version-bound: each policy label is registered with
  a canonical content hash in `policy_version_registry` (migration 037), and a
  label reappearing with different thresholds or constants fails that optional
  shadow stage with `POLICY_VERSION_CONTENT_MISMATCH` before any stage-owned
  write. Changing a policy value requires a successor version label. See
  [ADR-0006](decisions/ADR-0006-entry-model-and-stage-policy-freeze.md).
- Provisional stock S1→S2 triggers use the latest governed completed-week
  locked sector snapshot known at the decision timestamp. Current-week sector
  structure is monitoring evidence only; missing/untrusted membership,
  insufficient coverage, missing locks, and non-Stage-2 prior locks remain
  separately measurable fail-closed cohorts under `lifecycle-policy-v1.1`.
  Current mapping reads `masterdata.symbols` first and fills only missing or
  placeholder NSE mappings from `stock_details`; conflicting or ambiguous
  sources remain visible and fail closed rather than silently overwriting the
  primary master.
- Paper execution is the safe default. Do not enable live broker placement without explicit operator authorization, and do not describe the live path as production-certified.
- New buys are checked against projected cumulative portfolio heat before
  submission. Risk reserved by earlier accepted buys in the same execution
  batch counts toward the threshold, including orders not yet represented as
  open fills. A store-scoped inter-process batch lock serializes competing
  decision batches against the same execution ledger.
- Execution submissions carrying a non-empty correlation ID are idempotent:
  an identical retry returns the original order and fills without dispatching
  again, while reuse of that key for a different order payload is rejected.
  The durable intent is reserved before dispatch; unknown broker outcomes require
  reconciliation and are never blindly resubmitted.
- Position stops follow confirmed cumulative fills. Open/unfilled buys create no
  stop, partial fills protect only filled quantity, and exits deactivate
  protection only after the net position reaches zero.
- Preview, diagnostics, documentation checks, and tests must not mutate broker state or live DuckDB files.

## Operational design and stages

<!-- system-guide-logical-stages: ingest,features,rank,execute,publish,weekly_stage,pattern_lane_scan,scan_router,investigator,fundamentals,fundamental_discovery,opportunities,candidates,candidate_tracker,events,insight,narrative,daily_review,perf_tracker -->

```text
CORE      ingest -> features(technical, sector_rs, phase1, snapshot) -> rank -> execute -> publish
RESEARCH  features(valuation, stock_valuation_bands, sector_earnings) -> weekly_stage* -> pattern_lane_scan* -> scan_router*
          -> investigator -> fundamentals* -> fundamental_discovery* -> opportunities* -> candidates
          -> candidate_tracker -> events -> insight -> narrative -> daily_review* -> perf_tracker
```

`PIPELINE_ORDER` is `CORE_STAGES` followed by `RESEARCH_STAGES` and contains all 19 logical stages above. **Core** (prices, features, rank, paper execution, publish) finishes first and counts as done on its own: the run status becomes `completed` (or `completed_with_dq_relaxations`) when core completes, before research starts. **Research** runs afterwards in the same run ID; its outcome is recorded in run metadata `research_status` (with the failed stage and error) and never changes the run status, so a research failure or a kill during research leaves the run `completed`. A research failure still makes the process exit non-zero, and research can be retried alone (`--stage-set research --run-id <id>`). A core publish failure keeps `completed_with_publish_errors` and means core is not complete. `--stage-set {core,research,all}` (default `all`) selects the set and combines with the mode flags, so disabled optional stages stay disabled. The run metadata holds `expected_core_stages` and `expected_research_stages` (the enabled ones, written once and never narrowed by a resume), and `RegistryStore.session_stage_status(run_id)` derives `{"core": completed|failed|incomplete, "research": completed|failed|incomplete|not_expected}` from the latest attempt of each stage record (`skipped` counts as completed). Runs from before this split, with no `expected_research_stages`, count as complete when their status is `completed` or `completed_with_*` other than publish errors. Explicit `--stages` runs expect no research and are never resumed for research.

The current CLI default omits `weekly_stage`, `pattern_lane_scan`, `scan_router`, `fundamental_discovery`, `opportunities`, `daily_review`, and `narrative`, so its normal stage list remains `ingest,features,rank,investigator,fundamentals,candidates,candidate_tracker,events,execute,insight,publish,perf_tracker`, executed in `PIPELINE_ORDER`. `--fundamental-discovery-mode compare|shadow` adds `fundamental_discovery` after `fundamentals`; `shadow` makes its qualified rows available to registry shadow while `compare` never writes the registry. Phase 3B and pattern modes retain their documented additions. Registry shadow adds `opportunities` after `fundamental_discovery` when present, otherwise after `fundamentals`. Canary mode replaces the unchanged default with `ingest,features,rank`. No core stage reads a research output from the same run (publish and execute read only rank artifacts; publish treats events, insight, narrative, investigator, daily-review and fundamentals artifacts as optional), so the daily publish carries the research content of the previous run until research finishes.

Fundamental discovery rule policy `fundamental-thesis-rules-v1.1` treats numeric
and textual boolean encodings consistently. A security is blocked as
`SME_INELIGIBLE` only when the local source explicitly identifies it as SME;
missing legacy SME evidence is not treated as a confirmed SME classification.

New runs execute their requested stages even when ingest or stage input hashes match an earlier run: those hashes do not cover every mutable dependency. Same-run completed-attempt resume remains available, and `force_rerun` creates new attempts. Explicit downstream-only runs may hydrate one completed, promoted rank attempt dated no later than the requested run date, including `ranked_universe`; missing or changed hashes fail reuse rather than mixing attempts.

Performance cohorts now require promoted, hash-verified producer evidence and `adjusted_exchange_sessions_v1` returns. Missing adjusted endpoints are quarantined; legacy return-policy rows remain in the raw table but are excluded from the trusted view. Replacement archives prior rows transactionally. Insight reads canonical DQ including relaxation evidence; publishing suppresses narrative artifacts unless validation passed. Performance backfill, reports, health, feedback, and artifact-output failures remain non-blocking. See [performance tracking](stages/perf_tracker.md), [insight](stages/insight.md), and [narrative](stages/narrative.md).

`fundamentals` is optional in the orchestrator's implicit-stage contract, but the CLI's default stage string names it explicitly. To omit it from a CLI run, pass an explicit `--stages` list without `fundamentals`; the current `--no-enable-fundamentals` flag does not remove it from that default string. `candidate_tracker` is enabled by default and `--no-enable-candidate-tracker` removes it from the default CLI list. Any other explicit `--stages` list runs only the requested stages after expanding the `features` alias.

`ai-trading-fundamentals-sync` is the unified Screener ingestion command. Its
default `--statement-basis both` mode runs the independently resumable
standalone and consolidated syncs, then refreshes CSV score/trend readmodels
and `fundamentals.duckdb` analytical readmodels (`company_growth_features`,
`company_insight_tags`, `sector_earnings_leadership`, and valuation readmodels
when OHLCV inputs exist) in one pass;
explicit `standalone` and `consolidated` modes remain available for diagnostics
and replay. The downloader verifies HTTP 200 before basis detection, records the
rendered basis from the inverse page toggle, and keeps standalone and
consolidated financial and valuation rows under separate keys. Production
fundamentals consumers use the `preferred_available` policy: exactly one basis
is selected per symbol, preferring consolidated only when it is current and has
enough quarterly and annual history, otherwise falling back to standalone.
Resolved output exposes the selected basis and resolution reason, and never
joins facts or valuations across bases.
The sync command never runs the pipeline or classifies theses. It appends a
batch receipt and per-symbol source hashes to `fundamentals.duckdb`. Operators
schedule it daily during results windows (10 Jan–20 Feb, 10 Apr–15 Jun,
10 Jul–20 Aug, 10 Oct–20 Nov) and weekly otherwise, before the evening shadow
pipeline. The regular `fundamentals` stage uses local data. Due universe
maintenance refreshes (or explicitly enabled inline apply) may download Screener history for new companies;
this is separate from the routine whole-universe fundamentals sync.
Quarterly missing-results syncs suppress a symbol for 72 hours after a fresh
export still lacks the expected quarter; operators can override that cooldown.
An expected-quarter header without any storable finite numeric quarterly value
is treated as missing and receives the same cooldown. Empty selection is
reported separately from the already-present, fallback, and cooldown counts.
A consolidated request already classified as terminal standalone-only is not
reselected merely because no consolidated row can exist. Batch history records
the expected report date, cooldown, and separate succeeded/skipped/failed
counts.
Standalone-only pages without a basis toggle are accepted only when the
canonical standalone URL renders financial period headers. Known exchange
ticker renames are resolved through an explicit Screener alias map while rows
remain keyed by the mastered symbol.

| Stage | Responsibility | Primary handoff | Detailed contract |
|---|---|---|---|
| `ingest` | Refresh, validate, provenance-tag, and quarantine operational OHLCV/delivery data. | Trusted catalog and ingest artifacts | [ingest](stages/ingest.md) |
| `features` | Compute technical, sector, valuation, earnings, and derived feature snapshots. | Feature Parquet and snapshot metadata | [features](stages/features.md) |
| `rank` | Score the universe and materialize ranking, breakout, pattern, stock, sector, and Stage 1 evidence. | Rank artifact family | [rank](stages/rank.md) |
| `weekly_stage` | Classify full-universe stock and sector structure and run light Stage 1 discovery. | Universal stage history and coverage artifacts | [weekly stage](stages/weekly_stage.md) |
| `pattern_lane_scan` | Optionally run the ADR-0007 R1a lane-aware pattern scan in shadow only; non-actionable and non-blocking. | Eight `pattern_lane_*` evidence artifacts; normalized assessments may feed only the read-only opportunity convergence view | [pattern lane scan](stages/pattern_lane_scan.md) |
| `scan_router` | Resolve rank, stage, candidate, active-position, and recent-exit coverage. | Routing and comparison artifacts | [scan router](stages/scan_router.md) |
| `investigator` | Build a non-executable operator investigation queue from post-rank evidence. | Investigator artifacts and control-plane history | [investigator](stages/investigator.md) |
| `opportunities` | Optionally reconcile canonical candidate episodes and Investigator attribution onsets in non-authoritative shadow mode. | Opportunity registry, immutable performance events, unified I/F/P convergence view, and audit artifacts | [opportunities](stages/opportunities.md) |
| `fundamentals` | Optionally import and score fundamental evidence. | Fundamental scores and watchlists | [fundamentals](stages/fundamentals.md) |
| `fundamental_discovery` | Reuse or classify local accounting theses, then project current stage, valuation, pattern, Investigator, sector, and regime context. | Five shadow artifacts; optional parallel fundamental registry episodes | [fundamental discovery](stages/fundamental_discovery.md) |
| `candidates` | Deterministically select the operator shortlist used by candidate tracking; execution independently selects from rank. | `final_candidates.csv` | [candidates](stages/candidates.md) |
| `candidate_tracker` | Maintain durable lifecycle episodes, reviews, alerts, and current candidate state. | Tracker DB and tracker artifacts | [candidate tracker](stages/candidate_tracker.md) |
| `events` | Collect and enrich catalyst/event evidence. | Event packet and enriched rank data | [events](stages/events.md) |
| `execute` | Apply trust, policy, portfolio, and risk gates before paper or authorized live dispatch. | Actions, orders, fills, positions | [execute](stages/execute.md) |
| `insight` | Build the structured analyst brief from upstream evidence. | `market_insight.json` | [insight](stages/insight.md) |
| `narrative` | Render the configured market narrative at the cadence set by `--insight-report-type` (`daily` default, or `weekly`). | `market_report.json` | [narrative](stages/narrative.md) |
| `daily_review` | Optionally consolidate independent lane, tracker and post-execution paper-position evidence into one shadow attention list. | Daily list, changes and coverage summary | [daily review](stages/daily_review.md) |
| `publish` | Deliver already-materialized outputs to configured channels, including the top 25 ranked rows, Investigator and fundamental lanes, presentation-only shadow technical setup/performance tabs, and the gated final-review pilot list in the Google Sheets operator workbook. | Delivery records and publish summary | [publish](stages/publish.md) |
| `perf_tracker` | Mature forward-return cohorts in the research domain. | Research performance rows | [performance tracker](stages/perf_tracker.md) |

### Feature substages

The `features` CLI alias expands in this exact order:

<!-- system-guide-feature-substages: features_technical,features_sector_rs,features_valuation,features_stock_valuation_bands,features_sector_earnings,features_phase1,features_snapshot -->

```text
features_technical
-> features_sector_rs
-> features_valuation
-> features_stock_valuation_bands
-> features_sector_earnings
-> features_phase1
-> features_snapshot
```

Each substage receives its own run/stage/attempt record. See [operational data flow](architecture/operational_data_flow.md) for inputs, artifacts, preflight, DQ, failure, and retry behavior.

## Persistence and lineage

Load `.env` before operating the system:

```bash
set -a
source .env
set +a
```

Canonical operational paths are resolved beneath `$DATA_ROOT`:

| Store or tree | Responsibility |
|---|---|
| `$DATA_ROOT/ohlcv.duckdb` | Operational OHLCV, delivery, trust/provenance, quarantine, registries, and feature metadata. |
| `$DATA_ROOT/control_plane.duckdb` | Pipeline runs, stage attempts, artifacts, DQ, alerts, models, operator state, durable decision history, canonical opportunity-registry history, immutable Investigator discovery/entry events and outcomes, and Phase 3B/3C structural governance history. |
| `$DATA_ROOT/execution.duckdb` | Orders, fills, positions, and execution ledger state. |
| `$DATA_ROOT/trade_journal.duckdb` | On-demand broker imports, provenance, actual-portfolio reconstruction, reconciliations, episodes, evaluations, and annotations. |
| `$DATA_ROOT/candidate_tracker.duckdb` | Candidate episodes, snapshots, reviews, alerts, and current lifecycle state. |
| `$DATA_ROOT/agent_strategy.duckdb` | Advisory AI strategy-agent versions, daily run/decision ledger, and Phase 1–3 audit state; isolated from pipeline and execution. |
| `$DATA_ROOT/masterdata.db` | Shared instrument/master data. |
| `$DATA_ROOT/fundamentals/` | Fundamental snapshots and stores. |
| `$DATA_ROOT/research_screener/` | Isolated persistent screener control plane and immutable canary/universe/filing, annual-report, and J-curve research packs; no daily-pipeline or execution consumer. |
| `$DATA_ROOT/raw/` | Provider-native raw inputs. |
| `$DATA_ROOT/feature_store/<symbol_id>/` | Per-symbol feature Parquet snapshots. |
| `$DATA_ROOT/stage_store/` | Stage-owned durable materializations. |
| `$DATA_ROOT/pipeline_runs/<run_id>/<stage>/attempt_<n>/` | Immutable-attempt CSV/JSON/HTML artifacts. |
| `$DATA_ROOT/cache/` and `$DATA_ROOT/exports/` | Runtime caches and explicit exports. |

For `DATA_DOMAIN=research`, domain-owned stores are re-rooted under `$DATA_ROOT/research/`; master data remains shared. `MODELS_ROOT`, `REPORTS_ROOT`, and `LOGS_ROOT` can independently relocate their trees.

The control plane records one `pipeline_run`, one `pipeline_stage_run` per stage attempt, and a content-hashed `pipeline_artifact` row per registered output. Discover lineage through the registry rather than assuming a filesystem listing is complete. See [storage and lineage](architecture/storage_and_lineage.md), [database schema](reference/database_schema.md), and [artifacts](reference/artifacts.md).

The isolated research screener separately records every acquisition attempt in
`ingestion_run`. Content-identical `source_artifact` rows are reused, while the
`ingestion_artifact` bridge retains the many-to-many link from each screen run's
acquisition attempts to every artifact in that run's immutable input snapshot.
Its filing adapter selects one NSE or BSE XBRL snapshot without cross-exchange
period splicing. Explicit recent-listing or corrected-filing gaps may then be
completed from checksum-locked official RHP, prospectus, audited-result, or BSE
attachment PDFs registered in `issuer_filing_repairs.json`. Those repairs are
same-scope and missing-period-only; they validate legal-name/CIN page markers,
preserve the raw PDF and page evidence, reconcile configured overlaps, and fail
closed on hash, identity, scope, publication-date, or value mismatch.

The screener's capex J-curve lifecycle imports official announcement evidence
from the separately operated `market_intel.duckdb` through a strictly read-only
adapter. It freezes payloads and validated attachments, resolves point-in-time
company/security/listing identity, and evaluates only bounded relevant pages.
Historical bootstrap defaults to the versioned 25-company
`jcurve-capex-baseline-v1` cohort. It includes Welspun Corp, Himadri Speciality
Chemical, and DEE Development Engineers and spans industrial, chemical,
electronics, energy, infrastructure, and manufacturing capex cases. Every
member must resolve by exact ISIN plus NSE and BSE identifiers; cohort
membership is a sampling decision, never a positive J-curve label.
`jcurve-agent-policy-v1` uses strict OpenRouter JSON schemas and independent
different-family extraction and verification; provider, request, prompt, page,
token, cost, retry, and response hashes are persisted. Deterministic policies
own materiality and stage assignment. High-materiality and reported demand-path
claims require explicit human verification before J1. This research module does
not add a pipeline stage or write ranking, candidate, opportunity, execution,
or broker state.

The optional upstream policy `market-intel-high-value-filter-v1` is a shadow
metadata gate owned by `market_intel`. It records bounded NSE/BSE coverage
receipts and auditable `KEEP`, `FETCH_ATTACHMENT`, or `DROP_METADATA_ONLY`
decisions. J-curve bootstrap and incremental import use it only when
`--upstream-filter-policy market-intel-high-value-filter-v1` is explicit;
omitting the flag preserves the legacy import. Incomplete source coverage is
frozen as degraded evidence and never interpreted as an empty successful day.
The J-curve projection admits only matched capex, capacity, facility,
commissioning, project-finance, demand-path, order-award, and project-adverse
signals; generic transactions and financing remain upstream-only.
Before attachment or model promotion, the upstream `export-review` command can
freeze a deterministic source-and-listing-membership-stratified sample plus all
exact-ISIN J-curve baseline matches. Human `HIGH_VALUE`/`NOT_HIGH_VALUE` labels
measure the metadata gate only and do not assert J-curve claims or stages.
The separately versioned `market-intel-security-master-v1` synchronizes official
active NSE and BSE listing identities, joins them only by exact valid ISIN, and
enriches upstream announcements with membership and exchange identifiers.
`market_intel.tracked_entity` remains a watchlist. The J-curve adapter resolves
and freezes `research_screener` company, security, and listing IDs. It first
uses point-in-time validity; because the current security-master snapshot
declares latest-only temporal trust, an older filing may fall back to one
current listing on the same source exchange, preferring exact ISIN before an
exchange identifier.

The shadow-only `seed-screener` command precedes that import when accounting
discovery is desired. It reuses the authenticated Screener Playwright session
to freeze screen 317873. The complete export—not first-page rendered links—is
authoritative for membership; NSE codes are preferred and BSE-only rows retain
their BSE code and ISIN for exact security-master resolution. It then evaluates the screen members plus the
versioned 25-company baseline and policy supplemental symbol FCL. A separate
`jcurve-screener-seed-v1` policy selects one complete statement basis per
symbol, requiring three annual periods and eight aligned quarters before
preferring consolidated; it never splices bases and preserves missing CWIP as
`NOT_DISCLOSED`. Relative two/four-year growth, absolute materiality, and a
net-block/depreciation fallback feed deterministic BUILD, COMMISSIONING,
RAMP_ACTIVE, or CAPEX_VISIBLE_UNCLASSIFIED discovery states. These states are
candidate routing only: official filings remain required research evidence.
Screen members absent from the local fundamentals history are retained as
non-accepted `HISTORY_UNAVAILABLE` rows, with run-level coverage counts, rather
than aborting or being silently dropped.
Completed accepted identities can be passed to `bootstrap --seed-run-id`.

The V2 calibration contract expands the cohort to 100 explicit companies: 25
curated anchors plus five deterministic 15-company challenge strata. Challenge
membership remains `UNLABELED`; it is not a capex truth label. The four-screen
`discover-v2` command freezes screens 3901581/3901588/3901589/3901592 with
exact-query drift checks, intersects their deduplicated ISIN/NSE/BSE union with
the latest completed official eligible universe at or before the cutoff,
requires a commissioning or ramp match plus one corroborating screen, and
always evaluates the baseline. Only deterministic `RAMP_ACTIVE` and
`COMMISSIONING` cases enter the primary official-research queue, capped at 250;
builds, manual triage, overflow, data gaps, and all exclusions remain in the
immutable audit pack. `bootstrap --discovery-run-id` imports official
announcement history for that bounded primary queue.

## Operator quick start

Run commands from the repository root after loading `.env`. Use `PYTHONPATH=src` when the package has not been installed editable.

Bootstrap runtime directories:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.interfaces.cli.bootstrap_runtime_data
```

Run the current default operational pipeline:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.pipeline.orchestrator --data-domain operational
```

Run a reduced real-data canary without network publishing:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.pipeline.orchestrator \
  --canary --symbol-limit 25 --local-publish
```

Run the isolated persistent research-screener canaries:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.domains.research_screener.cli \
  --as-of-date 2026-08-08 --run-mode regression_replay
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.domains.research_screener.cli \
  --as-of-date YYYY-MM-DD --run-mode live_canary
```

After the canary gate has passed, run controlled full-universe Phase 1 discovery:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.domains.research_screener.cli \
  --as-of-date YYYY-MM-DD --run-mode full_universe
```

After reviewing that completed parent pack, acquire filing-grade evidence for
its frozen cap-eligible cohort:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.domains.research_screener.cli \
  --as-of-date YYYY-MM-DD --run-mode filing_discovery \
  --parent-run-id <completed-full-universe-run-id> --batch-size 25
```

After a superseding filing snapshot passes, discover non-scoring annual-report
evidence for its exact `BOUNDARY_REVIEW` cohort:

```bash
PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.research_screener.annual_report_service \
  --as-of-date YYYY-MM-DD --parent-run-id <completed-filing-run-id> \
  --batch-size 25 --workers 4
```

The screener routes regression replay to immutable fixture v1.0.0 and live
canaries to the checksum-locked current fixture registered in
`configs/research_screener/canary_fixture_versions.json`.

The live command uses only the fixed official-source registry, freezes official
market-cap, filing-XBRL, and corporate-action evidence, persists versioned KPI
contracts, fails closed on unavailable or incomplete evidence, and never feeds
the operational pipeline. See [Phase 0 screener architecture](research_screener/architecture_and_schema.md).
For dual-listed securities, fundamentals use one complete official-provider
snapshot: NSE first, then exact-listing BSE fallback when NSE is incomplete;
periods are never spliced across providers. Filing identity accepts a prior ISIN
only inside a transition window proven by stored, checksum-valid official action
evidence.

`full_universe` uses the active NSE and BSE exchange masters, deduplicates company
equities by ISIN, explicitly retains unresolved and non-company-equity listings,
classifies NSE `EQ`/`BE`/`BZ` as main-board and BSE `M`/`MT`/`MS`/`TS` as SME,
and applies the same fixed official full-market-cap band without estimates or
provider switching. This first controlled expansion is deliberately an identity,
instrument/board, and eligibility discovery pass: an in-band security remains
`DATA_REPAIR_REQUIRED` until filing-grade scope, annual, quarterly, and
corporate-action discovery completes. It does not rank, recommend, schedule,
publish, or execute.
Validated same-cutoff NSE market-cap responses use checksum-verified resumable
checkpoints beneath `$DATA_ROOT/research_screener/checkpoints/full_universe/`;
failed responses are not cached, and only the final completed immutable pack is
authoritative.
The first completed Phase 1 discovery run is documented in the
[full-universe handoff](research_screener/full_universe_handoff.md).

`filing_discovery` freezes the named parent's security, market, status, and
manifest files and processes only its `ELIGIBLE` members. It uses NSE financial
result XBRL first, exact dual-listing BSE whole-snapshot fallback, and no
cross-provider period splicing. It enforces filing availability by the cutoff,
period-effective ISIN, one statement scope, latest-period parsing, six annual
and twelve quarterly targets, 70% mandatory-field completeness, and official
corporate-action continuity. Each security and its raw responses are
checksum-checkpointed under
`$DATA_ROOT/research_screener/checkpoints/filing_discovery/`; an interrupted
command resumes at the next missing security. The final pack records pass as
`BOUNDARY_REVIEW`, not `QUALIFIED`: this stage performs no score, rank,
recommendation, schedule, publication, or execution action.
Definition 1.2.0 additionally freezes current-master sector and industry
evidence by exact ISIN before selecting a bank, financial-institution,
market-infrastructure, or industrial metric contract. Missing, ambiguous,
post-cutoff, or incomplete evidence fails closed as `UNCLASSIFIED`; company
names and symbol-only matches do not route a contract. The immutable 1.1.0
repair partition and mutation boundary are documented in the
[filing repair baseline](research_screener/filing_repair_baseline.md).
The CLI defaults to four independent sessions paced at one quarter of the
single-session frequency, so network latency overlaps while the aggregate
official-source request ceiling remains unchanged; use `--workers 1` for a
strictly serial diagnostic run. An explicit five-to-sixty-four-worker backfill stays
individually paced and caps the aggregate cadence at twice the default; repeated
429 or schema failures remain failed artifacts and must be reviewed.
The completed 2026-08-12 filing-discovery result and its next repair/research
gates are recorded in the
[filing-discovery handoff](research_screener/filing_discovery_handoff.md).

Annual-report discovery freezes the named filing run's exact
`BOUNDARY_REVIEW` cohort. It queries official NSE annual-report metadata first,
then official BSE announcement attachments for BSE-only listings or unusable
NSE documents. It validates publication cutoff and expected archive byte count,
retains failed bytes, and extracts only LOW-confidence page-attributed topic
anchors. Every topic is explicit, including `NOT_DISCLOSED`; no text match is
an accepted fact until human review. Completed packs live under
`$DATA_ROOT/research_screener/research_runs/`, and checkpoints live under
`checkpoints/annual_reports/`. This stage cannot change filed statements,
screening dispositions, ranks, schedules, or execution. See the
[annual-report handoff](research_screener/annual_report_discovery_handoff.md).
The subsequent [qualitative claim contract](research_screener/qualitative_claim_contract.md)
defines structured extraction and independent verification on bounded page
context. It pins the low-cost model and Batch transport, rejects invalid
provenance/company-type/cutoff output deterministically, and requires human
review for guidance, targets, governance, ownership, high materiality,
conflicts, or agent disagreement. This milestone defines persistence and policy
only; it does not yet run agents or promote discovery anchors.

Request an immutable J-curve announcement import, then evaluate it
after supplying point-in-time materiality denominators. The bootstrap freezes
only history already present in `market_intel`. Complete contiguous receipts
for the frozen cohort's required primary listing sources can prove the requested
interval: NSE-listed members require NSE API coverage, while BSE is additionally
required only for members without an NSE listing. Unrestricted imports still
require both exchanges. Missing or gapped receipts record
`HISTORICAL_SOURCE_COVERAGE_UNPROVEN` and
`UPSTREAM_FILTER_COVERAGE_INCOMPLETE`. Bootstrap uses
`configs/research_screener/jcurve/capex_baseline_v1.json`
by default; use `--all-companies` only for an explicitly broad research import.
Evaluation requires an
OpenRouter key and makes external model calls; import and report are local:

```bash
PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.research_screener.jcurve.cli seed-screener \
  --as-of-date YYYY-MM-DD --screen-id 317873

PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.research_screener.jcurve.cli discover-v2 \
  --as-of-date YYYY-MM-DD

PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.research_screener.jcurve.cli bootstrap \
  --as-of-date YYYY-MM-DD --lookback-years 5 \
  --seed-run-id <completed-jcurve-seed-run-id> \
  --upstream-filter-policy market-intel-high-value-filter-v1

PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.research_screener.jcurve.cli bootstrap \
  --as-of-date YYYY-MM-DD --lookback-years 5 \
  --discovery-run-id <completed-jcurve-discovery-run-id> \
  --upstream-filter-policy market-intel-high-value-filter-v1

PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.research_screener.jcurve.cli evaluate \
  --parent-run-id <completed-jcurve-import-run-id> \
  --as-of-date YYYY-MM-DD --materiality-inputs /path/to/materiality.json
```

Incremental import uses a seven-day overlap by default. Optional human
verification input is an audited JSON array containing exactly `claim_id`,
`reviewer`, `decision`, and `note`; only `ACCEPT` is currently supported.
Evaluation defaults to 25 resolved companies and rejects limits above 250.

Preview an evidence-bound demerger repair with
`python -m ai_trading_system.domains.ingest.demerger_repair --evidence-file
configs/corporate_actions/stltech_2025_demerger.json`. `--apply` first creates a
checksummed full OHLCV backup and then changes only the named action and symbol's
adjusted history; it does not alter raw OHLCV.

Run a read-only ADR-0007 R0 replay into a new research bundle:

```bash
PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.research.pattern_lane_calibration.cli \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD --cadence weekly \
  --output-dir /path/to/new/pattern-r0-bundle
```

This command does not authorize R1, alter rank output, or admit lane evidence
to an operational consumer. `--verify-against <manifest>` recomputes the same
dates and compares policy, source, dataset, and row-count hashes. Long runs
report live throughput and ETA and resume compatible completed-date checkpoints
from `<output-dir>.checkpoints`.

Pipeline startup is verify-only for the control-plane schema. It proceeds when
the schema is current and otherwise fails without opening a migration writer.
Apply migrations separately after taking and verifying an operator-store
backup; the command also requires the live control plane to match its copied
backup byte-for-byte:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.interfaces.cli.migrate_control_plane \
  --backup-dir "$DATA_ROOT/backups/<timestamp>" \
  --from-migration 033 --to-migration 046 --apply
```

`--apply-control-plane-migrations` is an explicit startup override for
controlled bootstrap contexts. Routine operator runs should use the separate,
backup-gated command above so migrations and pipeline execution remain distinct.
The verify-only startup contract includes the migration-044 fundamental
observation table, migration-045 full-universe rank-history table, and
migration-046 neutral technical-evidence table. Any
missing migration therefore fails before ingest rather than during downstream
persistence.

Run Phase 3B comparison without changing registry, execution, or published payloads:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.pipeline.orchestrator \
  --opportunity-scan-routing-mode compare --local-publish
```

Run Phase 3A plus Phase 3B shadow persistence:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.pipeline.orchestrator \
  --opportunity-registry-mode shadow \
  --opportunity-scan-routing-mode shadow \
  --local-publish
```

The command above uses the configured runtime stores. When validation must not mutate live stores, follow the [copied-data canary](runbooks/copied_data_canary.md) maintenance-window procedure instead.

Preview an official BSE bhavcopy backfill for mastered BSE-only symbols, then
apply it after reviewing source-session coverage. Apply mode checkpoints and
backs up `ohlcv.duckdb`, records source provenance, runs the bulk price-basis
guard, performs targeted BSE upserts, and recomputes technical features unless
`--skip-features` is supplied:

```bash
PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.ingest.bse_bhavcopy_backfill \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD --symbols SYMBOL1 SYMBOL2

PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.ingest.bse_bhavcopy_backfill \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD --symbols SYMBOL1 SYMBOL2 --apply
```

The daily pipeline enables incremental BSE ingestion by default. Direct
`daily_update_runner` CLI use does the same unless `--no-bse` is supplied;
research-domain and Dhan-primary modes do not invoke the official BSE path.

Build or increment the point-in-time `UNIV_TOP1000` benchmark in the selected
domain with the universe-index tool. For the operational domain, first make a
verified backup of `ohlcv.duckdb`; this command mutates the benchmark,
membership, and diagnostics tables. A mid-month incremental invocation resolves
the actual first trading day of the month and reuses or creates that month's
membership rather than treating the requested start date as a rebalance:

```bash
PYTHONPATH=src ./.venv/bin/python -m tools.build_universe_index \
  --data-domain operational \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD
```

The operational builder requires at least 100 distinct NSE symbols per session
by default, excluding isolated holiday/weekend rows from the market calendar.
Use `--min-session-symbols` only for intentionally smaller copied-data tests.

For a newly inserted BSE-only master row, use the unified onboarding command
instead of running the individual repair stages by hand. Preview is fully
read-only and requires an explicit symbol list. Apply mode checkpoints
`masterdata.db`, the targeted technical-feature files, and the Screener store
when present; the nested official bhavcopy step independently backs up
`ohlcv.duckdb`. It then resolves identity-checked BSE sector/industry
classification, backfills official price history, rebuilds targeted technical
features, refreshes the cross-sectional BSE Phase 1 tables, optionally parses
or downloads Screener fundamentals, and writes a per-symbol verification report:

```bash
PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.ingest.new_symbol_onboarding \
  --symbol SYMBOL1 --symbol SYMBOL2 \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD

PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.ingest.new_symbol_onboarding \
  --symbol SYMBOL1 --symbol SYMBOL2 \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD --apply
```

Before the symbols exist in `masterdata.db`, add `--discover-missing` to run a
strictly read-only pre-master preview. It resolves each requested symbol from
the official active BSE equity master, rejects non-company ISINs, checks local
symbol/ISIN/security-code collisions, and resolves BSE company-profile
classification. Discovery alone never inserts master rows:

```bash
PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.ingest.new_symbol_onboarding \
  --discover-missing --symbols-file proposed_bse_symbols.txt \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD
```

After reviewing a clean discovery preview, promote that exact explicit scope
and run the complete onboarding in one backed-up command:

```bash
PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.domains.ingest.new_symbol_onboarding \
  --discover-missing --promote-discovered --apply \
  --symbols-file proposed_bse_symbols.txt \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD
```

Promotion fails closed unless every requested symbol is an unseen active BSE
company equity with a unique symbol, ISIN, and BSE security code plus complete
official classification. The command checkpoints `masterdata.db` before its
transactional inserts and reuses the identity-checked discovery classification
for lineage; any discovery gap prevents all master insertion.

Screener uses cached exports unless `--allow-fundamentals-download` is supplied.
The report always exposes the current BSE delivery-history and BSE
corporate-action-adjustment gaps; it does not label onboarding fully complete
while those exchange-specific capabilities remain unsupported. The next normal
daily pipeline run performs combined NSE+BSE ranking and downstream artifact
generation; onboarding does not create a synthetic standalone rank run.

Reconstruct Investigator performance for historical shadow runs only on a
regular-file copy of the control plane. The command rejects the configured live
store, applies migration 042 to the copy, and accepts attribution only from
same-run artifacts created no later than each decision timestamp:

```bash
PYTHONPATH=src ./.venv/bin/python -m \
  ai_trading_system.interfaces.cli.reconstruct_investigator_performance \
  --copied-control-plane /path/to/copied/control_plane.duckdb \
  --from-date YYYY-MM-DD --to-date YYYY-MM-DD --apply
```

Preview or annotate legacy Phase 3B rows only in an explicitly copied control plane:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.interfaces.cli.annotate_phase3c1_governance \
  --copied-control-plane /path/to/copied-control_plane.duckdb
```

The command refuses the configured operator control plane. Applying annotations
also requires `--apply --confirm-copied-store`; follow the
[Phase 3B/3C copied-store runbook](runbooks/phase3b_shadow_verification.md).

Retry one stage for an existing run:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.pipeline.orchestrator \
  --run-id <run_id> --stages publish
```

Start the API and React console in separate terminals:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.ui.execution_api.app --port 8090
```

Start the separate Phase 4A read-only API against the operator store:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.interfaces.cli.serve_phase4_api \
  --fixture-profile operator_read_only --host 127.0.0.1 --port 8765
```

Loopback CLI startup automatically enables local development access when no
`PHASE4_API_KEY` is configured. A non-loopback bind still requires an explicit
key. The API never applies migrations, triggers a pipeline, imports a broker
adapter, or exposes business mutation methods. See the [API
runbook](runbooks/phase4a_read_only_api.md).

```bash
cd web/execution-console-v2/ai-trading-dashboard-starter
npm install
VITE_PHASE4_API_BASE_URL=http://127.0.0.1:8765 npm run dev -- --host 127.0.0.1
```

Local Vite development requires no login. See the [dashboard
runbook](runbooks/phase4b_operator_dashboard.md) for routes, configuration,
fixture smoke testing, and the public-bundle credential caveat.

Start the read-only MCP server for an AI agent, or verify it without serving:

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.interfaces.mcp.server --self-test
```

Claude Code discovers the server from the repo-root `.mcp.json`. `--self-test`
calls every tool once at latest and once historically and exits non-zero on any
failure, including a point-in-time leak. The server never writes, never starts a
pipeline, and never touches broker state. See [MCP tools](reference/mcp_tools.md).

The repo registrations also expose the private journal server after journal
schema migration `002`. It pins a sole account automatically; a multi-account
journal requires `AI_TRADING_JOURNAL_MCP_ACCOUNT_REF` in the operator
environment.

```bash
PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.interfaces.journal_mcp.server --list-tools
```

See [Journal MCP tools](reference/journal_mcp_tools.md).

Run safe diagnostics:

```bash
curl http://localhost:8090/api/execution/health
duckdb "$DATA_ROOT/control_plane.duckdb" -cmd \
  "SELECT run_id, status, started_at FROM pipeline_run ORDER BY started_at DESC LIMIT 1"
duckdb "$DATA_ROOT/ohlcv.duckdb" -cmd \
  "SELECT MIN(date), MAX(date), COUNT(*) FROM _catalog"
```

Before a repair or migration, follow [backup and restore](runbooks/backup_and_restore.md). The exhaustive command and flag inventory is [commands](reference/commands.md); isolated production-shaped validation is in [copied-data canary](runbooks/copied_data_canary.md), and recovery starts with [troubleshooting](runbooks/troubleshooting.md).

The daily wrapper `./scripts/run_daily_shadow.sh` resolves the latest scheduled
NSE session closed by 15:30 IST from the configured master holiday calendar.
Before close, on holidays and on weekends it selects the preceding scheduled
session. Explicit `RUN_DATE` must be a completed weekday market session; missing
calendar-year coverage fails before pipeline startup. Resolution never uses the
latest available stock bar, so missing expected data still reaches normal DQ.
An existing pinned `RUN_ID` must retain its recorded session; a different resolved
date is rejected before pipeline mutation.
Universe maintenance uses today's acquisition date separately from this decision
session. The wrapper forces separate maintenance mode and also leaves a run-specific,
blank M1 operator-review form and prints its path. After reviewing the output,
record active review time and observations manually. Existing notes survive
retries; five distinct market-session reviews form the baseline. Pipeline
completion and the shadow session gate remain separate from human review.
See [commands](reference/commands.md#operational-pipeline) for the form location
and [baseline protocol](development/m1_decision_ownership_audit.md#five-session-baseline-protocol)
for definitions.

The daily shadow wrapper also enables `--daily-review-mode shadow`, inserting
`daily_review` immediately before `publish`. It consumes completed/promoted,
hash-verified same-run artifacts and writes `daily_review_list.csv`,
`daily_review_changes.csv`, and `daily_review_summary.json`. One listing row
retains independent lane/episode details, Final Review selection and priority,
tracker state, and post-execution paper-position scope. The optional
`00_Daily_Review_Pilot` Sheets front page preserves annotations by exchange/symbol;
its full hidden data and change log are untruncated. Failed/calendar-invalid
packs preserve the last successful tab with its original session label.
`00_Decision` also renders a read-only Data Sync Freshness strip at the top
reporting OHLCV lag, NSE delivery lag, Screener symbols synced today / in
72-hour cooldown, `market_intel` event age, and universe-refresh age.
The CLI default is off; append `--daily-review-mode off` to the wrapper to disable
this pilot. Disabling Final Review also requires disabling daily review.
No rank, admission, lifecycle, execution or broker authority changes. See the
[daily review contract](stages/daily_review.md).

`ai-trading-daily-advisor` (`ai_trading_system.domains.strategy_agent.cli`) runs
the ledger-only **AI-1** step of the advisory
[AI Strategy Agent](development/ai_strategy_agent_plan.md) as a post-run job
downstream of `daily_review`. It gates on a zero pipeline exit code, promoted
hash-verified `daily_review` / `rank` / `insight` artifacts, and `PASS` calendar
(recording `SKIPPED` otherwise), operates paper-only by default (actual
`trade_journal` holdings require explicit `--include-actual-journal`), verifies
`config/strategies/agent/strategy_v1.yaml` against code-locked guardrails,
caches pinned `temperature: 0.0` OpenRouter responses by `(dossier_hash, agent_version)`,
enforces per-run cost/latency/token budgets (`FALLBACK` on breach or validation
error), records code-defined `CODE_COUNTERFACTUAL` and `QUEUE_CONTROL` rows,
writes immutable artifacts under `pipeline_runs/<run_id>/ai_advisor/`, and
persists to `$DATA_ROOT/agent_strategy.duckdb`. `AI_ADVISOR_ENABLED=1` is wired
into `scripts/com.aitradingsystem.evening_run.plist.template` (or can be set
with `./scripts/run_daily_shadow.sh`) to run AI-1 non-blocking after shadow runs;
it has no operator-facing publish surface in AI-1 and zero execution or broker
authority.

`ai-trading-weekly-review` (`ai_trading_system.domains.strategy_agent.weekly_cli`)
runs the **AI-3** deterministic outcome maturation and Weekend Strategy Critic
step against `$DATA_ROOT/agent_strategy.duckdb` and `$DATA_ROOT/ohlcv.duckdb`.
It matures `decision` rows strictly up to `--as-of-date` (no future-bar leakage)
using exact M2 semantics (`5/10/20` horizons, next NSE open + 5 bps slippage,
`NIFTY_50`-relative returns, entry-day MFE/MAE, `>40%` jump exclusion,
`(exchange, symbol, episode, agent_version)` deduplication, 20-session
moving-block bootstrap, and separate AI pick / code counterfactual / deterministic
queue control cohorts) into `decision_outcome`, stores the secondary
decision-close liquid-universe-median diagnostic separately in
`decision_outcome_diagnostic` (`DIAGNOSTIC_ONLY_NOT_FOR_M2_ACCEPTANCE`), evaluates
the M2 acceptance gate, invokes OpenRouter (`z-ai/glm-5.4` with `reasoning_effort:
medium`, `deepseek/deepseek-v4-pro` fallback, or deterministic fallback on budget
breach/invalid proposal), writes `weekly_strategy_review.md` and
`weekly_strategy_review.json` under `$DATA_ROOT/reports/strategy_agent/weekly_<as_of>/`,
and queues validated non-weakening `strategy_change_proposal` rows in `PENDING`
backlog status without mutating the active Champion `strategy_v1.yaml`. **AI-2**
(`01_AI_Recommendations` Sheets + Telegram surface) remains gated behind Decision 5.

### Pre-pipeline Unified Auto-Sync Supervisor

`ai-trading-evening-run` (or `./scripts/run_daily_shadow.sh --auto-sync` / `AUTO_SYNC=1`)
runs a pre-pipeline sync supervisor (`ai_trading_system.pipeline.sync_supervisor`)
before opening any deterministic pipeline stage:

1. **Preflight auth & source health check:** verifies Screener Playwright session
   cookie validity, Google Sheets OAuth token refresh,
   and `market_intel.duckdb` heartbeat/latest event timestamp. When manual intervention
   is needed (and not suppressed by `--local-publish`), it sends one consolidated
   Telegram alert without printing credentials.
2. **Due-date universe maintenance:** when monthly/28-day cadence or pending retries are due
   and no DuckDB writer lock is held, runs `universe_refresh --apply` with bounded
   retries and degrades gracefully to the existing master universe if upstream throttles.
3. **Event-driven + cadence-aware fundamentals sync:** queries `market_intel.duckdb`
   for companies filing `results` announcements for priority sync, then runs a
   time-boxed `--missing-current-results` batch (75 symbols default, 72-hour cooldown)
   daily during results windows (10 Jan–20 Feb, 10 Apr–15 Jun, 10 Jul–20 Aug,
   10 Oct–20 Nov) or weekly outside them, followed by a single-pass CSV and
   `fundamentals.duckdb` readmodel refresh.

Core pipeline stages remain offline and deterministic. Supervisor receipts are
recorded under `$DATA_ROOT/stage_store/sync_supervisor/`. For hands-free macOS
scheduling, `scripts/install_launchd_evening_run.sh` renders or installs a
`launchd` LaunchAgent (`com.aitradingsystem.evening_run`) invoking
`sync_supervisor --catchup` (`RunAtLoad` + 30-minute `StartInterval` + Mon–Fri
`StartCalendarInterval`), waiting up to 60 seconds for `$DATA_ROOT` and network
readiness after wake or cold boot and running once per eligible completed
session (after 18:15 IST on trading days).

## Where to go deeper

The planned [Decision Ownership and Consolidation Plan](development/decision_ownership_and_consolidation_plan.md)
defines four gated milestones for decision ownership, shared measurement,
the operator workspace, and lifecycle migration. It changes no current runtime
authority, Phase 4 readiness restriction, or execution permission.

The proposed [Stage universe and final review ranking plan](development/stage_universe_final_review_plan.md)
specifies a shadow Stage 2/late Stage 1 review universe, independent pattern
and fundamental qualification, and a Sheets-led ordered review list. It is a
planned M2/M3 workstream; existing rank and execution consumers are unchanged.
Its [U1 review policy](development/u1_review_policy_contract.md) now has a pure,
versioned evaluator and contract tests. U2 now materializes three local shadow
review artifacts in `opportunities`, after both lanes, under
`--final-review-mode shadow` (CLI default `off`, requires registry shadow).
`run_daily_shadow.sh` enables it; append `--final-review-mode off` to disable it.
Existing rank, lifecycle, execution and publisher consumers remain unchanged.
[U2/U3 validation](development/u2_u3_final_review_validation.md) records the
official-source calendar repair, a complete same-run lane rebuild, and byte-identical
copied replays. U3 is accepted for an NSE shadow pilot with BSE calendar support
still explicit and unsupported. The 52-row U4 pilot lives in
`09_Final_Review_Pilot` in the operator's `Stock_Analysis` workbook. Daily
shadow runs now refresh it from that run's completed final-review artifacts;
publish skips a review whose decision-session calendar failed, preserving the
last good tab. Operator fields follow exchange/symbol identity and remain shadow-only. No
Telegram consumer was added.
The operator accepted the M1 risk-first queue meanings and froze the M2 primary
comparison on 2026-09-19. G1 remains open because all generated human-review forms
are blank; G2 remains open pending reconciled, matured market evidence.
The confirmed operator path is Sheets breadth → Top Ranked → Investigator →
Shadow Setups → external research → manual Zerodha watchlist. Technical setup,
valuation comfort, and forward EPS inform discretionary entry consideration;
failed price action informs removal. A 2024-top-like breadth/high-index-P/E
condition prompts trimming and avoidance of new entries, but no numeric automated
rule or execution authority follows from that qualitative description.

| Question | Read next |
|---|---|
| How does a complete run move data? | [Operational data flow](architecture/operational_data_flow.md) |
| Where is data persisted and how is lineage resolved? | [Storage and lineage](architecture/storage_and_lineage.md) |
| How are canonical candidate episodes reconstructed? | [Opportunity registry](architecture/opportunity_registry.md) |
| Why was a run degraded or blocked? | [Data trust and DQ](architecture/data_trust_and_dq.md) and [DQ response](runbooks/dq_failure_response.md) |
| What does one stage read, write, and retry? | The relevant document under [stages](INDEX.md#stages-13) |
| Which configuration, schema, artifact, or CLI contract applies? | [Reference documents](INDEX.md#reference) |
| How does the operator UI work? | [UI architecture](architecture/ui_architecture.md) and [API reference](reference/api_reference.md) |
| How is research isolated? | [Research domain](domains/research_domain.md) |
| What is planned rather than implemented? | [Target architecture](architecture/target_architecture.md) |
| Why was a major design chosen? | [Architecture decisions](INDEX.md#decisions-adrs) |

## Maintenance contract

Update this guide in the same commit whenever a change affects its system-level contract. Update the linked detailed document at the same time.

| Change | Code authority | Required detailed update |
|---|---|---|
| Pipeline order, aliases, optional/default stages, retry semantics | `pipeline/orchestrator.py`, `pipeline/stages/` | `architecture/operational_data_flow.md` and affected stage docs |
| Runtime roots, stores, lineage, or migrations | `platform/db/paths.py`, `pipeline/registry.py`, execution/tracker stores, `pipeline/migrations/` | `architecture/storage_and_lineage.md` and schema/artifact references as applicable |
| Trust, DQ, execution safety, or broker defaults | Ingest trust, DQ engine, execution policy/adapters | Trust/DQ or execution-policy reference and affected stage doc |
| Console scripts, common flags, or operator startup | `pyproject.toml` and CLI parsers | `reference/commands.md` and configuration references |
| API/UI system boundaries | FastAPI app/routers and React application | UI architecture and API reference |

After documentation changes, run:

```bash
PYTHONPATH=src ./.venv/bin/python scripts/check_docs.py
```


### Monthly universe refresh

`domains.ingest.universe_refresh` downloads the complete export of Screener
screen 3553765 using the existing authenticated Playwright client and retains
companies strictly above INR 500 crore. Official NSE/BSE identities and board
classification gate additive master insertion; Dhan supplies NSE security IDs.
Expansion now runs through the separate maintenance CLI, monthly by default:
`PYTHONPATH=src ./.venv/bin/python -m ai_trading_system.domains.ingest.universe_refresh --apply`.
Run it without pipeline/database writers. Current-date source acquisition and
backed-up onboarding remain fail-closed; pending identities remain unadmitted.
Daily ingest reads a maintenance receipt without network acquisition or master
mutation; overdue maintenance is visible but does not block trusted daily updates
for existing securities. Malformed checkpoints and normal market DQ still block.
`UNIVERSE_REFRESH_ENABLED=1` explicitly restores inline apply for current-date
direct orchestrator runs; the daily shadow wrapper always uses separate mode.
The BSE active-list client uses browser-compatible TLS through `curl-cffi` and
the official listing-page session; denial diagnostics contain status, content type
and response hash, never cookies or response bodies.
Existing securities are retained, including companies no longer in the screen.
The default five-year backfill (bounded by NSE listing date) includes official
OHLCV through yesterday (today’s EOD is never requested), NSE split/bonus adjustments and delivery, targeted technical features,
Phase 1, and Screener financial history. BSE Screener URLs use numeric listing
codes while financials retain master symbols. BSE delivery/action gaps remain explicit.
See [ingest](stages/ingest.md#monthly-universe-onboarding) for identity blockers,
backup, cadence and retry details. No full-universe technical rebuild is required.

Screener ISIN-only rows are resolved against active exchange lists; unmatched
rows are reported as excluded, rather than aborting export parsing. Ambiguous
identities are quarantined for onboarding, while validated additions continue.
Discovery-only quarantine returns `completed_with_gaps`. Acquisition and system
failures stop the maintenance command (and explicitly enabled inline apply);
isolated company failures remain pending and are excluded from ranking/new execution candidates.

Reviewed discovery exclusions are saved in
`configs/universe_refresh_negative_list.json`. The 59 known unresolved identities
are skipped before discovery and do not force cadence retries; SPICEJET is not
excluded because its resolver is fixed. Remove an entry to reconsider it.
Exclusions affect onboarding only, not existing master or daily price coverage.
