# R1a Shadow — Daily Session (Day 2+)

- **Purpose:** Run and score one R1a shadow session without the full A/B/C parity test.
- **Audience:** Operator.
- **Last verified:** 2026-08-08
- **Source of truth:** the run's registered `pattern_lane_*` artifacts + the pipeline registry.

---

The Day-1 safety proof (byte-identical legacy decisions) is frozen at
`docs/evidence/adr-0007/r1a-safety-proof/2026-07-17-7d5f03a/`. From Day 2 you do
**not** repeat it. Run your normal production pipeline with the three shadow
flags and score the session with the gate.

## One command (recommended)

`scripts/run_daily_shadow.sh` runs the production pipeline with the three shadow
flags folded in, in two parts under one run id, then scores the session —
**report-only**. **Core** (ingest, technical features, rank, execute, publish)
runs first and counts as done on its own; **research** (valuation features,
weekly stage, pattern lane, investigator, fundamentals, opportunities,
candidates, events, insight, narrative, daily review, perf tracker) runs
afterwards only if core succeeded. It returns the *core* exit code; a research
failure after a successful core does not change it (it is printed in the summary
and recorded in the registry), and a shadow day that does not count never fails
the script.

```bash
scripts/run_daily_shadow.sh                 # today, real publish
RUN_DATE=2026-07-18 scripts/run_daily_shadow.sh --local-publish
```

- Env overrides: `RUN_DATE` (default today), `RUN_ID`, `PATTERN_LANE_WORKERS`
  (default 4).
- Run-id resolution, in order: an explicit `RUN_ID` pins that run; otherwise a
  plain re-run **auto-resumes** the latest failed or interrupted run for
  `RUN_DATE` (`registry.find_latest_resumable_run` — the same definition the
  orchestrator uses, so completed stages are skipped rather than restarting from
  ingest); otherwise it mints `shadow-<date>-<HHMMSS>`. The startup line reports
  which path was taken (`pinned` · `auto-resume` · `new`).
- Extra args pass straight through to the pipeline (e.g. `--local-publish`,
  `--data-domain`).
- Holds a single-run lock (`$TMPDIR/run_daily_shadow.lock`, owner PID inside) so
  two daily runs cannot overlap. A lock whose recorded process is gone is
  removed automatically; a lock without a PID file counts as stale only after 12
  hours.
- Writes the gate verdict to `reports/research/shadow_sessions/<date>/` and
  prints a summary: run id · `Core:` SUCCESS/FAILED · `Research:`
  SUCCESS/FAILED/SKIPPED (core failed) · shadow session COUNTED/NOT COUNTED ·
  failed gate ids · report path. The verdict also carries `core_status` and
  `research_status` from the registry. The wrapper no longer writes a blank
  operator review form.
- Retry research alone: re-run the wrapper for the same `RUN_DATE`; the run is
  resumable while core is complete and research is not, so only the missing
  research stages run. The sync supervisor does the same for a catch-up
  (`STAGE_SET=research` with `RUN_ID`, set by the supervisor only; the wrapper
  then exits with the research code and the pre-pipeline sync is skipped).
- The AI advisor (`AI_ADVISOR_ENABLED=1`) receives the research exit code, or the
  core code when core failed.

The manual two-step form below is what the wrapper runs underneath.

## Run (manual)

```bash
ai-trading-pipeline --run-date <session> \
  --opportunity-registry-mode shadow \
  --opportunity-scan-routing-mode shadow \
  --pattern-lane-scan-mode shadow \
  --pattern-lane-scan-workers 4 --local-publish
```

`--pattern-lane-scan-mode shadow` also schedules `weekly_stage`. A lone
`opportunities.opportunity_shadow` *degraded* task is pre-existing and
non-blocking.

## Score the session (manual)

```bash
ai-trading-shadow-session-gate --run-id <run_id> \
  --output-root reports/research/shadow_sessions/<session>   # add --fail-on-not-counted to hard-fail
```

The session counts (`day_counts: true`) when all eight hold: lane stage
completed · seven lane artifacts registered · runtime passes (≤ 15 min; ≤ 10 min
p95 target) · policy diagnostics pass · source diagnostics present · no
stale-as-fresh · no malformed signal rows · registry + routing shadows complete
(degraded `opportunities` tolerated) · no operational consumer changed.

A `WARN` verdict still counts (e.g. runtime in the 10–15 min band, or the
tolerated `opportunities` degradation); a `FAIL` does not. Investigate a FAIL via
`session_gate_checks.csv` before counting the day.

## During the shadow period

Run the read-only cross-shadow reconciliation to see whether the lane scan adds
early discovery vs. confirms rank/Investigator:

```bash
ai-trading-cross-shadow --run-id <run_id> --through-date <session> \
  --output-dir reports/research/cross_shadow/<session>
```

## Review points

See ADR-0007 → D7 → **R1a review points** for the 5-session and 20-session
review criteria. Monitor the snapshot-fallback rate (~22.5% at Day 1) and keep
each fallback's reason visible.
