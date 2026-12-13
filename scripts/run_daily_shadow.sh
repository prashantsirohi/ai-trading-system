#!/usr/bin/env bash
# Daily shadow routine: run the full production pipeline with the pattern,
# routing, opportunity-registry, and fundamental-discovery shadow flags, then
# verify the shadow session (report-only). One operator command for Day-2+
# operation of the shadow lanes.
#
#   Gate is NON-BLOCKING: a shadow day that does not count never fails this
#   script. The PRODUCTION pipeline's exit code IS blocking — it is returned
#   verbatim, so your normal routine still surfaces real pipeline failures.
#
# Usage:
#   scripts/run_daily_shadow.sh [--auto-sync] [extra ai-trading-pipeline args...]
#   RUN_DATE=2026-09-29 scripts/run_daily_shadow.sh --local-publish
#
# Env overrides:
#   AUTO_SYNC              set to 1 to run pre-pipeline sync supervisor before
#                          launching the pipeline (equivalent to --auto-sync).
#   RUN_DATE               explicit completed NSE session (YYYY-MM-DD); default
#                          latest scheduled session closed by 15:30 IST.
#   RUN_ID                 pinned run id. If unset, a plain re-run auto-resumes
#                          the latest failed/interrupted run for RUN_DATE (skips
#                          completed stages); otherwise mints shadow-<DATE>-<HHMMSS>.
#   PATTERN_LANE_WORKERS   process-pool workers for the lane scan (default: 4)
#   AI_ADVISOR_ENABLED     set to 1 to run ai-trading-daily-advisor non-blocking
#                          after a successful daily_review run (default: 0).

set -uo pipefail

# 1. Resolve repo + interpreter (do NOT depend on console-script install state).
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"
PY="$REPO/.venv/bin/python"
if [[ ! -x "$PY" ]]; then
  echo "[daily-shadow] error: python not found at $PY" >&2
  exit 2
fi

export PYTHONPATH="$REPO/src${PYTHONPATH:+:$PYTHONPATH}"
DO_AUTO_SYNC=0
if [[ "${AUTO_SYNC:-0}" == "1" ]]; then
  DO_AUTO_SYNC=1
fi
SYNC_ONLY=0
IS_LOCAL_PUBLISH=0
PIPELINE_ARGS=()
for arg in "$@"; do
  case "$arg" in
    --run-date|--run-date=*)
      echo "[daily-shadow] use RUN_DATE for an explicit session; --run-date would bypass calendar validation" >&2
      exit 2
      ;;
    --auto-sync)
      DO_AUTO_SYNC=1
      ;;
    --sync-only)
      DO_AUTO_SYNC=1
      SYNC_ONLY=1
      ;;
    --local-publish)
      IS_LOCAL_PUBLISH=1
      PIPELINE_ARGS+=("$arg")
      ;;
    *)
      PIPELINE_ARGS+=("$arg")
      ;;
  esac
done
SESSION_ARGS=(--project-root "$REPO")
if [[ -n "${RUN_DATE:-}" ]]; then
  SESSION_ARGS+=(--run-date "$RUN_DATE")
fi
if [[ -n "${RUN_ID:-}" ]]; then
  SESSION_ARGS+=(--run-id "$RUN_ID")
fi
if ! RUN_DATE="$("$PY" -m ai_trading_system.interfaces.cli.resolve_shadow_session "${SESSION_ARGS[@]}")"; then
  exit 2
fi

# 2. Resolve the run id. Priority:
#      a) explicit RUN_ID env  -> pin that run (honours the operator).
#      b) latest resumable run -> a plain re-run continues the failed/interrupted
#         run for RUN_DATE (orchestrator then skips already-completed stages)
#         instead of restarting from ingest. Uses the SAME "resumable" definition
#         as the orchestrator's own auto-resume (registry.find_latest_resumable_run).
#      c) otherwise            -> mint a fresh timestamped id.
if [[ -n "${RUN_ID:-}" ]]; then
  RESUME_NOTE="pinned"
else
  RESUME_ID="$("$PY" - "$REPO" "$RUN_DATE" <<'PY' 2>/dev/null || true
import sys
from ai_trading_system.analytics.registry import RegistryStore

repo, run_date = sys.argv[1], sys.argv[2]
try:
    rid = RegistryStore(repo).find_latest_resumable_run(run_date=run_date)
except Exception:
    rid = None
print(rid or "")
PY
)"
  if [[ -n "$RESUME_ID" ]]; then
    RUN_ID="$RESUME_ID"
    RESUME_NOTE="auto-resume"
  else
    RUN_ID="shadow-$RUN_DATE-$(date +%H%M%S)"
    RESUME_NOTE="new"
  fi
fi

WORKERS="${PATTERN_LANE_WORKERS:-4}"
OUT="reports/research/shadow_sessions/$RUN_DATE"

# 3. Single-run lock (portable: mkdir is atomic; flock is absent on macOS).
LOCK="${TMPDIR:-/tmp}/run_daily_shadow.lock"
if ! mkdir "$LOCK" 2>/dev/null; then
  echo "[daily-shadow] another run is in progress (lock: $LOCK) — aborting" >&2
  exit 1
fi
trap 'rmdir "$LOCK" 2>/dev/null || true' EXIT

echo "[daily-shadow] run_id=$RUN_ID  run_date=$RUN_DATE  workers=$WORKERS  ($RESUME_NOTE)"

# 3b. Optional pre-pipeline Auto-Sync Supervisor (preflight auth/health, due
#     universe refresh, filing-triggered + cadence Screener fundamentals sync).
if [[ "$DO_AUTO_SYNC" -eq 1 || "$SYNC_ONLY" -eq 1 ]]; then
  echo "[daily-shadow] running pre-pipeline sync supervisor for session=$RUN_DATE"
  SYNC_ARGS=(--sync-only --project-root "$REPO" --decision-session "$RUN_DATE")
  if [[ "$IS_LOCAL_PUBLISH" -eq 1 ]]; then
    SYNC_ARGS+=(--local-publish)
  fi
  "$PY" -m ai_trading_system.pipeline.sync_supervisor "${SYNC_ARGS[@]}"
  SYNC_RC=$?
  if [[ "$SYNC_RC" -ne 0 ]]; then
    echo "[daily-shadow] pre-pipeline sync supervisor failed with exit=$SYNC_RC — aborting" >&2
    exit "$SYNC_RC"
  fi
  if [[ "$SYNC_ONLY" -eq 1 ]]; then
    echo "[daily-shadow] --sync-only completed cleanly"
    exit 0
  fi
fi

# 4. Full production pipeline + shadow flags. Default --stages, so the
#    orchestrator auto-injects weekly_stage, pattern_lane_scan, scan_router and
#    fundamental_discovery before opportunities around the normal
#    rank/investigator/execute/publish routine.
# Universe expansion runs separately on the maintenance date. This invocation
# only reads its checkpoint; existing-universe prices still pass normal DQ.
UNIVERSE_REFRESH_ENABLED=0 "$PY" -m ai_trading_system.pipeline.orchestrator \
  --run-id "$RUN_ID" --run-date "$RUN_DATE" \
  --fundamental-discovery-mode shadow \
  --opportunity-registry-mode shadow \
  --final-review-mode shadow \
  --daily-review-mode shadow \
  --opportunity-scan-routing-mode shadow \
  --pattern-lane-scan-mode shadow \
  --pattern-lane-scan-workers "$WORKERS" \
  ${PIPELINE_ARGS[@]+"${PIPELINE_ARGS[@]}"}
PIPELINE_RC=$?
echo "[daily-shadow] pipeline exit=$PIPELINE_RC"

# 5. Score the shadow session even if the pipeline failed (best-effort,
#    report-only: no --fail-on-not-counted). A gate error never aborts here.
echo "[daily-shadow] scoring session gate -> $OUT"
"$PY" -m ai_trading_system.interfaces.cli.check_shadow_session_gate \
  --run-id "$RUN_ID" --output-root "$OUT" >/dev/null 2>&1 || true

# 6. Structured final summary (parsed from the verdict, if the gate produced one).
VERDICT="$OUT/session_gate_verdict.json"
PIPE_STATUS=$([[ "$PIPELINE_RC" -eq 0 ]] && echo SUCCESS || echo FAILED)
echo "----------------------------------------------------------------"
echo "Run ID: $RUN_ID"
echo "Pipeline: $PIPE_STATUS"
if [[ -f "$VERDICT" ]]; then
  "$PY" - "$VERDICT" <<'PY'
import json, sys
v = json.load(open(sys.argv[1]))
counted = "COUNTED" if v.get("day_counts") else "NOT COUNTED"
print(f"Shadow session: {counted} (gate {v.get('status')})")
fails = [c["check_id"] for c in v.get("checks", []) if c.get("status") == "FAIL"]
if fails:
    print("Failed gates:")
    for cid in fails:
        print(f"  - {cid}")
PY
  echo "Report: $VERDICT"
else
  echo "Shadow session: NOT SCORED (no gate verdict — pattern_lane_scan likely did not complete)"
  echo "Report: (none)"
fi
echo "----------------------------------------------------------------"

# 6b. Optional non-blocking Daily AI Strategy Advisor (advisory/shadow only).
#     Runs its own post-run gate and records SKIPPED when PIPELINE_RC != 0.
if [[ "${AI_ADVISOR_ENABLED:-0}" == "1" ]]; then
  echo "[daily-shadow] running advisory AI strategy advisor for run_id=$RUN_ID (pipeline_rc=$PIPELINE_RC)"
  "$PY" -m ai_trading_system.domains.strategy_agent.cli \
    --run-id "$RUN_ID" --pipeline-exit-code "$PIPELINE_RC" \
    || echo "[daily-shadow] warning: daily AI advisor failed (non-blocking)" >&2
fi

# 7. Leave a run-specific human review form; never prompt or overwrite notes.
# Review minutes cannot be inferred from pipeline duration or the session gate.
if ! "$PY" - "$OUT" "$RUN_ID" "$RUN_DATE" <<'PY'
import hashlib
import sys
from pathlib import Path

out, run_id, run_date = sys.argv[1:]
key = hashlib.sha256(run_id.encode()).hexdigest()[:16]
path = Path(out) / f"operator_review_{key}.md"
path.parent.mkdir(parents=True, exist_ok=True)
try:
    with path.open("x", encoding="utf-8") as handle:
        handle.write(f"""# M1 operator review

Protocol: m1-operator-baseline-v1
Run ID: {run_id}
Requested pipeline session: {run_date}
Review status: NOT RECORDED

Complete after reviewing the results. Blank means unmeasured, not zero.
Count five completed reviews on distinct market sessions; retries are not extra sessions.
Pipeline SUCCESS and shadow COUNTED do not complete this form.

- Actual review date:
- Verified evidence market session:
- Screens/tools used:
- Active review minutes (exclude interruptions):
- Interruption minutes:
- Unique listings reviewed (exchange + symbol):
- Unchanged alert repeats (same entity/reason/evidence, including duplicate channels):
- Unresolved evidence gaps at end (entity + missing field/source):
- Unique listings requiring further investigation:
- Notes / unresolved questions:

Review sequence: source health and position exceptions → new/changed opportunities
→ continuing watches → entry-review evidence.

Set Review status to COMPLETED only after filling the observations above.
Do not estimate review time from pipeline timestamps. Record any failed/stale
source evidence in notes; do not treat requested session as verified freshness.
""")
    action = "created"
except FileExistsError:
    action = "preserved existing notes"
print(f"Operator baseline: {path.resolve()} ({action})")
print("After your review, fill this form for one of five distinct market sessions.")
PY
then
  echo "[daily-shadow] warning: operator review form unavailable; record your review manually" >&2
fi

# 8. Exit with the PRODUCTION pipeline's code. The shadow gate is advisory and
#    never turns a successful production run into a failure.
exit "$PIPELINE_RC"
