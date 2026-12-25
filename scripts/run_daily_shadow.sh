#!/usr/bin/env bash
# Daily shadow routine: run the production pipeline with the pattern,
# routing, opportunity-registry, and fundamental-discovery shadow flags, then
# verify the shadow session (report-only). One operator command for Day-2+
# operation of the shadow lanes.
#
#   The run has two parts in ONE run id: CORE (prices, features, rank, paper
#   execution, publish) runs first and counts as done on its own; RESEARCH runs
#   afterwards only if core succeeded and can fail or be retried alone.
#
#   Gate is NON-BLOCKING: a shadow day that does not count never fails this
#   script. The CORE pipeline's exit code IS blocking — it is returned
#   verbatim, so your normal routine still surfaces real pipeline failures.
#   A research failure after a successful core does NOT change the exit code;
#   it is printed in the summary and recorded in the registry (the sync
#   supervisor reads it from there).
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
#   STAGE_SET              set by the sync supervisor only: "research" runs just
#                          the research stages of the existing RUN_ID (required)
#                          and exits with the research exit code.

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
STAGE_SET="${STAGE_SET:-all}"
case "$STAGE_SET" in
  all) ;;
  research)
    if [[ -z "${RUN_ID:-}" ]]; then
      echo "[daily-shadow] STAGE_SET=research requires RUN_ID" >&2
      exit 2
    fi
    ;;
  *)
    echo "[daily-shadow] unsupported STAGE_SET=$STAGE_SET (use research or leave unset)" >&2
    exit 2
    ;;
esac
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
#    The owner's PID lives in the lock directory. A lock whose recorded process
#    is gone is stale and is replaced; a lock without a PID file is stale only
#    when older than 12 hours. Replacement is serialised through "$LOCK.reap"
#    so two starters cannot both win.
LOCK="${TMPDIR:-/tmp}/run_daily_shadow.lock"
lock_is_stale() {
  local pid
  if [[ -f "$LOCK/pid" ]]; then
    pid="$(cat "$LOCK/pid" 2>/dev/null)"
    [[ "$pid" =~ ^[0-9]+$ ]] && ! kill -0 "$pid" 2>/dev/null
  else
    [[ -n "$(find "$LOCK" -maxdepth 0 -mmin +720 2>/dev/null)" ]]
  fi
}
acquire_lock() {
  if mkdir "$LOCK" 2>/dev/null; then
    echo "$$" > "$LOCK/pid"
    return 0
  fi
  # A crashed reaper must not block recovery forever.
  if [[ -n "$(find "$LOCK.reap" -maxdepth 0 -mmin +5 2>/dev/null)" ]]; then
    rm -rf "$LOCK.reap"
  fi
  mkdir "$LOCK.reap" 2>/dev/null || return 1
  local rc=1
  if lock_is_stale; then
    echo "[daily-shadow] removing stale lock (owner gone): $LOCK" >&2
    rm -rf "$LOCK"
    if mkdir "$LOCK" 2>/dev/null; then
      echo "$$" > "$LOCK/pid"
      rc=0
    fi
  fi
  rm -rf "$LOCK.reap"
  return "$rc"
}
if ! acquire_lock; then
  echo "[daily-shadow] another run is in progress (lock: $LOCK) — aborting" >&2
  exit 1
fi
release_lock() {
  if [[ "$(cat "$LOCK/pid" 2>/dev/null)" == "$$" ]]; then
    rm -f "$LOCK/pid"
    rmdir "$LOCK" 2>/dev/null || true
  fi
}
trap release_lock EXIT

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

# 4. Production pipeline + shadow flags, in two parts under the same run id.
#    Default --stages, so the orchestrator auto-injects weekly_stage,
#    pattern_lane_scan, scan_router and fundamental_discovery before
#    opportunities around the normal rank/investigator/execute/publish routine.
#    Universe expansion runs separately on the maintenance date. These
#    invocations only read its checkpoint; existing-universe prices still pass
#    normal DQ.
run_pipeline() {
  UNIVERSE_REFRESH_ENABLED=0 "$PY" -m ai_trading_system.pipeline.orchestrator \
    --run-id "$RUN_ID" --run-date "$RUN_DATE" --stage-set "$1" \
    --fundamental-discovery-mode shadow \
    --opportunity-registry-mode shadow \
    --final-review-mode shadow \
    --daily-review-mode shadow \
    --opportunity-scan-routing-mode shadow \
    --pattern-lane-scan-mode shadow \
    --pattern-lane-scan-workers "$WORKERS" \
    ${PIPELINE_ARGS[@]+"${PIPELINE_ARGS[@]}"}
}
CORE_RC=""
RESEARCH_RC=""
if [[ "$STAGE_SET" != "research" ]]; then
  run_pipeline core
  CORE_RC=$?
  echo "[daily-shadow] core exit=$CORE_RC"
fi
if [[ "$STAGE_SET" == "research" || "$CORE_RC" -eq 0 ]]; then
  run_pipeline research
  RESEARCH_RC=$?
  echo "[daily-shadow] research exit=$RESEARCH_RC"
fi
# The advisor needs daily_review, a research output; if core failed use its code.
if [[ -n "$RESEARCH_RC" ]]; then ADVISOR_RC="$RESEARCH_RC"; else ADVISOR_RC="$CORE_RC"; fi

# 5. Score the shadow session even if the pipeline failed (best-effort,
#    report-only: no --fail-on-not-counted). A gate error never aborts here.
echo "[daily-shadow] scoring session gate -> $OUT"
"$PY" -m ai_trading_system.interfaces.cli.check_shadow_session_gate \
  --run-id "$RUN_ID" --output-root "$OUT" >/dev/null 2>&1 || true

# 6. Structured final summary (parsed from the verdict, if the gate produced one).
VERDICT="$OUT/session_gate_verdict.json"
if [[ -z "$CORE_RC" ]]; then CORE_STATUS="not run (research-only invocation)"
elif [[ "$CORE_RC" -eq 0 ]]; then CORE_STATUS=SUCCESS
else CORE_STATUS=FAILED; fi
if [[ -z "$RESEARCH_RC" ]]; then RESEARCH_STATUS="SKIPPED (core failed)"
elif [[ "$RESEARCH_RC" -eq 0 ]]; then RESEARCH_STATUS=SUCCESS
else RESEARCH_STATUS=FAILED; fi
echo "----------------------------------------------------------------"
echo "Run ID: $RUN_ID"
echo "Core: $CORE_STATUS"
echo "Research: $RESEARCH_STATUS"
if [[ -f "$VERDICT" ]]; then
  "$PY" - "$VERDICT" <<'PY'
import json, sys
v = json.load(open(sys.argv[1]))
counted = "COUNTED" if v.get("day_counts") else "NOT COUNTED"
print(f"Shadow session: {counted} (gate {v.get('status')})")
print(f"Registry: core={v.get('core_status')} research={v.get('research_status')}")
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

# 6b. Research-only 06_Pattern_Ranking Google Sheet tab (non-blocking).
#     Runs after research finishes; never changes core or research exit codes.
if [[ "$STAGE_SET" == "research" || "${CORE_RC:-1}" -eq 0 ]]; then
  PATRANK_ARGS=(--run-id "$RUN_ID")
  if [[ "$IS_LOCAL_PUBLISH" -eq 1 ]]; then
    PATRANK_ARGS+=(--local-publish)
  fi
  "$PY" -m ai_trading_system.domains.publish.channels.pattern_ranking \
    "${PATRANK_ARGS[@]}" \
    || echo "[daily-shadow] warning: pattern_ranking publish failed (non-blocking)" >&2
fi

# 6b2. Sector / top-15 industry / universe Google Sheet tabs (non-blocking).
if [[ "$STAGE_SET" == "research" || "${CORE_RC:-1}" -eq 0 ]]; then
  MKTSTRUCT_ARGS=()
  if [[ "$IS_LOCAL_PUBLISH" -eq 1 ]]; then
    MKTSTRUCT_ARGS+=(--local-publish)
  fi
  "$PY" -m ai_trading_system.domains.publish.channels.market_structure \
    ${MKTSTRUCT_ARGS[@]+"${MKTSTRUCT_ARGS[@]}"} \
    || echo "[daily-shadow] warning: market_structure publish failed (non-blocking)" >&2
fi

# 6c. Optional non-blocking Daily AI Strategy Advisor (advisory/shadow only).
#     Runs its own post-run gate and records SKIPPED when ADVISOR_RC != 0.
if [[ "${AI_ADVISOR_ENABLED:-0}" == "1" ]]; then
  echo "[daily-shadow] running advisory AI strategy advisor for run_id=$RUN_ID (pipeline_rc=$ADVISOR_RC)"
  "$PY" -m ai_trading_system.domains.strategy_agent.cli \
    --run-id "$RUN_ID" --pipeline-exit-code "$ADVISOR_RC" \
    || echo "[daily-shadow] warning: daily AI advisor failed (non-blocking)" >&2
fi

# 7. Exit with the CORE code (the research code in research-only mode). The
#    shadow gate is advisory and never turns a successful production run into a
#    failure; a research failure after a successful core is reported above.
if [[ "$STAGE_SET" == "research" ]]; then exit "$RESEARCH_RC"; fi
exit "$CORE_RC"
