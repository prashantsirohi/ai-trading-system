"""Single-agent pipeline orchestrator with stage isolation and governance metadata."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from statistics import median
from typing import Dict, Iterable, List, Optional

from tqdm.auto import tqdm

from ai_trading_system.analytics.dq import DataQualityEngine
from ai_trading_system.analytics.registry import RegistryStore
from ai_trading_system.domains.ingest.service import IngestOrchestrationService
from ai_trading_system.pipeline.contracts import (
    DataQualityCriticalError,
    DataQualityRepairableError,
    PublishStageError,
    StageArtifact,
    StageContext,
    StageResult,
    compute_stage_input_hash,
)
from ai_trading_system.platform.utils.env import load_project_env
from ai_trading_system.platform.telemetry import (
    CacheMode,
    PerformanceCollector,
    PerformanceConfig,
    ReplayMode,
)
from ai_trading_system.platform.logging import logger as logging_module
from ai_trading_system.platform.db.paths import (
    canonicalize_project_root,
    ensure_domain_layout,
    find_latest_pipeline_artifact,
    get_domain_paths,
    resolve_artifact_path,
)
from ai_trading_system.domains.fundamentals.screener_store import default_screener_db_path
from ai_trading_system.pipeline.alerts import AlertManager
from ai_trading_system.pipeline.preflight import PreflightChecker
from ai_trading_system.pipeline.stages import CandidateTrackerStage, CandidatesStage, EventsStage, ExecuteStage, FeaturesStage, FundamentalDiscoveryStage, FundamentalsStage, IngestStage, InsightStage, InvestigatorStage, NarrativeStage, OpportunityStage, PatternLaneScanStage, PerfTrackerStage, PublishStage, RankStage, ScanRouterStage, WeeklyStageCoverageStage
from ai_trading_system.pipeline.stages.opportunities import OpportunityStageError
from ai_trading_system.pipeline.stages.daily_review import DailyReviewStage, DailyReviewStageError
from ai_trading_system.pipeline.stages.fundamental_discovery import FundamentalDiscoveryStageError
from ai_trading_system.pipeline.stages.scan_router import ScanRouterStageError
from ai_trading_system.pipeline.stages.pattern_lane_scan import PatternLaneScanStageError

load_project_env(__file__)

configure_terminal_output = logging_module.configure_terminal_output
log_context = logging_module.log_context
logger = logging_module.logger


FEATURE_SUBSTAGES = [
    "features_technical",
    "features_sector_rs",
    "features_valuation",
    "features_stock_valuation_bands",
    "features_sector_earnings",
    "features_phase1",
    "features_snapshot",
]
FEATURE_SUBSTAGE_LABELS = {
    "features_technical": "technical features",
    "features_sector_rs": "sector relative strength",
    "features_valuation": "valuation features",
    "features_stock_valuation_bands": "stock valuation bands",
    "features_sector_earnings": "sector earnings",
    "features_phase1": "phase1 derived features",
    "features_snapshot": "feature snapshot and DQ",
}
# Core (prices, features, rank, paper execution, publish) finishes first and counts
# as done on its own; research runs afterwards in the same run id and can be retried alone.
CORE_STAGES = ["ingest", "features_technical", "features_sector_rs", "features_phase1", "features_snapshot", "rank", "execute", "publish"]
RESEARCH_STAGES = ["features_valuation", "features_stock_valuation_bands", "features_sector_earnings", "weekly_stage", "pattern_lane_scan", "scan_router", "investigator", "fundamentals", "fundamental_discovery", "opportunities", "candidates", "candidate_tracker", "events", "insight", "narrative", "daily_review", "perf_tracker"]
PIPELINE_ORDER = [*CORE_STAGES, *RESEARCH_STAGES]
# Stages dropped from the default order unless explicitly enabled (e.g. by a flag
# or by a detected input). They remain valid when named in an explicit stage list.
OPTIONAL_STAGES = frozenset({"fundamentals", "fundamental_discovery", "weekly_stage", "pattern_lane_scan", "scan_router", "opportunities", "daily_review"})
DEFAULT_CLI_STAGES = "ingest,features,rank,investigator,fundamentals,candidates,candidate_tracker,events,execute,insight,publish,perf_tracker"


def _performance_enum(enum_type, value, default):
    try:
        return enum_type(str(value or default.value).upper())
    except ValueError:
        return default


_BANNER_WIDTH = 78
DEFAULT_STAGE_DURATION_SECONDS = 60.0
MIN_RUNNING_STAGE_PROGRESS_FRACTION = 0.02
MAX_RUNNING_STAGE_PROGRESS_FRACTION = 0.97


@dataclass(frozen=True)
class StageDurationEstimate:
    """Estimated duration for one stage, in seconds."""

    stage_name: str
    estimated_seconds: float
    sample_count: int
    source: str


@dataclass(frozen=True)
class PipelineDurationEstimate:
    """Time-weighted duration model for a requested pipeline run."""

    stage_estimates: dict[str, StageDurationEstimate]
    total_seconds: float
    confidence: str


def estimate_pipeline_stage_durations(
    registry: RegistryStore,
    stage_names: list[str],
    *,
    history_limit_per_stage: int = 30,
    fallback_seconds: float = DEFAULT_STAGE_DURATION_SECONDS,
) -> PipelineDurationEstimate:
    """Estimate requested stage durations from recent completed stage runs.

    The estimator intentionally uses existing control-plane timestamps only:
    no schema changes, no persisted derived state, and no live DB mutation.
    """

    requested = [str(stage) for stage in stage_names]
    if not requested:
        return PipelineDurationEstimate(stage_estimates={}, total_seconds=0.0, confidence="low")

    durations_by_stage: dict[str, list[float]] = {stage: [] for stage in requested}
    try:
        with registry._reader() as conn:
            for stage_name in requested:
                rows = conn.execute(
                    """
                    SELECT date_diff('millisecond', started_at, ended_at) / 1000.0 AS duration_seconds
                    FROM pipeline_stage_run
                    WHERE stage_name = ?
                      AND status = 'completed'
                      AND started_at IS NOT NULL
                      AND ended_at IS NOT NULL
                      AND ended_at > started_at
                    ORDER BY ended_at DESC NULLS LAST
                    LIMIT ?
                    """,
                    [stage_name, int(history_limit_per_stage)],
                ).fetchall()
                durations_by_stage[stage_name] = [
                    float(row[0])
                    for row in rows
                    if row and row[0] is not None and float(row[0]) > 0
                ]
    except Exception:
        durations_by_stage = {stage: [] for stage in requested}

    stage_estimates: dict[str, StageDurationEstimate] = {}
    missing_count = 0
    for stage_name in requested:
        samples = durations_by_stage.get(stage_name, [])
        if samples:
            estimate_seconds = max(float(median(samples)), 1.0)
            source = "history_median"
        else:
            estimate_seconds = max(float(fallback_seconds), 1.0)
            source = "fallback"
            missing_count += 1
        stage_estimates[stage_name] = StageDurationEstimate(
            stage_name=stage_name,
            estimated_seconds=estimate_seconds,
            sample_count=len(samples),
            source=source,
        )

    confidence = "high" if missing_count == 0 else "low"

    return PipelineDurationEstimate(
        stage_estimates=stage_estimates,
        total_seconds=sum(item.estimated_seconds for item in stage_estimates.values()),
        confidence=confidence,
    )


def _format_duration_compact(seconds: float | int | None) -> str:
    if seconds is None:
        return "unknown"
    remaining = max(int(round(float(seconds))), 0)
    if remaining < 60:
        return f"{remaining}s"
    minutes, secs = divmod(remaining, 60)
    if minutes < 60:
        return f"{minutes}m {secs:02d}s" if secs else f"{minutes}m"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m" if minutes else f"{hours}h"


class TerminalProgressRenderer:
    """Stage/task renderer with an optimizer-style tqdm bar.

    Shows a single outer progress bar (`[i/N] <stage>`) on stderr that
    advances as stages complete. Per-task events (`degraded`/`failed`) and
    stage heartbeats print above the bar via ``tqdm.write`` so the bar
    isn't disrupted.

    When stderr is not a TTY (cron, redirected logs), the bar is disabled
    automatically and lines fall back to plain prints.
    """

    def __init__(self, mode: str = "compact"):
        self.mode = str(mode or "compact").strip().lower()
        self.stage_states: dict[str, str] = {}
        self.task_states: dict[str, str] = {}
        self.degraded: list[str] = []
        self.failed: list[str] = []
        self._bar: Optional[tqdm] = None
        self._stage_order: list[str] = []
        self._current_stage: Optional[str] = None
        self._run_started_at: Optional[float] = None
        self._stage_started_at: Optional[float] = None
        self._is_tty = bool(getattr(sys.stderr, "isatty", lambda: False)())
        self._duration_estimate: Optional[PipelineDurationEstimate] = None
        # Within-stage fractional progress: bar position =
        # completed_estimated_seconds + current_stage_estimated_seconds * fraction.
        # Driven first by task metadata, then by elapsed time.
        self._completed_work_seconds: float = 0.0
        self._current_stage_fraction: float = 0.0

    def _stamp(self) -> str:
        return datetime.now().strftime("%H:%M:%S")

    def _write(self, line: str) -> None:
        """Print a line that coexists with the bar (uses tqdm.write when active)."""
        if self._bar is not None:
            tqdm.write(line, file=sys.stderr)
        else:
            print(line, flush=True)

    def emit_run_header(
        self,
        *,
        run_id: str,
        run_date: str,
        data_domain: str,
        stages: list[str],
        resume_status: str | None = None,
        duration_estimate: PipelineDurationEstimate | None = None,
    ) -> None:
        self._stage_order = list(stages)
        self._run_started_at = time.time()
        self._stage_started_at = None
        self._duration_estimate = duration_estimate
        self._completed_work_seconds = 0.0
        self._current_stage_fraction = 0.0
        if self.mode == "json":
            print(
                json.dumps(
                    {
                        "event": "run_start",
                        "run_id": run_id,
                        "run_date": run_date,
                        "data_domain": data_domain,
                        "stages": stages,
                        "resume_status": resume_status,
                        "progress_mode": "time_weighted" if duration_estimate is not None else "stage_count",
                        "estimated_total_seconds": (
                            round(duration_estimate.total_seconds, 3)
                            if duration_estimate is not None
                            else None
                        ),
                        "eta_confidence": duration_estimate.confidence if duration_estimate is not None else None,
                    },
                    default=str,
                ),
                file=sys.stderr,
                flush=True,
            )
            return
        if self.mode == "verbose":
            return
        sep = "=" * _BANNER_WIDTH
        print(sep, file=sys.stderr, flush=True)
        print(f"  run_id : {run_id}", file=sys.stderr, flush=True)
        print(f"  date   : {run_date}", file=sys.stderr, flush=True)
        print(f"  domain : {data_domain}", file=sys.stderr, flush=True)
        print(f"  resume : {resume_status or 'new_or_explicit'}", file=sys.stderr, flush=True)
        print(f"  stages : {', '.join(stages)}", file=sys.stderr, flush=True)
        if duration_estimate is not None:
            print(
                f"  eta    : {_format_duration_compact(duration_estimate.total_seconds)} estimate "
                f"({duration_estimate.confidence} confidence)",
                file=sys.stderr,
                flush=True,
            )
        print(sep, file=sys.stderr, flush=True)
        total = duration_estimate.total_seconds if duration_estimate is not None else float(len(stages))
        self._bar = tqdm(
            total=max(float(total), 1.0),
            desc="pipeline",
            unit="s" if duration_estimate is not None else "stage",
            dynamic_ncols=True,
            leave=True,
            file=sys.stderr,
            disable=not self._is_tty,
        )

    def _refresh_bar_position(self) -> None:
        """Re-render the progress bar at the current estimated work position."""
        if self._bar is None:
            return
        target = self._completed_work_seconds + self._current_stage_estimate_seconds() * max(
            0.0,
            min(1.0, self._current_stage_fraction),
        )
        # Clamp to total so tqdm doesn't extrapolate past 100%.
        target = min(target, float(self._bar.total or target))
        self._bar.n = target
        self._bar.refresh()

    def _current_stage_estimate_seconds(self) -> float:
        if self._duration_estimate is None or not self._current_stage:
            return 1.0
        estimate = self._duration_estimate.stage_estimates.get(self._current_stage)
        return estimate.estimated_seconds if estimate is not None else DEFAULT_STAGE_DURATION_SECONDS

    def _remaining_estimated_seconds(self) -> float | None:
        if self._duration_estimate is None:
            return None
        current_work = self._completed_work_seconds + self._current_stage_estimate_seconds() * max(
            0.0,
            min(1.0, self._current_stage_fraction),
        )
        return max(self._duration_estimate.total_seconds - current_work, 0.0)

    def _eta_postfix(self, detail: str | None = None) -> str:
        if self._duration_estimate is None:
            return detail or ""
        remaining = _format_duration_compact(self._remaining_estimated_seconds())
        bits = [f"eta={remaining} remaining", f"confidence={self._duration_estimate.confidence}"]
        if detail:
            bits.append(detail)
        return " · ".join(bits)

    def _elapsed_stage_fraction(self) -> float:
        if self._stage_started_at is None:
            return 0.0
        estimate_seconds = self._current_stage_estimate_seconds()
        if estimate_seconds <= 0:
            return 0.0
        elapsed_fraction = (time.time() - self._stage_started_at) / estimate_seconds
        return max(
            MIN_RUNNING_STAGE_PROGRESS_FRACTION,
            min(MAX_RUNNING_STAGE_PROGRESS_FRACTION, elapsed_fraction),
        )

    def _advance(self, *, stage_name: str, status: str) -> None:
        if self._bar is None:
            return
        if self._duration_estimate is None:
            self._completed_work_seconds += 1.0
        else:
            estimate = self._duration_estimate.stage_estimates.get(stage_name)
            self._completed_work_seconds += (
                estimate.estimated_seconds if estimate is not None else DEFAULT_STAGE_DURATION_SECONDS
            )
        self._current_stage_fraction = 0.0
        self._stage_started_at = None
        self._refresh_bar_position()
        self._bar.set_postfix_str(self._eta_postfix(f"{stage_name}={status}"))

    def update_running(self, *, stage_name: str, detail: str) -> None:
        """Update the bar in place while a stage is running (heartbeat hook)."""
        if self._bar is None or self.mode == "verbose":
            return
        if stage_name == self._current_stage:
            self._current_stage_fraction = max(self._current_stage_fraction, self._elapsed_stage_fraction())
            self._refresh_bar_position()
        self._bar.set_description_str(stage_name)
        self._bar.set_postfix_str(self._eta_postfix(detail))

    def emit_stage(self, *, stage_name: str, status: str, detail: str | None = None) -> None:
        if self.mode == "json":
            print(
                json.dumps(
                    {
                        "event": "stage",
                        "stage_name": stage_name,
                        "parent_stage_name": "features" if stage_name in FEATURE_SUBSTAGES else None,
                        "status": status,
                        "detail": detail,
                        "progress_mode": "time_weighted" if self._duration_estimate is not None else "stage_count",
                        "estimated_remaining_seconds": (
                            round(self._remaining_estimated_seconds(), 3)
                            if self._remaining_estimated_seconds() is not None
                            else None
                        ),
                    },
                    default=str,
                ),
                file=sys.stderr,
                flush=True,
            )
            return
        if self.mode == "verbose":
            return
        prior = self.stage_states.get(stage_name)
        self.stage_states[stage_name] = status

        if status == "running":
            self._current_stage = stage_name
            self._stage_started_at = time.time()
            self._current_stage_fraction = 0.0
            if self._bar is not None:
                self._bar.set_description_str(stage_name)
                self._bar.set_postfix_str(self._eta_postfix(detail or "running"))
                self._refresh_bar_position()
            else:
                label = f"{stage_name}" + (f" - {detail}" if detail else "")
                self._write(f"{self._stamp()} | [runn] {label}")
            return

        if status == "done":
            # Avoid double-advancing if a prior status (e.g. skip) already advanced.
            if prior in {"skip", "fail"}:
                return
            self._advance(stage_name=stage_name, status="done")
            if self._bar is None:
                self._write(f"{self._stamp()} | [done] {stage_name}")
            return

        if status == "skip":
            self._advance(stage_name=stage_name, status="skip")
            label = f"{stage_name}" + (f" - {detail}" if detail else "")
            self._write(f"{self._stamp()} | [skip] {label}")
            return

        if status == "fail":
            # Leave the bar position alone; record failure in the postfix.
            if self._bar is not None:
                self._bar.set_postfix_str(f"{stage_name}=FAILED")
            label = f"{stage_name}" + (f" - {detail}" if detail else "")
            self._write(f"{self._stamp()} | [fail] {label}")
            return

        # Fallback: any unrecognized status.
        label = f"{stage_name}" + (f" - {detail}" if detail else "")
        self._write(f"{self._stamp()} | [{status[:4]:<4}] {label}")

    def emit_task(self, payload: dict[str, object]) -> None:
        if self.mode == "json":
            event_payload = dict(payload)
            stage_name = str(event_payload.get("stage_name") or "")
            event_payload.setdefault("parent_stage_name", "features" if stage_name in FEATURE_SUBSTAGES else None)
            if "completed" not in event_payload and "completed_steps" in event_payload:
                event_payload["completed"] = event_payload.get("completed_steps")
            if "total" not in event_payload and "total_steps" in event_payload:
                event_payload["total"] = event_payload.get("total_steps")
            print(json.dumps({"event": "task", **event_payload}, default=str), file=sys.stderr, flush=True)
            return
        if self.mode == "verbose":
            return
        stage_name = str(payload.get("stage_name", ""))
        task_name = str(payload.get("task_name", ""))
        status = str(payload.get("status", "running"))
        detail = str(payload.get("detail") or "").strip()
        key = f"{stage_name}.{task_name}" if stage_name else task_name
        self.task_states[key] = status
        if status in {"failed", "timed_out"}:
            self.failed.append(key)
        elif status == "degraded":
            self.degraded.append(key)
        # Drive within-stage fractional progress from task metadata when the
        # stage publishes total_steps/completed_steps (features does this).
        metadata = payload.get("metadata") or {}
        if isinstance(metadata, dict) and stage_name == self._current_stage:
            total_steps = metadata.get("total_steps")
            completed_steps = metadata.get("completed_steps")
            if isinstance(total_steps, (int, float)) and total_steps and isinstance(completed_steps, (int, float)):
                fraction = max(
                    0.0,
                    min(MAX_RUNNING_STAGE_PROGRESS_FRACTION, float(completed_steps) / float(total_steps)),
                )
                # Never let the fraction regress within a single stage —
                # avoids visual flicker if events arrive out of order.
                if fraction > self._current_stage_fraction:
                    self._current_stage_fraction = fraction
                    self._refresh_bar_position()
        elif stage_name == self._current_stage:
            self._current_stage_fraction = max(self._current_stage_fraction, self._elapsed_stage_fraction())
            self._refresh_bar_position()
        if self._bar is not None and stage_name == self._current_stage and status in {"running", "ok", "success", "completed", "done"}:
            display_detail = detail or status
            if task_name:
                display_detail = f"{task_name}: {display_detail}"
            self._bar.set_description_str(stage_name)
            self._bar.set_postfix_str(self._eta_postfix(display_detail))
        # Only surface task lines that the operator actually needs to see —
        # ok/running for every sub-task would drown the bar.
        if status in {"running", "ok", "success", "completed"}:
            return
        suffix = f" - {detail}" if detail else ""
        self._write(f"{self._stamp()} | [{status[:4]:<4}] {key}{suffix}")

    def emit_final(self, *, run_id: str, status: str, stages: list[dict[str, object]], error: str | None = None) -> None:
        if self._bar is not None:
            self._bar.close()
            self._bar = None
        if self.mode == "verbose":
            return
        elapsed = (
            int(time.time() - self._run_started_at) if self._run_started_at else None
        )
        completed = [stage["stage_name"] for stage in stages if str(stage.get("status")) == "completed"]
        n_done = len(completed)
        n_total = len(self._stage_order) or len(stages)
        summary_bits = [f"run_id={run_id}", f"status={status}", f"stages={n_done}/{n_total}"]
        if self.degraded:
            summary_bits.append(f"degraded={len(set(self.degraded))}")
        if self.failed:
            summary_bits.append(f"failed={len(set(self.failed))}")
        if elapsed is not None:
            summary_bits.append(f"elapsed={elapsed}s")
        print("", flush=True)
        print("  ".join(summary_bits), flush=True)
        if self.degraded:
            print(f"  degraded tasks: {', '.join(sorted(set(self.degraded)))}", flush=True)
        if self.failed:
            print(f"  failed tasks: {', '.join(sorted(set(self.failed)))}", flush=True)
        if error:
            print(f"  error: {error}", flush=True)


class PipelineOrchestrator:
    """Executes the resilient pipeline with retry-safe metadata."""

    def __init__(
        self,
        project_root: Path | str,
        registry: Optional[RegistryStore] = None,
        dq_engine: Optional[DataQualityEngine] = None,
        alert_manager: Optional[AlertManager] = None,
        stages: Optional[Dict[str, object]] = None,
        progress_renderer: Optional[TerminalProgressRenderer] = None,
        allow_control_plane_migrations: bool = False,
    ):
        self.project_root = canonicalize_project_root(project_root)
        self.registry = registry or RegistryStore(
            self.project_root,
            allow_migrations=allow_control_plane_migrations,
        )
        self.dq_engine = dq_engine or DataQualityEngine(self.registry)
        self.alert_manager = alert_manager or AlertManager(self.registry)
        self.preflight_checker = PreflightChecker(self.project_root)
        default_stages = {
            "ingest": IngestStage(),
            "features": FeaturesStage(),
            "features_technical": FeaturesStage(),
            "features_sector_rs": FeaturesStage(),
            "features_valuation": FeaturesStage(),
            "features_stock_valuation_bands": FeaturesStage(),
            "features_sector_earnings": FeaturesStage(),
            "features_phase1": FeaturesStage(),
            "features_snapshot": FeaturesStage(),
            "rank": RankStage(),
            "weekly_stage": WeeklyStageCoverageStage(),
            "pattern_lane_scan": PatternLaneScanStage(),
            "scan_router": ScanRouterStage(),
            "investigator": InvestigatorStage(),
            "fundamentals": FundamentalsStage(),
            "fundamental_discovery": FundamentalDiscoveryStage(),
            "opportunities": OpportunityStage(),
            "candidates": CandidatesStage(),
            "candidate_tracker": CandidateTrackerStage(),
            "events": EventsStage(),
            "execute": ExecuteStage(),
            "insight": InsightStage(),
            "narrative": NarrativeStage(),
            "publish": PublishStage(),
            "daily_review": DailyReviewStage(),
            "perf_tracker": PerfTrackerStage(),
        }
        if stages:
            if "features" in stages:
                feature_stage = stages["features"]
                for substage in FEATURE_SUBSTAGES:
                    default_stages[substage] = stages.get(substage, feature_stage)
            default_stages.update(stages)
        self.stages = default_stages
        self.progress_renderer = progress_renderer
        self._stage_hints = {
            "ingest": "fetching OHLCV and validating source data",
            "features": "computing technical features and writing feature store",
            "features_technical": "features 1/7: technical features",
            "features_sector_rs": "features 2/7: sector relative strength",
            "features_valuation": "features 3/7: valuation features",
            "features_stock_valuation_bands": "features 4/7: stock valuation bands",
            "features_sector_earnings": "features 5/7: sector earnings leadership",
            "features_phase1": "features 6/7: phase1 derived features",
            "features_snapshot": "features 7/7: snapshot and feature DQ",
            "rank": "scoring symbols and building ranked outputs",
            "weekly_stage": "classifying full-universe weekly structure",
            "pattern_lane_scan": "running shadow-only lane-aware pattern scan (non-actionable)",
            "scan_router": "routing rank, stage and position monitoring coverage",
            "investigator": "investigating daily gainers and ageing active watchlist",
            "opportunities": "reconciling canonical candidate episodes in shadow mode",
            "fundamentals": "enriching ranked candidates with Screener fundamentals",
            "fundamental_discovery": "classifying cached fundamental theses and projecting daily opportunity context",
            "candidates": "selecting deterministic final candidates from rank and enrichment",
            "candidate_tracker": "updating live candidate lifecycle status",
            "events": "enriching ranked signals with corporate-action context",
            "execute": "evaluating execution actions",
            "insight": "building event-aware market insight",
            "narrative": "synthesizing the LLM market report from the insight packet",
            "publish": "publishing reports and channel payloads",
            "daily_review": "consolidating all lanes into the shadow daily review",
            "perf_tracker": "appending rank cohort + forward returns to research DB",
        }

    def _read_json_artifact(self, artifact_uri: str) -> Dict[str, object]:
        try:
            return json.loads(Path(artifact_uri).read_text(encoding="utf-8"))
        except Exception:
            return {}

    def _ingest_fingerprint_from_summary(self, summary: Dict[str, object]) -> str:
        fingerprint = str(summary.get("downstream_input_fingerprint") or "").strip()
        if fingerprint:
            return fingerprint
        return IngestOrchestrationService.build_downstream_input_fingerprint(summary)

    def _plan_downstream_stage_skips(
        self,
        *,
        run_id: str,
        stage_names: list[str],
        ingest_metadata: Dict[str, object],
    ) -> Dict[str, object] | None:
        # Ingest does not fingerprint all feature/rank/configuration inputs.
        # Recompute requested stages in a new run; same-run resume stays intact.
        return None

    def _record_skipped_stage(
        self,
        *,
        run_id: str,
        stage_name: str,
        detail: str,
        metadata: Optional[Dict[str, object]] = None,
    ) -> None:
        attempt_number = self.registry.next_stage_attempt(run_id, stage_name)
        parent_stage = "features" if stage_name in FEATURE_SUBSTAGES else None
        stage_run_id = self.registry.start_stage(
            run_id,
            stage_name,
            attempt_number,
            parent_stage_name=parent_stage,
            resumable_key=stage_name,
            resume_policy="stage",
        )
        self.registry.finish_stage(stage_run_id, status="skipped", metadata=metadata or {}, checkpoint=metadata or {})
        if self.progress_renderer is not None:
            self.progress_renderer.emit_stage(stage_name=stage_name, status="skip", detail=detail)

    def _alias_feature_snapshot_artifact(self, artifacts: Dict[str, Dict[str, StageArtifact]]) -> None:
        snapshot = artifacts.get("features_snapshot", {}).get("feature_snapshot")
        if snapshot is not None:
            artifacts.setdefault("features", {})["feature_snapshot"] = snapshot

    def _start_stage_heartbeat(
        self,
        *,
        stage_run_id: str,
        stage_name: str,
        attempt_number: int,
        interval_seconds: int = 30,
    ) -> tuple[threading.Event, threading.Thread] | None:
        if self.progress_renderer is None:
            return None
        if getattr(self.progress_renderer, "mode", "compact") == "verbose":
            return None
        interval_seconds = max(15, int(interval_seconds))
        stop_event = threading.Event()
        start_ts = time.time()
        hint = self._stage_hints.get(stage_name, "processing")

        def _heartbeat() -> None:
            while not stop_event.wait(interval_seconds):
                elapsed = int(time.time() - start_ts)
                attempt_prefix = "" if attempt_number == 1 else f"attempt {attempt_number} · "
                detail = f"{attempt_prefix}{hint} · elapsed {elapsed}s"
                try:
                    self.registry.heartbeat_stage(
                        stage_run_id,
                        checkpoint={
                            "stage_name": stage_name,
                            "attempt_number": attempt_number,
                            "elapsed_seconds": elapsed,
                            "detail": detail,
                        },
                    )
                except Exception:
                    pass
                update_running = getattr(self.progress_renderer, "update_running", None)
                if callable(update_running):
                    update_running(stage_name=stage_name, detail=detail)
                else:
                    self.progress_renderer.emit_stage(
                        stage_name=stage_name,
                        status="running",
                        detail=detail,
                    )

        worker = threading.Thread(target=_heartbeat, name=f"stage-heartbeat-{stage_name}", daemon=True)
        worker.start()
        return stop_event, worker

    def run_pipeline(
        self,
        run_id: Optional[str] = None,
        stage_names: Optional[Iterable[str]] = None,
        run_date: Optional[str] = None,
        trigger: str = "manual",
        params: Optional[Dict] = None,
        stage_set: str = "all",
        partial_run: bool = False,
    ) -> Dict:
        """Run the requested stages; ``stage_set`` runs only core or research stages.

        ``partial_run`` marks an explicit stage list, which never expects research.
        """
        params = params or {}
        stage_names = self._normalize_stage_names(
            stage_names,
            enable_fundamentals=bool(params.get("enable_fundamentals", False)),
            fundamental_scores_path=params.get("fundamental_scores_path"),
            enable_candidate_tracker=bool(params.get("enable_candidate_tracker", True)),
            opportunity_registry_mode=str(params.get("opportunity_registry_mode", "off")),
            opportunity_scan_routing_mode=str(params.get("opportunity_scan_routing_mode", "off")),
            pattern_lane_scan_mode=str(params.get("pattern_lane_scan_mode", "off")),
            fundamental_discovery_mode=str(params.get("fundamental_discovery_mode", "off")),
            daily_review_mode=str(params.get("daily_review_mode", "off")),
        )
        expected_core_stages = [stage for stage in stage_names if stage in CORE_STAGES]
        expected_research_stages = (
            [] if partial_run else [stage for stage in stage_names if stage in RESEARCH_STAGES]
        )
        if stage_set != "all":
            wanted = CORE_STAGES if stage_set == "core" else RESEARCH_STAGES
            stage_names = [stage for stage in stage_names if stage in wanted]
        data_domain = params.get("data_domain", "operational")
        run_date = run_date or date.today().isoformat()
        resumed_run_id = None
        if run_id is None and not bool(params.get("new_run", False)):
            resumed_run_id = self.registry.find_latest_resumable_run(
                run_date=run_date,
                data_domain=str(data_domain),
                canary=bool(params.get("canary", False)),
            )
            if resumed_run_id:
                interrupted = self.registry.mark_stale_running_attempts_interrupted(resumed_run_id)
                logger.info(
                    "Auto-resuming pipeline run_id=%s interrupted_attempts=%s",
                    resumed_run_id,
                    interrupted,
                )
                run_id = resumed_run_id
        run_id = run_id or self._build_run_id(run_date)
        domain_paths = ensure_domain_layout(project_root=self.project_root, data_domain=data_domain)
        performance = PerformanceCollector(
            run_id=run_id,
            as_of=run_date,
            config=PerformanceConfig.from_mapping(params),
            cache_mode=_performance_enum(CacheMode, params.get("performance_cache_mode"), CacheMode.UNKNOWN),
            replay_mode=_performance_enum(ReplayMode, params.get("performance_replay_mode"), ReplayMode.FIRST_RUN),
        )
        performance_started_ns = time.perf_counter_ns()
        new_run = not self.registry.run_exists(run_id)

        if new_run:
            if stage_set == "research":
                raise ValueError("Cannot run research on a new run: core has not run")
            self.registry.create_run(
                run_id=run_id,
                pipeline_name="daily_pipeline",
                run_date=run_date,
                trigger=trigger,
                metadata={
                    "requested_stages": list(stage_names),
                    "expected_core_stages": expected_core_stages,
                    "expected_research_stages": expected_research_stages,
                    "params": params,
                    "orchestrator_pid": os.getpid(),
                },
            )
            run_status = "running"
        else:
            run_record = self.registry.get_run(run_id)
            run_metadata = run_record.get("metadata", {}) if run_record else {}
            # A run whose core already finished keeps its status while only the
            # remaining (research) stages run; a resume never narrows the expected sets.
            core_done = self.registry.session_stage_status(run_id)["core"] == "completed"
            if stage_set == "research" and not core_done:
                raise ValueError(f"Cannot run research for {run_id}: core is not complete")
            run_status = str(run_record["status"]) if core_done and not params.get("force_rerun") else "running"
            if "expected_research_stages" not in run_metadata:
                run_metadata["expected_core_stages"] = expected_core_stages
                run_metadata["expected_research_stages"] = expected_research_stages
            run_metadata["orchestrator_pid"] = os.getpid()
            run_metadata["requested_stages"] = list(stage_names)
            run_metadata["params"] = params
            self.registry.update_run(run_id, status=run_status, metadata=run_metadata)
            self.registry.append_run_metadata_event(
                run_id,
                {
                    "event_type": "auto_resume_requested" if resumed_run_id else "retry_requested",
                    "requested_at": datetime.now(timezone.utc).isoformat(),
                    "requested_stages": list(stage_names),
                    "trigger": trigger,
                    "params": params,
                },
            )
        with log_context(run_id=run_id):
            duration_estimate = estimate_pipeline_stage_durations(self.registry, list(stage_names))
            if self.progress_renderer is not None:
                self.progress_renderer.emit_run_header(
                    run_id=run_id,
                    run_date=run_date,
                    data_domain=str(data_domain),
                    stages=list(stage_names),
                    resume_status=("auto_resume" if resumed_run_id else "new_or_explicit"),
                    duration_estimate=duration_estimate,
                )
            if params.get("preflight", True):
                preflight = self.preflight_checker.run(stage_names, params)
                run_metadata = self.registry.get_run(run_id).get("metadata", {})
                run_metadata["preflight"] = preflight
                self.registry.update_run(run_id, status=run_status, metadata=run_metadata)
                if preflight["status"] != "passed":
                    message = f"Preflight failed: {preflight['blocking_failures']}"
                    self.alert_manager.emit(
                        run_id=run_id,
                        alert_type="preflight_failed",
                        severity="critical",
                        message=message,
                    )
                    self.registry.update_run(
                        run_id,
                        status="failed",
                        current_stage=stage_names[0] if stage_names else None,
                        error_class="PreflightFailed",
                        error_message=message,
                        finished=True,
                    )
                    raise RuntimeError(message)

            final_status = run_status
            core_finalized = run_status != "running"
            research_failure: dict[str, str] | None = None
            research_ran = False
            planned_stage_skips: dict[str, dict[str, object]] = {}

            for index, stage_name in enumerate(stage_names):
                if (
                    stage_name in RESEARCH_STAGES
                    and not core_finalized
                    and not any(name in CORE_STAGES for name in stage_names[index:])
                ):
                    final_status = self._finalize_core(run_id)
                    core_finalized = True
                stage_runs = self.registry.get_stage_runs(run_id)
                latest_attempt = None
                for run in reversed(stage_runs):
                    if run["stage_name"] == stage_name:
                        latest_attempt = run
                        break
                if latest_attempt and latest_attempt.get("status") in {"completed", "skipped"}:
                    if not bool(params.get("force_rerun", False)):
                        if self.progress_renderer is not None:
                            self.progress_renderer.emit_stage(
                                stage_name=stage_name,
                                status="skip",
                                detail="already completed",
                            )
                        continue
                    logger.info(
                        "run_id=%s stage=%s force_rerun=true (creating new attempt despite prior completion)",
                        run_id,
                        stage_name,
                    )

                skip_plan = planned_stage_skips.get(stage_name)
                if skip_plan is not None:
                    self._record_skipped_stage(
                        run_id=run_id,
                        stage_name=stage_name,
                        detail=str(skip_plan.get("detail", "skipped")),
                        metadata=skip_plan,
                    )
                    continue

                artifacts = self.registry.get_artifact_map(run_id)
                self._alias_feature_snapshot_artifact(artifacts)
                if stage_name in {
                    "scan_router", "pattern_lane_scan", "investigator", "opportunities",
                    "events", "execute", "insight", "publish", "fundamentals", "candidates", "fundamental_discovery",
                }:
                    self._attach_latest_rank_artifacts(artifacts, run_id=run_id, as_of=run_date)
                    self._alias_feature_snapshot_artifact(artifacts)

                input_hash = compute_stage_input_hash(
                    stage_name=stage_name,
                    run_date=run_date,
                    params=params,
                    artifacts=artifacts,
                )
                self.registry.update_run(run_id, status=final_status, current_stage=stage_name)
                research_ran = research_ran or stage_name in RESEARCH_STAGES
                attempt_number = self.registry.next_stage_attempt(run_id, stage_name)
                parent_stage = "features" if stage_name in FEATURE_SUBSTAGES else None
                stage_run_id = self.registry.start_stage(
                    run_id,
                    stage_name,
                    attempt_number,
                    parent_stage_name=parent_stage,
                    resumable_key=stage_name,
                    resume_policy="stage",
                    checkpoint={"stage_name": stage_name, "attempt_number": attempt_number},
                )
                if self.progress_renderer is not None:
                    initial_detail = self._stage_hints.get(stage_name, "starting")
                    if attempt_number != 1:
                        initial_detail = f"attempt {attempt_number} · resume/rerun · {initial_detail}"
                    self.progress_renderer.emit_stage(
                        stage_name=stage_name,
                        status="running",
                        detail=initial_detail,
                    )
                context = StageContext(
                    project_root=self.project_root,
                    db_path=domain_paths.ohlcv_db_path,
                    run_id=run_id,
                    run_date=run_date,
                    stage_name=stage_name,
                    attempt_number=attempt_number,
                    registry=self.registry,
                    params=params,
                    artifacts=artifacts,
                    task_reporter=(
                        self.progress_renderer.emit_task if self.progress_renderer is not None else None
                    ),
                    performance=performance,
                )

                with log_context(run_id=run_id, stage_name=stage_name, attempt_number=attempt_number):
                    try:
                        stage = self.stages[stage_name]
                        heartbeat = self._start_stage_heartbeat(
                            stage_run_id=stage_run_id,
                            stage_name=stage_name,
                            attempt_number=attempt_number,
                            interval_seconds=int(params.get("terminal_heartbeat_seconds", 30) or 30),
                        )
                        try:
                            with performance.timer(
                                stage_name=stage_name,
                                operation_name=f"{stage_name}.total",
                            ) as performance_span:
                                result: StageResult = stage.run(context)
                                performance_span.rows_out = sum(
                                    artifact.row_count or 0 for artifact in result.artifacts
                                )
                        finally:
                            if heartbeat is not None:
                                stop_event, worker = heartbeat
                                stop_event.set()
                                worker.join(timeout=0.2)
                        context.artifacts.setdefault(stage_name, {})
                        for artifact in result.artifacts:
                            self.registry.record_artifact(run_id, stage_name, attempt_number, artifact)
                            context.artifacts[stage_name][artifact.artifact_type] = artifact
                            performance.record_artifact(artifact)
                            if stage_name == "features_snapshot" and artifact.artifact_type == "feature_snapshot":
                                context.artifacts.setdefault("features", {})["feature_snapshot"] = artifact

                        if stage_name in {"ingest", "rank"}:
                            self.dq_engine.evaluate(context, result)
                        if stage_name == "features_snapshot":
                            dq_context = StageContext(
                                project_root=context.project_root,
                                db_path=context.db_path,
                                run_id=context.run_id,
                                run_date=context.run_date,
                                stage_name="features",
                                attempt_number=context.attempt_number,
                                registry=context.registry,
                                params=context.params,
                                artifacts=context.artifacts,
                                task_reporter=context.task_reporter,
                                performance=performance,
                            )
                            self.dq_engine.evaluate(dq_context, result)

                        self.registry.mark_attempt_artifacts_dq_passed(
                            run_id,
                            stage_name,
                            attempt_number,
                        )

                        if stage_name == "ingest":
                            skip_plan = self._plan_downstream_stage_skips(
                                run_id=run_id,
                                stage_names=list(stage_names),
                                ingest_metadata=result.metadata,
                            )
                            if skip_plan is not None:
                                skip_metadata = {
                                    "source_stage": "ingest",
                                    "reason_code": skip_plan["reason_code"],
                                    "detail": skip_plan["detail"],
                                    "fingerprint": skip_plan.get("fingerprint"),
                                    "planned_stages": list(skip_plan.get("stages", [])),
                                }
                                if skip_plan.get("previous_ingest_summary_uri"):
                                    skip_metadata["previous_ingest_summary_uri"] = skip_plan["previous_ingest_summary_uri"]
                                run_metadata = self.registry.get_run(run_id).get("metadata", {})
                                run_metadata["downstream_stage_skip"] = skip_metadata
                                self.registry.update_run(run_id, status=final_status, metadata=run_metadata)
                                for downstream_stage in skip_plan["stages"]:
                                    planned_stage_skips[downstream_stage] = {
                                        "source_stage": "ingest",
                                        "reason_code": skip_plan["reason_code"],
                                        "detail": str(skip_plan["detail"]),
                                        "fingerprint": skip_plan.get("fingerprint"),
                                    }

                        if stage_name == "rank":
                            disagreement = (
                                result.metadata.get("market_regime_disagreement")
                                if result.metadata
                                else None
                            )
                            if (
                                isinstance(disagreement, dict)
                                and disagreement.get("dangerous")
                            ):
                                # Raw breadth collapsed to risk_off while the
                                # 3-day-confirmed regime still says bull/strong_bull.
                                # Operator should consider tightening stops and
                                # not opening fresh aggressive entries.
                                self.alert_manager.emit(
                                    run_id=run_id,
                                    alert_type="regime_warning",
                                    severity="warning",
                                    stage_name="rank",
                                    message=(
                                        f"raw regime collapsed to risk_off while "
                                        f"confirmed regime remains "
                                        f"{disagreement.get('confirmed', 'unknown')}. "
                                        f"Consider tightening stops and blocking "
                                        f"fresh aggressive entries until confirmation."
                                    ),
                                )

                        completed_metadata = dict(result.metadata or {})
                        completed_metadata["functional_status"] = str(completed_metadata.get("status") or "completed")
                        completed_metadata["performance_status"] = performance.stage_status(stage_name).value
                        completed_metadata["input_hash"] = input_hash
                        self.registry.finish_stage(
                            stage_run_id,
                            status="completed",
                            metadata=completed_metadata,
                            checkpoint=completed_metadata,
                        )
                        if self.progress_renderer is not None:
                            self.progress_renderer.emit_stage(stage_name=stage_name, status="done")
                    except PublishStageError as exc:
                        final_status = "completed_with_publish_errors"
                        core_finalized = True
                        self.alert_manager.emit(
                            run_id=run_id,
                            alert_type="publish_degraded",
                            severity="high",
                            stage_name=stage_name,
                            message=str(exc),
                        )
                        self.registry.finish_stage(
                            stage_run_id,
                            status="failed",
                            error_class=exc.__class__.__name__,
                            error_message=str(exc),
                        )
                        self.registry.update_run(
                            run_id,
                            status=final_status,
                            current_stage=stage_name,
                            error_class=exc.__class__.__name__,
                            error_message=str(exc),
                            finished=True,
                        )
                        if self.progress_renderer is not None:
                            self.progress_renderer.emit_stage(
                                stage_name=stage_name,
                                status="fail",
                                detail=str(exc),
                            )
                        break
                    except (OpportunityStageError, ScanRouterStageError, PatternLaneScanStageError, FundamentalDiscoveryStageError, DailyReviewStageError) as exc:
                        research_failure = research_failure or {"stage": stage_name, "error": str(exc)}
                        self.alert_manager.emit(
                            run_id=run_id,
                            alert_type="opportunity_shadow_degraded",
                            severity="warning",
                            stage_name=stage_name,
                            message=str(exc),
                        )
                        self.registry.finish_stage(
                            stage_run_id,
                            status="failed",
                            error_class=exc.__class__.__name__,
                            error_message=str(exc),
                            metadata={"non_blocking": True, "mode": (
                                str(params.get("fundamental_discovery_mode", "off"))
                                if stage_name == "fundamental_discovery" else "shadow")},
                        )
                        if self.progress_renderer is not None:
                            self.progress_renderer.emit_stage(
                                stage_name=stage_name,
                                status="fail",
                                detail=f"non-blocking shadow failure: {exc}",
                            )
                        continue
                    except Exception as exc:
                        in_research = stage_name in RESEARCH_STAGES
                        if not in_research:
                            final_status = "failed"
                        is_dq_exc = exc.__class__.__name__ in (
                            "DataQualityCriticalError", "DataQualityRepairableError",
                        )
                        severity = "critical" if is_dq_exc else "high"
                        alert_type = "critical_dq_failure" if is_dq_exc else "pipeline_failure"
                        self.alert_manager.emit(
                            run_id=run_id,
                            alert_type=alert_type,
                            severity=severity,
                            stage_name=stage_name,
                            message=str(exc),
                        )
                        self.registry.finish_stage(
                            stage_run_id,
                            status="failed",
                            error_class=exc.__class__.__name__,
                            error_message=str(exc),
                        )
                        if in_research:
                            # Research failures never change the run status.
                            self._record_research_status(
                                run_id, {"stage": stage_name, "error": str(exc)}
                            )
                        else:
                            self.registry.update_run(
                                run_id,
                                status=final_status,
                                current_stage=stage_name,
                                error_class=exc.__class__.__name__,
                                error_message=str(exc),
                                finished=True,
                            )
                        if self.progress_renderer is not None:
                            self.progress_renderer.emit_stage(
                                stage_name=stage_name,
                                status="fail",
                                detail=str(exc),
                            )
                        raise

            performance.record_duration(
                stage_name="pipeline",
                operation_name="pipeline.total",
                duration_ms=(time.perf_counter_ns() - performance_started_ns) / 1_000_000.0,
            )
            performance_output = domain_paths.pipeline_runs_dir / run_id / "performance" / "attempt_1"
            try:
                performance_artifacts = performance.write_artifacts(performance_output)
                for artifact in performance_artifacts:
                    self.registry.record_artifact(run_id, "performance", 1, artifact)
                self.registry.mark_attempt_artifacts_dq_passed(run_id, "performance", 1)
            except Exception as exc:
                logger.warning("performance artifact persistence failed without blocking run: %s", exc)

            if performance.config.fail_pipeline and performance.summary()["performance_status"] == "FAIL":
                final_status = "failed"
                self.registry.update_run(
                    run_id, status=final_status, current_stage="performance",
                    error_class="PerformanceThresholdFailure",
                    error_message="Phase 3C-4 performance threshold failed with explicit blocking enabled",
                    finished=True,
                )

            if final_status == "running":
                final_status = self._finalize_core(run_id)
            research_status = None
            if research_ran:
                research_status = self._record_research_status(run_id, research_failure)

        return {
            "run_id": run_id,
            "status": final_status,
            "research_status": research_status,
            "stages": self.registry.get_stage_runs(run_id),
            "run": self.registry.get_run(run_id),
        }

    def _finalize_core(self, run_id: str) -> str:
        """Mark the run completed once core is done, before any research stage starts."""
        status = "completed"
        # If any DQ rule was relaxed this run, surface it in the run status
        # so dashboards/alerts distinguish a clean run from a degraded one.
        if self._run_had_dq_relaxations(run_id):
            status = "completed_with_dq_relaxations"
            self.alert_manager.emit(
                run_id=run_id,
                alert_type="dq_relaxed",
                severity="high",
                stage_name="ingest",
                message="One or more critical DQ rules were relaxed (dq_mode=relaxed). "
                        "See dq_result.relaxed_from for details.",
            )
        self.registry.update_run(
            run_id,
            status=status,
            error_class="",
            error_message="",
            finished=True,
        )
        return status

    def _record_research_status(self, run_id: str, failure: dict[str, str] | None) -> str:
        """Store the research outcome in run metadata; the run status is untouched."""
        run = self.registry.get_run(run_id)
        outcome = self.registry.session_stage_status(run_id)["research"]
        if failure:
            outcome = "failed"
        metadata = run.get("metadata") or {}
        metadata["research_status"] = {
            "status": outcome,
            **(failure or {}),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        self.registry.update_run(run_id, status=run["status"], metadata=metadata)
        return outcome

    def _normalize_stage_names(
        self,
        stage_names: Optional[Iterable[str]],
        *,
        enable_fundamentals: bool = False,
        fundamental_scores_path: object | None = None,
        enable_candidate_tracker: bool = True,
        opportunity_registry_mode: str = "off",
        opportunity_scan_routing_mode: str = "off",
        pattern_lane_scan_mode: str = "off",
        fundamental_discovery_mode: str = "off",
        daily_review_mode: str = "off",
    ) -> List[str]:
        def _expand_features(stages: Iterable[str]) -> list[str]:
            expanded: list[str] = []
            for stage in stages:
                if stage == "features":
                    expanded.extend(FEATURE_SUBSTAGES)
                else:
                    expanded.append(stage)
            return expanded

        if stage_names is None:
            fundamentals_enabled = bool(enable_fundamentals) or self._fundamental_scores_available(
                fundamental_scores_path
            )
            return [
                stage
                for stage in PIPELINE_ORDER
                if stage not in OPTIONAL_STAGES
                or (
                    stage == "fundamentals"
                    and (fundamentals_enabled or str(fundamental_discovery_mode).lower() in {"compare", "shadow"})
                )
                or (stage == "opportunities" and str(opportunity_registry_mode).lower() == "shadow")
                or (stage == "daily_review" and str(daily_review_mode).lower() == "shadow")
                or (stage == "fundamental_discovery" and str(fundamental_discovery_mode).lower() in {"compare", "shadow"})
                or (stage in {"weekly_stage", "scan_router"} and str(opportunity_scan_routing_mode).lower() in {"compare", "shadow"})
                # R1a shadow mode needs the current week's governed weekly-stage
                # rows, so enabling it also schedules weekly_stage.
                or (stage in {"weekly_stage", "pattern_lane_scan"} and str(pattern_lane_scan_mode).lower() == "shadow")
                if stage != "candidate_tracker" or bool(enable_candidate_tracker)
            ]
        requested = _expand_features(stage_names)
        invalid = [stage for stage in requested if stage not in PIPELINE_ORDER]
        if invalid:
            raise ValueError(f"Unknown stages requested: {invalid}")
        return requested

    def _fundamental_scores_available(self, fundamental_scores_path: object | None = None) -> bool:
        configured = Path(str(fundamental_scores_path or get_domain_paths(self.project_root).fundamentals_dir / "fundamental_scores_latest.csv"))
        if not configured.is_absolute():
            configured = self.project_root / configured
        if configured.exists() and configured.is_file():
            return True
        sqlite_path = default_screener_db_path(self.project_root)
        return sqlite_path.exists() and sqlite_path.is_file()

    def _build_run_id(self, run_date: str) -> str:
        return f"pipeline-{run_date}-{uuid.uuid4().hex[:8]}"

    def _run_had_dq_relaxations(self, run_id: str) -> bool:
        """Return True if any dq_result row for this run has relaxed_from set."""
        try:
            with self.registry._reader() as conn:  # noqa: SLF001 — internal access acceptable here
                row = conn.execute(
                    """
                    SELECT COUNT(*) FROM dq_result
                    WHERE run_id = ? AND relaxed_from IS NOT NULL AND relaxed_from <> ''
                    """,
                    [run_id],
                ).fetchone()
                return bool(row and int(row[0] or 0) > 0)
        except Exception:
            return False

    def _attach_latest_rank_artifacts(self, artifacts: Dict[str, Dict[str, StageArtifact]], *, run_id: str, as_of: str) -> None:
        """Reuse one completed, promoted, date-bounded rank attempt as a unit."""
        if artifacts.get("rank"):
            return
        latest = self.registry.get_latest_artifact(
            stage_name="rank", artifact_type="ranked_signals", exclude_run_id=run_id,
            run_status="completed", as_of=as_of)
        if not latest:
            return
        anchor = latest[0]
        source = self.registry.get_artifact_map(anchor.metadata["source_run_id"]).get("rank", {})
        bundle = {name: artifact for name, artifact in source.items()
                  if artifact.attempt_number == anchor.attempt_number}
        from ai_trading_system.pipeline.contracts import compute_file_hash
        for artifact in bundle.values():
            path = Path(artifact.uri)
            if not path.is_file() or not artifact.content_hash or compute_file_hash(path) != artifact.content_hash:
                raise ValueError("Cannot reuse missing or changed promoted rank artifact")
        artifacts["rank"] = bundle


def _extract_quarantined_dates(message: str) -> list[str]:
    """Parse quarantined trade dates from an ingest DQ failure message."""

    return sorted(set(re.findall(r"\b\d{4}-\d{2}-\d{2}\b", str(message or ""))))


def _is_auto_repairable_quarantine_failure(message: str) -> bool:
    text = str(message or "")
    return any(
        token in text
        for token in (
            "ingest_unresolved_dates_present",
            "ingest_latest_trade_date_quarantine_clear",
            "features_trust_quarantine_clear",
        )
    )


def _run_auto_quarantine_repair(
    *,
    project_root: Path,
    run_id: str,
    error_message: str,
    data_domain: str,
) -> dict[str, object] | None:
    """Repair quarantined trade dates and persist the repair report."""

    quarantined_dates = _extract_quarantined_dates(error_message)
    if not quarantined_dates:
        return None

    from ai_trading_system.domains.ingest import reset_reingest_validate

    from_date = quarantined_dates[0]
    to_date = quarantined_dates[-1]
    logger.warning(
        "run_id=%s auto-repairing quarantined OHLC window from %s to %s before retry",
        run_id,
        from_date,
        to_date,
    )
    repair_report = reset_reingest_validate.run_reset_reingest_validate(
        project_root=project_root,
        from_date=from_date,
        to_date=to_date,
        exchange="NSE",
        apply=True,
        data_domain=data_domain,
        validation_source="bhavcopy",
    )
    report_dir = Path(str(repair_report["report_dir"]))
    report_path = report_dir / "reset_reingest_report.json"
    report_path.write_text(json.dumps(repair_report, indent=2, default=str), encoding="utf-8")
    logger.warning(
        "run_id=%s auto-repair completed status=%s report=%s",
        run_id,
        repair_report.get("status"),
        report_path,
    )
    return repair_report


def _safe_stage_runs(orchestrator: object, run_id: str) -> list[dict[str, object]]:
    registry = getattr(orchestrator, "registry", None)
    if registry is None or not hasattr(registry, "get_stage_runs"):
        return []
    try:
        return list(registry.get_stage_runs(run_id))
    except Exception:
        return []


def _resolve_latest_publishable_run_id(project_root: Path, *, limit: int = 50) -> str | None:
    control_plane_db = get_domain_paths(project_root).root_dir / "control_plane.duckdb"
    if not control_plane_db.exists():
        disk_candidate = find_latest_pipeline_artifact(
            project_root=project_root,
            data_domain="operational",
            stage_name="rank",
            filename="ranked_signals.csv",
            limit=max(int(limit), 200),
        )
        return disk_candidate[0] if disk_candidate is not None else None
    import duckdb

    conn = duckdb.connect(str(control_plane_db), read_only=True)
    try:
        rows = conn.execute(
            """
            SELECT r.run_id, a.uri
            FROM pipeline_run r
            JOIN pipeline_artifact a
              ON a.run_id = r.run_id
             AND a.stage_name = 'rank'
             AND a.artifact_type = 'ranked_signals'
            JOIN pipeline_stage_run s
              ON s.run_id = a.run_id
             AND s.stage_name = a.stage_name
             AND s.attempt_number = a.attempt_number
             AND s.status = 'completed'
            ORDER BY r.started_at DESC NULLS LAST
            LIMIT ?
            """,
            [int(limit)],
        ).fetchall()
    finally:
        conn.close()

    for row in rows:
        artifact_path = resolve_artifact_path(str(row[1]), project_root=project_root)
        if artifact_path.exists():
            return str(row[0])
    return None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Resilient trading pipeline orchestrator")
    parser.add_argument("--run-id", help="Reuse an existing run_id, typically for stage retries")
    parser.add_argument(
        "--apply-control-plane-migrations",
        action="store_true",
        help="Explicitly allow startup migrations. Prefer the separately invoked migration command for operator stores.",
    )
    parser.add_argument(
        "--stages",
        default=DEFAULT_CLI_STAGES,
        help="Comma-separated stage list. Example: publish",
    )
    parser.add_argument(
        "--opportunity-registry-mode",
        choices=("off", "shadow"),
        default="off",
        help="Enable the non-authoritative canonical opportunity registry shadow stage.",
    )
    parser.add_argument(
        "--final-review-mode", choices=("off", "shadow"), default="off",
        help="Write the artifact-only Stage 2/late Stage 1 P/F review list; requires registry shadow mode.",
    )
    parser.add_argument(
        "--daily-review-mode", choices=("off", "shadow"), default="off",
        help="Consolidate lane, watch and position evidence before publish; requires final-review shadow mode.",
    )
    parser.add_argument(
        "--fundamental-discovery-mode",
        choices=("off", "compare", "shadow"),
        default="off",
        help="Classify cached fundamental theses and project daily shadow opportunities without syncing providers.",
    )
    parser.add_argument(
        "--opportunity-registry-dry-run",
        action="store_true",
        help="Evaluate opportunity shadow reconciliation and write audit artifacts without registry writes.",
    )
    parser.add_argument(
        "--opportunity-scan-routing-mode",
        choices=("off", "compare", "shadow"),
        default="off",
        help="Enable Phase 3B universe coverage and non-authoritative scan routing.",
    )
    parser.add_argument(
        "--pattern-lane-scan-mode",
        choices=("off", "shadow"),
        default="off",
        help="Enable the R1a shadow-only, non-actionable lane-aware pattern scan (also schedules weekly_stage).",
    )
    parser.add_argument(
        "--pattern-lane-scan-workers",
        type=int,
        default=1,
        help="Process-pool workers for the R1a shadow lane scan (default 1, matches --pattern-workers convention).",
    )
    parser.add_argument("--rank-deep-scan-limit", type=int, default=250)
    parser.add_argument("--stage-promoted-scan-limit", type=int, default=75)
    parser.add_argument("--stage-discovery-confidence-threshold", type=float, default=75.0)
    parser.add_argument("--stage-promotion-confidence-threshold", type=float, default=75.0)
    parser.add_argument("--recent-exit-cooling-sessions", type=int, choices=range(10, 21), default=15)
    parser.add_argument("--minimum-sector-constituents", type=int, default=5)
    parser.add_argument("--minimum-sector-stage-coverage-ratio", type=float, default=0.70)
    parser.add_argument("--recover-position-only-episodes", action=argparse.BooleanOptionalAction, default=False)
    parser.add_argument(
        "--position-recovery-mode",
        choices=("report_only", "reviewed", "automatic"),
        default="report_only",
        help="Controlled position-only shadow recovery; report_only is the safe default.",
    )
    parser.add_argument("--active-position-market-data-max-staleness-sessions", type=int, default=0)
    parser.add_argument("--active-position-alert-enabled", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument(
        "--run-date",
        default=date.today().isoformat(),
        help="Logical trading date, defaults to today's date.",
    )
    parser.add_argument("--force", action="store_true", help="Preserved for compatibility with wrappers")
    parser.add_argument(
        "--corporate-actions-force-full",
        action="store_true",
        help="Force a full NSE corporate-action reconciliation and adjusted-price rebuild.",
    )
    parser.add_argument(
        "--corporate-actions-overlap-days",
        type=int,
        default=45,
        help="Incremental NSE corporate-action fetch overlap window.",
    )
    parser.add_argument(
        "--corporate-actions-normalizer-version",
        type=int,
        default=1,
        help="Adjusted-price normalizer version; changing it forces a rebuild.",
    )
    parser.add_argument(
        "--force-rerun",
        action="store_true",
        help="Re-run the listed --stages even if a previous attempt completed (creates a new attempt).",
    )
    parser.add_argument(
        "--new-run",
        action="store_true",
        help="Bypass same-date auto-resume and create a fresh run id.",
    )
    parser.add_argument("--batch-size", type=int, default=700)
    parser.add_argument("--bulk", action="store_true")
    parser.add_argument("--top-n", type=int, default=None)
    parser.add_argument("--min-score", type=float, default=0.0)
    parser.add_argument(
        "--enable-fundamentals",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Run fundamentals enrichment after rank and before candidates/publish.",
    )
    parser.add_argument(
        "--enable-candidate-tracker",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Run live candidate lifecycle tracking after candidates.",
    )
    parser.add_argument(
        "--candidate-tracker-max-age-days",
        type=int,
        default=365,
        help="Maximum age retained for active candidate tracker context.",
    )
    parser.add_argument(
        "--candidate-tracker-review-window-days",
        type=int,
        default=120,
        help="Lookback window for matching fresh quarterly result reviews.",
    )
    parser.add_argument(
        "--candidate-tracker-archive-failures",
        action=argparse.BooleanOptionalAction,
        default=False,
        help="Archive episodes when they reach REMOVE_FROM_TRACKING.",
    )
    parser.add_argument(
        "--fundamental-max-stale-days",
        type=int,
        default=135,
        help="Warn when the latest fundamental snapshot is older than this many days.",
    )
    parser.add_argument(
        "--fundamental-scores-path",
        default=str(get_domain_paths().fundamentals_dir / "fundamental_scores_latest.csv"),
        help="Path to latest fundamental scores CSV.",
    )
    parser.add_argument(
        "--fundamental-watchlist-mode",
        choices=["legacy", "fundamental_tracking"],
        default="fundamental_tracking",
        help="Fundamental watchlist scoring mode.",
    )
    parser.add_argument(
        "--insight-report-type",
        choices=["daily", "weekly"],
        default="daily",
        help="Report cadence for the insight and narrative stages. 'weekly' selects the weekly LLM route and writes weekly_insight_* artifacts.",
    )
    parser.add_argument(
        "--screener-financials-db-path",
        default=str(default_screener_db_path()),
        help="Canonical Screener SQLite fundamentals DB path.",
    )
    parser.add_argument(
        "--enable-valuation-features",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Refresh point-in-time valuation feature tables during the features stage.",
    )
    parser.add_argument(
        "--valuation-universes",
        default="UNIV_TOP500_MCAP,UNIV_TOP1000_MCAP",
        help="Comma-separated valuation universe ids.",
    )
    parser.add_argument(
        "--valuation-min-history-days",
        type=int,
        default=756,
        help="Minimum observations for valuation percentile/z-score bands.",
    )
    parser.add_argument(
        "--enable-stock-valuation-bands",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Refresh stock-level PE/PS/PB own-history valuation bands during the features stage.",
    )
    parser.add_argument(
        "--stock-valuation-band-universe-id",
        default="UNIV_TOP1000_MCAP",
        help="Universe id used for stock-level valuation bands.",
    )
    parser.add_argument(
        "--valuation-band-min-history-days-3y",
        type=int,
        default=504,
        help="Minimum observations for 3Y stock valuation-band scoring.",
    )
    parser.add_argument(
        "--valuation-band-min-history-days-5y",
        type=int,
        default=756,
        help="Minimum observations for 5Y stock valuation-band scoring.",
    )
    parser.add_argument(
        "--enable-sector-earnings-features",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Refresh sector earnings leadership feature tables during the features stage.",
    )
    parser.add_argument(
        "--sector-earnings-from-date",
        default=None,
        help="Optional first report_date to refresh for sector earnings features.",
    )
    parser.add_argument(
        "--sector-earnings-to-date",
        default=None,
        help="Optional last report_date to refresh for sector earnings features.",
    )
    parser.add_argument(
        "--data-domain",
        choices=["operational", "research"],
        default="operational",
        help="Select the data/storage domain backing this run (defaults to operational).",
    )
    parser.add_argument("--local-publish", action="store_true", help="Skip networked publish targets")
    parser.add_argument(
        "--smoke",
        action="store_true",
        help="Deprecated. Smoke mode is disabled because synthetic data is not allowed.",
    )
    parser.add_argument("--symbol-limit", type=int, default=None, help="Limit live symbol universe for canary runs")
    parser.add_argument(
        "--stage-set",
        choices=["core", "research", "all"],
        default="all",
        help="Run only the core stages, only the research stages (same run id), or all (default).",
    )
    parser.add_argument("--canary", action="store_true", help="Run a smaller live canary flow")
    parser.add_argument(
        "--skip-preflight",
        dest="skip_preflight",
        action="store_true",
        default=True,
        help="Skip local readiness checks (default).",
    )
    parser.add_argument(
        "--run-preflight",
        dest="skip_preflight",
        action="store_false",
        help="Run local readiness checks before pipeline stages.",
    )
    parser.add_argument(
        "--auto-repair-quarantine",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Automatically repair quarantined ingest dates with reset_reingest_validate and retry once.",
    )
    parser.add_argument(
        "--dq-strict",
        action="store_true",
        help=(
            "Run with dq_mode=strict — repairable DQ failures hard-block the pipeline. "
            "Default (relaxed) downgrades repairable failures to warnings and finishes "
            "the run as completed_with_dq_relaxations."
        ),
    )
    parser.add_argument(
        "--dq-stale-quarantine-days",
        type=int,
        default=14,
        help=(
            "Days after which an active quarantine row with no provider data gets "
            "auto-marked permanently_unavailable and excluded from the critical universe."
        ),
    )
    parser.add_argument(
        "--skip-publish-network-checks",
        action="store_true",
        help="Skip preflight DNS checks for Telegram/Google publish endpoints.",
    )
    parser.add_argument(
        "--skip-delivery-collect",
        action="store_true",
        help="Skip ingest-stage delivery collection (enabled by default).",
    )
    parser.add_argument(
        "--skip-quantstats",
        action="store_true",
        help="Disable QuantStats dashboard tear sheet generation in publish stage.",
    )
    parser.add_argument(
        "--bypass-dedupe-channels",
        default="",
        help="Comma-separated publish channels to force past delivery dedupe, e.g. google_sheets_dashboard,google_sheets_watchlist.",
    )
    parser.add_argument(
        "--publish-quantstats",
        action="store_true",
        help="Legacy alias (QuantStats publish is enabled by default).",
    )
    parser.add_argument(
        "--quantstats-top-n",
        type=int,
        default=20,
        help="Top-N ranked symbols used to build dashboard strategy returns for tear sheet.",
    )
    parser.add_argument(
        "--quantstats-min-overlap",
        type=int,
        default=5,
        help="Minimum symbol overlap between consecutive rank snapshots.",
    )
    parser.add_argument(
        "--quantstats-max-runs",
        type=int,
        default=240,
        help="Maximum historical rank runs to inspect for QuantStats return series.",
    )
    parser.add_argument(
        "--quantstats-write-core-html",
        action="store_true",
        help="Also emit raw QuantStats core HTML alongside the enriched dashboard tear sheet.",
    )
    parser.add_argument(
        "--publish-weekly-pdf",
        action="store_true",
        help="Generate the weekly market PDF report alongside other publish channels.",
    )
    parser.add_argument(
        "--full-rebuild",
        action="store_true",
        help="Force full feature recomputation instead of incremental operational tail updates.",
    )
    parser.add_argument(
        "--feature-tail-bars",
        type=int,
        default=252,
        help="Tail window used by incremental operational feature updates.",
    )
    parser.add_argument(
        "--feature-compute-engine",
        choices=["auto", "legacy", "duckdb_batch"],
        default=None,
        help="Feature computation engine. auto chooses DuckDB batch when supported.",
    )
    parser.add_argument(
        "--market-stage-override",
        default=None,
        choices=["S1", "S2", "S3", "S4", "MIXED"],
        help="Force market stage instead of auto-detecting from breadth snapshot.",
    )
    parser.add_argument(
        "--breakout-engine",
        choices=["legacy", "v2"],
        default="v2",
        help="Breakout scanner engine mode.",
    )
    parser.add_argument(
        "--disable-breakout-legacy-families",
        action="store_true",
        help="When using breakout-v2, exclude mapped legacy setup families from results.",
    )
    parser.add_argument(
        "--breakout-market-bias-allowlist",
        default="BULLISH,NEUTRAL",
        help="Comma-separated market bias values allowed for qualified breakout states.",
    )
    parser.add_argument(
        "--breakout-min-breadth-score",
        type=float,
        default=45.0,
        help="Minimum breadth score required for breakout qualification.",
    )
    parser.add_argument(
        "--breakout-sector-rs-min",
        type=float,
        default=None,
        help="Optional absolute minimum sector RS value required for breakout qualification.",
    )
    parser.add_argument(
        "--breakout-sector-rs-percentile-min",
        type=float,
        default=60.0,
        help="Minimum sector RS percentile required for breakout qualification.",
    )
    parser.add_argument(
        "--breakout-qualified-min-score",
        type=int,
        default=3,
        help="Minimum breakout score needed to mark a breakout as qualified.",
    )
    parser.add_argument(
        "--breakout-symbol-near-high-max-pct",
        type=float,
        default=15.0,
        help="Maximum allowed distance from 52W high (%%) for Tier-A symbol trend qualification.",
    )
    parser.add_argument(
        "--disable-breakout-symbol-trend-gate",
        action="store_true",
        help="Disable symbol-level trend tier gate for breakout states.",
    )
    parser.add_argument(
        "--terminal-mode",
        choices=["compact", "verbose", "json"],
        default="compact",
        help="Terminal rendering mode. Compact shows task progress instead of raw log spam.",
    )
    parser.add_argument(
        "--verbose-terminal",
        action="store_true",
        help="Force detailed terminal logs even when terminal-mode=compact.",
    )
    parser.add_argument(
        "--pattern-scan-enabled",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Enable operational pattern scanning sidecar artifact generation.",
    )
    parser.add_argument(
        "--pattern-scan-mode",
        choices=["weekly_full", "incremental", "full"],
        default="incremental",
        help="Pattern scan mode: weekly baseline full scan, daily incremental refresh, or one-off full scan.",
    )
    parser.add_argument(
        "--pattern-max-symbols",
        type=int,
        default=150,
        help="Maximum pattern rows retained in the operational pattern sidecar artifact.",
    )
    parser.add_argument(
        "--pattern-seed-max-symbols",
        type=int,
        default=400,
        help="Maximum broad-universe seed symbols considered before pattern scanning.",
    )
    parser.add_argument(
        "--pattern-min-liquidity-score",
        type=float,
        default=0.2,
        help="Minimum liquidity percentile required for broad-universe pattern seed eligibility.",
    )
    parser.add_argument(
        "--pattern-unusual-mover-min-vol20-avg",
        type=float,
        default=100000.0,
        help="Minimum 20-bar average volume required for unusual-mover seed inclusion.",
    )
    parser.add_argument(
        "--pattern-workers",
        type=int,
        default=4,
        help="Process workers for operational pattern scanning. Set to 1 to disable multiprocessing.",
    )
    parser.add_argument(
        "--pattern-lookback-days",
        type=int,
        default=260,
        help="Operational lookback window for pattern scanning. Lower values are faster.",
    )
    parser.add_argument(
        "--pattern-smoothing-method",
        choices=["rolling", "kernel", "auto"],
        default="rolling",
        help="Smoothing method for operational pattern scanning. Rolling is faster; kernel is slower and closer to research mode.",
    )
    parser.add_argument(
        "--pattern-timeout-seconds",
        type=int,
        default=None,
        help="Soft timeout budget reserved for pattern scanning. Reserved for future per-symbol cutoffs.",
    )
    parser.add_argument(
        "--pattern-watchlist-expiry-bars",
        type=int,
        default=10,
        help="Trading-bar expiry used for carried watchlist pattern lifecycle rows.",
    )
    parser.add_argument(
        "--pattern-confirmed-expiry-bars",
        type=int,
        default=20,
        help="Trading-bar expiry used for carried confirmed pattern lifecycle rows.",
    )
    parser.add_argument(
        "--pattern-invalidated-retention-bars",
        type=int,
        default=5,
        help="Trading-bar retention used for invalidated lifecycle rows before they expire.",
    )
    parser.add_argument(
        "--pattern-incremental-ranked-buffer",
        type=int,
        default=50,
        help="Bounded top-ranked continuity bucket included in incremental pattern rescans.",
    )
    parser.add_argument(
        "--stale-missing-symbol-grace-days",
        type=int,
        default=3,
        help="Grace period for repeated provider-unavailable symbol tails before they are treated as non-blocking.",
    )
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    if args.final_review_mode == "shadow" and args.opportunity_registry_mode != "shadow":
        parser.error("--final-review-mode shadow requires --opportunity-registry-mode shadow")
    if args.daily_review_mode == "shadow" and args.final_review_mode != "shadow":
        parser.error("--daily-review-mode shadow requires --final-review-mode shadow")
    if args.smoke:
        raise RuntimeError("Smoke mode has been removed because synthetic pipeline data is no longer allowed.")

    project_root = Path(__file__).resolve().parents[3]
    terminal_mode = "verbose" if args.verbose_terminal else args.terminal_mode
    configure_terminal_output(terminal_mode)
    progress_renderer = TerminalProgressRenderer(mode=terminal_mode)
    try:
        orchestrator = PipelineOrchestrator(
            project_root,
            progress_renderer=progress_renderer,
            allow_control_plane_migrations=bool(args.apply_control_plane_migrations),
        )
    except TypeError:
        if args.apply_control_plane_migrations:
            orchestrator = PipelineOrchestrator(
                project_root,
                allow_control_plane_migrations=True,
            )
        else:
            orchestrator = PipelineOrchestrator(project_root)
        if hasattr(orchestrator, "progress_renderer"):
            orchestrator.progress_renderer = progress_renderer
    run_date = args.run_date or date.today().isoformat()
    if args.canary and args.stages == DEFAULT_CLI_STAGES:
        stage_names = ["ingest", "features", "rank"]
    else:
        stage_names = [stage.strip() for stage in args.stages.split(",") if stage.strip()]
        if args.stages == DEFAULT_CLI_STAGES:
            wanted = {name for stage in stage_names for name in (FEATURE_SUBSTAGES if stage == "features" else [stage])}
            if not args.enable_candidate_tracker:
                wanted.discard("candidate_tracker")
            if args.opportunity_scan_routing_mode in {"compare", "shadow"}:
                wanted |= {"weekly_stage", "scan_router"}
            if args.pattern_lane_scan_mode == "shadow":
                wanted |= {"weekly_stage", "pattern_lane_scan"}
            if args.fundamental_discovery_mode in {"compare", "shadow"}:
                wanted |= {"fundamentals", "fundamental_discovery"}
            if args.opportunity_registry_mode == "shadow":
                wanted.add("opportunities")
            if args.daily_review_mode == "shadow":
                wanted.add("daily_review")
            stage_names = [stage for stage in PIPELINE_ORDER if stage in wanted]
    run_id = args.run_id
    if run_id is None and stage_names == ["publish"]:
        resolved_run_id = _resolve_latest_publishable_run_id(project_root, limit=50)
        if not resolved_run_id:
            logger.error(
                "Publish-only run requires an existing run with rank artifacts; no publishable run found."
            )
            raise SystemExit(1)
        run_id = resolved_run_id
        logger.info("Resolved publish-only run to latest publishable run_id=%s", run_id)
    params = {
        "force": args.force,
        "corporate_actions_force_full": bool(args.corporate_actions_force_full or args.force),
        "corporate_actions_overlap_days": int(args.corporate_actions_overlap_days),
        "corporate_actions_normalizer_version": int(args.corporate_actions_normalizer_version),
        "force_rerun": args.force_rerun,
        "new_run": bool(args.new_run),
        "batch_size": args.batch_size,
        "bulk": args.bulk,
        "top_n": args.top_n,
        "min_score": args.min_score,
        "enable_fundamentals": bool(args.enable_fundamentals),
        "enable_candidate_tracker": bool(args.enable_candidate_tracker),
        "opportunity_registry_mode": args.opportunity_registry_mode,
        "final_review_mode": args.final_review_mode,
        "daily_review_mode": args.daily_review_mode,
        "fundamental_discovery_mode": args.fundamental_discovery_mode,
        "opportunity_registry_dry_run": bool(args.opportunity_registry_dry_run),
        "opportunity_scan_routing_mode": args.opportunity_scan_routing_mode,
        "pattern_lane_scan_mode": args.pattern_lane_scan_mode,
        "pattern_lane_scan_workers": args.pattern_lane_scan_workers,
        "rank_deep_scan_limit": args.rank_deep_scan_limit,
        "stage_promoted_scan_limit": args.stage_promoted_scan_limit,
        "stage_discovery_confidence_threshold": args.stage_discovery_confidence_threshold,
        "stage_promotion_confidence_threshold": args.stage_promotion_confidence_threshold,
        "recent_exit_cooling_sessions": args.recent_exit_cooling_sessions,
        "minimum_sector_constituents": args.minimum_sector_constituents,
        "minimum_sector_stage_coverage_ratio": args.minimum_sector_stage_coverage_ratio,
        "recover_position_only_episodes": args.recover_position_only_episodes,
        "position_recovery_mode": args.position_recovery_mode,
        "active_position_market_data_max_staleness_sessions": args.active_position_market_data_max_staleness_sessions,
        "active_position_alert_enabled": args.active_position_alert_enabled,
        "candidate_tracker_max_age_days": int(args.candidate_tracker_max_age_days),
        "candidate_tracker_review_window_days": int(args.candidate_tracker_review_window_days),
        "candidate_tracker_archive_failures": bool(args.candidate_tracker_archive_failures),
        "fundamental_max_stale_days": int(args.fundamental_max_stale_days),
        "fundamental_scores_path": args.fundamental_scores_path,
        "fundamental_watchlist_mode": args.fundamental_watchlist_mode,
        "insight_report_type": args.insight_report_type,
        "screener_financials_db_path": args.screener_financials_db_path,
        "enable_valuation_features": bool(args.enable_valuation_features),
        "valuation_universes": args.valuation_universes,
        "valuation_min_history_days": int(args.valuation_min_history_days),
        "enable_stock_valuation_bands": bool(args.enable_stock_valuation_bands),
        "stock_valuation_band_universe_id": args.stock_valuation_band_universe_id,
        "valuation_band_min_history_days_3y": int(args.valuation_band_min_history_days_3y),
        "valuation_band_min_history_days_5y": int(args.valuation_band_min_history_days_5y),
        "enable_sector_earnings_features": bool(args.enable_sector_earnings_features),
        "sector_earnings_from_date": args.sector_earnings_from_date,
        "sector_earnings_to_date": args.sector_earnings_to_date,
        "data_domain": args.data_domain,
        "local_publish": args.local_publish,
        "smoke": args.smoke,
        "symbol_limit": args.symbol_limit if args.symbol_limit is not None else (25 if args.canary else None),
        "canary": args.canary,
        "preflight": not args.skip_preflight,
        "preflight_publish_network_checks": not args.skip_publish_network_checks,
        "include_delivery": not args.skip_delivery_collect,
        "publish_quantstats": not args.skip_quantstats,
        "bypass_dedupe_channels": [
            channel.strip()
            for channel in str(args.bypass_dedupe_channels or "").split(",")
            if channel.strip()
        ],
        "quantstats_top_n": args.quantstats_top_n,
        "quantstats_min_overlap": args.quantstats_min_overlap,
        "quantstats_max_runs": args.quantstats_max_runs,
        "quantstats_write_core_html": args.quantstats_write_core_html,
        "publish_weekly_pdf": args.publish_weekly_pdf,
        "full_rebuild": args.full_rebuild,
        "feature_tail_bars": args.feature_tail_bars,
        "feature_compute_engine": args.feature_compute_engine or "auto",
        "market_stage_override": args.market_stage_override,
        "breakout_engine": args.breakout_engine,
        "breakout_include_legacy_families": not args.disable_breakout_legacy_families,
        "breakout_market_bias_allowlist": args.breakout_market_bias_allowlist,
        "breakout_min_breadth_score": args.breakout_min_breadth_score,
        "breakout_sector_rs_min": args.breakout_sector_rs_min,
        "breakout_sector_rs_percentile_min": args.breakout_sector_rs_percentile_min,
        "breakout_qualified_min_score": args.breakout_qualified_min_score,
        "breakout_symbol_near_high_max_pct": args.breakout_symbol_near_high_max_pct,
        "breakout_symbol_trend_gate_enabled": not args.disable_breakout_symbol_trend_gate,
        "pattern_scan_enabled": args.pattern_scan_enabled,
        "pattern_scan_mode": args.pattern_scan_mode,
        "pattern_max_symbols": args.pattern_max_symbols,
        "pattern_seed_max_symbols": args.pattern_seed_max_symbols,
        "pattern_min_liquidity_score": args.pattern_min_liquidity_score,
        "pattern_unusual_mover_min_vol20_avg": args.pattern_unusual_mover_min_vol20_avg,
        "pattern_workers": args.pattern_workers,
        "pattern_lookback_days": args.pattern_lookback_days,
        "pattern_smoothing_method": args.pattern_smoothing_method,
        "pattern_timeout_seconds": args.pattern_timeout_seconds,
        "pattern_watchlist_expiry_bars": args.pattern_watchlist_expiry_bars,
        "pattern_confirmed_expiry_bars": args.pattern_confirmed_expiry_bars,
        "pattern_invalidated_retention_bars": args.pattern_invalidated_retention_bars,
        "pattern_incremental_ranked_buffer": args.pattern_incremental_ranked_buffer,
        "terminal_mode": terminal_mode,
        "verbose_terminal": bool(args.verbose_terminal),
        "stale_missing_symbol_grace_days": args.stale_missing_symbol_grace_days,
        "dq_mode": "strict" if args.dq_strict else "relaxed",
        "dq_stale_quarantine_days": int(args.dq_stale_quarantine_days),
    }
    partial_run = args.stages != DEFAULT_CLI_STAGES or bool(args.canary)
    try:
        result = orchestrator.run_pipeline(
            run_id=run_id,
            stage_names=stage_names,
            run_date=run_date,
            params=params,
            stage_set=args.stage_set,
            partial_run=partial_run,
        )
    except (DataQualityCriticalError, DataQualityRepairableError) as exc:
        can_auto_repair = (
            bool(args.auto_repair_quarantine)
            and args.data_domain == "operational"
            and "ingest" in stage_names
            and _is_auto_repairable_quarantine_failure(str(exc))
        )
        if not can_auto_repair:
            logger.error("Pipeline blocked by data-quality gate.")
            logger.error("run_id=%s status=blocked_by_dq run_date=%s", run_id, run_date)
            logger.error("dq_message=%s", str(exc))
            progress_renderer.emit_final(
                run_id=run_id,
                status="blocked_by_dq",
                stages=_safe_stage_runs(orchestrator, run_id),
                error=str(exc),
            )
            raise SystemExit(1)
        repair_report = _run_auto_quarantine_repair(
            project_root=project_root,
            run_id=run_id,
            error_message=str(exc),
            data_domain=args.data_domain,
        )
        if repair_report is None:
            logger.error("Pipeline blocked by data-quality gate; auto repair did not produce a repair report.")
            logger.error("run_id=%s status=blocked_by_dq run_date=%s", run_id, run_date)
            logger.error("dq_message=%s", str(exc))
            progress_renderer.emit_final(
                run_id=run_id,
                status="blocked_by_dq",
                stages=_safe_stage_runs(orchestrator, run_id),
                error=str(exc),
            )
            raise SystemExit(1)
        logger.warning("Retrying pipeline after quarantined-date auto repair for run_id=%s", run_id)
        result = orchestrator.run_pipeline(
            run_id=run_id,
            stage_names=stage_names,
            run_date=run_date,
            params=params,
            stage_set=args.stage_set,
            partial_run=partial_run,
        )
    except (DataQualityCriticalError, DataQualityRepairableError) as exc:
        logger.error("Pipeline blocked by data-quality gate after retry handling.")
        logger.error("run_id=%s status=blocked_by_dq run_date=%s", run_id, run_date)
        logger.error("dq_message=%s", str(exc))
        progress_renderer.emit_final(
            run_id=run_id,
            status="blocked_by_dq",
            stages=_safe_stage_runs(orchestrator, run_id),
            error=str(exc),
        )
        raise SystemExit(1)

    logger.info("Pipeline run complete")
    logger.info("run_id=%s status=%s", result["run_id"], result["status"])
    for stage in result["stages"]:
        logger.info(
            "stage=%s attempt=%s status=%s",
            stage["stage_name"],
            stage["attempt_number"],
            stage["status"],
        )
    progress_renderer.emit_final(
        run_id=result["run_id"],
        status=result["status"],
        stages=result["stages"],
    )
    if result.get("research_status") == "failed":
        logger.error("Research stages failed for run_id=%s; core status=%s", result["run_id"], result["status"])
        raise SystemExit(1)


if __name__ == "__main__":
    main()
