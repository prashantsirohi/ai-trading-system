"""Optional Phase 3 shadow opportunity-registry stage."""

from __future__ import annotations

import csv
import time as monotonic_time
from datetime import date, datetime, time, timezone
from pathlib import Path

from ai_trading_system.domains.opportunities.orchestration.contracts import (
    OpportunityRegistryMode,
    OpportunityShadowConfig,
)
from ai_trading_system.domains.opportunities.orchestration.service import (
    OpportunityArtifactSet,
    OpportunityShadowOrchestrator,
    OpportunityShadowSourceError,
)
from ai_trading_system.domains.opportunities.policy_snapshot import (
    PolicyVersionContentMismatchError,
    append_policy_snapshot_event,
    compute_policy_snapshot,
    register_or_verify_policy_snapshots,
)
from ai_trading_system.pipeline.contracts import (
    PipelineStageError,
    StageArtifact,
    StageContext,
    StageResult,
)
from ai_trading_system.pipeline.alerts import AlertManager
from ai_trading_system.platform.telemetry.performance import DatabasePerformanceMetric


class OpportunityStageError(PipelineStageError):
    """A shadow-stage failure that must not block execution or publishing."""


class OpportunityStage:
    name = "opportunities"

    def run(self, context: StageContext) -> StageResult:
        config = OpportunityShadowConfig.from_mapping(context.params)
        if config.mode is OpportunityRegistryMode.OFF:
            return StageResult(metadata={"status": "skipped", "mode": "off"})
        policy_snapshot = compute_policy_snapshot(context.params)
        if context.registry is not None:
            try:
                register_or_verify_policy_snapshots(
                    context.registry, policy_snapshot, run_id=context.run_id
                )
            except PolicyVersionContentMismatchError as exc:
                raise OpportunityStageError(str(exc)) from exc
            append_policy_snapshot_event(
                context.registry,
                policy_snapshot,
                run_id=context.run_id,
                stage_name=self.name,
            )
        ranked = context.artifact_for("rank", "ranked_signals")
        if ranked is None:
            raise OpportunityStageError(
                "shadow opportunities requires the registered rank/ranked_signals artifact"
            )
        phase3b_shadow = (
            str(context.params.get("opportunity_scan_routing_mode", "off")).lower()
            == "shadow"
        )
        artifact_set = OpportunityArtifactSet(
            ranked_signals=ranked,
            # The full Investigator output owns attribution.  Routed scores are
            # a scan-efficiency sidecar and must never replace score, move-tag,
            # trigger, breakout, or price evidence.
            investigator_scores=context.artifact_for(
                "investigator", "investigator_scores"
            ),
            investigator_intake_receipt=context.artifact_for(
                "investigator", "investigator_intake_receipt"
            ),
            routed_investigator_scores=(
                context.artifact_for("investigator", "routed_investigator_scores")
                if phase3b_shadow
                else None
            ),
            breakout_scan=context.artifact_for("rank", "breakout_scan"),
            pattern_scan=context.artifact_for("rank", "pattern_scan"),
            supplemental_pattern_scan=(
                context.artifact_for("investigator", "routed_pattern_scan")
                if phase3b_shadow
                else None
            ),
            pattern_lane_assessments=(
                context.artifact_for("pattern_lane_scan", "pattern_lane_assessments")
                if str(context.params.get("pattern_lane_scan_mode", "off")).lower()
                == "shadow"
                else None
            ),
            stock_scan=(
                context.artifact_for("weekly_stage", "weekly_stock_stage_universe")
                if phase3b_shadow
                else None
            )
            or context.artifact_for("rank", "stock_scan"),
            sector_dashboard=(
                context.artifact_for("weekly_stage", "weekly_sector_stage_universe")
                if phase3b_shadow
                else None
            )
            or context.artifact_for("rank", "sector_dashboard"),
            supplemental_sector_dashboard=(
                context.artifact_for("rank", "sector_dashboard")
                if phase3b_shadow
                else None
            ),
            lifecycle_state=(
                context.artifact_for("investigator", "stage1_current_state")
                or context.artifact_for("investigator", "stage1_state")
            ),
            scan_routing=context.artifact_for("scan_router", "scan_routing")
            if phase3b_shadow
            else None,
            market_context=context.artifact_for("rank", "dashboard_payload"),
            fundamental_thesis_universe=(
                context.artifact_for(
                    "fundamental_discovery", "fundamental_thesis_universe"
                )
                if str(context.params.get("fundamental_discovery_mode", "off")).lower()
                == "shadow"
                else None
            ),
        )
        as_of = datetime.combine(
            date.fromisoformat(context.run_date), time.min, tzinfo=timezone.utc
        )
        try:
            result = OpportunityShadowOrchestrator(context.registry).run(
                run_id=context.run_id,
                stage_attempt=context.attempt_number,
                artifact_set=artifact_set,
                as_of=as_of,
                mode=config.mode,
                config=config,
                ohlcv_db_path=context.db_path,
                policy_snapshot_id=policy_snapshot.policy_snapshot_id,
            )
        except OpportunityShadowSourceError as exc:
            raise OpportunityStageError(str(exc)) from exc
        except Exception as exc:
            raise OpportunityStageError(
                f"opportunity shadow orchestration failed: {exc}"
            ) from exc
        if context.performance is not None:
            context.performance.record_duration(
                stage_name=self.name,
                operation_name="opportunities.match_episodes",
                duration_ms=float(result.summary.get("adapter_seconds") or 0.0)
                * 1000.0,
                rows_out=int(
                    result.summary.get("candidate_rows")
                    or result.summary.get("rows_adapted")
                    or 0
                ),
            )
            persistence_ms = (
                float(result.summary.get("persistence_seconds") or 0.0) * 1000.0
            )
            context.performance.record_duration(
                stage_name=self.name,
                operation_name="opportunities.persist_registry",
                duration_ms=persistence_ms,
                db_write_ms=persistence_ms,
            )
            context.performance.record_database_metric(
                DatabasePerformanceMetric(
                    stage_name=self.name,
                    operation_name="persist_registry",
                    query_count=1,
                    write_query_count=1,
                    transaction_count=1,
                    commit_count=1,
                    db_write_ms=persistence_ms,
                    rows_written=int(result.summary.get("rows_persisted") or 0),
                )
            )
        output_dir = context.output_dir()
        artifacts: list[StageArtifact] = []
        artifact_started = monotonic_time.perf_counter_ns()
        summary_payload = {**dict(result.summary), **policy_snapshot.metadata()}
        summary_path = context.write_json(
            "opportunity_shadow_summary.json", summary_payload
        )
        artifacts.append(
            StageArtifact.from_file(
                "opportunity_shadow_summary",
                summary_path,
                metadata={"status": result.status, "dry_run": result.dry_run},
                attempt_number=context.attempt_number,
            )
        )
        filenames = {
            "candidate_admissions": "candidate_admissions.csv",
            "candidate_updates": "candidate_updates.csv",
            "candidate_transitions": "candidate_transitions.csv",
            "candidate_closures": "candidate_closures.csv",
            "candidate_supersessions": "candidate_supersessions.csv",
            "candidate_reconciliation": "candidate_reconciliation.csv",
            "adapter_warnings": "adapter_warnings.csv",
            "adapter_rejections": "adapter_rejections.csv",
            "registry_conflicts": "registry_conflicts.csv",
            "current_candidate_state": "current_candidate_state.csv",
            "position_episode_compatibility": "position_episode_compatibility.csv",
            "position_recovery_proposals": "position_recovery_proposals.csv",
            "position_recovery_actions": "position_recovery_actions.csv",
            "position_monitor_reconciliation": "position_monitor_reconciliation.csv",
            "investigator_performance_events": "investigator_performance_events.csv",
            "investigator_performance_horizons": "investigator_performance_horizons.csv",
            "investigator_discovery_scorecard": "investigator_discovery_scorecard.csv",
            "investigator_entry_scorecard": "investigator_entry_scorecard.csv",
            "investigator_executable_scorecard": "investigator_executable_scorecard.csv",
            "investigator_transition_matrix": "investigator_transition_matrix.csv",
            "investigator_evaluation_transitions": "investigator_evaluation_transitions.csv",
            "investigator_attribution_coverage": "investigator_attribution_coverage.csv",
            "investigator_coverage_receipt": "investigator_coverage_receipt.csv",
            "investigator_readiness_inputs": "investigator_readiness_inputs.csv",
            "investigator_missing_data_reasons": "investigator_missing_data_reasons.csv",
            "investigator_symbol_sensitivity": "investigator_symbol_sensitivity.csv",
            "investigator_primary_cohorts": "investigator_primary_cohorts.csv",
            "investigator_diagnostic_cohorts": "investigator_diagnostic_cohorts.csv",
            "investigator_research_cohorts": "investigator_research_cohorts.csv",
            "investigator_calendar_windows": "investigator_calendar_windows.csv",
            "investigator_primary_sampling": "investigator_primary_sampling.csv",
            "investigator_source_fidelity": "investigator_source_fidelity.csv",
            "opportunity_convergence_view": "opportunity_convergence_view.csv",
            "opportunity_convergence_observations": "opportunity_convergence_observations.csv",
            "opportunity_convergence_anchors": "opportunity_convergence_anchors.csv",
            "opportunity_convergence_horizons": "opportunity_convergence_horizons.csv",
            "opportunity_convergence_primary_cohorts": "opportunity_convergence_primary_cohorts.csv",
            "opportunity_convergence_diagnostic_cohorts": "opportunity_convergence_diagnostic_cohorts.csv",
            "opportunity_convergence_research_cohorts": "opportunity_convergence_research_cohorts.csv",
            "opportunity_convergence_calendar_windows": "opportunity_convergence_calendar_windows.csv",
            "opportunity_convergence_missing_data_reasons": "opportunity_convergence_missing_data_reasons.csv",
            "opportunity_convergence_performance_readiness": "opportunity_convergence_performance_readiness.csv",
            "candidate_fundamental_observations": "candidate_fundamental_observations.csv",
            "technical_evidence_labels": "technical_evidence_labels.csv",
            "technical_evidence_cohorts": "technical_evidence_cohorts.csv",
            "opportunity_source_reconciliation": "opportunity_source_reconciliation.csv",
            "opportunity_integrity_receipt": "opportunity_integrity_receipt.csv",
            "opportunity_registry_freshness": "opportunity_registry_freshness.csv",
        }
        # The convergence observations/anchors/horizons CSVs would otherwise carry the
        # whole history (~300 MB a run); export only the current session. The registry
        # keeps the history, and nothing reads these CSVs for it.
        session = str(result.summary.get("observed_session") or context.run_date)[:10]
        current_observations = [
            dict(row)
            for row in result.artifact_rows.get("opportunity_convergence_observations", ())
            if str(row.get("session_date"))[:10] == session
        ]
        current_ids = {row.get("observation_id") for row in current_observations}
        for artifact_type, filename in filenames.items():
            rows = [dict(row) for row in result.artifact_rows.get(artifact_type, ())]
            if artifact_type == "opportunity_convergence_observations":
                rows = current_observations
            elif artifact_type in {"opportunity_convergence_anchors", "opportunity_convergence_horizons"}:
                rows = [row for row in rows if row.get("observation_id") in current_ids]
            path = output_dir / filename
            _write_csv(path, rows)
            artifacts.append(
                StageArtifact.from_file(
                    artifact_type,
                    path,
                    row_count=len(rows),
                    attempt_number=context.attempt_number,
                )
            )
        if context.performance is not None:
            context.performance.record_duration(
                stage_name=self.name,
                operation_name="opportunities.write_artifacts",
                duration_ms=(monotonic_time.perf_counter_ns() - artifact_started)
                / 1_000_000.0,
                rows_out=sum(artifact.row_count or 0 for artifact in artifacts),
            )
        if context.registry is not None:
            manager = AlertManager(context.registry)
            for row in result.artifact_rows.get("position_episode_compatibility", ()):
                status = str(row.get("compatibility_status") or "")
                if status in {"compatible", "no_open_episode"}:
                    continue
                cycle_id = str(row.get("position_cycle_id") or "unknown")
                manager.emit_incident(
                    run_id=context.run_id,
                    alert_type="position_episode_reconciliation_conflict",
                    severity="critical",
                    stage_name="opportunities",
                    message=f"active position episode compatibility conflict: {status}",
                    dedupe_key=f"position_episode_reconciliation_conflict|{cycle_id}|{status}",
                    payload=dict(row),
                )
        context.report_task(
            task_name="opportunity_shadow",
            status="degraded" if result.status == "degraded" else "completed",
            metadata=dict(result.summary),
        )
        from ai_trading_system.pipeline.stages.final_review import materialize_final_review

        review = materialize_final_review(context)
        artifacts.extend(review.artifacts)
        return StageResult(artifacts=artifacts, metadata={**dict(result.summary), **review.metadata})


def _write_csv(path: Path, rows: list[dict]) -> None:
    fields = sorted({key for row in rows for key in row}) or ["status"]
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
