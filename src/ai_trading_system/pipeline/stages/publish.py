"""Publish stage isolated from upstream ingest/feature/rank work."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Dict, Optional

import pandas as pd
from pandas.errors import EmptyDataError
import json
from datetime import datetime, timezone

from ai_trading_system.domains.publish.delivery_manager import PublisherDeliveryManager
from ai_trading_system.pipeline.contracts import PublishStageError, StageArtifact, StageContext, StageResult
from ai_trading_system.domains.publish.publish_payloads import (
    build_publish_datasets,
    build_publish_metadata,
)
from ai_trading_system.domains.publish.decision_bundle import build_publish_decision_bundle
from ai_trading_system.domains.publish.telegram_summary_builder import build_telegram_summary, render_fundamental_pulse
from ai_trading_system.domains.publish.watchlist_buckets import (
    assign_watchlist_buckets,
    summarize_buckets,
)
from ai_trading_system.domains.publish.channels.google_sheets_manager import (
    is_google_sheets_quota_error,
    is_google_sheets_retryable_error,
)


FUNDAMENTAL_ARTIFACT_TYPES = frozenset(
    {
        "watchlist_candidates",
        "fundamental_summary",
        "fundamental_scores",
        "quarterly_result_scores",
        "stock_valuation_bands_latest",
        "company_growth_features",
        "company_insight_tags",
        "great_results",
        "great_results_latest",
        "turnaround_candidates",
        "turnaround_candidates_latest",
        "compounder_candidates",
        "compounder_candidates_latest",
        "sector_earnings_leadership",
        "sector_earnings_latest",
        "sector_valuation_daily",
        "sector_valuation_latest",
        "universe_valuation_daily",
        "universe_valuation_latest",
        "valuation_cycle_features",
        "valuation_cycle_latest",
        "fundamental_dashboard_payload",
    }
)


class PublishStage:
    """Publishes already-ranked artifacts to delivery channels."""

    name = "publish"
    # Channel role taxonomy:
    #   publish_of_record  — primary outputs; failure should block the stage
    #   publish_auxiliary  — secondary outputs; failure should block the stage
    #   publish_optional   — best-effort outputs (live external APIs, sheet
    #                        writes); failure is logged + recorded in metadata
    #                        but does NOT raise PublishStageError. Use for
    #                        channels whose flake-on-Tuesday shouldn't take
    #                        down the telegram digest or perf_tracker stage.
    #   informational      — non-blocking notification channels
    #   diagnostic         — local-only artifacts
    # Roles whose failure does NOT raise PublishStageError. Kept narrow on
    # purpose — only channels explicitly marked publish_optional bypass the
    # blocking gate. Other roles (including informational like telegram_summary)
    # retain their existing blocking semantics so behavior changes are
    # opt-in via CHANNEL_ROLES.
    NON_BLOCKING_ROLES = frozenset({"publish_optional"})
    CHANNEL_ROLES = {
        # Portfolio handler does live YF+Google Sheets IO and rewrites the
        # user's PORTFOLIO sheet each run. Transient failures (auth expiry,
        # YF rate limit, network blip) shouldn't take down the rest of the
        # publish stage — the telegram digest and perf_tracker still need
        # to run so the operator gets *some* signal that the pipeline ran.
        "google_sheets_portfolio": "publish_optional",
        "google_sheets_fundamentals": "publish_optional",
        "google_sheets_investigator": "publish_optional",
        "google_sheets_fundamental_watchlist": "publish_optional",
        "google_sheets_dashboard": "publish_optional",
        "google_sheets_final_review_pilot": "publish_optional",
        "google_sheets_daily_review_pilot": "publish_optional",
        "google_sheets_decision": "publish_optional",
        "google_sheets_breakout_pattern_review": "publish_optional",
        "google_sheets_publish_log": "publish_optional",
        "quantstats_dashboard_tearsheet": "publish_of_record",
        "telegram_summary": "informational",
        "weekly_pdf": "informational",
        "local_summary": "diagnostic",
    }

    def __init__(
        self,
        operation: Optional[Callable[[StageContext], Dict]] = None,
        channel_handlers: Optional[Dict[str, Callable[[StageContext, StageArtifact, Dict[str, pd.DataFrame]], Dict[str, Any] | bool | None]]] = None,
        delivery_manager: Optional[PublisherDeliveryManager] = None,
    ):
        self.operation = operation
        self.channel_handlers = channel_handlers
        self.delivery_manager = delivery_manager or PublisherDeliveryManager()

    def run(self, context: StageContext) -> StageResult:
        if context.params.get("smoke"):
            raise RuntimeError("Smoke mode is disabled because synthetic publish artifacts have been removed.")
        metadata = self._run_default(context)
        artifact_path = context.write_json("publish_summary.json", metadata)
        artifact = StageArtifact.from_file(
            "publish_summary",
            artifact_path,
            row_count=len(metadata.get("targets", [])),
            metadata=metadata,
            attempt_number=context.attempt_number,
        )
        return StageResult(artifacts=[artifact], metadata=metadata)

    def _run_default(self, context: StageContext) -> Dict:
        if self.operation is not None:
            return self.operation(context)

        rank_artifact = context.require_artifact("rank", "ranked_signals")
        fallback_fundamental_artifacts = self._ensure_fundamental_artifact_fallback(context)
        def _context_artifact_for(artifact_type: str) -> StageArtifact | None:
            if artifact_type == "watchlist_candidates":
                return context.artifact_for("rank", artifact_type)
            if artifact_type in {
                "candidate_tracker_current",
                "candidate_tracker_alerts",
                "candidate_fundamental_reviews",
                "candidate_tracking_snapshots",
            }:
                return context.artifact_for("candidate_tracker", artifact_type)
            if artifact_type in FUNDAMENTAL_ARTIFACT_TYPES:
                return (
                    context.artifact_for("fundamentals", artifact_type)
                    or fallback_fundamental_artifacts.get(artifact_type)
                    or context.artifact_for("rank", artifact_type)
                )
            artifact = context.artifact_for("rank", artifact_type)
            if artifact is not None:
                return artifact
            return None

        datasets = build_publish_datasets(
            context_artifact_for=_context_artifact_for,
            read_artifact=self._read_artifact,
            read_json_artifact=self._read_json_artifact,
            ranked_signals_artifact=rank_artifact,
            run_id=context.run_id,
            stage_name=self.name,
            fundamental_artifact_types=FUNDAMENTAL_ARTIFACT_TYPES,
            project_root=context.project_root,
            run_date=context.run_date,
        )
        fundamental_watchlist_artifact = (
            context.artifact_for("fundamentals", "watchlist_candidates")
            or fallback_fundamental_artifacts.get("watchlist_candidates")
        )
        datasets["fundamental_watchlist_candidates"] = (
            self._read_artifact(fundamental_watchlist_artifact)
            if fundamental_watchlist_artifact is not None
            else pd.DataFrame()
        )
        self._attach_event_datasets(context, datasets)
        self._attach_insight_datasets(context, datasets)
        self._attach_investigator_datasets(context, datasets)
        self._attach_fundamental_discovery_datasets(context, datasets)
        self._attach_technical_evidence_datasets(context, datasets)
        self._attach_final_review_pilot_data(context, datasets)
        self._attach_daily_review_data(context, datasets)
        self._attach_breakout_pattern_review(context, datasets)
        self._attach_sync_freshness(context, datasets)
        self._attach_decision_bundle(context, datasets)
        ranked_df = datasets.get("ranked_signals", pd.DataFrame())

        # Phase 5: derive 4-bucket watchlist taxonomy from ranking + breakout output.
        # Persisted as watchlist_buckets.csv in the publish stage attempt dir and
        # attached to datasets so downstream channel handlers (Telegram, Sheets)
        # can consume it without recomputing.
        buckets_df = assign_watchlist_buckets(
            ranked_signals=ranked_df if isinstance(ranked_df, pd.DataFrame) else pd.DataFrame(),
            breakout_scan=datasets.get("breakout_scan"),
        )
        bucket_counts = summarize_buckets(buckets_df)
        try:
            buckets_path = context.output_dir() / "watchlist_buckets.csv"
            buckets_df.to_csv(buckets_path, index=False)
        except Exception:  # pragma: no cover - persistence is best-effort
            pass
        datasets["watchlist_buckets"] = buckets_df
        datasets["watchlist_bucket_counts"] = bucket_counts

        delivery_artifact = StageArtifact(
            artifact_type=rank_artifact.artifact_type,
            uri=rank_artifact.uri,
            row_count=rank_artifact.row_count,
            content_hash=rank_artifact.content_hash,
            metadata={
                **(rank_artifact.metadata or {}),
                "event_hashes": list(datasets.get("event_hashes") or []),
                "insight_hash": datasets.get("insight_hash"),
                "fundamental_fallback_artifacts": sorted(fallback_fundamental_artifacts),
                "channel_input_hashes": {
                    "google_sheets_dashboard": list(
                        datasets.get("technical_evidence_artifact_hashes") or []
                    ),
                    "google_sheets_final_review_pilot": list(
                        datasets.get("final_review_pilot_source_hashes") or []
                    ),
                    "google_sheets_daily_review_pilot": list(datasets.get("daily_review_source_hashes") or []),
                    "google_sheets_decision": list(datasets.get("decision_source_hashes") or []),
                    "google_sheets_breakout_pattern_review": list(datasets.get("breakout_pattern_source_hashes") or []),
                },
            },
            attempt_number=rank_artifact.attempt_number,
        )

        failures = []
        non_blocking_failures = []
        targets = []
        sheets_requests_attempted = 0
        sheets_rows_written = 0
        google_sheets_quota_limited = False
        retry_recommended_after_seconds = None
        google_sheets_errors: list[str] = []
        for channel, handler in self._build_handlers(context, datasets).items():
            delivery = self.delivery_manager.deliver(
                context=context,
                channel=channel,
                artifact=delivery_artifact,
                sender=lambda channel_handler=handler: channel_handler(context, rank_artifact, datasets),
            )
            role = self.CHANNEL_ROLES.get(channel, "publish_auxiliary")
            delivery["delivery_role"] = role
            if channel.startswith("google_sheets"):
                sheet_meta = delivery.get("metadata") if isinstance(delivery.get("metadata"), dict) else {}
                sheets_requests_attempted += int(sheet_meta.get("sheets_requests_attempted") or 0)
                sheets_rows_written += int(sheet_meta.get("sheets_rows_written") or 0)
                google_sheets_quota_limited = google_sheets_quota_limited or bool(sheet_meta.get("google_sheets_quota_limited"))
                if sheet_meta.get("retry_recommended_after_seconds") is not None:
                    retry_recommended_after_seconds = sheet_meta.get("retry_recommended_after_seconds")
            targets.append(delivery)
            if delivery["status"] == "failed":
                failure_msg = f"{channel}: {delivery.get('error_message', 'delivery failed')}"
                if channel.startswith("google_sheets"):
                    error_message = str(delivery.get("error_message") or "")
                    retryable = is_google_sheets_retryable_error(RuntimeError(error_message))
                    quota_limited = is_google_sheets_quota_error(RuntimeError(error_message))
                    google_sheets_quota_limited = google_sheets_quota_limited or quota_limited
                    if retryable:
                        delivery["status"] = "retry_later" if quota_limited else "failed_non_blocking"
                        delivery["retryable"] = True
                        delivery["google_sheets_quota_limited"] = quota_limited
                        targets[-1] = delivery
                    google_sheets_errors.append(error_message)
                if role in self.NON_BLOCKING_ROLES:
                    # Recorded in metadata for visibility but does not raise.
                    non_blocking_failures.append(failure_msg)
                else:
                    failures.append(failure_msg)

        run_log_failure = self._publish_run_log(context, rank_artifact, targets)
        if run_log_failure:
            non_blocking_failures.append(run_log_failure)

        metadata = build_publish_metadata(
            rank_artifact=rank_artifact,
            ranked_df=ranked_df if isinstance(ranked_df, pd.DataFrame) else pd.DataFrame(),
            targets=targets,
            stage2_summary=dict(datasets.get("stage2_summary") or {}),
            stage2_breakdown_symbols=list(datasets.get("stage2_breakdown_symbols") or []),
        )
        metadata["watchlist_buckets"] = bucket_counts
        metadata["google_sheets_quota_limited"] = bool(google_sheets_quota_limited)
        metadata["retry_recommended_after_seconds"] = retry_recommended_after_seconds
        metadata["sheets_requests_attempted"] = int(sheets_requests_attempted)
        metadata["sheets_rows_written"] = int(sheets_rows_written)
        pilot_state = datasets.get("final_review_pilot_state")
        daily_state = datasets.get("daily_review_state")
        breakout_pattern_state = datasets.get("breakout_pattern_review_state")
        if isinstance(breakout_pattern_state, dict):
            delivery = next((t for t in targets if t.get("channel") == "google_sheets_breakout_pattern_review"), {})
            metadata["breakout_pattern_review"] = {**breakout_pattern_state, "delivery_status": delivery.get("status", "skipped")}
        if isinstance(daily_state, dict):
            delivery = next((t for t in targets if t.get("channel") == "google_sheets_daily_review_pilot"), {})
            metadata["daily_review"] = {**daily_state, "delivery_status": delivery.get("status", "skipped")}
        if isinstance(pilot_state, dict):
            pilot_delivery = next(
                (target for target in targets if target.get("channel") == "google_sheets_final_review_pilot"),
                None,
            )
            metadata["final_review_pilot"] = {
                **pilot_state,
                "delivery_status": pilot_delivery.get("status") if pilot_delivery else "skipped",
            }
        if google_sheets_errors:
            metadata["google_sheets_errors"] = google_sheets_errors
        if fallback_fundamental_artifacts:
            metadata["fundamental_publish_fallback"] = {
                "artifact_types": sorted(fallback_fundamental_artifacts),
                "output_dir": str(context.output_dir() / "fundamentals"),
            }
        self._attach_fundamentals_publish_summary(context, datasets, metadata)
        if non_blocking_failures:
            # Visible in publish_summary.json but does not raise.
            metadata["non_blocking_failures"] = non_blocking_failures
        if failures:
            metadata["failures"] = failures
            raise PublishStageError("; ".join(failures))
        return metadata

    def _attach_fundamentals_publish_summary(
        self,
        context: StageContext,
        datasets: Dict[str, Any],
        metadata: Dict[str, Any],
    ) -> None:
        watchlist = datasets.get("fundamental_watchlist_candidates")
        if isinstance(watchlist, pd.DataFrame) and not watchlist.empty:
            bucket = watchlist.get("watchlist_bucket", pd.Series("", index=watchlist.index)).astype(str)
            add_rows = watchlist.loc[bucket.eq("ADD_TO_WATCHLIST")].head(10)
            tracking_rows = watchlist.loc[
                bucket.isin(
                    [
                        "F4_ACTION_CANDIDATE",
                        "F3_FUND_VALUE_TECH_READY",
                        "F2_RESULT_VALUE_ACCUMULATION",
                        "F1_FUNDAMENTAL_WATCH",
                    ]
                )
            ].head(10)
            metadata["fundamentals_top_add_to_watchlist"] = (
                add_rows.get("symbol", pd.Series(dtype=str)).astype(str).tolist()
                if not add_rows.empty
                else []
            )
            metadata["fundamentals_top_tracking_watchlist"] = (
                tracking_rows.get("symbol", pd.Series(dtype=str)).astype(str).tolist()
                if not tracking_rows.empty
                else []
            )
        summary_artifact = context.artifact_for("fundamentals", "fundamental_summary")
        summary = datasets.get("fundamental_summary") if isinstance(datasets.get("fundamental_summary"), dict) else {}
        great_results = _first_frame(datasets, "great_results_latest", "great_results")
        turnarounds = _first_frame(datasets, "turnaround_candidates_latest", "turnaround_candidates")
        compounders = _first_frame(datasets, "compounder_candidates_latest", "compounder_candidates")
        sector = _first_frame(datasets, "sector_earnings_latest", "sector_earnings_leadership")
        universe = _first_frame(datasets, "universe_valuation_latest", "universe_valuation_daily")
        latest_universe = _latest_frame(universe, "date")
        top_sector = None
        if isinstance(sector, pd.DataFrame) and not sector.empty:
            latest_sector = _latest_frame(sector, "report_date")
            score_col = "sector_fundamental_score" if "sector_fundamental_score" in latest_sector.columns else None
            ordered = latest_sector.sort_values(score_col, ascending=False, na_position="last") if score_col else latest_sector
            if not ordered.empty:
                top_sector = ordered.iloc[0].get("sector_name") or ordered.iloc[0].get("sector")
        universe_pe = None
        valuation_zone = None
        if not latest_universe.empty:
            row = latest_universe.iloc[-1]
            universe_pe = _safe_float(row.get("pe_ttm"))
            valuation_zone = row.get("valuation_zone")
        metadata["fundamentals"] = {
            "great_results_count": _frame_len(great_results),
            "turnaround_count": _frame_len(turnarounds),
            "compounder_count": _frame_len(compounders),
            "top_earnings_sector": str(top_sector) if top_sector is not None else None,
            "universe_pe": universe_pe,
            "valuation_zone": str(valuation_zone) if valuation_zone is not None and pd.notna(valuation_zone) else None,
            "fundamental_summary_uri": summary_artifact.uri if summary_artifact is not None else None,
            "summary_status": summary.get("status") if isinstance(summary, dict) else None,
            "fundamental_statement_basis": summary.get("fundamental_statement_basis") if isinstance(summary, dict) else None,
            "quarterly_result_statement_basis": summary.get("quarterly_result_statement_basis") if isinstance(summary, dict) else None,
        }
        if summary_artifact is not None:
            metadata["fundamental_summary_uri"] = summary_artifact.uri

    def _attach_event_datasets(self, context: StageContext, datasets: Dict[str, Any]) -> None:
        snapshot = self._read_json_artifact_safe(context.artifact_for("events", "market_events_snapshot"))
        enrichment = self._read_json_artifact_safe(context.artifact_for("events", "events_enrichment"))
        summary = self._read_json_artifact_safe(context.artifact_for("events", "events_summary"))
        signals = list(enrichment.get("signals") or [])
        snapshot_events = list(snapshot.get("events") or [])
        event_hashes = sorted({
            str(h)
            for h in (
                [row.get("event_hash") for row in snapshot_events if isinstance(row, dict)]
                + [
                    h
                    for sig in signals if isinstance(sig, dict)
                    for h in list(sig.get("event_hashes") or [])
                ]
            )
            if h
        })
        datasets["market_events_snapshot"] = snapshot
        datasets["enriched_event_signals"] = signals
        datasets["events_summary"] = summary
        datasets["event_hashes"] = event_hashes
        status = str(snapshot.get("market_intel_status") or summary.get("market_intel_status") or "unknown")
        datasets["market_intel_status"] = status
        if status in {"missing", "stale", "degraded"}:
            datasets["event_freshness_warning"] = f"market_intel status: {status}"
        dashboard_payload = datasets.get("dashboard_payload")
        if isinstance(dashboard_payload, dict):
            self._overlay_events_on_dashboard(dashboard_payload, signals, snapshot_events)

    def _attach_insight_datasets(self, context: StageContext, datasets: Dict[str, Any]) -> None:
        telegram_artifact = context.artifact_for("narrative", "telegram_summary")
        confluence_artifact = context.artifact_for("insight", "event_confluence")
        daily_json = (
            context.artifact_for("narrative", "daily_insight_json")
            or context.artifact_for("narrative", "weekly_insight_json")
        )
        validation_artifact = context.artifact_for("narrative", "validation_report")
        validation = self._read_json_artifact_safe(validation_artifact) if validation_artifact else {}
        narrative_valid = validation.get("status") == "passed"
        if telegram_artifact is not None and narrative_valid:
            try:
                text = Path(telegram_artifact.uri).read_text(encoding="utf-8")
                datasets["insight_telegram_summary"] = text
                datasets["insight_hash"] = telegram_artifact.content_hash
            except Exception:
                pass
        if confluence_artifact is not None:
            try:
                datasets["event_confluence"] = self._read_artifact(confluence_artifact)
            except Exception:
                datasets["event_confluence"] = pd.DataFrame()
        if daily_json is not None and narrative_valid:
            datasets["latest_insight"] = self._read_json_artifact_safe(daily_json)
        dashboard_payload = datasets.get("dashboard_payload")
        if isinstance(dashboard_payload, dict):
            confluence_df = datasets.get("event_confluence")
            if isinstance(confluence_df, pd.DataFrame) and not confluence_df.empty:
                dashboard_payload["event_confluence"] = confluence_df.head(50).to_dict(orient="records")
            if datasets.get("latest_insight"):
                dashboard_payload["latest_insight"] = datasets["latest_insight"]

    def _attach_investigator_datasets(self, context: StageContext, datasets: Dict[str, Any]) -> None:
        artifact_map = {
            "daily_gainer_log": "investigator_today_gainers",
            "investigator_scores": "investigator_scores",
            "repeat_tracker": "investigator_repeat_tracker",
            "active_watchlist": "investigator_active_watchlist",
            "trap_log": "investigator_trap_log",
            "archived_investigator": "investigator_archive",
            "final_3q_gate": "investigator_final_3q_gate",
            "investigator_performance_summary": "investigator_performance_summary",
        }
        for artifact_type, dataset_name in artifact_map.items():
            artifact = context.artifact_for("investigator", artifact_type)
            datasets[dataset_name] = self._read_artifact(artifact) if artifact is not None else pd.DataFrame()
        summary_artifact = context.artifact_for("investigator", "investigator_summary")
        datasets["investigator_summary"] = self._read_json_artifact_safe(summary_artifact)
        payload_artifact = context.artifact_for("investigator", "investigator_payload")
        datasets["investigator_payload"] = self._read_json_artifact_safe(payload_artifact)
        datasets["investigator_performance_summary_json"] = self._read_json_artifact_safe(
            context.artifact_for("investigator", "investigator_performance_summary_json")
        )
        datasets["investigator_threshold_recommendations"] = self._read_json_artifact_safe(
            context.artifact_for("investigator", "investigator_threshold_recommendations")
        )
        scores = datasets.get("investigator_scores")
        if isinstance(scores, pd.DataFrame) and not scores.empty and "verdict" in scores.columns:
            datasets["investigator_high_conviction"] = scores.loc[
                scores["verdict"].astype(str).eq("HIGH_CONVICTION")
            ].copy()
        else:
            datasets["investigator_high_conviction"] = pd.DataFrame()

        from ai_trading_system.ui.execution_api.services.readmodels.stage1_operator import (
            get_stage1_context_by_symbol,
            get_stage1_current,
            get_stage1_exits,
            get_stage1_summary,
            get_stage1_transitions,
        )

        stage1_summary = get_stage1_summary(context.project_root)
        datasets["stage1_operator_bundle"] = {
            "summary": stage1_summary,
            "current": get_stage1_current(
                context.project_root, limit=500, sort_by="operator_priority", sort_direction="asc"
            ),
            "transitions": get_stage1_transitions(
                context.project_root, trade_date=stage1_summary.get("as_of"), limit=1000
            ),
            "exits": get_stage1_exits(
                context.project_root, trade_date=stage1_summary.get("as_of"), limit=1000
            ),
            "context_by_symbol": get_stage1_context_by_symbol(context.project_root),
        }

    def _attach_fundamental_discovery_datasets(
        self,
        context: StageContext,
        datasets: Dict[str, Any],
    ) -> None:
        universe = context.artifact_for(
            "fundamental_discovery", "fundamental_thesis_universe"
        )
        datasets["fundamental_thesis_universe"] = (
            self._read_artifact(universe) if universe is not None else pd.DataFrame()
        )
        datasets["fundamental_thesis_summary"] = self._read_json_artifact_safe(
            context.artifact_for(
                "fundamental_discovery", "fundamental_thesis_summary"
            )
        )

    def _attach_technical_evidence_datasets(
        self,
        context: StageContext,
        datasets: Dict[str, Any],
    ) -> None:
        artifact_map = {
            "technical_evidence_labels": "technical_evidence_labels",
            "technical_evidence_cohorts": "technical_evidence_cohorts",
        }
        hashes: list[str] = []
        for artifact_type, dataset_name in artifact_map.items():
            artifact = context.artifact_for("opportunities", artifact_type)
            datasets[dataset_name] = (
                self._read_artifact(artifact)
                if artifact is not None
                else pd.DataFrame()
            )
            if artifact is not None and artifact.content_hash:
                hashes.append(str(artifact.content_hash))
        datasets["technical_evidence_artifact_hashes"] = sorted(set(hashes))

    def _attach_final_review_pilot_data(
        self,
        context: StageContext,
        datasets: Dict[str, Any],
    ) -> None:
        state: dict[str, Any] = {"status": "disabled"}
        datasets["final_review_pilot_state"] = state
        if context.params.get("final_review_mode", "off") != "shadow":
            return

        list_artifact = context.artifact_for("opportunities", "final_review_list")
        summary_artifact = context.artifact_for("opportunities", "final_review_summary")
        if list_artifact is None or summary_artifact is None:
            state.update({"status": "not_available", "reason": "same-run final-review artifacts are missing"})
            return

        summary = self._read_json_artifact_safe(summary_artifact)
        source_status = str(summary.get("status") or "").lower()
        if not summary or summary.get("shadow_only") is not True:
            state.update({"status": "not_published", "reason": "final-review summary is missing or is not shadow-only"})
            return
        if source_status not in {"complete", "degraded"}:
            state.update({"status": "not_published", "source_status": source_status or "unknown", "reason": "final-review output did not pass its publication gate"})
            return
        calendar_status = str((summary.get("calendar") or {}).get("status") or "").upper()
        if calendar_status == "FAILED":
            state.update({"status": "not_published", "source_status": source_status, "reason": "final-review decision session has no verified market calendar"})
            return

        summary_hash = str(summary.get("decision_content_hash") or "")
        artifact_hash = str((list_artifact.metadata or {}).get("decision_content_hash") or "")
        if not summary_hash or summary_hash != artifact_hash:
            state.update({"status": "not_published", "source_status": source_status, "reason": "list and summary decision hashes do not match"})
            return

        try:
            frame = self._read_artifact(list_artifact)
        except Exception as exc:
            state.update({"status": "not_published", "source_status": source_status, "reason": f"could not read final-review list: {type(exc).__name__}"})
            return
        if list_artifact.row_count is not None and len(frame) != int(list_artifact.row_count):
            state.update({"status": "not_published", "source_status": source_status, "reason": "final-review list row count does not match registered artifact"})
            return

        datasets["final_review_pilot_rows"] = frame
        datasets["final_review_pilot_summary"] = summary
        datasets["final_review_pilot_ready"] = True
        datasets["final_review_pilot_source_hashes"] = sorted(
            {str(value) for value in (list_artifact.content_hash, summary_artifact.content_hash) if value}
        )
        state.update({
            "status": "ready",
            "source_status": source_status,
            "ordered_rows": len(frame),
            "decision_content_hash": summary_hash,
            "source_run_id": context.run_id,
        })

    def _attach_breakout_pattern_review(self, context: StageContext, datasets: Dict[str, Any]) -> None:
        from ai_trading_system.domains.publish.breakout_pattern_review import build_breakout_pattern_review
        from ai_trading_system.pipeline.contracts import compute_file_hash
        from ai_trading_system.platform.db.paths import get_domain_paths

        state = {"status": "not_published"}
        datasets["breakout_pattern_review_state"] = state
        try:
            names = (("rank", "breakout_review_scan"), ("rank", "rank_summary"),
                     ("pattern_lane_scan", "pattern_lane_scan"), ("pattern_lane_scan", "pattern_lane_summary"))
            artifacts = [context.require_artifact(stage, name) for stage, name in names]
            if artifacts[0].attempt_number != artifacts[1].attempt_number or artifacts[2].attempt_number != artifacts[3].attempt_number:
                raise ValueError("source artifacts belong to different attempts")
            root = get_domain_paths(context.project_root, context.params.get("data_domain", "operational")).pipeline_runs_dir
            for (stage, _), artifact in zip(names, artifacts):
                expected = (root / context.run_id / stage / f"attempt_{artifact.attempt_number}").resolve()
                path = Path(artifact.uri).resolve()
                if path.parent != expected or not artifact.content_hash or compute_file_hash(path) != artifact.content_hash:
                    raise ValueError("source artifact path or hash mismatch")
            rank_summary = self._read_json_artifact(artifacts[1])
            pattern_summary = self._read_json_artifact(artifacts[3])
            task = (rank_summary.get("task_status") or {}).get("breakout_review_scan") or {}
            task_ok = task.get("status") in {"completed", "completed_empty"} or (task.get("status") == "skipped" and task.get("resumed_from_attempt"))
            if not task_ok or pattern_summary.get("status") != "completed":
                raise ValueError("source scan did not complete")
            frames = [self._read_artifact(artifacts[i]) for i in (0, 2)]
            if any(artifacts[i].row_count is None or len(frame) != int(artifacts[i].row_count) for i, frame in zip((0, 2), frames)):
                raise ValueError("source row count mismatch")
            if not frames[0].empty:
                if "review_status" not in frames[0] or not frames[0]["review_status"].astype(str).str.startswith("REVIEW_ONLY").all():
                    raise ValueError("breakout source is not review-only")
            if not frames[1].empty and "as_of_date" not in frames[1]:
                raise ValueError("pattern source session is missing")
            if any(not frame.empty and "as_of_date" in frame and not frame["as_of_date"].astype(str).eq(context.run_date).all() for frame in frames):
                raise ValueError("source session mismatch")
            datasets["breakout_pattern_review_rows"] = build_breakout_pattern_review(*frames, session=context.run_date)
            datasets["breakout_pattern_source_hashes"] = sorted(a.content_hash for a in artifacts)
            datasets["breakout_pattern_review_ready"] = True
            state.update(status="ready", breakout_rows=len(frames[0]), pattern_rows=len(frames[1]), source_run_id=context.run_id)
        except Exception as exc:
            state.update(reason=str(exc))

    def _attach_sync_freshness(self, context: StageContext, datasets: Dict[str, Any]) -> None:
        """Read-only data-sync freshness strip for ``00_Decision`` and local summaries."""
        try:
            from ai_trading_system.domains.publish.sync_freshness import collect_sync_freshness

            datasets["sync_freshness"] = collect_sync_freshness(
                project_root=context.project_root,
                run_date=context.run_date,
                data_domain=context.params.get("data_domain", "operational"),
            )
        except Exception:
            datasets["sync_freshness"] = None

    def _attach_queue_evidence(self, context: StageContext, datasets: Dict[str, Any]) -> None:
        """Optional outcome-by-queue scoreboard; absence leaves the tab saying so."""
        datasets["decision_queue_evidence"] = None
        datasets["decision_source_hashes"] = list(datasets.get("daily_review_source_hashes") or [])
        try:
            from ai_trading_system.pipeline.contracts import compute_file_hash
            from ai_trading_system.platform.db.paths import get_domain_paths

            paths = get_domain_paths(project_root=context.project_root, data_domain=context.params.get("data_domain", "operational"))
            path = paths.reports_dir / "daily_review_outcomes" / "queue_scoreboard.csv"
            if path.exists():
                datasets["decision_queue_evidence"] = pd.read_csv(path, keep_default_na=False)
                datasets["decision_source_hashes"].append(compute_file_hash(path))
        except Exception:  # evidence is advisory; never block the tab
            datasets["decision_queue_evidence"] = None

    def _attach_daily_review_data(self, context: StageContext, datasets: Dict[str, Any]) -> None:
        state = {"status": "disabled"}
        datasets["daily_review_state"] = state
        if context.params.get("daily_review_mode", "off") != "shadow":
            return
        try:
            from ai_trading_system.domains.opportunities.daily_review import POLICY_HASH
            from ai_trading_system.pipeline.contracts import compute_file_hash
            from ai_trading_system.pipeline.stages.daily_review import verify_pack

            names = ("daily_review_list", "daily_review_changes", "daily_review_summary")
            artifacts = [context.require_artifact("daily_review", n) for n in names]
            if len({a.attempt_number for a in artifacts}) != 1:
                raise ValueError("daily-review artifacts belong to different attempts")
            for artifact in artifacts:
                if not artifact.content_hash or compute_file_hash(Path(artifact.uri)) != artifact.content_hash:
                    raise ValueError("daily-review artifact hash mismatch")
            summary = json.loads(Path(artifacts[2].uri).read_text(encoding="utf-8"))
            if (summary.get("status") not in {"complete", "degraded"} or summary.get("shadow_only") is not True
                    or summary.get("session") != context.run_date or summary.get("run_id") != context.run_id
                    or summary.get("policy_hash") != POLICY_HASH
                    or str(summary.get("calendar", {}).get("status", "")).upper() != "PASS"):
                raise ValueError("daily-review summary did not pass publication gate")
            frames = [pd.read_csv(a.uri, keep_default_na=False) for a in artifacts[:2]]
            if any(a.row_count is None or len(f) != int(a.row_count) for a, f in zip(artifacts, frames)):
                raise ValueError("daily-review artifact row count mismatch")
            if not verify_pack(*(f.to_dict("records") for f in frames), summary):
                raise ValueError("daily-review decision pack mismatch")
            datasets.update(daily_review_rows=frames[0], daily_review_changes=frames[1],
                            daily_review_summary=summary, daily_review_ready=True,
                            daily_review_source_hashes=sorted(a.content_hash for a in artifacts))
            state.update(status="ready", source_status=summary["status"], rows=len(frames[0]),
                         source_run_id=context.run_id)
            self._attach_queue_evidence(context, datasets)
        except Exception as exc:
            state.update(status="not_published", reason=str(exc))

    def _read_json_artifact_safe(self, artifact: StageArtifact | None) -> Dict[str, Any]:
        if artifact is None:
            return {}
        try:
            return self._read_json_artifact(artifact)
        except Exception:
            return {}

    def _overlay_events_on_dashboard(
        self,
        dashboard_payload: Dict[str, Any],
        signals: list[dict[str, Any]],
        snapshot_events: list[dict[str, Any]],
    ) -> None:
        by_symbol: dict[str, list[dict[str, Any]]] = {}
        events_index: list[dict[str, Any]] = []
        for sig in signals:
            trigger = sig.get("trigger") or {}
            symbol = str(trigger.get("symbol") or "").upper()
            if not symbol:
                continue
            by_symbol.setdefault(symbol, []).append(sig)
            events_index.append({
                "symbol": symbol,
                "trigger_type": trigger.get("trigger_type"),
                "severity": sig.get("severity"),
                "top_category": sig.get("top_category"),
                "materiality_label": sig.get("materiality_label"),
                "event_count": sig.get("event_count"),
                "suppressed": sig.get("suppressed"),
            })
        for row in snapshot_events:
            symbol = str(row.get("symbol") or "").upper()
            if symbol and symbol not in by_symbol:
                events_index.append({
                    "symbol": symbol,
                    "trigger_type": "market_snapshot",
                    "severity": _snapshot_severity(row),
                    "top_category": row.get("category"),
                    "materiality_label": row.get("materiality_label"),
                    "event_count": 1,
                    "suppressed": False,
                })
        for value in dashboard_payload.values():
            if not isinstance(value, list):
                continue
            for row in value:
                if not isinstance(row, dict):
                    continue
                symbol = str(row.get("symbol") or row.get("symbol_id") or row.get("ticker") or "").upper()
                if symbol in by_symbol:
                    row["events"] = by_symbol[symbol]
        dashboard_payload["events_index"] = events_index

    def _read_artifact(self, artifact: StageArtifact) -> pd.DataFrame:
        try:
            return pd.read_csv(Path(artifact.uri))
        except EmptyDataError:
            expected_rows = artifact.row_count if artifact.row_count is not None else artifact.metadata.get("row_count")
            if expected_rows and int(expected_rows) > 0:
                raise PublishStageError(
                    f"Artifact {artifact.artifact_type} at {artifact.uri} is empty but metadata expected {expected_rows} rows."
                )
            return pd.DataFrame()

    def _read_json_artifact(self, artifact: StageArtifact) -> Dict[str, Any]:
        with Path(artifact.uri).open("r", encoding="utf-8") as handle:
            return json.load(handle)

    def _ensure_fundamental_artifact_fallback(self, context: StageContext) -> dict[str, StageArtifact]:
        """Best-effort publish fallback when the run skipped the fundamentals stage.

        The canonical flow remains fundamentals stage -> publish stage. This
        fallback prevents silent Google Sheets omissions on runs that publish
        directly from rank artifacts while the Screener cache is present.
        """
        if context.artifacts.get("fundamentals"):
            return {}
        if not bool(context.params.get("enable_fundamental_publish_fallback", True)):
            return {}
        try:
            from ai_trading_system.domains.fundamentals.insight_readmodels import (
                refresh_fundamental_insight_readmodels,
            )
            from ai_trading_system.domains.fundamentals.screener_store import default_screener_db_path
            from ai_trading_system.platform.db.paths import get_domain_paths

            paths = get_domain_paths(project_root=context.project_root, data_domain=context.params.get("data_domain", "operational"))
            screener_db = Path(
                str(
                    context.params.get("screener_financials_db_path")
                    or context.params.get("fundamental_screener_db_path")
                    or default_screener_db_path(context.project_root)
                )
            )
            if not screener_db.is_absolute():
                screener_db = context.project_root / screener_db
            if not screener_db.exists():
                return {}
            output_dir = context.output_dir() / "fundamentals"
            summary = refresh_fundamental_insight_readmodels(
                screener_db_path=screener_db,
                fundamentals_db_path=context.params.get("fundamentals_duckdb_path") or (paths.root_dir / "fundamentals.duckdb"),
                ohlcv_db_path=paths.ohlcv_db_path,
                master_db_path=paths.master_db_path,
                from_date=context.params.get("fundamental_insights_from_date"),
                to_date=context.params.get("fundamental_insights_to_date") or context.run_date,
                output_dir=output_dir,
                project_root=context.project_root,
            )
        except Exception:
            return {}

        artifacts: dict[str, StageArtifact] = {}
        for artifact_type, path_text in dict(summary.get("artifacts") or {}).items():
            if artifact_type not in FUNDAMENTAL_ARTIFACT_TYPES:
                continue
            path = Path(path_text)
            if not path.exists():
                continue
            row_count = None
            if path.suffix.lower() != ".json":
                try:
                    row_count = len(pd.read_csv(path))
                except Exception:
                    row_count = None
            artifacts[artifact_type] = StageArtifact.from_file(
                artifact_type,
                path,
                row_count=row_count,
                metadata={"source": "publish_fundamental_fallback"},
                attempt_number=context.attempt_number,
            )
        return artifacts

    def _build_handlers(
        self,
        context: StageContext,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Callable[[StageContext, StageArtifact, Dict[str, pd.DataFrame]], Dict[str, Any] | bool | None]]:
        if self.channel_handlers is not None:
            return self.channel_handlers
        if bool(context.params.get("local_publish", False)):
            return {"local_summary": self._publish_local_summary}

        handlers: Dict[str, Callable[[StageContext, StageArtifact, Dict[str, pd.DataFrame]], Dict[str, Any] | bool | None]] = {
            "google_sheets_portfolio": self._publish_portfolio,
            "telegram_summary": self._publish_telegram_summary,
        }
        if datasets.get("dashboard_payload") or not datasets.get("ranked_signals", pd.DataFrame()).empty:
            handlers["google_sheets_dashboard"] = self._publish_dashboard_payload
        if datasets.get("final_review_pilot_ready") is True:
            handlers["google_sheets_final_review_pilot"] = self._publish_final_review_pilot
        if datasets.get("daily_review_ready") is True:
            handlers["google_sheets_daily_review_pilot"] = self._publish_daily_review
            # After the pilot so 00_Decision keeps the first tab position.
            handlers["google_sheets_decision"] = self._publish_decision
        if datasets.get("breakout_pattern_review_ready") is True:
            handlers["google_sheets_breakout_pattern_review"] = self._publish_breakout_pattern_review
        has_fundamentals = any(
            isinstance(datasets.get(name), pd.DataFrame) and not datasets.get(name).empty
            for name in (
                "great_results",
                "great_results_latest",
                "turnaround_candidates",
                "turnaround_candidates_latest",
                "compounder_candidates",
                "compounder_candidates_latest",
                "sector_earnings_leadership",
                "sector_earnings_latest",
                "sector_valuation_daily",
                "sector_valuation_latest",
                "universe_valuation_daily",
                "universe_valuation_latest",
                "valuation_cycle_features",
                "valuation_cycle_latest",
            )
        ) or bool(datasets.get("fundamental_dashboard_payload"))
        if has_fundamentals and bool(context.params.get("publish_raw_fundamental_sheets", False)):
            handlers["google_sheets_fundamentals"] = self._publish_fundamental_dashboard
        # Watchlist and investigator rows are rendered inside the fixed
        # operator workbook by google_sheets_dashboard. Do not register legacy
        # multi-tab channels during normal publish.
        if bool(context.params.get("publish_quantstats", True)):
            handlers["quantstats_dashboard_tearsheet"] = self._publish_quantstats_dashboard
        if bool(context.params.get("publish_weekly_pdf", False)):
            handlers["weekly_pdf"] = self._publish_weekly_pdf
            # weekly_pdf writes only to the per-attempt directory and has no
            # external side effects, so each publish attempt should produce
            # a fresh report regardless of delivery dedup state.
            existing = list(context.params.get("bypass_dedupe_channels") or [])
            if "weekly_pdf" not in existing:
                existing.append("weekly_pdf")
                context.params["bypass_dedupe_channels"] = existing
        return handlers

    def _publish_local_summary(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.watchlist_digest import render_watchlist_markdown

        watchlist_path = context.output_dir() / "watchlist_digest.md"
        watchlist_path.write_text(
            render_watchlist_markdown(datasets.get("watchlist_candidates", pd.DataFrame())),
            encoding="utf-8",
        )
        return {
            "report_id": f"local-{context.run_id}",
            "trust_status": datasets.get("publish_trust_status", "unknown"),
            "watchlist_digest": str(watchlist_path),
            "sync_freshness": (datasets.get("sync_freshness") or {}).get("strip"),
        }

    def _publish_daily_review(self, context, rank_artifact, datasets):
        from ai_trading_system.domains.publish.channels.daily_review import publish_daily_review

        return publish_daily_review(datasets["daily_review_rows"], datasets["daily_review_changes"],
                                    datasets["daily_review_summary"], run_id=context.run_id, run_date=context.run_date)

    def _publish_decision(self, context, rank_artifact, datasets):
        from ai_trading_system.domains.publish.channels.decision import publish_decision

        return publish_decision(
            datasets["daily_review_rows"],
            datasets["daily_review_changes"],
            datasets["daily_review_summary"],
            datasets.get("dashboard_payload") or {},
            datasets.get("decision_queue_evidence"),
            run_id=context.run_id,
            run_date=context.run_date,
            sync_freshness=datasets.get("sync_freshness"),
        )

    def _publish_breakout_pattern_review(self, context, rank_artifact, datasets):
        from ai_trading_system.domains.publish.channels.google_sheets import publish_breakout_pattern_review

        return publish_breakout_pattern_review(datasets["breakout_pattern_review_rows"], run_id=context.run_id, run_date=context.run_date)

    def _publish_final_review_pilot(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, Any],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.google_sheets import publish_final_review_pilot

        result = publish_final_review_pilot(
            datasets.get("final_review_pilot_rows", pd.DataFrame()),
            datasets.get("final_review_pilot_summary", {}),
            run_id=context.run_id,
            run_date=context.run_date,
        )
        if not result:
            raise RuntimeError("final-review pilot publish returned no delivery result")
        return result

    def _publish_stock_scan(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.google_sheets import publish_stock_scan

        if not publish_stock_scan(datasets["stock_scan"]):
            raise RuntimeError("stock scan publish returned False")
        return {"report_id": "stock_scan_sheet"}

    def _publish_dashboard_payload(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.dashboard import publish_dashboard_payload
        from ai_trading_system.domains.publish.channels.weekly_pdf import metrics as weekly_metrics

        weekly_data = self._load_weekly_report_data(context, datasets)
        prior_ranked_df = pd.DataFrame()
        prior_watchlist_df = self._load_prior_watchlist(context)
        pattern_df = datasets.get("pattern_scan") if isinstance(datasets.get("pattern_scan"), pd.DataFrame) else pd.DataFrame()
        failed_breakouts_df = pd.DataFrame()
        rank_summary = self._read_json_artifact_safe(context.artifact_for("rank", "rank_summary"))
        if weekly_data is not None:
            prior_ranked_df = weekly_data.prior_ranked_signals
            if pattern_df.empty:
                pattern_df = weekly_data.pattern_scan
            failed_breakouts_df = weekly_metrics.detect_failed_breakouts(
                weekly_data.breakout_scan,
                weekly_data.prior_breakouts_per_run,
                weekly_data.ranked_signals,
                top_n=25,
            )

        result = publish_dashboard_payload(
            datasets.get("dashboard_payload", {}),
            project_root=context.project_root,
            run_date=context.run_date,
            ranked_df=datasets.get("ranked_signals"),
            breakout_df=datasets.get("breakout_scan"),
            stock_scan_df=datasets.get("stock_scan"),
            sector_df=datasets.get("sector_dashboard"),
            prior_ranked_df=prior_ranked_df,
            failed_breakouts_df=failed_breakouts_df,
            pattern_df=pattern_df,
            watchlist_df=datasets.get("watchlist_candidates"),
            candidate_tracker_df=datasets.get("candidate_tracker_current"),
            investigator_scores_df=datasets.get("investigator_scores"),
            investigator_repeat_df=datasets.get("investigator_repeat_tracker"),
            investigator_active_df=datasets.get("investigator_active_watchlist"),
            investigator_trap_df=datasets.get("investigator_trap_log"),
            investigator_final_gate_df=datasets.get("investigator_final_3q_gate"),
            investigator_performance_summary_df=datasets.get("investigator_performance_summary"),
            fundamental_thesis_df=datasets.get("fundamental_thesis_universe"),
            technical_evidence_df=datasets.get("technical_evidence_labels"),
            technical_evidence_cohorts_df=datasets.get("technical_evidence_cohorts"),
            sector_rotation_df=datasets.get("sector_rotation"),
            industry_rotation_df=datasets.get("industry_rotation"),
            investigator_payload=datasets.get("investigator_payload"),
            decision_bundle=datasets.get("decision_bundle"),
            ranking_feedback=self._load_ranking_feedback(context),
            rank_artifact_uri=rank_artifact.uri,
            run_id=context.run_id,
            rank_summary=rank_summary,
            prior_watchlist_df=prior_watchlist_df,
            stage1_operator_bundle=datasets.get("stage1_operator_bundle"),
        )
        return {
            "report_id": "dashboard_sheet",
            "sheet_name": result.get("sheet_name") if isinstance(result, dict) else None,
            "google_sheets_quota_limited": result.get("google_sheets_quota_limited") if isinstance(result, dict) else False,
            "retry_recommended_after_seconds": result.get("retry_recommended_after_seconds") if isinstance(result, dict) else None,
            "sheets_requests_attempted": result.get("sheets_requests_attempted", 0) if isinstance(result, dict) else 0,
            "sheets_rows_written": result.get("sheets_rows_written", 0) if isinstance(result, dict) else 0,
            "google_sheets_error": result.get("google_sheets_error") if isinstance(result, dict) else None,
            "daily_report": result.get("daily_report") if isinstance(result, dict) else None,
        }

    def _load_prior_watchlist(self, context: StageContext) -> pd.DataFrame:
        try:
            from ai_trading_system.domains.publish.channels.weekly_pdf import history

            current_date = history.parse_run_date(context.run_id)
            if current_date is None and context.run_date:
                current_date = datetime.fromisoformat(str(context.run_date)).date()
            if current_date is None:
                return pd.DataFrame()
            pipeline_runs_dir = history.resolve_pipeline_runs_dir(
                context.project_root,
                data_domain=str(context.params.get("data_domain", "operational")),
            )
            prior_runs = [
                run
                for run in history.list_pipeline_runs(pipeline_runs_dir)
                if run.run_id != context.run_id and run.run_date < current_date
            ]
            if not prior_runs:
                return pd.DataFrame()
            prior = prior_runs[-1]
            path = prior.rank_attempt_dir / "watchlist_candidates.csv"
            if not path.exists():
                return pd.DataFrame()
            return pd.read_csv(path)
        except Exception:
            return pd.DataFrame()

    def _load_ranking_feedback(self, context: StageContext) -> Dict[str, Any]:
        artifact = context.artifact_for("perf_tracker", "perf_tracker_ranking_feedback_summary")
        if artifact is not None:
            payload = self._read_json_artifact_safe(artifact)
            if payload:
                return payload
        try:
            from ai_trading_system.research.perf_tracker.reports import build_ranking_feedback_summary

            return build_ranking_feedback_summary(project_root=context.project_root)
        except Exception as exc:
            return {
                "status": "missing",
                "as_of": None,
                "lookback_days": 180,
                "rank_bucket_rows": [],
                "factor_ic_rows": [],
                "bucket_rows": [],
                "drift_rows": [],
                "recommendations": [],
                "warnings": [f"ranking feedback unavailable: {exc}"],
            }

    def _publish_sector_dashboard(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.google_sheets import publish_sector_dashboard

        if not publish_sector_dashboard(datasets["sector_dashboard"]):
            raise RuntimeError("sector dashboard publish returned False")
        return {"report_id": "sector_dashboard_sheet"}

    def _publish_watchlist(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.google_sheets import publish_watchlist_candidates

        if not publish_watchlist_candidates(datasets["watchlist_candidates"], decision_bundle=datasets.get("decision_bundle")):
            raise RuntimeError("watchlist publish returned False")
        return {"report_id": "watchlist_candidates_sheet"}

    def _publish_fundamental_watchlist(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.google_sheets import publish_fundamental_watchlist

        if not publish_fundamental_watchlist(datasets["fundamental_watchlist_candidates"]):
            raise RuntimeError("fundamental watchlist publish returned False")
        return {"report_id": "fundamental_watchlist_sheet"}

    def _publish_fundamental_dashboard(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.google_sheets import publish_fundamental_dashboard

        datasets["fundamental_publish_universe_id"] = context.params.get(
            "fundamental_publish_universe_id",
            "UNIV_TOP1000_MCAP",
        )
        datasets["fundamental_publish_years"] = int(context.params.get("fundamental_publish_years", 5) or 5)
        if not publish_fundamental_dashboard(datasets):
            raise RuntimeError("fundamental dashboard publish returned False")
        return {"report_id": "fundamental_dashboard_sheet"}

    def _publish_investigator(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.google_sheets import publish_investigator

        if not publish_investigator(
            {
                "Investigator Today": datasets.get("investigator_scores", pd.DataFrame()),
                "Repeat Tracker": datasets.get("investigator_repeat_tracker", pd.DataFrame()),
                "Active Investigator List": datasets.get("investigator_active_watchlist", pd.DataFrame()),
                "High Conviction": datasets.get("investigator_high_conviction", pd.DataFrame()),
                "Trap Log": datasets.get("investigator_trap_log", pd.DataFrame()),
                "Final 3Q Gate": datasets.get("investigator_final_3q_gate", pd.DataFrame()),
                "Investigator Performance": datasets.get("investigator_performance_summary", pd.DataFrame()),
                "Archive": datasets.get("investigator_archive", pd.DataFrame()),
            }
        ):
            raise RuntimeError("investigator publish returned False")
        return {"report_id": "investigator_sheets"}

    def _publish_publish_log(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.google_sheets import publish_log_sheet

        bundle = datasets.get("decision_bundle")
        if bundle is None:
            return {"report_id": "publish_log_sheet", "status": "skipped", "reason": "decision_bundle_missing"}
        if not publish_log_sheet(bundle):
            raise RuntimeError("publish log publish returned False")
        return {"report_id": "publish_log_sheet"}

    def _publish_run_log(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        targets: list[dict[str, Any]],
    ) -> str | None:
        if bool(context.params.get("disable_google_sheets_run_log", False)):
            return None
        if not targets:
            return None
        try:
            from ai_trading_system.domains.publish.channels.google_sheets import publish_run_log_sheet

            logged_at = datetime.now(timezone.utc).isoformat()
            rows = [
                {
                    "logged_at": logged_at,
                    "run_id": context.run_id,
                    "run_date": context.run_date,
                    "channel": target.get("channel"),
                    "delivery_role": target.get("delivery_role"),
                    "status": target.get("status"),
                    "attempt_number": target.get("attempt_number"),
                    "artifact_hash": target.get("artifact_hash") or rank_artifact.content_hash,
                    "dedupe_key": target.get("dedupe_key"),
                    "artifact_uri": target.get("artifact_uri") or rank_artifact.uri,
                    "external_message_id": target.get("external_message_id"),
                    "external_report_id": target.get("external_report_id"),
                    "error_message": target.get("error_message"),
                }
                for target in targets
            ]
            if not publish_run_log_sheet(rows):
                return "google_sheets_publish_log: run log publish returned False"
        except Exception as exc:
            return f"google_sheets_publish_log: {exc}"
        return None

    def _publish_portfolio(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.pipeline import daily_pipeline

        result = daily_pipeline.run_portfolio_analysis()
        if not isinstance(result, dict) or not bool(result.get("ok")):
            raise RuntimeError(str((result or {}).get("error") or "Portfolio publish failed"))
        return {"report_id": "portfolio_sheet", "positions": result.get("positions")}

    def _publish_quantstats_dashboard(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.quantstats import publish_dashboard_quantstats_tearsheet

        result = publish_dashboard_quantstats_tearsheet(
            project_root=context.project_root,
            run_id=context.run_id,
            run_date=context.run_date,
            top_n=int(context.params.get("quantstats_top_n", 20)),
            min_overlap=int(context.params.get("quantstats_min_overlap", 5)),
            max_runs=int(context.params.get("quantstats_max_runs", 240)),
            latest_ranked_df=datasets.get("ranked_signals"),
            latest_breakout_df=datasets.get("breakout_scan"),
            latest_sector_df=datasets.get("sector_dashboard"),
            breadth_start_date=str(context.params.get("quantstats_breadth_start_date", "2018-01-01")),
            write_core_quantstats_html=bool(context.params.get("quantstats_write_core_html", False)),
        )
        if not result.get("ok"):
            error_code = str(result.get("error", "quantstats tear sheet publish failed"))
            non_critical = {
                "insufficient_rank_history_for_tearsheet",
                "pipeline_runs_dir_missing",
                "quantstats_not_available",
            }
            if error_code in non_critical and not bool(context.params.get("quantstats_required", False)):
                return {
                    "report_id": "quantstats_dashboard_tearsheet",
                    "status": "skipped",
                    "reason": error_code,
                }
            raise RuntimeError(error_code)
        return {
            "report_id": "quantstats_dashboard_tearsheet",
            "tearsheet_path": result.get("tearsheet_path"),
            "observations": result.get("observations"),
        }

    def _publish_weekly_pdf(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.weekly_pdf import publish_weekly_pdf

        return publish_weekly_pdf(context, rank_artifact, datasets)

    def _publish_telegram_summary(
        self,
        context: StageContext,
        rank_artifact: StageArtifact,
        datasets: Dict[str, pd.DataFrame],
    ) -> Dict[str, Any]:
        from ai_trading_system.domains.publish.channels.telegram import TelegramReporter

        reporter = TelegramReporter(report_dir=context.project_root / "reports")
        telegram_datasets = dict(datasets)
        telegram_datasets["ranked_signals_full"] = datasets.get("ranked_signals")
        weekly_data = self._load_weekly_report_data(context, datasets)
        if weekly_data is not None:
            telegram_datasets["prior_ranked_signals"] = weekly_data.prior_ranked_signals
            telegram_datasets["prior_breakouts_per_run"] = weekly_data.prior_breakouts_per_run
        publish_rows = pd.DataFrame(datasets.get("publish_rows_telegram", []))
        if not publish_rows.empty:
            telegram_datasets["ranked_signals"] = publish_rows
        bundle = datasets.get("decision_bundle")
        if bundle is not None and getattr(bundle, "telegram_digest", None):
            message = str(bundle.telegram_digest)
        else:
            message = str(datasets.get("insight_telegram_summary") or "").strip()
        if message and bundle is None:
            watchlist_df = datasets.get("watchlist_candidates", pd.DataFrame())
            if isinstance(watchlist_df, pd.DataFrame) and not watchlist_df.empty:
                from ai_trading_system.domains.publish.channels.watchlist_digest import render_watchlist_telegram

                message = message.rstrip() + "\n\n" + render_watchlist_telegram(watchlist_df, top_n=10)
        else:
            message = self._build_telegram_tearsheet(context, telegram_datasets)
        pulse = render_fundamental_pulse(telegram_datasets)
        if pulse and "Fundamental Pulse" not in message:
            message = message.rstrip() + "\n\n" + pulse
        if not reporter.send_message(message):
            detail = reporter.last_error or "unknown Telegram error"
            if reporter.last_health_check and reporter.last_health_check.get("status") == "failed":
                detail = f"{detail} | precheck={reporter.last_health_check.get('kind')}"
            raise RuntimeError(f"send_message returned False: {detail}")
        return {
            "message_id": f"telegram-{context.run_id}",
            "delivery_role": self.CHANNEL_ROLES["telegram_summary"],
        }

    def _build_telegram_tearsheet(
        self,
        context: StageContext,
        datasets: Dict[str, pd.DataFrame],
    ) -> str:
        return build_telegram_summary(run_date=context.run_date, datasets=datasets)

    def _attach_decision_bundle(self, context: StageContext, datasets: Dict[str, Any]) -> None:
        from ai_trading_system.domains.publish.dashboard import _load_operational_breadth
        from ai_trading_system.domains.publish.channels.weekly_pdf import metrics as weekly_metrics

        weekly_data = self._load_weekly_report_data(context, datasets)
        failed_breakouts_df = pd.DataFrame()
        if weekly_data is not None:
            failed_breakouts_df = weekly_metrics.detect_failed_breakouts(
                weekly_data.breakout_scan,
                weekly_data.prior_breakouts_per_run,
                weekly_data.ranked_signals,
                top_n=25,
            )
        breadth_df = _load_operational_breadth(context.project_root)
        event_frame = self._decision_event_frame(datasets)
        datasets["decision_bundle"] = build_publish_decision_bundle(
            run_date=context.run_date,
            ranked_signals=datasets.get("ranked_signals"),
            breakout_scan=datasets.get("breakout_scan"),
            pattern_scan=datasets.get("pattern_scan"),
            stock_scan=datasets.get("stock_scan"),
            sector_dashboard=datasets.get("sector_dashboard"),
            event_frame=event_frame,
            breadth_frame=breadth_df,
            watchlist_frame=datasets.get("watchlist_candidates"),
            candidate_tracker_frame=datasets.get("candidate_tracker_current"),
            trust_status=str(datasets.get("publish_trust_status") or "unknown"),
            failed_breakouts=failed_breakouts_df,
            insight_text=str(datasets.get("insight_telegram_summary") or ""),
            market_direction=(datasets.get("dashboard_payload") or {}).get("market_direction", {}),
            market_regime_phase=(datasets.get("dashboard_payload") or {}).get("market_regime_phase", {}),
        )

    def _decision_event_frame(self, datasets: Dict[str, Any]) -> pd.DataFrame:
        rows: list[dict[str, Any]] = []
        snapshot = datasets.get("market_events_snapshot") or {}
        for row in list(snapshot.get("events") or []):
            if isinstance(row, dict):
                rows.append(dict(row))
        for sig in list(datasets.get("enriched_event_signals") or []):
            if not isinstance(sig, dict):
                continue
            trigger = sig.get("trigger") or {}
            rows.append(
                {
                    "symbol": trigger.get("symbol"),
                    "category": sig.get("top_category") or trigger.get("trigger_type"),
                    "severity": sig.get("severity"),
                    "materiality_label": sig.get("materiality_label"),
                    "tier": sig.get("tier"),
                    "title": sig.get("summary") or sig.get("title"),
                    "event_hash": ",".join(str(item) for item in list(sig.get("event_hashes") or [])),
                }
            )
        return pd.DataFrame(rows)

    def _load_weekly_report_data(
        self,
        context: StageContext,
        datasets: Dict[str, Any],
    ) -> Any | None:
        """Best-effort weekly intelligence load shared by publish channels."""
        try:
            from ai_trading_system.domains.publish.channels.weekly_pdf.data_loader import load_report_data

            return load_report_data(context, datasets)
        except Exception:
            return None


def _snapshot_severity(row: dict[str, Any]) -> str:
    if row.get("materiality_label") in {"critical", "high"}:
        return "high"
    if row.get("tier") == "A":
        return "high"
    if row.get("tier") == "B":
        return "medium"
    return "low-info"


def _frame_len(value: Any) -> int:
    return int(len(value)) if isinstance(value, pd.DataFrame) else 0


def _first_frame(datasets: Dict[str, Any], *names: str) -> pd.DataFrame:
    for name in names:
        value = datasets.get(name)
        if isinstance(value, pd.DataFrame) and not value.empty:
            return value
    return pd.DataFrame()


def _has_fundamental_tracking_watchlist(value: Any) -> bool:
    if not isinstance(value, pd.DataFrame) or value.empty:
        return False
    if "watchlist_bucket" not in value.columns:
        return False
    bucket = value["watchlist_bucket"].astype(str)
    return bool(bucket.str.match(r"^F[1-4]_").any())


def _latest_frame(value: Any, date_col: str) -> pd.DataFrame:
    if not isinstance(value, pd.DataFrame) or value.empty or date_col not in value.columns:
        return pd.DataFrame()
    frame = value.copy()
    frame.loc[:, date_col] = pd.to_datetime(frame[date_col], errors="coerce")
    latest = frame[date_col].max()
    if pd.isna(latest):
        return frame
    return frame[frame[date_col].eq(latest)]


def _safe_float(value: Any) -> float | None:
    try:
        if pd.isna(value):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None
