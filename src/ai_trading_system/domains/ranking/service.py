"""Service-layer orchestration for the rank stage."""

from __future__ import annotations

import hashlib
import json
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Optional

import pandas as pd
from pandas.util import hash_pandas_object

from ai_trading_system.platform.db.paths import ensure_domain_layout
from ai_trading_system.platform.logging.logger import logger
from ai_trading_system.pipeline.contracts import TrustConfidenceEnvelope
from ai_trading_system.pipeline.contracts import StageArtifact, StageContext, StageResult
from ai_trading_system.domains.ranking.payloads import (
    attach_phase1_market_breadth_to_payload,
    attach_market_direction_to_payload,
    attach_market_regime_phase_to_payload,
    augment_dashboard_payload_with_ml,
    build_dashboard_payload,
    summarize_task_statuses,
)
from ai_trading_system.domains.ranking.contracts import RANK_INPUT_CONTRACT_VERSION
from ai_trading_system.domains.features.phase1 import PHASE1_SYMBOL_COLUMNS
from ai_trading_system.analytics.regime import (
    MarketRegimeFreshnessError,
    MarketRegimeSnapshot,
    RegimeProfile,
    build_market_direction,
    compute_market_regime_snapshot,
    compute_regime_phase,
    load_regime_profile,
    regime_disagreement,
    resolve_previous_regime,
)
from ai_trading_system.analytics.regime.profiles import load_risk_matrix


TASK_FILE_MAP = {
    "rank_core": ("ranked_signals", "csv"),
    "rank_universe": ("ranked_universe", "csv"),
    "breakout_scan": ("breakout_scan", "csv"),
    "breakout_review_scan": ("breakout_review_scan", "csv"),
    "pattern_scan": ("pattern_scan", "csv"),
    "early_accumulation_scan": ("early_accumulation_scan", "csv"),
    "stage1_scan": ("stage1_scan", "csv"),
    "stock_scan": ("stock_scan", "csv"),
    "sector_dashboard": ("sector_dashboard", "csv"),
    "sector_rotation": ("sector_rotation", "csv"),
    "watchlist_prefilter": ("watchlist_prefilter", "csv"),
    "watchlist_rejections": ("watchlist_rejections", "csv"),
    "watchlist_catalyst": ("watchlist_catalyst", "json"),
    "watchlist_final": ("watchlist_candidates", "csv"),
    "dashboard_payload": ("dashboard_payload", "json"),
}


def resolve_rank_exchanges(params: dict[str, Any]) -> list[str]:
    """Resolve the trusted exchange universe for one ranking decision."""
    raw = params.get("rank_exchanges") or params.get("exchanges")
    if isinstance(raw, str):
        requested = [item.strip().upper() for item in raw.split(",") if item.strip()]
    elif raw:
        requested = [str(item).strip().upper() for item in raw if str(item).strip()]
    else:
        primary = str(params.get("exchange", "NSE")).strip().upper() or "NSE"
        requested = [primary]
        if (
            bool(params.get("include_bse", False))
            and str(params.get("data_domain", "operational")) == "operational"
            and primary == "NSE"
        ):
            requested.append("BSE")
    supported = {"NSE", "BSE"}
    unsupported = sorted(set(requested) - supported)
    if unsupported:
        raise ValueError(f"Unsupported rank exchanges: {unsupported}")
    return list(dict.fromkeys(requested))


def attach_rank_confidence_from_features(frame: pd.DataFrame) -> pd.DataFrame:
    """Propagate feature confidence when rank confidence is absent."""
    output = frame.copy()
    if "feature_confidence" in output.columns and "rank_confidence" not in output.columns:
        output.loc[:, "rank_confidence"] = pd.to_numeric(output["feature_confidence"], errors="coerce")
    return output


def _normalize_symbol_frame(frame: pd.DataFrame | None) -> pd.DataFrame:
    if frame is None or frame.empty:
        return pd.DataFrame(columns=["symbol_id"])
    output = frame.copy()
    if "symbol_id" not in output.columns:
        for candidate in ("Symbol", "symbol", "index"):
            if candidate in output.columns:
                output.loc[:, "symbol_id"] = output[candidate]
                break
    if "symbol_id" not in output.columns:
        return pd.DataFrame(columns=["symbol_id"])
    output.loc[:, "symbol_id"] = output["symbol_id"].astype(str)
    return output


def _bool_series(frame: pd.DataFrame, column: str) -> pd.Series:
    if column not in frame.columns:
        return pd.Series(False, index=frame.index, dtype=bool)
    series = frame[column]
    if pd.api.types.is_bool_dtype(series):
        return series.fillna(False).astype(bool)
    if pd.api.types.is_numeric_dtype(series):
        return pd.to_numeric(series, errors="coerce").fillna(0).astype(float) > 0
    text = series.astype(str).str.strip().str.lower()
    return text.isin({"1", "true", "t", "yes", "y"})


def _records_without_duplicate_columns(frame: pd.DataFrame | None) -> list[dict[str, Any]]:
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return []
    unique = frame.loc[:, ~frame.columns.duplicated()].copy()
    return unique.to_dict(orient="records")


def _coerce_numeric_columns(frame: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    output = frame.copy()
    for column in columns:
        if column not in output.columns:
            output.loc[:, column] = pd.Series([pd.NA] * len(output), index=output.index)
        output.loc[:, column] = pd.to_numeric(output[column], errors="coerce")
    return output


def phase1_feature_warnings(
    frame: pd.DataFrame,
    *,
    label: str,
    run_date: str,
    coverage_threshold: float = 0.80,
) -> list[str]:
    """Warn when Phase 1 enrichment is stale or sparse on an output frame."""
    if frame is None or frame.empty:
        return []
    warnings: list[str] = []
    feature_cols = [column for column in PHASE1_SYMBOL_COLUMNS if column in frame.columns]
    if not feature_cols:
        warnings.append(f"phase1 features unavailable for {label}: no Phase 1 columns present")
        return warnings

    coverage = frame[feature_cols].notna().any(axis=1).mean()
    if coverage < float(coverage_threshold):
        warnings.append(
            f"phase1 feature coverage low for {label}: {coverage * 100:.1f}% < {coverage_threshold * 100:.1f}%"
        )

    if "phase1_feature_date" in frame.columns:
        dates = pd.to_datetime(frame["phase1_feature_date"], errors="coerce").dropna()
        if not dates.empty:
            latest = dates.max().date()
            target = pd.to_datetime(run_date).date()
            if latest < target:
                warnings.append(f"phase1 features stale for {label}: latest={latest} run_date={target}")
        else:
            warnings.append(f"phase1 feature date unavailable for {label}")
    else:
        warnings.append(f"phase1 feature date unavailable for {label}")
    return warnings


def apply_regime_profile_to_rank_params(
    params: dict[str, Any],
    profile: RegimeProfile | None,
) -> dict[str, Any]:
    """Return rank params with regime min_score/top_n applied."""
    output = dict(params)
    if profile is not None:
        output["min_score"] = profile.min_score
        output["top_n"] = profile.rank_top_n
        output["regime_profile"] = profile.to_dict()
    return output


def _rename_context_columns(frame: pd.DataFrame, *, prefix: str) -> pd.DataFrame:
    rename_map = {
        "exchange": f"{prefix}_exchange",
        "rel_strength_score": f"{prefix}_rel_strength_score",
        "stage2_score": f"{prefix}_stage2_score",
        "stage2_label": f"{prefix}_stage2_label",
        "close": f"{prefix}_close",
        "volume_zscore_20": f"{prefix}_volume_zscore_20",
        "volume_zscore_50": f"{prefix}_volume_zscore_50",
    }
    available = {source: target for source, target in rename_map.items() if source in frame.columns}
    return frame.rename(columns=available)


def _join_on_symbol_id(
    left: pd.DataFrame,
    right: pd.DataFrame,
    *,
    how: str,
    rsuffix: str = "",
) -> pd.DataFrame:
    """Join symbol-scoped frames without triggering pandas merge copy warnings."""
    if right.empty:
        return left.copy()
    left_frame = left.copy()
    right_frame = right.copy()
    left_frame.loc[:, "_join_symbol_id"] = left_frame["symbol_id"].astype(str)
    right_frame.loc[:, "_join_symbol_id"] = right_frame["symbol_id"].astype(str)
    left_indexed = left_frame.set_index("_join_symbol_id", drop=True)
    right_indexed = right_frame.set_index("_join_symbol_id", drop=True).drop(columns=["symbol_id"])
    overlapping = left_indexed.columns.intersection(right_indexed.columns).tolist()
    effective_suffix = rsuffix or "__right"
    joined = left_indexed.join(right_indexed, how=how, rsuffix=effective_suffix)
    if not rsuffix:
        for column in overlapping:
            right_column = f"{column}{effective_suffix}"
            joined.loc[:, column] = joined[column].combine_first(joined[right_column])
        joined = joined.drop(columns=[f"{column}{effective_suffix}" for column in overlapping])
    joined = joined.reset_index().copy()
    joined.loc[:, "symbol_id"] = joined["symbol_id"].fillna(joined["_join_symbol_id"])
    return joined.drop(columns=["_join_symbol_id"]).reset_index(drop=True).copy()


def _select_best_pattern_rows(pattern_df: pd.DataFrame | None) -> pd.DataFrame:
    frame = _normalize_symbol_frame(pattern_df)
    if frame.empty:
        return pd.DataFrame(columns=["symbol_id", "pattern_positive"])

    frame = _coerce_numeric_columns(
        frame,
        ["pattern_priority_score", "pattern_score", "rel_strength_score", "stage2_score"],
    )
    if "pattern_operational_tier" not in frame.columns:
        frame.loc[:, "pattern_operational_tier"] = "tier_2"
    lifecycle = (
        frame["pattern_lifecycle_state"].astype(str)
        if "pattern_lifecycle_state" in frame.columns
        else frame.get("pattern_state", pd.Series("", index=frame.index)).astype(str)
    )
    positive = frame.loc[
        (frame["pattern_operational_tier"].astype(str) != "suppression_only")
        & lifecycle.isin({"watchlist", "confirmed"})
    ].copy()
    if positive.empty:
        return pd.DataFrame(columns=["symbol_id", "pattern_positive"])

    positive = _rename_context_columns(positive, prefix="pattern").copy()
    positive = positive.sort_values(
        ["pattern_priority_score", "pattern_score", "pattern_rel_strength_score", "pattern_stage2_score", "symbol_id"],
        ascending=[False, False, False, False, True],
        na_position="last",
        kind="stable",
    )
    positive = positive.drop_duplicates(subset=["symbol_id"], keep="first").reset_index(drop=True).copy()
    positive.loc[:, "pattern_positive"] = True
    return positive


def _select_best_breakout_rows(breakout_df: pd.DataFrame | None) -> pd.DataFrame:
    frame = _normalize_symbol_frame(breakout_df)
    if frame.empty:
        return pd.DataFrame(columns=["symbol_id", "breakout_positive"])

    frame = _coerce_numeric_columns(frame, ["breakout_score", "rel_strength_score", "stage2_score"])
    positive = frame.loc[
        frame.get("breakout_state", pd.Series("", index=frame.index)).astype(str).isin({"qualified", "watchlist"})
    ].copy()
    if positive.empty:
        return pd.DataFrame(columns=["symbol_id", "breakout_positive"])

    positive = _rename_context_columns(positive, prefix="breakout").copy()
    positive = positive.sort_values(
        ["breakout_score", "breakout_rel_strength_score", "breakout_stage2_score", "symbol_id"],
        ascending=[False, False, False, True],
        na_position="last",
        kind="stable",
    )
    positive = positive.drop_duplicates(subset=["symbol_id"], keep="first").reset_index(drop=True).copy()
    positive.loc[:, "breakout_positive"] = True
    return positive


def build_integrated_stock_scan_view(
    *,
    ranked_df: pd.DataFrame,
    pattern_df: pd.DataFrame,
    breakout_df: pd.DataFrame,
    legacy_stock_scan_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    ranked = _normalize_symbol_frame(ranked_df)
    ranked = ranked.reset_index(drop=True).copy()
    if "rank" not in ranked.columns:
        ranked.loc[:, "rank"] = pd.Series(range(1, len(ranked) + 1), index=ranked.index, dtype="Int64")
    ranked_top_universe = set(ranked["symbol_id"].astype(str)) if not ranked.empty else set()

    pattern_best = _select_best_pattern_rows(pattern_df)
    breakout_best = _select_best_breakout_rows(breakout_df)

    merged = ranked.copy()
    if merged.empty:
        merged = pd.DataFrame(columns=["symbol_id", "rank"])
    for extra in (pattern_best, breakout_best):
        if extra.empty:
            continue
        merged = _join_on_symbol_id(merged, extra, how="outer")

    if merged.empty:
        return merged

    legacy = _normalize_symbol_frame(legacy_stock_scan_df)
    if not legacy.empty:
        legacy = legacy.drop(columns=[col for col in ("Symbol", "symbol", "index") if col in legacy.columns]).copy()
        legacy = legacy.drop_duplicates(subset=["symbol_id"], keep="first").copy()
        merged = _join_on_symbol_id(merged, legacy, how="left", rsuffix="_legacy")

    pattern_positive_mask = _bool_series(merged, "pattern_positive")
    breakout_positive_mask = _bool_series(merged, "breakout_positive")
    merged.loc[:, "pattern_positive"] = pattern_positive_mask
    merged.loc[:, "breakout_positive"] = breakout_positive_mask
    ranked_mask = merged["symbol_id"].astype(str).isin(ranked_top_universe)
    merged.loc[:, "discovered_by_pattern_scan"] = (
        ~ranked_mask
    ) & pattern_positive_mask

    for column in ("rank", "composite_score"):
        if column not in merged.columns:
            merged.loc[:, column] = pd.Series([pd.NA] * len(merged), index=merged.index)
    merged.loc[:, "rank"] = pd.to_numeric(merged["rank"], errors="coerce").astype("Int64")
    merged.loc[:, "composite_score"] = pd.to_numeric(merged["composite_score"], errors="coerce")

    for base, pattern_col, breakout_col in (
        ("exchange", "pattern_exchange", "breakout_exchange"),
        ("rel_strength_score", "pattern_rel_strength_score", "breakout_rel_strength_score"),
        ("stage2_score", "pattern_stage2_score", "breakout_stage2_score"),
        ("stage2_label", "pattern_stage2_label", "breakout_stage2_label"),
        ("close", "pattern_close", "breakout_close"),
        ("volume_zscore_20", "pattern_volume_zscore_20", "breakout_volume_zscore_20"),
        ("volume_zscore_50", "pattern_volume_zscore_50", "breakout_volume_zscore_50"),
    ):
        current = merged[base] if base in merged.columns else pd.Series([pd.NA] * len(merged), index=merged.index, dtype="object")
        pattern_series = (
            merged[pattern_col]
            if pattern_col in merged.columns
            else pd.Series([pd.NA] * len(merged), index=merged.index, dtype="object")
        )
        breakout_series = (
            merged[breakout_col]
            if breakout_col in merged.columns
            else pd.Series([pd.NA] * len(merged), index=merged.index, dtype="object")
        )
        combined = (
            current.astype("object")
            .combine_first(pattern_series.astype("object"))
            .combine_first(breakout_series.astype("object"))
        )
        if base in {"rel_strength_score", "stage2_score", "close", "volume_zscore_20", "volume_zscore_50"}:
            combined = pd.to_numeric(combined, errors="coerce")
        merged.loc[:, base] = combined

    merged = _coerce_numeric_columns(
        merged,
        [
            "rel_strength_score",
            "stage2_score",
            "close",
            "volume_zscore_20",
            "volume_zscore_50",
            "pattern_priority_score",
            "pattern_score",
            "breakout_score",
        ],
    )

    ranked_symbols = [symbol for symbol in ranked["symbol_id"].astype(str).tolist() if symbol in set(merged["symbol_id"].astype(str))]
    pattern_symbols = (
        merged.loc[(~ranked_mask) & pattern_positive_mask]
        .sort_values(
            ["pattern_priority_score", "rel_strength_score", "stage2_score", "symbol_id"],
            ascending=[False, False, False, True],
            na_position="last",
            kind="stable",
        )["symbol_id"]
        .astype(str)
        .tolist()
    )
    breakout_symbols = (
        merged.loc[
            (~ranked_mask)
            & breakout_positive_mask
            & (~pattern_positive_mask)
        ]
        .sort_values(
            ["breakout_score", "rel_strength_score", "stage2_score", "symbol_id"],
            ascending=[False, False, False, True],
            na_position="last",
            kind="stable",
        )["symbol_id"]
        .astype(str)
        .tolist()
    )
    ordered_symbols = ranked_symbols + pattern_symbols + breakout_symbols
    order_map = {symbol: position for position, symbol in enumerate(ordered_symbols)}
    merged = merged.loc[merged["symbol_id"].astype(str).isin(order_map)].copy()
    merged.loc[:, "_sort_order"] = merged["symbol_id"].astype(str).map(order_map)
    merged = merged.sort_values("_sort_order", kind="stable").drop(columns="_sort_order").reset_index(drop=True).copy()
    return merged


class RankOrchestrationService:
    """Compute rank artifacts while preserving resumability and summaries."""

    def __init__(
        self,
        operation: Optional[Callable[[StageContext], Dict[str, pd.DataFrame]]] = None,
        ml_overlay_builder: Optional[Callable[[StageContext, pd.DataFrame], Dict[str, Any]]] = None,
    ):
        self.operation = operation
        self.ml_overlay_builder = ml_overlay_builder

    def run(
        self,
        context: StageContext,
        *,
        dashboard_payload_builder: Optional[Callable[..., Dict[str, object]]] = None,
    ) -> StageResult:
        outputs = self.run_default(
            context,
            dashboard_payload_builder=dashboard_payload_builder or self.build_dashboard_payload,
        )
        stage_metadata = outputs.pop("__stage_metadata__", {})
        dashboard_payload = outputs.pop("__dashboard_payload__", None)
        outputs, stage_metadata, dashboard_payload, pending_prediction_logs = self.apply_ml_overlay(
            context=context,
            outputs=outputs,
            stage_metadata=stage_metadata,
            dashboard_payload=dashboard_payload,
        )

        from ai_trading_system.domains.ingest.onboarding_gate import pending_identities, exclude_pending
        onboarding_pending = pending_identities(
            project_root=context.project_root,
            data_domain=context.params.get("data_domain", "operational"),
        )
        for name, frame in outputs.items():
            if isinstance(frame, pd.DataFrame) and ({"symbol_id", "symbol"} & set(frame.columns)):
                outputs[name] = exclude_pending(frame, identities=onboarding_pending)
        stage_metadata["onboarding_quarantined"] = sorted(onboarding_pending)

        # Decision history is the durable source of truth.  Run artifacts are
        # emitted only after this transaction validates and commits.
        decision_persistence = None
        if context.registry is not None:
            from ai_trading_system.domains.ranking.decision_history import DecisionHistoryRepository

            decision_persistence = DecisionHistoryRepository(context.registry).persist_rank_outputs(
                context, outputs, stage_metadata=stage_metadata
            )

        artifacts = []
        metadata = {"completed_at": datetime.now(timezone.utc).isoformat()}
        output_dir = context.output_dir()
        artifact_uris: Dict[str, str] = {}

        if decision_persistence is not None:
            persistence_path = context.write_json("decision_persistence_summary.json", decision_persistence)
            artifacts.append(
                StageArtifact.from_file(
                    "decision_persistence_summary",
                    persistence_path,
                    row_count=1,
                    metadata=decision_persistence,
                    attempt_number=context.attempt_number,
                )
            )
            metadata["decision_persistence"] = decision_persistence

        for artifact_type, df in outputs.items():
            if df is None:
                continue
            path = output_dir / f"{artifact_type}.csv"
            df.to_csv(path, index=False)
            artifact_uris[artifact_type] = str(path)
            artifacts.append(
                StageArtifact.from_file(
                    artifact_type,
                    path,
                    row_count=len(df),
                    metadata={"columns": list(df.columns)},
                    attempt_number=context.attempt_number,
                )
            )
            metadata[f"{artifact_type}_rows"] = len(df)

        if pending_prediction_logs and context.registry is not None:
            metadata["ml_prediction_log_rows"] = self.write_prediction_logs(
                context=context,
                pending_prediction_logs=pending_prediction_logs,
                artifact_uri=artifact_uris.get("ml_overlay"),
            )

        if dashboard_payload is not None:
            dashboard_path = context.write_json("dashboard_payload.json", dashboard_payload)
            artifacts.append(
                StageArtifact.from_file(
                    "dashboard_payload",
                    dashboard_path,
                    row_count=dashboard_payload.get("summary", {}).get("ranked_count"),
                    metadata={"sections": list(dashboard_payload.keys())},
                    attempt_number=context.attempt_number,
                )
            )
        for artifact_type, filename in (
            ("sector_rotation_payload", "sector_rotation_payload.json"),
            ("watchlist_candidates_json", "watchlist_candidates.json"),
            ("watchlist_rejections_json", "watchlist_rejections.json"),
            ("watchlist_digest", "watchlist_digest.md"),
            ("watchlist_catalyst", "watchlist_catalyst.json"),
            ("early_accumulation_summary", "early_accumulation_summary.json"),
            ("stage1_summary", "stage1_summary.json"),
        ):
            sidecar_path = output_dir / filename
            if not sidecar_path.exists():
                continue
            row_count = None
            if artifact_type == "watchlist_candidates_json":
                row_count = len(outputs.get("watchlist_candidates", pd.DataFrame()))
            if artifact_type == "watchlist_rejections_json":
                row_count = len(outputs.get("watchlist_rejections", pd.DataFrame()))
            artifacts.append(
                StageArtifact.from_file(
                    artifact_type,
                    sidecar_path,
                    row_count=row_count,
                    metadata={"source": "watchlist_sidecar"},
                    attempt_number=context.attempt_number,
                )
            )

        ranked_signals = outputs.get("ranked_signals", pd.DataFrame())
        metadata["ranked_rows"] = len(ranked_signals)
        metadata["top_symbol"] = (
            str(ranked_signals.iloc[0]["symbol_id"])
            if not ranked_signals.empty and "symbol_id" in ranked_signals.columns
            else None
        )
        metadata.update(stage_metadata)
        summary_path = context.write_json("rank_summary.json", metadata)
        artifacts.append(
            StageArtifact.from_file(
                "rank_summary",
                summary_path,
                row_count=metadata["ranked_rows"],
                metadata=metadata,
                attempt_number=context.attempt_number,
            )
        )
        return StageResult(artifacts=artifacts, metadata=metadata)

    def run_default(
        self,
        context: StageContext,
        *,
        dashboard_payload_builder: Callable[..., Dict[str, object]],
    ) -> Dict[str, pd.DataFrame]:
        if self.operation is not None:
            return self.operation(context)

        from ai_trading_system.analytics.data_trust import load_data_trust_summary
        from ai_trading_system.analytics.patterns import PatternScanConfig, build_pattern_signals
        from ai_trading_system.analytics.patterns.data import load_pattern_frame
        from ai_trading_system.analytics.ranker import StockRanker
        from ai_trading_system.domains.ranking import (
            sector_dashboard,
            sector_rotation,
            stock_scan,
            watchlist,
            watchlist_catalyst,
        )
        from ai_trading_system.domains.publish.channels.watchlist_digest import render_watchlist_markdown
        from ai_trading_system.domains.ranking.breakout import scan_breakouts
        from ai_trading_system.domains.ranking.patterns.universe import (
            build_pattern_seed_universe,
        )

        paths = ensure_domain_layout(
            project_root=context.project_root,
            data_domain=context.params.get("data_domain", "operational"),
        )
        trust_summary = load_data_trust_summary(context.db_path, run_date=context.run_date)
        if trust_summary.get("status") == "blocked" and not bool(context.params.get("allow_untrusted_rank", False)):
            raise RuntimeError(
                "Ranking blocked because active data quarantine remains for the current trust window."
            )
        if trust_summary.get("status") == "degraded":
            warnings = [
                "data trust degraded: "
                f"fallback_ratio={float(trust_summary.get('fallback_ratio_latest', 0.0) or 0.0) * 100:.1f}%"
            ]
        else:
            warnings = []
        previous_attempt, previous_statuses = self.previous_task_snapshot(context)
        task_status: dict[str, Any] = {}

        ranker = StockRanker(
            ohlcv_db_path=str(context.db_path),
            feature_store_dir=str(paths.feature_store_dir),
            data_domain=context.params.get("data_domain", "operational"),
        )

        # ── Market Stage Router ───────────────────────────────────────────────
        # Resolve the market regime from breadth snapshot (or override), then
        # merge the resulting StrategyConfig into effective_params so all
        # downstream lambdas use it — without mutating context.params.
        from ai_trading_system.domains.ranking.market_stage import (
            get_market_stage,
            resolve_rank_weekly_stage_context,
        )
        from ai_trading_system.domains.ranking.strategy_router import route as _route_stage
        from ai_trading_system.domains.opportunities.coverage import read_stock_stage_as_of

        effective_params = dict(context.params)
        governed_stages = None
        if context.registry is not None:
            try:
                governed_stages = read_stock_stage_as_of(
                    context.registry,
                    as_of=context.run_date,
                    exchange="NSE",
                )
            except Exception as exc:
                warnings.append(f"governed weekly-stage source unavailable: {exc}")
        stage_override = effective_params.get("market_stage_override")
        if stage_override:
            stage_info = {"market_stage": stage_override, "method": "override"}
        else:
            stage_info = get_market_stage(
                str(context.db_path),
                asof=context.run_date,
                governed_stages=governed_stages,
                min_classified_symbols=int(
                    effective_params.get("market_stage_min_classified_symbols", 200)
                ),
                max_source_age_days=int(effective_params.get("market_stage_max_age_days", 10)),
            )
            if (
                stage_info.get("freshness_status") != "FRESH"
                or stage_info.get("fallback_reason")
            ):
                warnings.append(
                    "market-stage source degraded: "
                    f"status={stage_info.get('freshness_status')} "
                    f"reason={stage_info.get('fallback_reason')}"
                )
        weekly_stage_context, weekly_stage_context_info = resolve_rank_weekly_stage_context(
            str(context.db_path),
            asof=context.run_date,
            governed_stages=governed_stages,
            min_classified_symbols=int(
                effective_params.get("market_stage_min_classified_symbols", 200)
            ),
            max_source_age_days=int(
                effective_params.get("market_stage_max_age_days", 10)
            ),
        )
        if weekly_stage_context_info.get("source") is None:
            warnings.append(
                "weekly-stage rank context unavailable: "
                f"reason={weekly_stage_context_info.get('fallback_reason')}"
            )
        elif weekly_stage_context_info.get("fallback_reason"):
            warnings.append(
                "weekly-stage rank context using compatibility fallback: "
                f"reason={weekly_stage_context_info.get('fallback_reason')}"
            )
        cfg = _route_stage(stage_info["market_stage"])
        logger.info(
            "market_stage=%s (method=%s) → rank_mode=%s weekly_stage_gate=%s multiplier=%.1f",
            stage_info["market_stage"], stage_info.get("method", "?"),
            cfg.rank_mode, cfg.weekly_stage_gate, cfg.position_multiplier,
        )

        # Only override rank_mode when the caller hasn't set an explicit non-default value.
        if not effective_params.get("rank_mode") or effective_params.get("rank_mode") == "default":
            effective_params["rank_mode"] = cfg.rank_mode
        effective_params["weekly_stage_gate"] = cfg.weekly_stage_gate
        # Let caller-supplied execution_regime / multiplier take precedence.
        effective_params.setdefault("execution_regime", cfg.position_regime)
        effective_params.setdefault("execution_regime_multiplier", cfg.position_multiplier)
        if cfg.breakout_active:
            effective_params.setdefault("breakout_market_bias_allowlist", cfg.breakout_bias_allowlist)
            effective_params.setdefault("breakout_min_breadth_score", cfg.breakout_min_breadth)
        effective_params["__market_stage_info__"] = stage_info
        # ─────────────────────────────────────────────────────────────────────

        regime_snapshot: MarketRegimeSnapshot | None = None
        regime_profile: RegimeProfile | None = None
        regime_phase_result = None
        try:
            # Seed hysteresis from the last completed rank run (Phase 4).
            # Excluding the current run prevents reading our own in-progress
            # artifact if this stage is being retried.
            previous_regime_seed = resolve_previous_regime(
                context.registry, exclude_run_id=context.run_id
            )
            regime_stale_days = effective_params.get("rank_regime_stale_days", 30)
            regime_snapshot = compute_market_regime_snapshot(
                context.db_path,
                as_of=context.run_date,
                project_root=context.project_root,
                rules_path=effective_params.get("regime_rules_path"),
                exchange=str(effective_params.get("exchange", "NSE")),
                previous_regime=previous_regime_seed,
                max_source_age_days=(
                    30 if regime_stale_days is None else int(regime_stale_days)
                ),
            )
            try:
                regime_phase_result = compute_regime_phase(
                    market_stage=stage_info.get("market_stage"),
                    regime=regime_snapshot.regime if regime_snapshot is not None else None,
                    breadth_velocity_bucket=(
                        regime_snapshot.breadth_velocity_bucket
                        if regime_snapshot is not None
                        else None
                    ),
                    s2_pct=float(stage_info.get("s2_pct") or 0.0),
                    pct_above_200dma=(
                        regime_snapshot.pct_above_200dma
                        if regime_snapshot is not None
                        else None
                    ),
                    transition_s2_threshold=float(
                        effective_params.get("regime_phase_transition_s2_threshold", 0.30)
                    ),
                )
                effective_params["market_regime_phase"] = regime_phase_result.to_dict()
            except Exception as exc:
                regime_phase_result = None
                warnings.append(f"regime phase unavailable: {exc}")
            regime_profile = load_regime_profile(
                regime_snapshot.regime,
                project_root=context.project_root,
                profile_path=effective_params.get("regime_profile_path"),
            )
            if regime_profile is not None:
                effective_params = apply_regime_profile_to_rank_params(effective_params, regime_profile)
                effective_params["market_regime"] = regime_snapshot.to_dict()
                effective_params.setdefault("execution_regime", regime_snapshot.regime)
                effective_params.setdefault("execution_regime_multiplier", regime_profile.max_exposure)
                logger.info(
                    "regime=%s raw=%s profile=%s min_score=%.2f top_n=%s",
                    regime_snapshot.regime,
                    regime_snapshot.raw_regime,
                    regime_profile.name,
                    regime_profile.min_score,
                    regime_profile.rank_top_n,
                )
        except MarketRegimeFreshnessError:
            raise
        except Exception as exc:
            warnings.append(f"regime overlay unavailable: {exc}")

        rank_exchanges = resolve_rank_exchanges(effective_params)

        ranked, _ = self.execute_rank_task(
            context=context,
            task_name="rank_core",
            label="Build ranked_signals",
            fingerprint_payload={
                "task": "rank_core",
                "input_contract_version": RANK_INPUT_CONTRACT_VERSION,
                "run_date": context.run_date,
                "data_domain": effective_params.get("data_domain", "operational"),
                "min_score": float(effective_params.get("min_score", 0.0)),
                "top_n": effective_params.get("top_n"),
                "symbol_limit": effective_params.get("symbol_limit"),
                "exchanges": rank_exchanges,
                "market_stage": stage_info["market_stage"],
                "market_regime": regime_snapshot.to_dict() if regime_snapshot is not None else None,
                "regime_profile": regime_profile.to_dict() if regime_profile is not None else None,
                "weekly_stage_context": weekly_stage_context_info,
                "eligible_only": True,
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: ranker.rank_all(
                date=context.run_date,
                exchanges=rank_exchanges,
                min_score=float(effective_params.get("min_score", 0.0)),
                top_n=effective_params.get("top_n"),
                rank_mode=str(effective_params.get("rank_mode", "default")),
                apply_penalty_adjustment=bool(
                    effective_params.get("rank_apply_penalty_adjustment", False)
                ),
                weekly_stage_gate=bool(effective_params.get("weekly_stage_gate", False)),
                weekly_stage_context=weekly_stage_context,
                eligible_only=True,
                # Phase 5: regime-aware factor weights. Pass the
                # confirmed regime so the ranker overlays per-regime
                # weights (risk_off → quality bias, strong_bull →
                # leadership bias, etc.). None on cold start.
                regime=regime_snapshot.regime if regime_snapshot is not None else None,
            ),
            optional=False,
        )
        from ai_trading_system.domains.ranking.composite import (
            compute_factor_correlations,
            compute_factor_turnover,
        )

        previous_artifact = None
        previous_week_artifact = None
        if context.registry is not None:
            try:
                prev_artifacts = context.registry.get_latest_artifact(
                    stage_name="rank", artifact_type="ranked_signals", limit=8
                )
                if len(prev_artifacts) >= 2:
                    previous_artifact = prev_artifacts[1]
                if len(prev_artifacts) >= 8:
                    previous_week_artifact = prev_artifacts[7]
            except Exception:
                pass

        previous_df = None
        if previous_artifact and hasattr(previous_artifact, "uri"):
            try:
                previous_df = pd.read_csv(previous_artifact.uri)
            except Exception:
                pass

        previous_week_df = None
        if previous_week_artifact and hasattr(previous_week_artifact, "uri"):
            try:
                previous_week_df = pd.read_csv(previous_week_artifact.uri)
            except Exception:
                pass

        ranked = attach_rank_confidence_from_features(ranked)

        ranked_universe, _ = self.execute_rank_task(
            context=context,
            task_name="rank_universe",
            label="Build ranked_universe",
            fingerprint_payload={
                "task": "rank_universe",
                "run_date": context.run_date,
                "data_domain": effective_params.get("data_domain", "operational"),
                "rank_mode": str(effective_params.get("rank_mode", "default")),
                "apply_penalty_adjustment": bool(
                    effective_params.get("rank_apply_penalty_adjustment", False)
                ),
                "weekly_stage_gate": bool(effective_params.get("weekly_stage_gate", False)),
                "symbol_limit": effective_params.get("symbol_limit"),
                "exchanges": rank_exchanges,
                "market_stage": stage_info["market_stage"],
                "market_regime": regime_snapshot.to_dict() if regime_snapshot is not None else None,
                "weekly_stage_context": weekly_stage_context_info,
                "eligible_only": False,
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: ranker.rank_all(
                date=context.run_date,
                exchanges=rank_exchanges,
                min_score=0.0,
                top_n=None,
                rank_mode=str(effective_params.get("rank_mode", "default")),
                apply_penalty_adjustment=bool(
                    effective_params.get("rank_apply_penalty_adjustment", False)
                ),
                weekly_stage_gate=bool(effective_params.get("weekly_stage_gate", False)),
                weekly_stage_context=weekly_stage_context,
                eligible_only=False,
                regime=regime_snapshot.regime if regime_snapshot is not None else None,
            ),
            optional=False,
        )
        ranked_universe = attach_rank_confidence_from_features(ranked_universe)

        phase1_breadth = pd.DataFrame()
        try:
            phase1_breadth = ranker.input_loader.load_latest_market_breadth(
                context.run_date,
                exchange=str(effective_params.get("exchange", "NSE")),
            )
        except Exception as exc:
            warnings.append(f"phase1 market breadth unavailable: {exc}")
        warnings.extend(
            phase1_feature_warnings(
                ranked,
                label="ranked_signals",
                run_date=context.run_date,
                coverage_threshold=float(effective_params.get("phase1_feature_coverage_min", 0.80)),
            )
        )
        warnings.extend(
            phase1_feature_warnings(
                ranked_universe,
                label="ranked_universe",
                run_date=context.run_date,
                coverage_threshold=float(effective_params.get("phase1_feature_coverage_min", 0.80)),
            )
        )

        from ai_trading_system.domains.ingest.onboarding_gate import pending_identities, exclude_pending
        onboarding_pending = pending_identities(
            project_root=context.project_root,
            data_domain=effective_params.get("data_domain", "operational"),
        )
        ranked = exclude_pending(ranked, identities=onboarding_pending)
        ranked_universe = exclude_pending(ranked_universe, identities=onboarding_pending)
        if onboarding_pending:
            warnings.append(f"Incomplete onboarding excluded: {sorted(onboarding_pending)}")
        # 1..N in each frame's own final row order (same order decision_history derives).
        ranked = ranked.copy()
        ranked_universe = ranked_universe.copy()
        ranked["rank_position"] = range(1, len(ranked) + 1)
        ranked_universe["rank_position"] = range(1, len(ranked_universe) + 1)

        daily_turnover = compute_factor_turnover(ranked, previous_df)
        weekly_turnover = compute_factor_turnover(ranked, previous_week_df)
        correlation_result = compute_factor_correlations(ranked)

        from ai_trading_system.domains.ranking.volume_shocker import (
            VolumeShockerConfig,
            detect_volume_shockers,
        )

        symbol_universe = None
        if not ranked.empty and "symbol_id" in ranked.columns:
            symbol_universe = frozenset(ranked["symbol_id"].dropna().astype(str))
        volume_shockers = detect_volume_shockers(
            ranked,
            config=VolumeShockerConfig(
                z_threshold=float(effective_params.get("volume_shocker_z_threshold", 3.0)),
                min_turnover_cr=float(effective_params.get("volume_shocker_min_turnover_cr", 1.0)),
                min_market_cap_cr=float(effective_params.get("volume_shocker_min_market_cap_cr", 500.0)),
                universe_symbols=symbol_universe,
            ),
        )

        outputs: Dict[str, pd.DataFrame] = {
            "ranked_signals": ranked,
            "ranked_universe": ranked_universe,
            "volume_shockers": volume_shockers,
        }

        breakout_market_bias_allowlist = effective_params.get("breakout_market_bias_allowlist", "BULLISH,NEUTRAL")
        if isinstance(breakout_market_bias_allowlist, str):
            breakout_market_bias_allowlist = [
                item.strip()
                for item in breakout_market_bias_allowlist.split(",")
                if item.strip()
            ]
        _breakout_active = cfg.breakout_active
        _bt_market_stage = stage_info["market_stage"]
        def breakout_builder(*, review: bool = False) -> pd.DataFrame:
            frames: list[pd.DataFrame] = []
            for exchange in rank_exchanges:
                exchange_ranked = ranked_universe
                if not ranked_universe.empty and "exchange" in ranked_universe.columns:
                    exchange_ranked = ranked_universe.loc[
                        ranked_universe["exchange"].astype(str) == exchange
                    ].copy()
                frame = scan_breakouts(
                    ohlcv_db_path=str(context.db_path),
                    feature_store_dir=str(paths.feature_store_dir),
                    master_db_path=str(paths.master_db_path),
                    date=context.run_date,
                    exchange=exchange,
                    ranked_df=exchange_ranked,
                    breakout_engine=str(effective_params.get("breakout_engine", "v2")),
                    include_legacy_families=bool(effective_params.get("breakout_include_legacy_families", True)),
                    market_bias_allowlist=breakout_market_bias_allowlist,
                    min_breadth_score=float(effective_params.get("breakout_min_breadth_score", 45.0)),
                    sector_rs_min=(
                        float(effective_params.get("breakout_sector_rs_min"))
                        if effective_params.get("breakout_sector_rs_min") not in (None, "")
                        else None
                    ),
                    sector_rs_percentile_min=(
                        float(effective_params.get("breakout_sector_rs_percentile_min", 60.0))
                        if effective_params.get("breakout_sector_rs_percentile_min") not in (None, "")
                        else None
                    ),
                    breakout_qualified_min_score=int(effective_params.get("breakout_qualified_min_score", 3)),
                    breakout_symbol_trend_gate_enabled=bool(
                        effective_params.get("breakout_symbol_trend_gate_enabled", True)
                    ),
                    breakout_symbol_near_high_max_pct=float(
                        effective_params.get("breakout_symbol_near_high_max_pct", 15.0)
                    ),
                    market_stage=_bt_market_stage,
                    top_n=None if review else 25,
                    require_exact_date=review,
                    include_review_scores=review,
                )
                if frame is not None and not frame.empty:
                    frame = frame.copy()
                    if review:
                        frame["exchange"] = exchange
                    frames.append(frame)
            if not frames:
                return pd.DataFrame()
            output = pd.concat(frames, ignore_index=True, sort=False)
            if "breakout_score" in output.columns:
                output = output.sort_values("breakout_score", ascending=False, kind="stable")
            return output.reset_index(drop=True)
        breakout_df, breakout_status = self.execute_rank_task(
            context=context,
            task_name="breakout_scan",
            label="Build breakout_scan",
            fingerprint_payload={
                "task": "breakout_scan",
                "run_date": context.run_date,
                "breakout_engine": str(effective_params.get("breakout_engine", "v2")),
                "exchanges": rank_exchanges,
                "market_bias_allowlist": list(breakout_market_bias_allowlist),
                "breakout_min_breadth_score": float(effective_params.get("breakout_min_breadth_score", 45.0)),
                "ranked_universe_fingerprint": self.dataframe_fingerprint(ranked_universe),
                "market_stage": _bt_market_stage,
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=breakout_builder,
            optional=True,
            skip_reason=(
                None
                if _breakout_active
                else f"disabled_by_market_stage:{_bt_market_stage}"
            ),
        )
        outputs["breakout_scan"] = breakout_df
        def review_breakout_builder() -> pd.DataFrame:
            observations = breakout_builder(review=True).copy()
            if "raw_breakout_score" in observations:
                observations["breakout_score"] = observations["raw_breakout_score"]
                observations["setup_quality"] = observations["raw_setup_quality"]
                observations["score_basis"] = "RAW_BREAKOUT_V2_REVIEW_ONLY"
            else:
                observations["score_basis"] = "UNAVAILABLE_LEGACY_ENGINE"
            observations["market_stage"] = _bt_market_stage
            observations["review_status"] = (
                "REVIEW_ONLY_HIGH_RISK_MARKET" if _bt_market_stage == "S4" else "REVIEW_ONLY"
            )
            # The scanner also supports legacy scoring. Never leak an
            # actionable label or tier into this independent artifact.
            observations["execution_label"] = "REVIEW_ONLY"
            observations["breakout_state"] = "review_only"
            observations["candidate_tier"] = "REVIEW_ONLY"
            return observations

        review_df, review_status = self.execute_rank_task(
            context=context,
            task_name="breakout_review_scan",
            label="Build review-only breakout observations",
            fingerprint_payload={
                "task": "breakout_review_scan",
                "contract_version": "breakout-review-v2",
                "run_date": context.run_date,
                "exchanges": rank_exchanges,
                "market_stage": _bt_market_stage,
                "parameters": {
                    key: value for key, value in effective_params.items()
                    if key.startswith("breakout_")
                },
                "ranked_universe_fingerprint": self.dataframe_fingerprint(ranked_universe),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=review_breakout_builder,
            optional=True,
        )
        outputs["breakout_review_scan"] = review_df
        if review_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                f"breakout_review_scan unavailable: {review_status.get('error_message', review_status.get('detail'))}"
            )
        if breakout_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                f"breakout_scan unavailable: {breakout_status.get('error_message', breakout_status.get('detail'))}"
            )

        pattern_symbols_by_exchange: dict[str, list[str]] = {}
        pattern_seed_by_exchange: dict[str, dict[str, Any]] = {}
        for exchange in rank_exchanges:
            exchange_ranked = ranked
            if not ranked.empty and "exchange" in ranked.columns:
                exchange_ranked = ranked.loc[ranked["exchange"].astype(str) == exchange].copy()
            fallback_symbols = (
                exchange_ranked["symbol_id"].astype(str).tolist()
                if not exchange_ranked.empty and "symbol_id" in exchange_ranked.columns
                else []
            )
            exchange_metadata: dict[str, Any] = {
                "exchange": exchange,
                "seed_source_counts": {
                    "cached": 0,
                    "stage2_structural": 0,
                    "unusual_movers": 0,
                    "liquidity_remaining": 0,
                },
                "broad_universe_count": 0,
                "feature_ready_count": 0,
                "liquidity_pass_count": 0,
                "seed_symbol_count": 0,
                "latest_cached_signal_date": None,
                "pattern_seed_max_symbols": int(context.params.get("pattern_seed_max_symbols", 400) or 400),
                "pattern_min_liquidity_score": float(context.params.get("pattern_min_liquidity_score", 0.2)),
                "pattern_unusual_mover_min_vol20_avg": float(
                    context.params.get("pattern_unusual_mover_min_vol20_avg", 100_000)
                ),
                "seed_symbols_digest": "empty",
                "fallback_used": False,
                "fallback_reason": None,
            }
            try:
                pattern_symbols, discovered_seed_metadata = build_pattern_seed_universe(
                    project_root=context.project_root,
                    ohlcv_db_path=context.db_path,
                    signal_date=context.run_date,
                    exchange=exchange,
                    data_domain=str(context.params.get("data_domain", "operational")),
                    max_symbols=int(context.params.get("pattern_seed_max_symbols", 400) or 400),
                    min_liquidity_score=float(context.params.get("pattern_min_liquidity_score", 0.2)),
                    unusual_mover_min_vol20_avg=float(
                        context.params.get("pattern_unusual_mover_min_vol20_avg", 100_000)
                    ),
                )
                exchange_metadata.update(discovered_seed_metadata)
                if not pattern_symbols:
                    raise RuntimeError("broad seed universe resolved to zero usable symbols")
            except Exception as exc:
                pattern_symbols = fallback_symbols
                exchange_metadata["fallback_used"] = True
                exchange_metadata["fallback_reason"] = str(exc)
                exchange_metadata["seed_symbol_count"] = len(pattern_symbols)
                exchange_metadata["seed_symbols_digest"] = (
                    hashlib.sha256(json.dumps(pattern_symbols).encode("utf-8")).hexdigest()
                    if pattern_symbols
                    else "empty"
                )
                suffix = "; reverted to ranked symbols" if pattern_symbols else ""
                warnings.append(f"pattern seed universe unavailable for {exchange}: {exc}{suffix}")
            pattern_symbols_by_exchange[exchange] = pattern_symbols
            pattern_seed_by_exchange[exchange] = exchange_metadata

        primary_pattern_exchange = rank_exchanges[0]
        pattern_seed_metadata = dict(pattern_seed_by_exchange.get(primary_pattern_exchange, {}))
        pattern_seed_metadata["by_exchange"] = pattern_seed_by_exchange
        pattern_seed_metadata["exchanges"] = rank_exchanges
        pattern_seed_metadata["seed_symbol_count"] = sum(
            len(symbols) for symbols in pattern_symbols_by_exchange.values()
        )
        pattern_seed_metadata["seed_symbols_digest"] = hashlib.sha256(
            json.dumps(pattern_symbols_by_exchange, sort_keys=True).encode("utf-8")
        ).hexdigest()
        pattern_output_max_symbols = context.params.get("pattern_max_symbols", 150)
        pattern_enabled = bool(context.params.get("pattern_scan_enabled", True))

        def build_pattern_output() -> pd.DataFrame:
            if not any(pattern_symbols_by_exchange.values()):
                return pd.DataFrame()
            lookback_days = int(context.params.get("pattern_lookback_days", 420))
            from_ts = (pd.Timestamp(context.run_date) - pd.Timedelta(days=lookback_days)).date().isoformat()
            started_at = time.perf_counter()

            def progress(update: dict[str, Any]) -> None:
                processed = int(update.get("processed_symbols", 0) or 0)
                total = int(update.get("total_symbols", 0) or 0)
                symbol_id = str(update.get("symbol_id", "") or "")
                elapsed = time.perf_counter() - started_at
                context.report_task(
                    task_name="pattern_scan",
                    status="running",
                    detail=f"{processed}/{total} symbols | {elapsed:.1f}s | {symbol_id}",
                    metadata={
                        "processed_symbols": processed,
                        "total_symbols": total,
                        "elapsed_seconds": round(elapsed, 2),
                    },
                )

            frames: list[pd.DataFrame] = []
            metrics_by_exchange: dict[str, Any] = {}
            for exchange in rank_exchanges:
                pattern_symbols = pattern_symbols_by_exchange.get(exchange, [])
                if not pattern_symbols:
                    continue
                exchange_ranked = ranked
                if not ranked.empty and "exchange" in ranked.columns:
                    exchange_ranked = ranked.loc[ranked["exchange"].astype(str) == exchange].copy()
                pattern_frame = load_pattern_frame(
                    context.project_root,
                    from_date=from_ts,
                    to_date=context.run_date,
                    exchange=exchange,
                    symbols=pattern_symbols,
                    data_domain=str(context.params.get("data_domain", "operational")),
                )
                pattern_config = PatternScanConfig(
                    exchange=exchange,
                    data_domain=str(context.params.get("data_domain", "operational")),
                    symbols=tuple(pattern_symbols),
                    bandwidth=float(context.params.get("pattern_bandwidth", 3.0)),
                    extrema_prominence=float(context.params.get("pattern_extrema_prominence", 0.02)),
                    breakout_volume_ratio_min=float(context.params.get("pattern_breakout_volume_ratio_min", 1.5)),
                    volume_zscore_min=float(context.params.get("pattern_volume_zscore_min", 2.0)),
                    smoothing_method=str(context.params.get("pattern_smoothing_method", "rolling")),
                )
                frame = build_pattern_signals(
                    project_root=context.project_root,
                    signal_date=context.run_date,
                    exchange=exchange,
                    data_domain=str(context.params.get("data_domain", "operational")),
                    symbols=pattern_symbols,
                    config=pattern_config,
                    ranked_df=exchange_ranked,
                    frame=pattern_frame,
                    lookback_days=lookback_days,
                    progress_callback=progress,
                    pattern_workers=int(context.params.get("pattern_workers", 1) or 1),
                    scan_mode=str(context.params.get("pattern_scan_mode", "incremental")),
                    stage2_only=bool(context.params.get("pattern_stage2_only", True)),
                    min_stage2_score=float(context.params.get("pattern_min_stage2_score", 70.0)),
                    pattern_seed_metadata=pattern_seed_by_exchange[exchange],
                    pattern_watchlist_expiry_bars=int(context.params.get("pattern_watchlist_expiry_bars", 10)),
                    pattern_confirmed_expiry_bars=int(context.params.get("pattern_confirmed_expiry_bars", 20)),
                    pattern_invalidated_retention_bars=int(context.params.get("pattern_invalidated_retention_bars", 5)),
                    pattern_incremental_ranked_buffer=int(context.params.get("pattern_incremental_ranked_buffer", 50)),
                )
                metrics_by_exchange[exchange] = dict(
                    getattr(frame, "attrs", {}).get("pattern_scan_metrics", {})
                )
                if frame is not None and not frame.empty:
                    frames.append(frame)
            if not frames:
                output = pd.DataFrame()
            else:
                output = pd.concat(frames, ignore_index=True, sort=False)
            output.attrs["pattern_scan_metrics"] = {
                "by_exchange": metrics_by_exchange,
                "pattern_parallelism": "per_exchange",
                "pattern_effective_workers": sum(
                    int(metrics.get("pattern_effective_workers") or 0)
                    for metrics in metrics_by_exchange.values()
                ),
            }
            return output

        pattern_df, pattern_status = self.execute_rank_task(
            context=context,
            task_name="pattern_scan",
            label="Build pattern_scan",
            fingerprint_payload={
                "task": "pattern_scan",
                "run_date": context.run_date,
                "pattern_scan_enabled": pattern_enabled,
                "pattern_output_max_symbols": (
                    int(pattern_output_max_symbols) if pattern_output_max_symbols else None
                ),
                "pattern_seed_max_symbols": pattern_seed_metadata.get("pattern_seed_max_symbols"),
                "pattern_seed_symbol_count": sum(
                    len(symbols) for symbols in pattern_symbols_by_exchange.values()
                ),
                "pattern_seed_symbols_digest": pattern_seed_metadata.get("seed_symbols_digest"),
                "pattern_seed_metadata": pattern_seed_metadata,
                "pattern_scan_mode": str(context.params.get("pattern_scan_mode", "incremental")),
                "pattern_workers": int(context.params.get("pattern_workers", 1) or 1),
                "pattern_watchlist_expiry_bars": int(
                    context.params.get("pattern_watchlist_expiry_bars", 10)
                ),
                "pattern_confirmed_expiry_bars": int(
                    context.params.get("pattern_confirmed_expiry_bars", 20)
                ),
                "pattern_invalidated_retention_bars": int(
                    context.params.get("pattern_invalidated_retention_bars", 5)
                ),
                "pattern_incremental_ranked_buffer": int(
                    context.params.get("pattern_incremental_ranked_buffer", 50)
                ),
                "pattern_stage2_only": bool(context.params.get("pattern_stage2_only", True)),
                "pattern_min_stage2_score": float(context.params.get("pattern_min_stage2_score", 70.0)),
                "pattern_bandwidth": float(context.params.get("pattern_bandwidth", 3.0)),
                "pattern_extrema_prominence": float(context.params.get("pattern_extrema_prominence", 0.02)),
                "breakout_volume_ratio_min": float(context.params.get("pattern_breakout_volume_ratio_min", 1.5)),
                "volume_zscore_min": float(context.params.get("pattern_volume_zscore_min", 2.0)),
                "ranked_fingerprint": self.dataframe_fingerprint(ranked),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=build_pattern_output,
            optional=True,
            skip_reason=None if pattern_enabled else "pattern_scan disabled by config",
        )
        pattern_scan_metadata = dict(getattr(pattern_df, "attrs", {}).get("pattern_scan_metrics", {}))
        if pattern_output_max_symbols and not pattern_df.empty:
            score_column = next(
                (
                    column
                    for column in ("pattern_priority_score", "pattern_score", "setup_quality")
                    if column in pattern_df.columns
                ),
                None,
            )
            if score_column is not None:
                pattern_df = pattern_df.sort_values(
                    score_column,
                    ascending=False,
                    na_position="last",
                    kind="stable",
                )
            pattern_df = pattern_df.head(int(pattern_output_max_symbols)).reset_index(drop=True)
        if pattern_scan_metadata:
            pattern_seed_metadata["pattern_scan_metrics"] = pattern_scan_metadata
        outputs["pattern_scan"] = pattern_df
        if pattern_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                f"pattern_scan unavailable: {pattern_status.get('error_message', pattern_status.get('detail'))}"
            )

        from ai_trading_system.domains.ranking.early_accumulation import (
            EarlyAccumulationConfig,
            build_early_accumulation_scan,
        )

        early_config = EarlyAccumulationConfig.from_params(effective_params)
        early_summary: dict[str, Any] = {
            "enabled": early_config.enabled,
            "rows": 0,
            "warnings": [],
        }

        def build_early_accumulation_output() -> pd.DataFrame:
            nonlocal early_summary
            frame, summary = build_early_accumulation_scan(
                ranked_universe=ranked_universe if not ranked_universe.empty else ranked,
                pattern_df=pattern_df,
                breakout_df=breakout_df,
                as_of_date=context.run_date,
                config=early_config,
            )
            early_summary = summary
            return frame

        early_accumulation_df, early_status = self.execute_rank_task(
            context=context,
            task_name="early_accumulation_scan",
            label="Build early_accumulation_scan",
            fingerprint_payload={
                "task": "early_accumulation_scan",
                "logic_version": "2026-07-06-phase2-repair-v2",
                "run_date": context.run_date,
                "config": early_config,
                "ranked_universe_fingerprint": self.dataframe_fingerprint(ranked_universe),
                "pattern_fingerprint": self.dataframe_fingerprint(pattern_df),
                "breakout_fingerprint": self.dataframe_fingerprint(breakout_df),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=build_early_accumulation_output,
            optional=True,
            skip_reason=None if early_config.enabled else "early_accumulation disabled by config",
        )
        outputs["early_accumulation_scan"] = early_accumulation_df
        if isinstance(early_accumulation_df, pd.DataFrame):
            early_summary.setdefault("rows", int(len(early_accumulation_df)))
            early_summary["artifact_path"] = str(context.output_dir() / "early_accumulation_scan.csv")
            if "early_purity_bucket" in early_accumulation_df.columns:
                early_summary.setdefault(
                    "bucket_counts",
                    {
                        str(key): int(value)
                        for key, value in early_accumulation_df["early_purity_bucket"].astype(str).value_counts().to_dict().items()
                    },
                )
            if "graduation_status" in early_accumulation_df.columns:
                early_summary.setdefault(
                    "graduation_status_counts",
                    {
                        str(key): int(value)
                        for key, value in early_accumulation_df["graduation_status"].astype(str).value_counts().to_dict().items()
                    },
                )
        if early_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                "early_accumulation_scan unavailable: "
                f"{early_status.get('error_message', early_status.get('detail'))}"
            )
            early_summary = {
                "enabled": early_config.enabled,
                "rows": 0,
                "warnings": [
                    f"early_accumulation_scan unavailable: {early_status.get('error_message', early_status.get('detail'))}"
                ],
            }
        if early_summary.get("warnings"):
            warnings.extend(f"early_accumulation warning: {item}" for item in early_summary.get("warnings", []))
        try:
            context.write_json("early_accumulation_summary.json", early_summary)
        except Exception as exc:
            warnings.append(f"early_accumulation summary unavailable: {exc}")

        from ai_trading_system.domains.ranking.stage1 import Stage1ModelConfig, build_stage1_scan

        stage1_config = Stage1ModelConfig.from_params(effective_params)
        # Phase 3: retain existing Stage-1 names in the scan universe so a
        # quiet base gets fresh facts instead of disappearing with its trigger.
        stage1_seed = _with_active_stage1_lifecycle_symbols(context, early_accumulation_df, ranked_universe)
        stage1_df, stage1_summary = build_stage1_scan(stage1_seed, config=stage1_config)
        outputs["stage1_scan"] = stage1_df
        stage1_summary["artifact_path"] = str(context.output_dir() / "stage1_scan.csv")
        context.write_json("stage1_summary.json", stage1_summary)

        legacy_stock_scan_df, stock_status = self.execute_rank_task(
            context=context,
            task_name="stock_scan",
            label="Build stock_scan",
            fingerprint_payload={
                "task": "stock_scan",
                "run_date": context.run_date,
                "data_domain": context.params.get("data_domain", "operational"),
                "ranked_universe_fingerprint": self.dataframe_fingerprint(ranked_universe),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: build_integrated_stock_scan_view(
                ranked_df=ranked_universe if not ranked_universe.empty else ranked,
                pattern_df=pattern_df,
                breakout_df=breakout_df,
                legacy_stock_scan_df=stock_scan.scan_stocks(
                    stock_scan.load_sector_rs(),
                    stock_scan.load_stock_vs_sector(),
                    stock_scan.load_sector_mapping(),
                ).reset_index(),
            ),
            optional=True,
        )
        stock_scan_df = legacy_stock_scan_df
        outputs["stock_scan"] = stock_scan_df
        if stock_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                f"stock_scan unavailable: {stock_status.get('error_message', stock_status.get('detail'))}"
            )

        sector_dashboard_df, sector_status = self.execute_rank_task(
            context=context,
            task_name="sector_dashboard",
            label="Build sector_dashboard",
            fingerprint_payload={
                "task": "sector_dashboard",
                "run_date": context.run_date,
                "data_domain": context.params.get("data_domain", "operational"),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: sector_dashboard.build_dashboard(
                sector_dashboard.load_sector_rs(),
                sector_dashboard.compute_sector_momentum(
                    sector_dashboard.load_sector_rs(),
                    days=20,
                ),
            ).reset_index(),
            optional=True,
        )
        outputs["sector_dashboard"] = sector_dashboard_df
        if sector_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                f"sector_dashboard unavailable: {sector_status.get('error_message', sector_status.get('detail'))}"
            )

        rotation_frames, rotation_status = self.execute_rank_task(
            context=context,
            task_name="sector_rotation",
            label="Build sector_rotation",
            fingerprint_payload={
                "task": "sector_rotation",
                "run_date": context.run_date,
                "data_domain": context.params.get("data_domain", "operational"),
                "exchange": str(context.params.get("exchange", "NSE")),
                "ranked_universe_fingerprint": self.dataframe_fingerprint(ranked_universe),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: sector_rotation.run_sector_rotation(
                ohlcv_db_path=context.db_path,
                master_db_path=paths.master_db_path,
                run_date=context.run_date,
                output_dir=context.output_dir(),
                ranked_df=ranked_universe if not ranked_universe.empty else ranked,
                exchange=str(context.params.get("exchange", "NSE")),
            ),
            optional=True,
        )
        if isinstance(rotation_frames, dict):
            for artifact_type in (
                "sector_rotation",
                "sector_rotation_history",
                "industry_rotation",
                "industry_rotation_history",
                "stock_rotation",
                "accumulation_distribution",
                "rotation_indices",
                "sector_custom_indices",
            ):
                frame = rotation_frames.get(artifact_type)
                outputs[artifact_type] = frame if isinstance(frame, pd.DataFrame) else pd.DataFrame()
        else:
            outputs["sector_rotation"] = rotation_frames if isinstance(rotation_frames, pd.DataFrame) else pd.DataFrame()
            outputs.setdefault("stock_rotation", pd.DataFrame())
            outputs.setdefault("accumulation_distribution", pd.DataFrame())
            outputs.setdefault("sector_rotation_history", pd.DataFrame())
            outputs.setdefault("industry_rotation", pd.DataFrame())
            outputs.setdefault("industry_rotation_history", pd.DataFrame())
            outputs.setdefault("rotation_indices", pd.DataFrame())
            outputs.setdefault("sector_custom_indices", pd.DataFrame())
        if rotation_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                f"sector_rotation unavailable: {rotation_status.get('error_message', rotation_status.get('detail'))}"
            )

        watchlist_enabled = bool(context.params.get("watchlist_enabled", True))
        watchlist_blocked = trust_summary.get("status") == "blocked" and not bool(
            context.params.get("allow_untrusted_rank", False)
        )
        watchlist_skip_reason = None
        if not watchlist_enabled:
            watchlist_skip_reason = "watchlist disabled by config"
        elif watchlist_blocked:
            watchlist_skip_reason = "watchlist skipped because data trust is blocked"

        watchlist_prefilter_df, watchlist_prefilter_status = self.execute_rank_task(
            context=context,
            task_name="watchlist_prefilter",
            label="Build watchlist_prefilter",
            fingerprint_payload={
                "task": "watchlist_prefilter",
                "logic_version": "2026-05-06-sector-alias-v2",
                "run_date": context.run_date,
                "top_n": int(context.params.get("watchlist_prefilter_top_n", 30) or 30),
                "ranked_fingerprint": self.dataframe_fingerprint(ranked),
                "breakout_fingerprint": self.dataframe_fingerprint(breakout_df),
                "pattern_fingerprint": self.dataframe_fingerprint(pattern_df),
                "sector_dashboard_fingerprint": self.dataframe_fingerprint(sector_dashboard_df),
                "trust_status": trust_summary.get("status"),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: watchlist.build_watchlist_prefilter(
                ranked,
                breakout_df,
                pattern_df,
                sector_dashboard_df,
                top_n=int(context.params.get("watchlist_prefilter_top_n", 30) or 30),
                trust_summary=trust_summary,
            ),
            optional=True,
            skip_reason=watchlist_skip_reason,
        )
        outputs["watchlist_prefilter"] = watchlist_prefilter_df
        if watchlist_prefilter_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                "watchlist_prefilter unavailable: "
                f"{watchlist_prefilter_status.get('error_message', watchlist_prefilter_status.get('detail'))}"
            )

        watchlist_rejections_df, watchlist_rejections_status = self.execute_rank_task(
            context=context,
            task_name="watchlist_rejections",
            label="Build watchlist_rejections",
            fingerprint_payload={
                "task": "watchlist_rejections",
                "logic_version": "2026-06-v2-gates",
                "run_date": context.run_date,
                "ranked_fingerprint": self.dataframe_fingerprint(ranked),
                "breakout_fingerprint": self.dataframe_fingerprint(breakout_df),
                "pattern_fingerprint": self.dataframe_fingerprint(pattern_df),
                "sector_fingerprint": self.dataframe_fingerprint(sector_dashboard_df),
                "trust_status": trust_summary.get("status"),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: watchlist.build_watchlist_rejections(
                ranked,
                breakout_df,
                pattern_df,
                sector_dashboard_df,
                top_n=int(context.params.get("watchlist_rejections_top_n", 100) or 100),
                trust_summary=trust_summary,
            ),
            optional=True,
            skip_reason=watchlist_skip_reason,
        )
        outputs["watchlist_rejections"] = watchlist_rejections_df
        if watchlist_rejections_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                "watchlist_rejections unavailable: "
                f"{watchlist_rejections_status.get('error_message', watchlist_rejections_status.get('detail'))}"
            )
        try:
            context.write_json(
                "watchlist_rejections.json",
                _records_without_duplicate_columns(watchlist_rejections_df),
            )
        except Exception as exc:
            warnings.append(f"watchlist rejections sidecar unavailable: {exc}")

        watchlist_llm_enabled = bool(context.params.get("watchlist_llm_enabled", False))
        catalyst_skip_reason = None
        events_enrichment_artifact = context.artifact_for("events", "events_enrichment")
        market_intel_payload: dict[str, Any] = {}
        if events_enrichment_artifact is not None:
            try:
                market_intel_payload = json.loads(Path(events_enrichment_artifact.uri).read_text(encoding="utf-8"))
            except Exception as exc:
                warnings.append(f"watchlist catalyst market-intel input unavailable: {exc}")
        llm_client = None
        if watchlist_llm_enabled and not watchlist_prefilter_df.empty and not watchlist_skip_reason:
            llm_client = watchlist_catalyst.build_default_client(project_root=context.project_root)
        if watchlist_skip_reason:
            catalyst_skip_reason = watchlist_skip_reason
        elif not watchlist_llm_enabled:
            catalyst_skip_reason = "watchlist LLM catalyst disabled by config"
        elif watchlist_prefilter_df.empty:
            catalyst_skip_reason = "watchlist prefilter empty"
        elif llm_client is None:
            catalyst_skip_reason = "watchlist LLM catalyst skipped: missing LLM client or API key"
        watchlist_catalyst_payload, _ = self.execute_rank_task(
            context=context,
            task_name="watchlist_catalyst",
            label="Build watchlist_catalyst",
            fingerprint_payload={
                "task": "watchlist_catalyst",
                "logic_version": "2026-05-06-sector-alias-v2",
                "run_date": context.run_date,
                "enabled": watchlist_llm_enabled,
                "prefilter_fingerprint": self.dataframe_fingerprint(watchlist_prefilter_df),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: watchlist_catalyst.enrich_with_catalyst(
                watchlist_prefilter_df,
                market_intel=market_intel_payload,
                llm_client=llm_client,
                run_date=context.run_date,
                cache_dir=context.output_dir() / "watchlist_catalyst_cache",
            ),
            optional=True,
            skip_reason=catalyst_skip_reason,
        )
        try:
            context.write_json(
                "watchlist_catalyst.json",
                watchlist_catalyst_payload if isinstance(watchlist_catalyst_payload, dict) else {},
            )
        except Exception as exc:
            warnings.append(f"watchlist catalyst sidecar unavailable: {exc}")

        watchlist_final_df, watchlist_final_status = self.execute_rank_task(
            context=context,
            task_name="watchlist_final",
            label="Build watchlist_candidates",
            fingerprint_payload={
                "task": "watchlist_final",
                "logic_version": "2026-05-06-history-v3",
                "run_date": context.run_date,
                "top_n": int(context.params.get("watchlist_top_n", 15) or 15),
                "prefilter_fingerprint": self.dataframe_fingerprint(watchlist_prefilter_df),
                "catalyst_payload": watchlist_catalyst_payload,
                "trust_status": trust_summary.get("status"),
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: watchlist.build_final_watchlist(
                watchlist_prefilter_df,
                catalyst_enrichment=watchlist_catalyst_payload if isinstance(watchlist_catalyst_payload, dict) else {},
                top_n=int(context.params.get("watchlist_top_n", 15) or 15),
                data_trust_status=str(trust_summary.get("status", "unknown")),
            ),
            optional=True,
            skip_reason=watchlist_skip_reason,
        )
        outputs["watchlist_candidates"] = watchlist_final_df
        if watchlist_final_status["status"] in {"failed", "timed_out", "degraded"}:
            warnings.append(
                f"watchlist_final unavailable: {watchlist_final_status.get('error_message', watchlist_final_status.get('detail'))}"
            )
        if (
            context.registry is not None
            and isinstance(watchlist_final_df, pd.DataFrame)
            and not watchlist_final_df.empty
        ):
            try:
                watchlist_artifact_uri = str(self.task_output_path(context, "watchlist_final"))
                enriched_rows = context.registry.replace_watchlist_candidates(
                    context.run_date,
                    context.run_id,
                    context.attempt_number,
                    _records_without_duplicate_columns(watchlist_final_df),
                    watchlist_artifact_uri,
                )
                if enriched_rows:
                    watchlist_final_df = pd.DataFrame(enriched_rows)
                    self.persist_task_output(
                        context=context,
                        task_name="watchlist_final",
                        result=watchlist_final_df,
                    )
                    outputs["watchlist_candidates"] = watchlist_final_df
            except Exception as exc:
                warnings.append(f"watchlist history persistence unavailable: {exc}")
        watchlist_validation_warnings = (
            watchlist.validate_watchlist_candidates(watchlist_final_df)
            if isinstance(watchlist_final_df, pd.DataFrame)
            else ["watchlist final artifact is not a DataFrame"]
        )
        if watchlist_validation_warnings:
            warnings.extend(f"watchlist validation warning: {item}" for item in watchlist_validation_warnings)
            if "watchlist_final" in task_status:
                task_status["watchlist_final"]["validation_warnings"] = list(watchlist_validation_warnings)
                self.persist_task_status(context, task_status)
        try:
            context.write_json(
                "watchlist_candidates.json",
                _records_without_duplicate_columns(watchlist_final_df),
            )
            (context.output_dir() / "watchlist_digest.md").write_text(
                render_watchlist_markdown(watchlist_final_df),
                encoding="utf-8",
            )
        except Exception as exc:
            warnings.append(f"watchlist digest unavailable: {exc}")

        dashboard_payload, _ = self.execute_rank_task(
            context=context,
            task_name="dashboard_payload",
            label="Build dashboard_payload",
            fingerprint_payload={
                "task": "dashboard_payload",
                "run_date": context.run_date,
                "ranked_fingerprint": self.dataframe_fingerprint(ranked),
                "ranked_universe_fingerprint": self.dataframe_fingerprint(ranked_universe),
                "breakout_fingerprint": self.dataframe_fingerprint(breakout_df),
                "pattern_fingerprint": self.dataframe_fingerprint(pattern_df),
                "early_accumulation_fingerprint": self.dataframe_fingerprint(early_accumulation_df),
                "stock_scan_fingerprint": self.dataframe_fingerprint(stock_scan_df),
                "sector_dashboard_fingerprint": self.dataframe_fingerprint(sector_dashboard_df),
                "sector_rotation_fingerprint": self.dataframe_fingerprint(outputs.get("sector_rotation", pd.DataFrame())),
                "stock_rotation_fingerprint": self.dataframe_fingerprint(outputs.get("stock_rotation", pd.DataFrame())),
                "accumulation_distribution_fingerprint": self.dataframe_fingerprint(
                    outputs.get("accumulation_distribution", pd.DataFrame())
                ),
                "phase1_market_breadth_fingerprint": self.dataframe_fingerprint(phase1_breadth),
                "warnings": list(warnings),
                "market_stage": stage_info,
                "market_stage_info": stage_info,
                "market_regime": regime_snapshot.to_dict() if regime_snapshot is not None else None,
                "market_regime_phase": (
                    regime_phase_result.to_dict() if regime_phase_result is not None else None
                ),
                "regime_profile": regime_profile.to_dict() if regime_profile is not None else None,
            },
            task_status=task_status,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            builder=lambda: dashboard_payload_builder(
                context=context,
                ranked_df=ranked,
                breakout_df=breakout_df,
                pattern_df=pattern_df,
                stock_scan_df=stock_scan_df,
                sector_dashboard_df=sector_dashboard_df,
                early_accumulation_df=early_accumulation_df,
                sector_rotation_payload=self._load_sector_rotation_payload(context),
                warnings=warnings,
                trust_summary=trust_summary,
                task_status=task_status,
            ),
            optional=False,
        )
        if isinstance(dashboard_payload, dict):
            attach_phase1_market_breadth_to_payload(
                dashboard_payload,
                phase1_breadth,
                as_of=context.run_date,
                max_source_age_days=int(
                    effective_params.get("phase1_breadth_stale_days", 0) or 0
                ),
            )
            if regime_snapshot is not None:
                disagreement = regime_disagreement(
                    regime_snapshot.regime, regime_snapshot.raw_regime
                )
                dashboard_payload["market_regime"] = regime_snapshot.to_dict()
                dashboard_payload["market_regime_disagreement"] = disagreement
                dashboard_payload.setdefault("summary", {})["market_regime"] = regime_snapshot.regime
                dashboard_payload.setdefault("summary", {})["market_regime_raw"] = regime_snapshot.raw_regime
                dashboard_payload["summary"]["market_regime_disagreement"] = disagreement
                try:
                    risk_matrix = load_risk_matrix(project_root=context.project_root)
                except Exception as exc:
                    risk_matrix = None
                    warnings.append(f"risk matrix unavailable for market direction: {exc}")
                market_direction = build_market_direction(
                    market_regime=regime_snapshot,
                    regime_profile=regime_profile,
                    risk_matrix=risk_matrix,
                )
                attach_market_direction_to_payload(dashboard_payload, market_direction)
            if regime_phase_result is not None:
                attach_market_regime_phase_to_payload(
                    dashboard_payload,
                    regime_phase_result.to_dict(),
                )
            if regime_profile is not None:
                dashboard_payload["regime_profile"] = regime_profile.to_dict()
                dashboard_payload.setdefault("summary", {})["regime_profile"] = regime_profile.name
                dashboard_payload.setdefault("summary", {})["effective_min_score"] = regime_profile.min_score
                dashboard_payload.setdefault("summary", {})["effective_rank_top_n"] = regime_profile.rank_top_n
            dashboard_payload.setdefault("summary", {})["ranked_shortlist_count"] = int(len(ranked))
            dashboard_payload.setdefault("summary", {})["ranked_universe_count"] = int(len(ranked_universe))
            dashboard_payload.setdefault("summary", {})["investigator_early_accumulation_count"] = int(len(early_accumulation_df))
            dashboard_payload["watchlist"] = (
                _records_without_duplicate_columns(watchlist_final_df.head(15))
                if isinstance(watchlist_final_df, pd.DataFrame) and not watchlist_final_df.empty
                else []
            )

        top_rank_confidence = None
        if not ranked.empty and "rank_confidence" in ranked.columns:
            try:
                top_rank_confidence = float(pd.to_numeric(ranked["rank_confidence"], errors="coerce").dropna().iloc[0])
            except Exception:
                top_rank_confidence = None
        trust_confidence = TrustConfidenceEnvelope.from_trust_summary(
            trust_summary,
            rank_confidence=top_rank_confidence,
        )

        regime_disagreement_payload = (
            regime_disagreement(regime_snapshot.regime, regime_snapshot.raw_regime)
            if regime_snapshot is not None
            else None
        )
        # Snapshot the active per-regime factor weights so backtests and
        # audits can reproduce which weight table drove this rank run.
        active_factor_weights: dict[str, float] | None = None
        try:
            from ai_trading_system.domains.ranking.composite import load_factor_weights

            active_factor_weights = load_factor_weights(
                regime=regime_snapshot.regime if regime_snapshot is not None else None
            )
        except Exception as exc:
            logger.warning("active_factor_weights snapshot failed: %s", exc)
        outputs["__stage_metadata__"] = {
            "degraded_outputs": warnings,
            "degraded_output_count": len(warnings),
            "data_trust_status": trust_summary.get("status"),
            "rank_mode": str(context.params.get("rank_mode", "default")),
            "market_regime": regime_snapshot.to_dict() if regime_snapshot is not None else None,
            "market_regime_disagreement": regime_disagreement_payload,
            "market_regime_phase": (
                regime_phase_result.to_dict() if regime_phase_result is not None else None
            ),
            "market_stage_info": stage_info,
            "weekly_stage_context": weekly_stage_context_info,
            "regime_profile": regime_profile.to_dict() if regime_profile is not None else None,
            "active_factor_weights": active_factor_weights,
            "effective_min_score": float(effective_params.get("min_score", 0.0)),
            "effective_top_n": effective_params.get("top_n"),
            "trust_confidence": trust_confidence.to_dict(),
            "task_status": task_status,
            "task_status_counts": summarize_task_statuses(task_status),
            "resumed_from_attempt": previous_attempt,
            "trust_status_at_start": trust_summary.get("status"),
            "symbol_universe_count": len(ranked_universe),
            "ranked_shortlist_count": len(ranked),
            "ranked_universe_count": len(ranked_universe),
            "rank_exchanges": rank_exchanges,
            "early_accumulation_count": int(len(early_accumulation_df)),
            "early_accumulation_summary": early_summary,
            "canary_blocked": bool(context.params.get("canary")) and context.params.get("canary_blocked", False),
            "factor_turnover_pct": daily_turnover.get("turnover_pct", 0.0),
            "factor_turnover_symbols_changed": daily_turnover.get("symbols_changed", 0),
            "factor_turnover_weekly_pct": weekly_turnover.get("turnover_pct", 0.0),
            "factor_turnover_weekly_symbols_changed": weekly_turnover.get("symbols_changed", 0),
            "factor_correlation_violations": correlation_result.get("has_violations", False),
            "factor_correlation_details": correlation_result.get("violations", []),
            "factor_correlations_json": json.dumps(correlation_result.get("correlation_matrix", {})) if isinstance(correlation_result.get("correlation_matrix"), dict) else json.dumps({}),
            "pattern_seed_metadata": pattern_seed_metadata,
            "pattern_workers": int(context.params.get("pattern_workers", 1) or 1),
            "pattern_effective_workers": int(pattern_scan_metadata.get("pattern_effective_workers") or 0),
            "pattern_parallelism": pattern_scan_metadata.get("pattern_parallelism"),
        }
        outputs["__dashboard_payload__"] = dashboard_payload
        return outputs

    def apply_ml_overlay(
        self,
        *,
        context: StageContext,
        outputs: Dict[str, pd.DataFrame],
        stage_metadata: Dict[str, Any],
        dashboard_payload: Optional[Dict[str, object]],
    ) -> tuple[Dict[str, pd.DataFrame], Dict[str, Any], Optional[Dict[str, object]], Dict[int, Dict[str, Any]]]:
        ml_mode = str(context.params.get("ml_mode", "baseline_only"))
        stage_metadata = dict(stage_metadata or {})
        degraded_outputs = list(stage_metadata.get("degraded_outputs", []))
        stage_metadata["degraded_outputs"] = degraded_outputs
        stage_metadata["degraded_output_count"] = len(degraded_outputs)
        stage_metadata["ml_mode"] = ml_mode

        if context.params.get("smoke") or ml_mode == "baseline_only":
            stage_metadata["ml_status"] = "disabled"
            dashboard_payload = augment_dashboard_payload_with_ml(
                dashboard_payload,
                ml_status=stage_metadata["ml_status"],
                ml_mode=ml_mode,
                ml_overlay_df=outputs.get("ml_overlay", pd.DataFrame()),
            )
            return outputs, stage_metadata, dashboard_payload, {}

        ranked_df = outputs.get("ranked_signals", pd.DataFrame())
        if ranked_df.empty:
            stage_metadata["ml_status"] = "skipped_empty_ranked"
            dashboard_payload = augment_dashboard_payload_with_ml(
                dashboard_payload,
                ml_status=stage_metadata["ml_status"],
                ml_mode=ml_mode,
                ml_overlay_df=pd.DataFrame(),
            )
            return outputs, stage_metadata, dashboard_payload, {}

        if ml_mode != "shadow_ml":
            degraded_outputs.append(f"ml overlay unavailable: unsupported ml_mode={ml_mode}")
            stage_metadata["degraded_output_count"] = len(degraded_outputs)
            stage_metadata["ml_status"] = "unsupported_mode"
            dashboard_payload = augment_dashboard_payload_with_ml(
                dashboard_payload,
                ml_status=stage_metadata["ml_status"],
                ml_mode=ml_mode,
                ml_overlay_df=pd.DataFrame(),
            )
            return outputs, stage_metadata, dashboard_payload, {}

        builder = self.ml_overlay_builder or self.default_ml_overlay_builder
        try:
            overlay_result = builder(context, ranked_df)
        except Exception as exc:
            degraded_outputs.append(f"ml overlay unavailable: {exc}")
            stage_metadata["degraded_output_count"] = len(degraded_outputs)
            stage_metadata["ml_status"] = "degraded"
            dashboard_payload = augment_dashboard_payload_with_ml(
                dashboard_payload,
                ml_status=stage_metadata["ml_status"],
                ml_mode=ml_mode,
                ml_overlay_df=pd.DataFrame(),
            )
            return outputs, stage_metadata, dashboard_payload, {}

        stage_metadata["ml_status"] = overlay_result.get("status", "unknown")
        overlay_df = overlay_result.get("overlay_df", pd.DataFrame())
        if overlay_df is not None and not overlay_df.empty:
            outputs["ml_overlay"] = overlay_df
            stage_metadata["ml_overlay_rows"] = int(len(overlay_df))
            stage_metadata["ml_prediction_date"] = overlay_result.get("prediction_date")
        elif overlay_result.get("reason"):
            degraded_outputs.append(f"ml overlay unavailable: {overlay_result['reason']}")
        stage_metadata["degraded_output_count"] = len(degraded_outputs)
        stage_metadata["ml_metadata"] = overlay_result.get("metadata", {})
        dashboard_payload = augment_dashboard_payload_with_ml(
            dashboard_payload,
            ml_status=stage_metadata["ml_status"],
            ml_mode=ml_mode,
            ml_overlay_df=overlay_df if overlay_df is not None else pd.DataFrame(),
        )
        return outputs, stage_metadata, dashboard_payload, overlay_result.get("prediction_logs", {})

    def default_ml_overlay_builder(self, context: StageContext, ranked_df: pd.DataFrame) -> Dict[str, Any]:
        from ai_trading_system.analytics.alpha.scoring import OperationalMLOverlayService

        service = OperationalMLOverlayService(
            project_root=context.project_root,
            registry=context.registry,
            data_domain=context.params.get("data_domain", "operational"),
        )
        prediction_logs = service.build_shadow_overlay(
            prediction_date=context.run_date,
            exchange=str(context.params.get("exchange", "NSE")),
            lookback_days=int(context.params.get("ml_lookback_days", 420)),
            technical_weight=float(context.params.get("ml_technical_weight", 0.75)),
            ml_weight=float(context.params.get("ml_weight", 0.25)),
        )
        if prediction_logs.get("prediction_logs"):
            for horizon, rows in list(prediction_logs["prediction_logs"].items()):
                model_id = rows[0].get("model_id") if rows else None
                prediction_logs["prediction_logs"][horizon] = {
                    "rows": rows,
                    "prediction_date": prediction_logs.get("prediction_date", context.run_date),
                    "deployment_mode": "shadow_ml",
                    "model_id": model_id,
                }
        return prediction_logs

    def write_prediction_logs(
        self,
        *,
        context: StageContext,
        pending_prediction_logs: Dict[int, Dict[str, Any]],
        artifact_uri: Optional[str],
    ) -> int:
        inserted = 0
        for horizon, payload in pending_prediction_logs.items():
            if isinstance(payload, dict):
                rows = payload.get("rows", [])
                prediction_date = payload.get("prediction_date", context.run_date)
                deployment_mode = payload.get("deployment_mode", "shadow_ml")
                model_id = payload.get("model_id")
            else:
                rows = list(payload)
                prediction_date = context.run_date
                deployment_mode = "shadow_ml"
                model_id = rows[0].get("model_id") if rows else None
            if not rows:
                continue
            inserted += context.registry.replace_prediction_log(
                prediction_date,
                rows,
                deployment_mode=deployment_mode,
                horizon=int(horizon),
                model_id=model_id,
                artifact_uri=artifact_uri,
            )
        return inserted

    def build_dashboard_payload(self, **kwargs) -> Dict[str, object]:
        return build_dashboard_payload(**kwargs)

    def _load_sector_rotation_payload(self, context: StageContext) -> dict[str, Any]:
        payload_path = context.output_dir() / "sector_rotation_payload.json"
        if not payload_path.exists():
            return {}
        try:
            payload = json.loads(payload_path.read_text(encoding="utf-8"))
        except Exception:
            return {}
        return payload if isinstance(payload, dict) else {}

    def task_status_path(self, context: StageContext) -> Path:
        return context.output_dir() / "task_status.json"

    def task_output_path(self, context: StageContext, task_name: str) -> Path:
        artifact_type, suffix = TASK_FILE_MAP[task_name]
        extension = ".json" if suffix == "json" else ".csv"
        return context.output_dir() / f"{artifact_type}{extension}"

    def previous_task_snapshot(self, context: StageContext) -> tuple[int | None, dict[str, Any]]:
        stage_dir = context.output_dir().parent
        for attempt in range(context.attempt_number - 1, 0, -1):
            snapshot_path = stage_dir / f"attempt_{attempt}" / "task_status.json"
            if not snapshot_path.exists():
                continue
            try:
                payload = json.loads(snapshot_path.read_text(encoding="utf-8"))
            except Exception:
                continue
            if isinstance(payload, dict):
                return attempt, payload
        return None, {}

    def persist_task_status(self, context: StageContext, task_status: dict[str, Any]) -> None:
        self.task_status_path(context).write_text(
            json.dumps(task_status, indent=2, sort_keys=True, default=str),
            encoding="utf-8",
        )

    def dataframe_fingerprint(self, frame: pd.DataFrame) -> str:
        if frame is None or frame.empty:
            return "empty"
        normalized = frame.copy()
        normalized.columns = [str(column) for column in normalized.columns]
        normalized = normalized.sort_index(axis=1)
        for column_index in range(len(normalized.columns)):
            column = normalized.iloc[:, column_index]
            if column.dtype == object:
                normalized.iloc[:, column_index] = column.map(
                    lambda x: tuple(x) if isinstance(x, list) else x
                )
        normalized = normalized.astype("object").where(pd.notna(normalized), "<NA>")
        hashed = hash_pandas_object(normalized, index=True).values.tobytes()
        return hashlib.sha256(hashed).hexdigest()

    def task_fingerprint(self, *, task_name: str, payload: dict[str, Any]) -> str:
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode("utf-8")).hexdigest()
        return f"{task_name}:{digest}"

    def operator_task_id(self, context: StageContext, task_name: str) -> str:
        return f"{context.run_id}:{context.stage_name}:{context.attempt_number}:{task_name}"

    def start_task_tracking(
        self,
        *,
        context: StageContext,
        task_name: str,
        label: str,
        metadata: dict[str, Any],
    ) -> None:
        context.report_task(task_name=task_name, status="running", detail=label, metadata=metadata)
        if context.registry is None:
            return
        task_id = self.operator_task_id(context, task_name)
        context.registry.create_operator_task(
            task_id=task_id,
            task_type="pipeline_rank_task",
            label=label,
            status="running",
            metadata={
                "run_id": context.run_id,
                "stage_name": context.stage_name,
                "attempt_number": context.attempt_number,
                **metadata,
            },
        )

    def finish_task_tracking(
        self,
        *,
        context: StageContext,
        task_name: str,
        status: str,
        detail: str,
        metadata: dict[str, Any],
        error: str | None = None,
    ) -> None:
        context.report_task(task_name=task_name, status=status, detail=detail, metadata=metadata)
        if context.registry is None:
            return
        context.registry.update_operator_task(
            self.operator_task_id(context, task_name),
            status=status,
            finished_at=datetime.now(timezone.utc).isoformat(),
            result=metadata,
            error=error,
            metadata={
                "run_id": context.run_id,
                "stage_name": context.stage_name,
                "attempt_number": context.attempt_number,
                **metadata,
            },
        )

    def load_resumed_result(
        self,
        *,
        context: StageContext,
        task_name: str,
        previous_attempt: int | None,
        previous_statuses: dict[str, Any],
        fingerprint: str,
    ) -> tuple[bool, Any]:
        if previous_attempt is None:
            return False, None
        previous_entry = previous_statuses.get(task_name, {})
        if previous_entry.get("fingerprint") != fingerprint:
            return False, None
        if previous_entry.get("status") not in {"completed", "completed_empty", "skipped"}:
            return False, None
        previous_output = previous_entry.get("output_path")
        if not previous_output:
            return False, None
        previous_path = Path(str(previous_output))
        if not previous_path.exists():
            return False, None
        _, suffix = TASK_FILE_MAP[task_name]
        try:
            if task_name == "sector_rotation":
                base_dir = previous_path.parent
                frames: dict[str, pd.DataFrame] = {}
                for artifact_type in (
                    "sector_rotation",
                    "sector_rotation_history",
                    "industry_rotation",
                    "industry_rotation_history",
                    "stock_rotation",
                    "accumulation_distribution",
                    "rotation_indices",
                    "sector_custom_indices",
                ):
                    candidate = base_dir / f"{artifact_type}.csv"
                    frames[artifact_type] = pd.read_csv(candidate) if candidate.exists() else pd.DataFrame()
                payload_path = base_dir / "sector_rotation_payload.json"
                if payload_path.exists():
                    try:
                        frames["__sector_rotation_payload__"] = json.loads(
                            payload_path.read_text(encoding="utf-8")
                        )
                    except Exception:
                        pass
                return True, frames
            if suffix == "json":
                return True, json.loads(previous_path.read_text(encoding="utf-8"))
            return True, pd.read_csv(previous_path)
        except Exception:
            return False, None

    def persist_task_output(
        self,
        *,
        context: StageContext,
        task_name: str,
        result: Any,
    ) -> Path:
        output_path = self.task_output_path(context, task_name)
        _, suffix = TASK_FILE_MAP[task_name]
        if suffix == "json":
            output_path.write_text(json.dumps(result, indent=2, sort_keys=True, default=str), encoding="utf-8")
        elif task_name == "sector_rotation" and isinstance(result, dict):
            for artifact_type in (
                "sector_rotation",
                "sector_rotation_history",
                "industry_rotation",
                "industry_rotation_history",
                "stock_rotation",
                "accumulation_distribution",
                "rotation_indices",
                "sector_custom_indices",
            ):
                frame = result.get(artifact_type)
                if not isinstance(frame, pd.DataFrame):
                    frame = pd.DataFrame()
                (context.output_dir() / f"{artifact_type}.csv").parent.mkdir(parents=True, exist_ok=True)
                frame.to_csv(context.output_dir() / f"{artifact_type}.csv", index=False)
            payload = result.get("__sector_rotation_payload__")
            if isinstance(payload, dict):
                (context.output_dir() / "sector_rotation_payload.json").write_text(
                    json.dumps(payload, indent=2, sort_keys=True, default=str),
                    encoding="utf-8",
                )
        else:
            frame = result if isinstance(result, pd.DataFrame) else pd.DataFrame()
            frame.to_csv(output_path, index=False)
        return output_path

    def execute_rank_task(
        self,
        *,
        context: StageContext,
        task_name: str,
        label: str,
        fingerprint_payload: dict[str, Any],
        task_status: dict[str, Any],
        previous_attempt: int | None,
        previous_statuses: dict[str, Any],
        builder: Callable[[], Any],
        optional: bool = False,
        skip_reason: str | None = None,
    ) -> tuple[Any, dict[str, Any]]:
        fingerprint = self.task_fingerprint(task_name=task_name, payload=fingerprint_payload)
        started_at = datetime.now(timezone.utc).isoformat()

        if skip_reason:
            record = {
                "task_name": task_name,
                "status": "skipped",
                "started_at": started_at,
                "ended_at": started_at,
                "detail": skip_reason,
                "fingerprint": fingerprint,
            }
            task_status[task_name] = record
            self.persist_task_status(context, task_status)
            self.finish_task_tracking(
                context=context,
                task_name=task_name,
                status="skipped",
                detail=skip_reason,
                metadata=record,
            )
            _, suffix = TASK_FILE_MAP[task_name]
            return ({} if suffix == "json" else pd.DataFrame()), record

        resumed, previous_result = self.load_resumed_result(
            context=context,
            task_name=task_name,
            previous_attempt=previous_attempt,
            previous_statuses=previous_statuses,
            fingerprint=fingerprint,
        )
        if resumed:
            output_path = self.persist_task_output(context=context, task_name=task_name, result=previous_result)
            record = {
                "task_name": task_name,
                "status": "skipped",
                "started_at": started_at,
                "ended_at": datetime.now(timezone.utc).isoformat(),
                "detail": f"Resumed from attempt {previous_attempt}",
                "resumed_from_attempt": previous_attempt,
                "fingerprint": fingerprint,
                "output_path": str(output_path),
            }
            if isinstance(previous_result, pd.DataFrame):
                record["rows"] = int(len(previous_result))
            task_status[task_name] = record
            self.persist_task_status(context, task_status)
            self.finish_task_tracking(
                context=context,
                task_name=task_name,
                status="skipped",
                detail=record["detail"],
                metadata=record,
            )
            return previous_result, record

        self.start_task_tracking(
            context=context,
            task_name=task_name,
            label=label,
            metadata={"fingerprint": fingerprint},
        )
        task_started_perf = time.perf_counter()
        try:
            result = builder()
            output_path = self.persist_task_output(context=context, task_name=task_name, result=result)
            status = "completed"
            rows = None
            if isinstance(result, pd.DataFrame):
                rows = int(len(result))
                if rows == 0:
                    status = "completed_empty"
            elif task_name == "sector_rotation" and isinstance(result, dict):
                rows = int(len(result.get("sector_rotation", pd.DataFrame())))
                if rows == 0:
                    status = "completed_empty"
            record = {
                "task_name": task_name,
                "status": status,
                "started_at": started_at,
                "ended_at": datetime.now(timezone.utc).isoformat(),
                "detail": label,
                "fingerprint": fingerprint,
                "output_path": str(output_path),
                "elapsed_seconds": round(time.perf_counter() - task_started_perf, 3),
            }
            if rows is not None:
                record["rows"] = rows
            task_status[task_name] = record
            self.persist_task_status(context, task_status)
            self.finish_task_tracking(
                context=context,
                task_name=task_name,
                status=status,
                detail=(
                    f"{label} | {record['elapsed_seconds']:.1f}s"
                    if status == "completed"
                    else f"{label} (0 rows) | {record['elapsed_seconds']:.1f}s"
                ),
                metadata=record,
            )
            return result, record
        except TimeoutError as exc:
            status = "timed_out"
            detail = str(exc) or f"{label} timed out"
            caught_exc = exc
            error_traceback = "".join(
                traceback.format_exception(type(exc), exc, exc.__traceback__)
            )
        except Exception as exc:
            status = "failed"
            detail = str(exc)
            caught_exc = exc
            error_traceback = "".join(
                traceback.format_exception(type(exc), exc, exc.__traceback__)
            )
        if not optional:
            failure_record = {
                "task_name": task_name,
                "status": status,
                "started_at": started_at,
                "ended_at": datetime.now(timezone.utc).isoformat(),
                "detail": detail,
                "fingerprint": fingerprint,
                "elapsed_seconds": round(time.perf_counter() - task_started_perf, 3),
                "error_class": caught_exc.__class__.__name__,
                "error_message": detail,
                "error_traceback": error_traceback,
            }
            task_status[task_name] = failure_record
            self.persist_task_status(context, task_status)
            self.finish_task_tracking(
                context=context,
                task_name=task_name,
                status=status,
                detail=detail,
                metadata=failure_record,
                error=detail,
            )
            raise caught_exc
        empty_result = {} if TASK_FILE_MAP[task_name][1] == "json" else pd.DataFrame()
        output_path = self.persist_task_output(context=context, task_name=task_name, result=empty_result)
        failure_record = {
            "task_name": task_name,
            "status": status,
            "started_at": started_at,
            "ended_at": datetime.now(timezone.utc).isoformat(),
            "detail": detail,
            "fingerprint": fingerprint,
            "output_path": str(output_path),
            "elapsed_seconds": round(time.perf_counter() - task_started_perf, 3),
            "error_class": caught_exc.__class__.__name__,
            "error_message": detail,
            "error_traceback": error_traceback,
        }
        task_status[task_name] = failure_record
        self.persist_task_status(context, task_status)
        self.finish_task_tracking(
            context=context,
            task_name=task_name,
            status=status,
            detail=detail,
            metadata=failure_record,
            error=detail,
        )
        return empty_result, failure_record


def _with_active_stage1_lifecycle_symbols(
    context: StageContext,
    early: pd.DataFrame,
    ranked_universe: pd.DataFrame,
) -> pd.DataFrame:
    """Union today’s triggers with active persisted Stage-1 candidates.

    Failure to read the optional lifecycle ledger must never block Rank; the
    canonical Phase-2 scan remains the fallback.
    """
    if context.registry is None or ranked_universe is None or ranked_universe.empty or "symbol_id" not in ranked_universe:
        return early
    try:
        with context.registry._reader() as conn:  # noqa: SLF001
            rows = conn.execute(
                """SELECT DISTINCT symbol_id FROM investigator_stage1_state
                   WHERE stage1_lifecycle_state IN ('BASE_BUILDING','ACCUMULATING','LATE_STAGE1','BREAKOUT_READY','PROMOTION_PENDING','REGRESSED','STALE_BASE')"""
            ).fetchdf()
        symbols = set(rows.get("symbol_id", pd.Series(dtype=str)).astype(str).str.upper())
        carry = ranked_universe.loc[ranked_universe["symbol_id"].astype(str).str.upper().isin(symbols)].copy()
        if carry.empty:
            return early
        return pd.concat([early, carry], ignore_index=True, sort=False).drop_duplicates("symbol_id", keep="first")
    except Exception:
        return early
