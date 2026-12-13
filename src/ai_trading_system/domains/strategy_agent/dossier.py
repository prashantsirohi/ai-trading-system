"""Read-only verified artifact loader and bounded Decision Dossier builder."""

from __future__ import annotations

from hashlib import sha256
import io
import json
from math import isfinite
import os
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from ai_trading_system.domains.strategy_agent.spec import (
    AgentStrategySpec,
    canonical_json,
    compute_dossier_selection_rule_hash,
)
from ai_trading_system.platform.db.paths import (
    control_plane_db_path,
    get_domain_paths,
    resolve_artifact_path,
    trade_journal_db_path,
)

_LANE_LABELS = (
    ("I", frozenset({"INVESTIGATOR", "INVESTIGATOR_ACTIVE"})),
    ("F", frozenset({"FUNDAMENTAL"})),
    ("P", frozenset({"PATTERN"})),
)


def _digest_bytes(raw: bytes) -> str:
    return sha256(raw).hexdigest()


def _parse_json_list(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(x) for x in raw if str(x).strip()]
    if raw is None or raw == "":
        return []
    try:
        parsed = json.loads(str(raw))
    except (TypeError, ValueError):
        return []
    if isinstance(parsed, list):
        return [str(x) for x in parsed if str(x).strip()]
    return []


def _parse_json_obj(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return dict(raw)
    if raw is None or raw == "":
        return {}
    try:
        parsed = json.loads(str(raw))
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _safe_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if isfinite(num) else None


def _safe_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"1", "true", "yes"}


def _lane_confluence(sources: list[str]) -> tuple[str, int]:
    source_set = {s.strip().upper() for s in sources}
    hits = [code for code, names in _LANE_LABELS if source_set & names]
    return ("+".join(hits) if hits else "-", len(hits))


def _attempt_number(path: Path) -> int:
    try:
        return int(path.name.rsplit("_", 1)[-1])
    except (IndexError, ValueError):
        return -1


def _resolve_candidate_artifact_path(
    *,
    uri: str,
    run_id: str,
    stage_name: str,
    attempt_number: int,
    project_root: Path | str | None,
    data_domain: str | None,
    pipeline_runs_dir: Path | None,
) -> Path:
    if pipeline_runs_dir is not None:
        candidate = (
            Path(pipeline_runs_dir)
            / run_id
            / stage_name
            / f"attempt_{int(attempt_number)}"
            / Path(uri).name
        )
        if candidate.exists():
            return candidate
    resolved = resolve_artifact_path(
        uri,
        project_root=project_root,
        data_domain=data_domain,
    )
    if resolved.exists():
        return resolved
    default_runs_dir = get_domain_paths(
        project_root=project_root,
        data_domain=data_domain,
    ).pipeline_runs_dir
    return (
        default_runs_dir
        / run_id
        / stage_name
        / f"attempt_{int(attempt_number)}"
        / Path(uri).name
    )


def resolve_latest_daily_review_run_id(
    *,
    project_root: Path | str | None = None,
    data_domain: str | None = "operational",
    control_plane_path: Path | str | None = None,
    pipeline_runs_dir: Path | None = None,
) -> str:
    """Resolve the newest completed run_id that produced daily_review outputs."""
    cp_path = (
        Path(control_plane_path)
        if control_plane_path is not None
        else control_plane_db_path(project_root=project_root, data_domain=data_domain)
    )
    if cp_path.exists():
        conn = duckdb.connect(str(cp_path), read_only=True)
        try:
            row = conn.execute(
                """
                SELECT a.run_id
                FROM pipeline_artifact a
                JOIN pipeline_stage_run s USING (run_id, stage_name, attempt_number)
                JOIN pipeline_run r USING (run_id)
                WHERE a.stage_name = 'daily_review'
                  AND a.artifact_type = 'daily_review_summary'
                  AND s.status = 'completed'
                  AND a.lifecycle_status = 'promoted'
                ORDER BY r.run_date DESC, r.started_at DESC,
                         a.attempt_number DESC, a.created_at DESC
                LIMIT 1
                """
            ).fetchone()
            if row is not None and row[0]:
                return str(row[0])
        finally:
            conn.close()

    runs_dir = (
        Path(pipeline_runs_dir)
        if pipeline_runs_dir is not None
        else get_domain_paths(
            project_root=project_root,
            data_domain=data_domain,
        ).pipeline_runs_dir
    )
    if runs_dir.is_dir():
        candidates: list[tuple[str, float, str]] = []
        for summary_path in runs_dir.glob("*/daily_review/attempt_*/daily_review_summary.json"):
            try:
                summary = json.loads(summary_path.read_text(encoding="utf-8"))
                session = str(summary.get("session") or "")
                run_id = summary_path.parents[2].name
                candidates.append((session, summary_path.stat().st_mtime, run_id))
            except (OSError, ValueError):
                continue
        if candidates:
            candidates.sort(reverse=True)
            return candidates[0][2]

    raise FileNotFoundError(
        "No completed daily_review run found in control_plane.duckdb or pipeline_runs."
    )


def _read_verified_record(
    record: dict[str, Any],
    *,
    project_root: Path | str | None,
    data_domain: str | None,
    pipeline_runs_dir: Path | None,
    expect_json: bool,
) -> tuple[Any, str]:
    path = _resolve_candidate_artifact_path(
        uri=str(record["uri"]),
        run_id=str(record["run_id"]),
        stage_name=str(record["stage_name"]),
        attempt_number=int(record["attempt_number"]),
        project_root=project_root,
        data_domain=data_domain,
        pipeline_runs_dir=pipeline_runs_dir,
    )
    if not path.is_file():
        raise FileNotFoundError(f"Registered artifact missing on disk: {path}")
    raw = path.read_bytes()
    actual_hash = _digest_bytes(raw)
    expected_hash = record.get("content_hash")
    if not expected_hash or actual_hash != expected_hash:
        raise ValueError(
            f"ARTIFACT_HASH_MISMATCH for {record['stage_name']}.{record['artifact_type']}: {path}"
        )
    if expect_json:
        return json.loads(raw), actual_hash
    frame = pd.read_csv(io.BytesIO(raw), keep_default_na=False)
    expected_rows = record.get("row_count")
    if expected_rows is not None and len(frame) != int(expected_rows):
        raise ValueError(
            f"ARTIFACT_ROW_COUNT_MISMATCH for {record['stage_name']}.{record['artifact_type']}: "
            f"expected {expected_rows}, got {len(frame)}"
        )
    return frame.to_dict("records"), actual_hash


def _read_latest_attempt_file(
    runs_dir: Path,
    run_id: str,
    stage_name: str,
    filename: str,
    *,
    expect_json: bool,
) -> tuple[Any, str] | None:
    stage_dir = runs_dir / run_id / stage_name
    if not stage_dir.is_dir():
        return None
    attempts = sorted(
        (p for p in stage_dir.glob("attempt_*") if p.is_dir()),
        key=_attempt_number,
        reverse=True,
    )
    for attempt_dir in attempts:
        path = attempt_dir / filename
        if not path.is_file():
            continue
        raw = path.read_bytes()
        digest = _digest_bytes(raw)
        if expect_json:
            return json.loads(raw), digest
        frame = pd.read_csv(io.BytesIO(raw), keep_default_na=False)
        return frame.to_dict("records"), digest
    return None


def load_verified_run_inputs(
    *,
    run_id: str,
    project_root: Path | str | None = None,
    data_domain: str | None = "operational",
    control_plane_path: Path | str | None = None,
    pipeline_runs_dir: Path | None = None,
) -> dict[str, Any]:
    """Load same-run daily_review, rank, and insight artifacts read-only."""
    cp_path = (
        Path(control_plane_path)
        if control_plane_path is not None
        else control_plane_db_path(project_root=project_root, data_domain=data_domain)
    )
    runs_dir = (
        Path(pipeline_runs_dir)
        if pipeline_runs_dir is not None
        else get_domain_paths(
            project_root=project_root,
            data_domain=data_domain,
        ).pipeline_runs_dir
    )

    source_hashes: dict[str, str] = {}
    if cp_path.exists():
        conn = duckdb.connect(str(cp_path), read_only=True)
        try:
            cursor = conn.execute(
                """
                SELECT a.run_id, a.stage_name, a.attempt_number, a.artifact_type,
                       a.uri, a.content_hash, a.row_count, a.metadata_json,
                       a.created_at, a.promoted_at, s.ended_at, r.run_date
                FROM pipeline_artifact a
                JOIN pipeline_stage_run s USING (run_id, stage_name, attempt_number)
                JOIN pipeline_run r USING (run_id)
                WHERE a.run_id = ?
                  AND s.status = 'completed'
                  AND a.lifecycle_status = 'promoted'
                ORDER BY a.attempt_number DESC, a.created_at DESC
                """,
                [run_id],
            )
            names = [col[0] for col in cursor.description]
            records = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
        finally:
            conn.close()

        selected: dict[tuple[str, str], dict[str, Any]] = {}
        for rec in records:
            selected.setdefault((str(rec["stage_name"]), str(rec["artifact_type"])), rec)

        required = {
            "daily_review_list": ("daily_review", "daily_review_list", False),
            "daily_review_changes": ("daily_review", "daily_review_changes", False),
            "daily_review_summary": ("daily_review", "daily_review_summary", True),
        }
        loaded: dict[str, Any] = {}
        for key, (stage_name, artifact_type, expect_json) in required.items():
            rec = selected.get((stage_name, artifact_type))
            if rec is None:
                raise FileNotFoundError(
                    f"Missing promoted artifact {stage_name}.{artifact_type} for run_id={run_id}"
                )
            data, digest = _read_verified_record(
                rec,
                project_root=project_root,
                data_domain=data_domain,
                pipeline_runs_dir=pipeline_runs_dir,
                expect_json=expect_json,
            )
            loaded[key] = data
            source_hashes[f"{stage_name}.{artifact_type}"] = digest

        optional = {
            "dashboard_payload": ("rank", "dashboard_payload", True),
            "analyst_brief": ("insight", "analyst_brief", True),
            "combined_insight_packet": ("insight", "combined_insight_packet", True),
        }
        for key, (stage_name, artifact_type, expect_json) in optional.items():
            rec = selected.get((stage_name, artifact_type))
            if rec is None:
                loaded[key] = {}
                continue
            try:
                data, digest = _read_verified_record(
                    rec,
                    project_root=project_root,
                    data_domain=data_domain,
                    pipeline_runs_dir=pipeline_runs_dir,
                    expect_json=expect_json,
                )
                loaded[key] = data if isinstance(data, dict) else {}
                source_hashes[f"{stage_name}.{artifact_type}"] = digest
            except (OSError, ValueError):
                loaded[key] = {}
        loaded["source_hashes"] = source_hashes
        return loaded

    # File-only fallback (used when tests provide pipeline_runs without a control plane DB).
    review_list = _read_latest_attempt_file(
        runs_dir, run_id, "daily_review", "daily_review_list.csv", expect_json=False
    )
    review_changes = _read_latest_attempt_file(
        runs_dir, run_id, "daily_review", "daily_review_changes.csv", expect_json=False
    )
    review_summary = _read_latest_attempt_file(
        runs_dir, run_id, "daily_review", "daily_review_summary.json", expect_json=True
    )
    if review_list is None or review_changes is None or review_summary is None:
        raise FileNotFoundError(
            f"Missing daily_review artifacts under {runs_dir / run_id}"
        )
    source_hashes["daily_review.daily_review_list"] = review_list[1]
    source_hashes["daily_review.daily_review_changes"] = review_changes[1]
    source_hashes["daily_review.daily_review_summary"] = review_summary[1]

    dashboard = _read_latest_attempt_file(
        runs_dir, run_id, "rank", "dashboard_payload.json", expect_json=True
    )
    brief = _read_latest_attempt_file(
        runs_dir, run_id, "insight", "analyst_brief.json", expect_json=True
    )
    combined_packet = _read_latest_attempt_file(
        runs_dir, run_id, "insight", "combined_insight_packet.json", expect_json=True
    )
    if dashboard is not None:
        source_hashes["rank.dashboard_payload"] = dashboard[1]
    if brief is not None:
        source_hashes["insight.analyst_brief"] = brief[1]
    if combined_packet is not None:
        source_hashes["insight.combined_insight_packet"] = combined_packet[1]

    return {
        "daily_review_list": review_list[0],
        "daily_review_changes": review_changes[0],
        "daily_review_summary": review_summary[0],
        "dashboard_payload": dashboard[0] if dashboard else {},
        "analyst_brief": brief[0] if brief else {},
        "combined_insight_packet": combined_packet[0] if combined_packet else {},
        "source_hashes": source_hashes,
    }


def load_actual_journal_positions(
    *,
    project_root: Path | str | None = None,
    session: str,
    journal_db_path: Path | str | None = None,
) -> tuple[list[dict[str, Any]], str]:
    """Read actual open holdings from trade_journal.duckdb strictly read-only."""
    db_path = (
        Path(journal_db_path)
        if journal_db_path is not None
        else trade_journal_db_path(project_root=project_root)
    )
    if not db_path.is_file():
        return [], "UNAVAILABLE"

    try:
        conn = duckdb.connect(str(db_path), read_only=True)
    except duckdb.IOException as exc:
        if "lock" in str(exc).lower():
            return [], "LOCKED"
        raise

    try:
        try:
            schema_row = conn.execute(
                "SELECT schema_version FROM journal_schema WHERE schema_name = ?",
                ["trade_journal"],
            ).fetchone()
        except duckdb.Error:
            return [], "SCHEMA_UNSUPPORTED"
        if schema_row is None or str(schema_row[0]) != "002":
            return [], "SCHEMA_UNSUPPORTED"

        configured_account = os.getenv("AI_TRADING_JOURNAL_MCP_ACCOUNT_REF", "").strip()
        if configured_account:
            account_ref = configured_account
        else:
            accounts = [
                str(r[0])
                for r in conn.execute(
                    """
                    SELECT account_ref FROM (
                        SELECT account_ref FROM journal_import_file
                        UNION
                        SELECT account_ref FROM journal_analysis_run
                    )
                    GROUP BY account_ref
                    ORDER BY account_ref
                    """
                ).fetchall()
            ]
            if not accounts:
                return [], "EMPTY"
            if len(accounts) > 1:
                return [], "MULTI_ACCOUNT_UNPINNED"
            account_ref = accounts[0]

        run_row = conn.execute(
            """
            SELECT a.analysis_run_id
            FROM journal_analysis_run a
            WHERE a.account_ref = ?
              AND a.analysis_type = 'reconstruction'
              AND a.status = 'COMPLETED'
              AND EXISTS (
                  SELECT 1 FROM portfolio_reconstruction p
                  WHERE p.analysis_run_id = a.analysis_run_id
              )
              AND NOT EXISTS (
                  SELECT 1 FROM portfolio_reconstruction p
                  WHERE p.analysis_run_id = a.analysis_run_id
                    AND CAST(p.as_of_at AS DATE) > CAST(? AS DATE)
              )
            ORDER BY a.completed_at DESC NULLS LAST, a.started_at DESC
            LIMIT 1
            """,
            [account_ref, session],
        ).fetchone()
        if run_row is None:
            return [], "NO_RECONSTRUCTION"

        analysis_run_id = str(run_row[0])
        cursor = conn.execute(
            """
            SELECT p.instrument_id,
                   (
                       SELECT a.symbol
                       FROM instrument_alias a
                       WHERE a.instrument_id = p.instrument_id
                         AND (a.valid_from IS NULL OR a.valid_from <= CAST(? AS DATE))
                         AND (a.valid_to IS NULL OR a.valid_to >= CAST(? AS DATE))
                       ORDER BY a.valid_from DESC NULLS LAST, a.created_at DESC
                       LIMIT 1
                   ) AS symbol,
                   (
                       SELECT a.exchange
                       FROM instrument_alias a
                       WHERE a.instrument_id = p.instrument_id
                         AND (a.valid_from IS NULL OR a.valid_from <= CAST(? AS DATE))
                         AND (a.valid_to IS NULL OR a.valid_to >= CAST(? AS DATE))
                       ORDER BY a.valid_from DESC NULLS LAST, a.created_at DESC
                       LIMIT 1
                   ) AS exchange,
                   p.as_of_at,
                   p.quantity,
                   p.fifo_cost,
                   p.weighted_average_cost,
                   p.trust_status
            FROM portfolio_reconstruction p
            WHERE p.analysis_run_id = ?
              AND p.account_ref = ?
              AND p.quantity <> 0
            ORDER BY symbol NULLS LAST, p.instrument_id
            """,
            [session, session, session, session, analysis_run_id, account_ref],
        )
        names = [col[0] for col in cursor.description]
        positions = []
        for raw_row in cursor.fetchall():
            rec = dict(zip(names, raw_row, strict=True))
            symbol = str(rec.get("symbol") or rec.get("instrument_id") or "").strip().upper()
            if not symbol:
                continue
            exchange = str(rec.get("exchange") or "NSE").strip().upper() or "NSE"
            positions.append(
                {
                    "exchange": exchange,
                    "symbol": symbol,
                    "portfolio_scope": "ACTUAL",
                    "quantity": _safe_float(rec.get("quantity")),
                    "weighted_average_cost": _safe_float(rec.get("weighted_average_cost")),
                    "fifo_cost": _safe_float(rec.get("fifo_cost")),
                    "as_of_at": str(rec.get("as_of_at") or ""),
                    "trust_status": str(rec.get("trust_status") or "UNKNOWN"),
                }
            )
        return positions, "LOADED"
    finally:
        conn.close()


def _normalize_review_row(
    raw: dict[str, Any],
    brief_cards_by_symbol: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    sources = _parse_json_list(raw.get("sources_json"))
    lane_confluence, lane_count = _lane_confluence(sources)
    symbol = str(raw.get("symbol") or "").strip().upper()
    exchange = str(raw.get("exchange") or "NSE").strip().upper() or "NSE"
    card = brief_cards_by_symbol.get(symbol, {})
    event_summary = card.get("event_summary") or {}
    card_scores = card.get("scores") or {}

    return {
        "priority": _safe_int(raw.get("priority")) or 999999,
        "exchange": exchange,
        "symbol": symbol,
        "session": str(raw.get("session") or "")[:10],
        "queue": str(raw.get("queue") or ""),
        "change": str(raw.get("change") or ""),
        "sources": sources,
        "lane_confluence": lane_confluence,
        "lane_count": lane_count,
        "attention_reasons": _parse_json_list(raw.get("attention_reasons_json")),
        "evidence_status": str(raw.get("evidence_status") or ""),
        "stage": str(raw.get("stage") or ""),
        "sector": str(raw.get("sector") or ""),
        "rank_score": _safe_float(raw.get("rank_score")),
        "rank_shortlisted": _truthy(raw.get("rank_shortlisted")),
        "investigator_state": str(raw.get("investigator_state") or ""),
        "investigator_score": _safe_float(raw.get("investigator_score")),
        "fundamental_state": str(raw.get("fundamental_state") or ""),
        "fundamental_thesis": str(raw.get("fundamental_thesis") or ""),
        "pattern_state": str(raw.get("pattern_state") or ""),
        "convergence_cohort": str(raw.get("convergence_cohort") or ""),
        "final_review_selected": _truthy(raw.get("final_review_selected")),
        "final_review_priority": _safe_int(raw.get("final_review_priority")),
        "readiness": str(raw.get("readiness") or ""),
        "trigger": str(raw.get("trigger") or ""),
        "invalidation": str(raw.get("invalidation") or ""),
        "extension_pct": _safe_float(raw.get("extension_pct")),
        "near_high_state": str(raw.get("near_high_state") or ""),
        "above_sma20_state": str(raw.get("above_sma20_state") or ""),
        "sma20_break_state": str(raw.get("sma20_break_state") or ""),
        "tracker_status": str(raw.get("tracker_status") or ""),
        "has_position": _truthy(raw.get("has_position")),
        "position_mode": str(raw.get("position_mode") or ""),
        "position_status": str(raw.get("position_status") or ""),
        "blockers": _parse_json_list(raw.get("blockers_json")),
        "event_context": {
            "event_hash": str(event_summary.get("event_hash") or ""),
            "alignment": str(card_scores.get("event_vs_price_alignment") or ""),
            "confluence_score": _safe_float(card_scores.get("event_confluence_score")),
            "risk_score": _safe_float(card_scores.get("event_risk_score")),
            "event_count": _safe_int(event_summary.get("event_count")) or 0,
        }
        if card
        else {},
    }


def build_decision_dossier(
    *,
    run_id: str,
    daily_review_rows: list[dict[str, Any]],
    daily_review_changes: list[dict[str, Any]],
    daily_review_summary: dict[str, Any],
    dashboard_payload: dict[str, Any],
    analyst_brief: dict[str, Any],
    actual_positions: list[dict[str, Any]],
    actual_journal_status: str,
    source_hashes: dict[str, str],
    spec: AgentStrategySpec,
    policy_hash: str,
    combined_insight_packet: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], str]:
    """Build the bounded, deterministic Decision Dossier and its SHA-256 hash."""
    market = (dashboard_payload or {}).get("summary") or {}
    packet = combined_insight_packet or {}
    packet_regime = packet.get("market_regime") or {}
    packet_trust = packet.get("data_trust") or {}

    session = str(
        daily_review_summary.get("session")
        or (analyst_brief or {}).get("run_date")
        or ""
    )[:10]
    market_regime = str(
        market.get("market_regime")
        or packet_regime.get("regime")
        or (analyst_brief.get("market_regime") or {}).get("regime")
        or "unknown"
    ).strip().lower()
    raw_new_buys = market.get("new_buys_allowed")
    if not isinstance(raw_new_buys, bool):
        raw_new_buys = packet_regime.get("new_buys_allowed")
    new_buys_allowed = bool(raw_new_buys) if isinstance(raw_new_buys, bool) else False
    data_trust_status = str(
        market.get("data_trust_status")
        or packet_trust.get("status")
        or "unknown"
    ).strip().lower()
    calendar_status = str(
        (daily_review_summary.get("calendar") or {}).get("status") or "UNKNOWN"
    ).strip().upper()
    daily_review_status = str(daily_review_summary.get("status") or "unknown").strip().lower()
    market_intel_status = str(
        (analyst_brief or {}).get("market_intel_status") or "unknown"
    ).strip().lower()

    cards = {
        str(card.get("symbol") or "").strip().upper(): card
        for card in list((analyst_brief or {}).get("symbol_cards") or [])
        if str(card.get("symbol") or "").strip()
    }
    normalized = [_normalize_review_row(row, cards) for row in daily_review_rows]
    by_listing = {(row["exchange"], row["symbol"]): row for row in normalized}

    paper_positions = []
    for row in normalized:
        if row["queue"] == "POSITION_ATTENTION":
            paper_positions.append({**row, "portfolio_scope": "PAPER"})

    enriched_actual = []
    for pos in actual_positions:
        key = (pos["exchange"], pos["symbol"])
        ctx = by_listing.get(key) or {}
        enriched_actual.append(
            {
                **pos,
                "stage": ctx.get("stage", ""),
                "sector": ctx.get("sector", ""),
                "rank_score": ctx.get("rank_score"),
                "sma20_break_state": ctx.get("sma20_break_state", ""),
                "attention_reasons": ctx.get("attention_reasons", []),
                "blockers": ctx.get("blockers", []),
                "tracker_status": ctx.get("tracker_status", ""),
                "event_context": ctx.get("event_context", {}),
            }
        )

    allowed_stages_lower = {
        s.strip().lower() for s in spec.tunable_policy.lane_rules.allowed_buy_stages
    }
    limits = spec.tunable_policy.dossier_limits
    rule_hash = compute_dossier_selection_rule_hash(spec)

    entry_review_rows = [row for row in normalized if row["queue"] == "ENTRY_REVIEW"]
    investigate_rows = [row for row in normalized if row["queue"] == "INVESTIGATE"]
    watch_rows = [row for row in normalized if row["queue"] == "WATCH"]

    def _investigate_sort_key(row: dict[str, Any]) -> tuple[Any, ...]:
        is_material = 0 if row["change"] in {"", "UNCHANGED"} else 1
        is_allowed_stage = 1 if row["stage"].strip().lower() in allowed_stages_lower else 0
        has_final = 1 if row["final_review_selected"] else 0
        rank_score = row["rank_score"] if row["rank_score"] is not None else -1.0
        field_map = {
            "material_change": -is_material,
            "final_review_selected": -has_final,
            "lane_count": -row["lane_count"],
            "allowed_stage": -is_allowed_stage,
            "rank_score": -rank_score,
            "priority": row["priority"],
        }
        ordered = [field_map[name] for name in limits.investigate_sort_order if name in field_map]
        return (*ordered, row["exchange"], row["symbol"])

    investigate_rows.sort(key=_investigate_sort_key)
    watch_rows.sort(key=_investigate_sort_key)

    candidates: list[dict[str, Any]] = []
    seen_candidates: set[tuple[str, str]] = set()

    def _append_candidates(items: list[dict[str, Any]], cap: int | None) -> None:
        added = 0
        for item in items:
            if len(candidates) >= limits.max_total_symbols:
                break
            if cap is not None and added >= cap:
                break
            key = (item["exchange"], item["symbol"])
            if key in seen_candidates:
                continue
            seen_candidates.add(key)
            candidates.append(item)
            added += 1

    _append_candidates(entry_review_rows, None)
    _append_candidates(investigate_rows, limits.max_investigate_rows)
    _append_candidates(watch_rows, limits.max_watch_rows)

    posture = spec.posture_for_regime(market_regime)
    dossier: dict[str, Any] = {
        "run_id": run_id,
        "session": session,
        "strategy": {
            "strategy_id": spec.strategy_id,
            "version": spec.version,
            "policy_hash": policy_hash,
            "regime_posture": posture.model_dump(mode="json"),
            "dossier_selection_rule": limits.model_dump(mode="json"),
            "dossier_selection_rule_hash": rule_hash,
        },
        "market_context": {
            "market_regime": market_regime,
            "regime_phase_label": str(market.get("regime_phase_label") or market_regime),
            "new_buys_allowed": new_buys_allowed,
            "allowed_exposure": _safe_float(market.get("allowed_exposure")),
            "pct_above_200dma": _safe_float(market.get("pct_above_200dma")),
            "top_sector": str(market.get("top_sector") or ""),
            "data_trust_status": data_trust_status,
            "calendar_status": calendar_status,
            "daily_review_status": daily_review_status,
            "market_intel_status": market_intel_status,
            "total_daily_review_rows": len(normalized),
            "total_daily_review_changes": len(daily_review_changes),
            "actual_journal_status": actual_journal_status,
        },
        "paper_positions": paper_positions,
        "actual_positions": enriched_actual,
        "candidates": candidates,
        "sector_reason_cards": list((analyst_brief or {}).get("sector_reason_cards") or [])[:12],
        "source_hashes": dict(sorted(source_hashes.items())),
    }
    dossier_hash = sha256(canonical_json(dossier).encode("utf-8")).hexdigest()
    return dossier, dossier_hash


def extract_queue_controls(
    daily_review_rows: list[dict[str, Any]],
    dossier: dict[str, Any],
    *,
    analyst_brief: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Return normalized ENTRY_REVIEW and INVESTIGATE rows across the full session."""
    cards = {
        str(card.get("symbol") or "").strip().upper(): card
        for card in list((analyst_brief or {}).get("symbol_cards") or [])
        if str(card.get("symbol") or "").strip()
    }
    dossier_keys = {
        (str(c["exchange"]).upper(), str(c["symbol"]).upper())
        for c in list(dossier.get("candidates") or [])
    }
    controls: list[dict[str, Any]] = []
    for raw in daily_review_rows:
        row = _normalize_review_row(raw, cards)
        if row["queue"] not in {"ENTRY_REVIEW", "INVESTIGATE"}:
            continue
        key = (row["exchange"], row["symbol"])
        controls.append({**row, "in_dossier": key in dossier_keys})
    return controls


__all__ = [
    "build_decision_dossier",
    "extract_queue_controls",
    "load_actual_journal_positions",
    "load_verified_run_inputs",
    "resolve_latest_daily_review_run_id",
]
