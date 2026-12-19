"""Read-only Data Sync Freshness metrics for ``00_Today``."""

from __future__ import annotations

from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
from typing import Any
from zoneinfo import ZoneInfo

import duckdb

from ai_trading_system.domains.fundamentals.screener_sync import expected_quarterly_report_date
from ai_trading_system.integrations import market_intel_client
from ai_trading_system.platform.db.paths import get_domain_paths

IST = ZoneInfo("Asia/Kolkata")


def collect_sync_freshness(
    *,
    project_root: Path | str,
    run_date: str,
    data_domain: str = "operational",
    now: datetime | None = None,
    market_intel_db_path: str | Path | None = None,
) -> dict[str, Any]:
    """Collect read-only freshness metrics across OHLCV, delivery, Screener, events, and universe refresh."""
    paths = get_domain_paths(project_root=project_root, data_domain=data_domain)
    now_utc = _as_utc(now or datetime.now(timezone.utc))
    now_ist = now_utc.astimezone(IST)
    parsed_run_date = _parse_date(run_date) or now_ist.date()

    ohlcv_date, ohlcv_lag = _ohlcv_table_lag(
        paths.ohlcv_db_path,
        "SELECT MAX(CAST(timestamp AS DATE)) FROM _catalog WHERE exchange = 'NSE'",
        parsed_run_date,
    )
    delivery_date, delivery_lag = _ohlcv_table_lag(
        paths.ohlcv_db_path,
        "SELECT MAX(CAST(timestamp AS DATE)) FROM _delivery WHERE exchange = 'NSE'",
        parsed_run_date,
    )
    screener_synced_today, screener_cooldown = _screener_sync_counts(
        paths.fundamentals_dir / "screener_financials.db",
        now_utc=now_utc,
        now_ist=now_ist,
    )
    resolved_mi = Path(
        market_intel_db_path
        or os.environ.get(market_intel_client._ENV_DB_PATH)
        or (paths.root_dir / "market_intel.duckdb")
    )
    events_ts, events_label = _market_intel_age(resolved_mi, now_utc=now_utc)
    universe_last_success, universe_days = _universe_refresh_age(
        paths.stage_store_dir / "universe_refresh" / "state.json",
        today=now_ist.date(),
    )

    metrics: dict[str, Any] = {
        "run_date": parsed_run_date.isoformat(),
        "ohlcv_latest_date": ohlcv_date.isoformat() if ohlcv_date else None,
        "ohlcv_lag_days": ohlcv_lag,
        "ohlcv_label": f"{ohlcv_lag}d" if ohlcv_lag is not None else "n/a",
        "delivery_latest_date": delivery_date.isoformat() if delivery_date else None,
        "delivery_lag_days": delivery_lag,
        "delivery_label": f"{delivery_lag}d" if delivery_lag is not None else "n/a",
        "screener_synced_today": screener_synced_today,
        "screener_cooldown": screener_cooldown,
        "events_latest_at": events_ts,
        "events_label": events_label,
        "universe_last_success": universe_last_success,
        "universe_age_days": universe_days,
        "universe_label": f"{universe_days}d ago" if universe_days is not None else "never",
    }
    metrics["strip"] = format_sync_freshness_strip(metrics)
    return metrics


def format_sync_freshness_strip(metrics: dict[str, Any]) -> str:
    """Format a compact single-line freshness strip for the ``00_Today`` health section."""
    ohlcv_label = metrics.get("ohlcv_label") or "n/a"
    delivery_label = metrics.get("delivery_label") or "n/a"
    synced_today = int(metrics.get("screener_synced_today") or 0)
    cooldown = int(metrics.get("screener_cooldown") or 0)
    events_label = metrics.get("events_label") or "n/a"
    universe_label = metrics.get("universe_label") or "never"
    return (
        f"OHLCV: {ohlcv_label} | "
        f"Delivery: {delivery_label} | "
        f"Screener Synced Today: {synced_today} (Cooldown: {cooldown}) | "
        f"Events: {events_label} | "
        f"Universe Refresh: {universe_label}"
    )


def _ohlcv_table_lag(ohlcv_db_path: Path, query: str, run_date: date) -> tuple[date | None, int | None]:
    if not ohlcv_db_path.exists():
        return None, None
    try:
        conn = duckdb.connect(str(ohlcv_db_path), read_only=True)
        try:
            row = conn.execute(query).fetchone()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return None, None
    if not row or row[0] is None:
        return None, None
    latest = _parse_date(row[0])
    if latest is None:
        return None, None
    return latest, max(0, (run_date - latest).days)


def _screener_sync_counts(
    screener_db_path: Path,
    *,
    now_utc: datetime,
    now_ist: datetime,
) -> tuple[int, int]:
    if not screener_db_path.exists() or screener_db_path.stat().st_size == 0:
        return 0, 0
    ist_midnight = datetime.combine(now_ist.date(), time.min, tzinfo=IST)
    utc_day_start = ist_midnight.astimezone(timezone.utc).isoformat()
    expected_report = expected_quarterly_report_date(now_ist.date())
    cooldown_cutoff = (now_utc - timedelta(hours=72)).isoformat()
    try:
        with closing(sqlite3.connect(f"{screener_db_path.resolve().as_uri()}?mode=ro", uri=True)) as conn:
            tables = {
                str(row[0])
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
            }
            if "screener_sync_result" not in tables:
                return 0, 0
            synced_row = conn.execute(
                """
                SELECT COUNT(DISTINCT upper(trim(symbol)))
                FROM screener_sync_result
                WHERE status = 'succeeded'
                  AND datetime(created_at) >= datetime(?)
                """,
                (utc_day_start,),
            ).fetchone()
            synced_today = int(synced_row[0] or 0) if synced_row else 0
            cooldown = 0
            if "screener_sync_batch" in tables:
                cd_row = conn.execute(
                    """
                    SELECT COUNT(DISTINCT upper(trim(r.symbol)))
                    FROM screener_sync_result r
                    JOIN screener_sync_batch b ON b.sync_batch_id = r.sync_batch_id
                    WHERE r.status = 'skipped'
                      AND b.missing_current_results = 1
                      AND date(b.expected_report_date) = date(?)
                      AND datetime(r.created_at) >= datetime(?)
                    """,
                    (expected_report, cooldown_cutoff),
                ).fetchone()
                cooldown = int(cd_row[0] or 0) if cd_row else 0
            return synced_today, cooldown
    except sqlite3.Error:
        return 0, 0


def _market_intel_age(db_path: Path, *, now_utc: datetime) -> tuple[str | None, str]:
    if not db_path.exists():
        return None, "missing"
    ts_value: Any = None
    try:
        conn = duckdb.connect(str(db_path), read_only=True)
        try:
            try:
                row = conn.execute(
                    "SELECT MAX(COALESCE(last_heartbeat, last_cycle_at)) FROM scheduler_state"
                ).fetchone()
                if row and row[0] is not None:
                    ts_value = row[0]
            except Exception:  # noqa: BLE001
                ts_value = None
            if ts_value is None:
                try:
                    row = conn.execute(
                        "SELECT MAX(COALESCE(ingested_at, published_at)) FROM raw_event"
                    ).fetchone()
                    if row and row[0] is not None:
                        ts_value = row[0]
                except Exception:  # noqa: BLE001
                    ts_value = None
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return None, "n/a"

    if ts_value is None:
        return None, "n/a"
    parsed = _parse_datetime(ts_value)
    if parsed is None:
        return str(ts_value), "n/a"
    delta_sec = max(0.0, (now_utc - parsed).total_seconds())
    if delta_sec < 3600:
        label = f"{int(delta_sec // 60)}m ago"
    elif delta_sec < 48 * 3600:
        label = f"{int(delta_sec // 3600)}h ago"
    else:
        label = f"{int(delta_sec // 86400)}d ago"
    return parsed.isoformat(), label


def _universe_refresh_age(state_path: Path, *, today: date) -> tuple[str | None, int | None]:
    if not state_path.exists():
        return None, None
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
        last_success = state.get("last_success")
        if not last_success:
            return None, None
        parsed = _parse_date(last_success)
        if parsed is None:
            return str(last_success), None
        return parsed.isoformat(), max(0, (today - parsed).days)
    except Exception:  # noqa: BLE001
        return None, None


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _parse_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _parse_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return _as_utc(value)
    try:
        parsed = datetime.fromisoformat(str(value))
        return _as_utc(parsed)
    except ValueError:
        return None


__all__ = ["collect_sync_freshness", "format_sync_freshness_strip"]
