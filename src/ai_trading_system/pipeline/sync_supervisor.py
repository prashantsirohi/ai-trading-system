"""Pre-pipeline Unified Auto-Sync Supervisor (``ai-trading-evening-run``).

Runs external acquisition, due-date universe maintenance, and preflight auth/
source health checks *before* opening the offline deterministic pipeline:

1. Preflight Auth & Source Health Check (Screener session/creds, Google Sheets
   OAuth refresh, market_intel freshness) with one actionable Telegram alert
   when manual login/collector action is needed.
2. Due-Date Universe Maintenance (``universe_refresh --apply`` with bounded
   retries and graceful degradation if upstream throttles).
3. Event-Driven + Cadence-Aware Fundamentals Sync:
   - Filing-triggered priority sync for companies with ``results`` events in
     ``market_intel.duckdb``.
   - Earnings-window daily batch (or weekly sweep outside windows) honoring the
     72h missing-results cooldown.
   - Single-pass CSV + ``fundamentals.duckdb`` analytical readmodel refresh.

Core pipeline stages (``ingest``, ``fundamentals``, ``fundamental_discovery``,
``rank``, etc.) remain offline and deterministic for replay safety.
"""

from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from datetime import date, datetime, time as dt_time, timedelta, timezone
import fcntl
import html
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable
from zoneinfo import ZoneInfo

import duckdb
import requests

from ai_trading_system.domains.fundamentals.analytical_store import default_fundamentals_duckdb_path
from ai_trading_system.domains.fundamentals.insight_readmodels import refresh_fundamental_insight_readmodels
from ai_trading_system.domains.fundamentals.screener_client import ScreenerRateLimitError
from ai_trading_system.domains.fundamentals.screener_readmodels import refresh_fundamental_readmodels
from ai_trading_system.domains.fundamentals.screener_sync import (
    _screener_db_has_financials,
    run_unified_sync,
)
from ai_trading_system.domains.ingest import universe_refresh
from ai_trading_system.domains.publish.channels.google_sheets_manager import GoogleSheetsManager
from ai_trading_system.domains.publish.channels.telegram import TelegramReporter
from ai_trading_system.integrations import market_intel_client
from ai_trading_system.interfaces.cli.healthcheck import check_market_intel
from ai_trading_system.interfaces.cli.resolve_shadow_session import resolve_session
from ai_trading_system.pipeline.registry import RegistryStore
from ai_trading_system.platform.db.paths import (
    canonicalize_project_root,
    get_domain_paths,
    require_data_root_available,
)
from ai_trading_system.platform.utils.env import load_project_env
from ai_trading_system.platform.utils.runtime_config import GoogleSheetsRuntimeConfig
from ai_trading_system.platform.utils.secret_permissions import write_private_text

IST = ZoneInfo("Asia/Kolkata")

EARNINGS_WINDOWS: tuple[tuple[tuple[int, int], tuple[int, int]], ...] = (
    ((1, 10), (2, 20)),
    ((4, 10), (6, 15)),
    ((7, 10), (8, 20)),
    ((10, 10), (11, 20)),
)
DEFAULT_SWEEP_LIMIT = 75
DEFAULT_MAX_SYNC_MINUTES = 25.0
DEFAULT_THROTTLE_SEC = 2.0
DEFAULT_FILING_LOOKBACK_DAYS = 1
DEFAULT_FILING_LIMIT = 150
DEFAULT_MARKET_INTEL_MAX_STALE_MIN = 15
_OFFICIAL_FILING_SOURCES = ("nse_rss", "bse_corp", "nse_api")


def is_earnings_window(day: date) -> bool:
    """Return True when ``day`` falls inside one of the four Indian results windows."""
    md = (day.month, day.day)
    return any(start <= md <= end for start, end in EARNINGS_WINDOWS)


def should_run_window_sweep(
    today: date,
    last_batch_at: datetime | None,
    *,
    weekly_weekday: int = 0,
) -> tuple[bool, str]:
    """Decide whether the bounded missing-results batch sweep should run today."""
    if is_earnings_window(today):
        return True, "earnings_window"
    if last_batch_at is None:
        return True, "weekly_initial"
    days_since = (today - last_batch_at.date()).days
    if days_since >= 7:
        return True, "weekly_due"
    if today.weekday() in {5, 6, weekly_weekday} and days_since >= 5:
        return True, "weekly_scheduled_day"
    return False, "outside_earnings_window_not_due"


def _latest_completed_sync_batch_at(screener_db_path: Path) -> datetime | None:
    if not screener_db_path.exists() or screener_db_path.stat().st_size == 0:
        return None
    try:
        with closing(sqlite3.connect(f"{screener_db_path.resolve().as_uri()}?mode=ro", uri=True)) as conn:
            table_exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'screener_sync_batch'"
            ).fetchone()
            if not table_exists:
                return None
            row = conn.execute(
                "SELECT MAX(COALESCE(finished_at, started_at)) FROM screener_sync_batch WHERE status = 'completed'"
            ).fetchone()
    except sqlite3.Error:
        return None
    if not row or not row[0]:
        return None
    try:
        parsed = datetime.fromisoformat(str(row[0]))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def find_filing_triggered_symbols(
    *,
    market_intel_db_path: Path,
    master_db_path: Path,
    target_date: date,
    lookback_days: int = DEFAULT_FILING_LOOKBACK_DAYS,
    limit: int = DEFAULT_FILING_LIMIT,
) -> dict[str, Any]:
    """Query ``market_intel.duckdb`` for companies filing financial results and map to master tickers."""
    start_date = target_date - timedelta(days=max(0, int(lookback_days)))
    start_iso = start_date.isoformat()
    end_iso = target_date.isoformat()
    if not market_intel_db_path.exists():
        return {
            "status": "missing",
            "symbols": [],
            "raw_count": 0,
            "matched_count": 0,
            "window": [start_iso, end_iso],
            "warning": f"market_intel DuckDB not found at {market_intel_db_path}",
        }

    try:
        conn = duckdb.connect(str(market_intel_db_path), read_only=True)
        try:
            rows = conn.execute(
                """
                SELECT DISTINCT
                    upper(trim(r.symbol)) AS symbol,
                    upper(trim(r.isin)) AS isin,
                    COALESCE(r.published_at, r.event_date, r.ingested_at) AS event_ts
                FROM resolved_event re
                JOIN raw_event r ON re.raw_event_id = r.raw_event_id
                WHERE lower(trim(re.primary_category)) = ?
                  AND r.source IN (?, ?, ?)
                  AND (
                      CAST(r.event_date AS DATE) BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                      OR CAST(r.published_at AS DATE) BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                  )
                ORDER BY event_ts DESC
                """,
                [
                    "results",
                    *_OFFICIAL_FILING_SOURCES,
                    start_iso,
                    end_iso,
                    start_iso,
                    end_iso,
                ],
            ).fetchall()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {
            "status": "error",
            "symbols": [],
            "raw_count": 0,
            "matched_count": 0,
            "window": [start_iso, end_iso],
            "warning": f"{type(exc).__name__}: {exc}",
        }

    symbol_lookup, isin_lookup = _load_master_ticker_maps(master_db_path)
    matched: list[str] = []
    seen: set[str] = set()
    for raw_symbol, raw_isin, _event_ts in rows:
        sym = str(raw_symbol or "").strip().upper()
        isin = str(raw_isin or "").strip().upper()
        canonical = symbol_lookup.get(sym) or isin_lookup.get(isin)
        if not canonical or canonical in seen:
            continue
        seen.add(canonical)
        matched.append(canonical)
        if len(matched) >= int(limit):
            break

    return {
        "status": "ok",
        "symbols": matched,
        "raw_count": len(rows),
        "matched_count": len(matched),
        "window": [start_iso, end_iso],
        "warning": None,
    }


def _load_master_ticker_maps(master_db_path: Path) -> tuple[dict[str, str], dict[str, str]]:
    if not master_db_path.exists():
        return {}, {}
    symbol_map: dict[str, str] = {}
    isin_map: dict[str, str] = {}
    try:
        with closing(sqlite3.connect(f"{master_db_path.resolve().as_uri()}?mode=ro", uri=True)) as conn:
            columns = {str(row[1]) for row in conn.execute("PRAGMA table_info(symbols)").fetchall()}
            if "symbol_id" not in columns:
                return {}, {}
            nse_expr = "nse_symbol" if "nse_symbol" in columns else "NULL"
            bse_expr = "bse_symbol" if "bse_symbol" in columns else "NULL"
            isin_expr = "isin" if "isin" in columns else "NULL"
            exch_expr = "exchange" if "exchange" in columns else "'NSE'"
            rows = conn.execute(
                f"SELECT symbol_id, {nse_expr}, {bse_expr}, {isin_expr}, {exch_expr} FROM symbols"
            ).fetchall()
    except sqlite3.Error:
        return {}, {}

    for symbol_id, nse_symbol, bse_symbol, isin, exchange in rows:
        sid = str(symbol_id or "").strip().upper()
        nse = str(nse_symbol or "").strip().upper()
        bse = str(bse_symbol or "").strip().upper()
        isin_clean = str(isin or "").strip().upper()
        exch = str(exchange or "").strip().upper()
        canonical = nse or sid
        if not canonical:
            continue
        for alias in (sid, nse, bse):
            if alias and alias not in symbol_map:
                symbol_map[alias] = canonical
        if isin_clean and (isin_clean not in isin_map or exch == "NSE"):
            isin_map[isin_clean] = canonical
    return symbol_map, isin_map


def run_preflight_checks(
    *,
    project_root: Path,
    local_publish: bool = False,
    verify_live_auth: bool = True,
    market_intel_db_path: str | Path | None = None,
    market_intel_max_stale_min: int = DEFAULT_MARKET_INTEL_MAX_STALE_MIN,
    http_get: Callable[..., Any] | None = None,
    sheets_credentials_loader: Callable[[Path, list[str]], Any] | None = None,
    sheets_request_factory: Callable[[], Any] | None = None,
    market_intel_checker: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Verify Screener, Google Sheets OAuth, and market_intel health without leaking secrets."""
    root = canonicalize_project_root(project_root)
    load_project_env(root)
    paths = get_domain_paths(project_root=root, data_domain="operational")

    checks: dict[str, dict[str, Any]] = {
        "screener_auth": _check_screener_auth(
            storage_state_path=paths.fundamentals_dir / "cache" / "screener_auth_state.json",
            verify_live_auth=verify_live_auth,
            http_get=http_get,
        ),
        "google_sheets_auth": _check_google_sheets_auth(
            project_root=root,
            local_publish=local_publish,
            credentials_loader=sheets_credentials_loader,
            request_factory=sheets_request_factory,
        ),
        "market_intel_freshness": _check_market_intel_freshness(
            db_path=(
                market_intel_db_path
                or os.environ.get(market_intel_client._ENV_DB_PATH)
                or (paths.root_dir / "market_intel.duckdb")
            ),
            max_stale_min=market_intel_max_stale_min,
            checker=market_intel_checker,
        ),
    }

    action_required = [name for name, item in checks.items() if item["status"] in {"action_required", "down"}]
    degraded = [name for name, item in checks.items() if item["status"] in {"degraded", "needs_relogin"}]
    overall = "action_required" if action_required else ("degraded" if degraded else "ok")
    return {
        "status": overall,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "action_required": action_required,
        "degraded": degraded,
        "checks": checks,
    }


def _check_screener_auth(
    *,
    storage_state_path: Path,
    verify_live_auth: bool = True,
    http_get: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    has_creds = bool(os.getenv("SCREENER_USERNAME") and os.getenv("SCREENER_PASSWORD"))
    if not storage_state_path.exists():
        return {
            "status": "needs_relogin" if has_creds else "action_required",
            "detail": "Screener storage state not found; Playwright will sign in with configured credentials"
            if has_creds
            else "Screener storage state and credentials are missing",
            "remediation": None if has_creds else "Set SCREENER_USERNAME and SCREENER_PASSWORD in .env",
            "has_credentials": has_creds,
        }
    try:
        payload = json.loads(storage_state_path.read_text(encoding="utf-8"))
        cookies = [
            c
            for c in list(payload.get("cookies") or [])
            if isinstance(c, dict) and "screener.in" in str(c.get("domain") or "").lower()
        ]
    except Exception as exc:  # noqa: BLE001
        return {
            "status": "needs_relogin" if has_creds else "action_required",
            "detail": f"Screener storage state unreadable ({type(exc).__name__})",
            "remediation": None if has_creds else "Set SCREENER_USERNAME and SCREENER_PASSWORD in .env",
            "has_credentials": has_creds,
        }

    now_ts = time.time()
    valid_cookies: dict[str, str] = {}
    session_cookie_valid = False
    for cookie in cookies:
        name = str(cookie.get("name") or "")
        value = str(cookie.get("value") or "")
        expires = cookie.get("expires", -1)
        try:
            exp_val = float(expires) if expires is not None else -1.0
        except (TypeError, ValueError):
            exp_val = -1.0
        is_unexpired = exp_val == -1.0 or exp_val > now_ts
        if name and value and is_unexpired:
            valid_cookies[name] = value
            if name == "sessionid":
                session_cookie_valid = True

    if not session_cookie_valid:
        return {
            "status": "needs_relogin" if has_creds else "action_required",
            "detail": "Screener sessionid cookie is missing or expired"
            + (" (Playwright can re-login automatically)" if has_creds else ""),
            "remediation": None if has_creds else "Renew Screener session or configure SCREENER_USERNAME/SCREENER_PASSWORD",
            "has_credentials": has_creds,
        }

    if verify_live_auth:
        getter = http_get or requests.get
        try:
            resp = getter(
                "https://www.screener.in/dash/",
                cookies=valid_cookies,
                allow_redirects=False,
                timeout=10,
            )
            status_code = int(getattr(resp, "status_code", 0))
            if status_code == 200:
                return {
                    "status": "ok",
                    "detail": "Screener Playwright session cookie verified live",
                    "remediation": None,
                    "has_credentials": has_creds,
                }
            if status_code in {301, 302, 401, 403}:
                return {
                    "status": "needs_relogin" if has_creds else "action_required",
                    "detail": f"Screener live cookie check returned HTTP {status_code}",
                    "remediation": None
                    if has_creds
                    else "Refresh Screener auth state or set SCREENER_USERNAME/SCREENER_PASSWORD",
                    "has_credentials": has_creds,
                }
            return {
                "status": "degraded",
                "detail": f"Screener live check returned unexpected HTTP {status_code}",
                "remediation": "Check Screener.in availability if downloads fail",
                "has_credentials": has_creds,
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "status": "degraded",
                "detail": f"Screener live check failed ({type(exc).__name__})",
                "remediation": "Verify network connectivity to screener.in",
                "has_credentials": has_creds,
            }

    return {
        "status": "ok",
        "detail": "Screener Playwright sessionid cookie present and unexpired",
        "remediation": None,
        "has_credentials": has_creds,
    }


def _check_google_sheets_auth(
    *,
    project_root: Path,
    local_publish: bool = False,
    credentials_loader: Callable[[Path, list[str]], Any] | None = None,
    request_factory: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    if local_publish:
        return {
            "status": "skipped",
            "detail": "Skipped in --local-publish mode",
            "remediation": None,
        }
    runtime = GoogleSheetsRuntimeConfig.from_env(project_root)
    if not runtime.spreadsheet_id:
        return {
            "status": "not_configured",
            "detail": "GOOGLE_SPREADSHEET_ID is not set; Sheets publishing disabled",
            "remediation": None,
        }
    token_path = Path(runtime.token_path)
    creds_path = Path(runtime.credentials_path)
    if token_path.exists():
        try:
            if credentials_loader is None:
                from google.oauth2.credentials import Credentials as OAuthCredentials

                creds = OAuthCredentials.from_authorized_user_file(
                    str(token_path), GoogleSheetsManager.SCOPES
                )
            else:
                creds = credentials_loader(token_path, GoogleSheetsManager.SCOPES)
            if getattr(creds, "valid", False):
                return {
                    "status": "ok",
                    "detail": "Google Sheets OAuth token is valid",
                    "remediation": None,
                }
            if getattr(creds, "refresh_token", None):
                if request_factory is None:
                    from google.auth.transport.requests import Request

                    req = Request()
                else:
                    req = request_factory()
                creds.refresh(req)
                write_private_text(token_path, creds.to_json())
                return {
                    "status": "ok",
                    "detail": "Google Sheets OAuth token refreshed",
                    "remediation": None,
                }
            return {
                "status": "action_required",
                "detail": "Google Sheets OAuth token is invalid and has no refresh_token",
                "remediation": "Re-authorize Google Sheets OAuth token.json",
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "status": "action_required",
                "detail": f"Google Sheets OAuth refresh failed: {type(exc).__name__}: {exc}",
                "remediation": "Re-authorize Google Sheets OAuth token.json",
            }

    if creds_path.exists():
        try:
            content = creds_path.read_text(encoding="utf-8")
            if '"type": "service_account"' in content:
                return {
                    "status": "ok",
                    "detail": "Google Sheets service account credentials present",
                    "remediation": None,
                }
        except OSError:
            pass
    return {
        "status": "action_required",
        "detail": f"Google Sheets OAuth token not found at {token_path}",
        "remediation": "Re-authorize Google Sheets OAuth token.json",
    }


def _check_market_intel_freshness(
    *,
    db_path: str | Path | None = None,
    max_stale_min: int = DEFAULT_MARKET_INTEL_MAX_STALE_MIN,
    checker: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    resolved = market_intel_client.resolve_db_path(str(db_path) if db_path is not None else None)
    verdict = (checker or check_market_intel)(
        db_path=resolved,
        max_stale_min=max_stale_min,
    )
    latest_event_ts = _latest_market_intel_event_timestamp(Path(resolved))
    status = str(verdict.get("status") or "down").lower()
    mapped_status = {"ok": "ok", "degraded": "degraded", "down": "down"}.get(status, "down")
    remediation = (
        None
        if mapped_status == "ok"
        else "Start or restart the market_intel collector and verify its heartbeat"
    )
    return {
        "status": mapped_status,
        "detail": str(verdict.get("reason") or ""),
        "remediation": remediation,
        "last_heartbeat": verdict.get("last_heartbeat"),
        "last_cycle_at": verdict.get("last_cycle_at"),
        "age_minutes": verdict.get("age_minutes"),
        "latest_event_timestamp": latest_event_ts,
        "db_path": resolved,
    }


def _latest_market_intel_event_timestamp(db_path: Path) -> str | None:
    if not db_path.exists():
        return None
    try:
        conn = duckdb.connect(str(db_path), read_only=True)
        try:
            row = conn.execute(
                "SELECT MAX(COALESCE(published_at, event_date, ingested_at)) FROM raw_event"
            ).fetchone()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return None
    if not row or row[0] is None:
        return None
    val = row[0]
    return val.isoformat() if hasattr(val, "isoformat") else str(val)


def send_preflight_telegram_alert(
    preflight_report: dict[str, Any],
    *,
    telegram_factory: Callable[[], Any] | None = None,
    alert_on_degraded: bool = False,
) -> dict[str, Any]:
    """Send at most one consolidated actionable Telegram alert when preflight needs intervention."""
    alert_statuses = {"action_required", "down"}
    if alert_on_degraded:
        alert_statuses.add("degraded")

    failing: list[tuple[str, dict[str, Any]]] = [
        (name, item)
        for name, item in (preflight_report.get("checks") or {}).items()
        if item.get("status") in alert_statuses
    ]
    if not failing:
        return {"sent": False, "reason": "all_clear"}

    lines = ["<b>[Pre-Pipeline Preflight Alert]</b>"]
    for name, item in failing:
        status = html.escape(str(item.get("status", "")).upper())
        detail = html.escape(str(item.get("detail", "")))
        remediation = html.escape(str(item.get("remediation") or "Inspect preflight status"))
        lines.append(f"• <b>{html.escape(name)}</b> ({status}): {detail}\n  <i>Action:</i> {remediation}")
    message = "\n".join(lines)

    try:
        reporter = (telegram_factory or TelegramReporter)()
        sent = bool(reporter.send_message(message, parse_mode="HTML"))
        return {
            "sent": sent,
            "reason": "delivered" if sent else (getattr(reporter, "last_error", None) or "send_failed"),
            "alert_checks": [name for name, _ in failing],
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "sent": False,
            "reason": f"{type(exc).__name__}: {exc}",
            "alert_checks": [name for name, _ in failing],
        }


def run_due_universe_maintenance(
    *,
    project_root: Path,
    today: date,
    decision_session: str,
    cadence: str = "monthly",
    force: bool = False,
    dry_run: bool = False,
    max_attempts: int = 2,
    retry_backoff_sec: float = 10.0,
    status_fn: Callable[..., dict[str, Any]] | None = None,
    refresh_fn: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Run monthly/28-day ``universe_refresh --apply`` when due, degrading gracefully on throttling."""
    status_reader = status_fn or universe_refresh.maintenance_status
    applier = refresh_fn or universe_refresh.run_refresh
    status = status_reader(
        project_root=project_root,
        as_of=today,
        decision_session=decision_session,
        cadence=cadence,
    )
    if status.get("status") == "not_due" and not force:
        return {
            "status": "not_due",
            "last_success": status.get("last_success"),
            "reasons": [],
            "updated_symbols": [],
        }
    if dry_run:
        return {
            "status": "would_run",
            "last_success": status.get("last_success"),
            "reasons": list(status.get("reasons") or ([] if not force else ["forced"])),
            "updated_symbols": [],
        }

    last_exc: Exception | None = None
    attempts = max(1, int(max_attempts))
    for attempt in range(1, attempts + 1):
        try:
            report = applier(
                project_root=project_root,
                as_of=today,
                cadence=cadence,
                apply=True,
                force=force,
            )
            return {
                "status": str(report.get("status") or "completed"),
                "attempts": attempt,
                "last_success": report.get("as_of") or status.get("last_success"),
                "reasons": list(status.get("reasons") or []),
                "updated_symbols": list(report.get("updated_symbols") or []),
                "quarantined_symbols": list(report.get("quarantined_symbols") or []),
                "report_path": report.get("report_path"),
            }
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            transient = isinstance(exc, ScreenerRateLimitError) or universe_refresh.transient_failure(exc)
            if transient and attempt < attempts:
                delay = min(30.0, float(retry_backoff_sec) * attempt)
                if delay > 0:
                    time.sleep(delay)
                continue
            degraded_status = "degraded_throttled" if transient else "degraded_error"
            return {
                "status": degraded_status,
                "attempts": attempt,
                "last_success": status.get("last_success"),
                "reasons": list(status.get("reasons") or []),
                "error": f"{type(exc).__name__}: {exc}",
                "proceeding_with_existing_universe": True,
            }
    return {
        "status": "degraded_error",
        "attempts": attempts,
        "last_success": status.get("last_success"),
        "error": f"{type(last_exc).__name__}: {last_exc}" if last_exc else "unknown",
        "proceeding_with_existing_universe": True,
    }


def run_cadence_fundamentals_sync(
    *,
    project_root: Path,
    today: date,
    market_intel_db_path: Path | None = None,
    screener_db_path: Path | None = None,
    master_db_path: Path | None = None,
    fundamentals_duckdb_path: Path | None = None,
    ohlcv_db_path: Path | None = None,
    filing_lookback_days: int = DEFAULT_FILING_LOOKBACK_DAYS,
    filing_limit: int = DEFAULT_FILING_LIMIT,
    sweep_limit: int = DEFAULT_SWEEP_LIMIT,
    throttle_sec: float = DEFAULT_THROTTLE_SEC,
    max_sync_minutes: float = DEFAULT_MAX_SYNC_MINUTES,
    force_sweep: bool = False,
    force_refresh_readmodels: bool = False,
    dry_run: bool = False,
    sync_runner: Callable[..., dict[str, Any]] | None = None,
    readmodel_refresher: Callable[..., Any] | None = None,
    insight_refresher: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Run filing-triggered priority sync, earnings/weekly batch sweep, and single-pass readmodel refresh."""
    paths = get_domain_paths(project_root=project_root, data_domain="operational")
    resolved_screener_db = screener_db_path or (paths.fundamentals_dir / "screener_financials.db")
    resolved_master_db = master_db_path or paths.master_db_path
    resolved_fundamentals_duckdb = fundamentals_duckdb_path or default_fundamentals_duckdb_path(project_root)
    resolved_ohlcv_db = ohlcv_db_path or paths.ohlcv_db_path
    resolved_market_intel_db = market_intel_db_path or Path(
        os.environ.get(market_intel_client._ENV_DB_PATH) or (paths.root_dir / "market_intel.duckdb")
    )

    sync_fn = sync_runner or run_unified_sync
    csv_refresher = readmodel_refresher or refresh_fundamental_readmodels
    duckdb_refresher = insight_refresher or refresh_fundamental_insight_readmodels

    started = time.monotonic()
    budget_seconds = max(0.0, float(max_sync_minutes) * 60.0)
    errors: list[str] = []

    # Phase 1: Filing-triggered priority sync
    filing_discovery = find_filing_triggered_symbols(
        market_intel_db_path=resolved_market_intel_db,
        master_db_path=resolved_master_db,
        target_date=today,
        lookback_days=filing_lookback_days,
        limit=filing_limit,
    )
    filing_symbols = list(filing_discovery.get("symbols") or [])
    filing_result: dict[str, Any] = {
        "status": "skipped_none" if not filing_symbols else ("would_run" if dry_run else "pending"),
        "discovery": filing_discovery,
        "succeeded": 0,
        "skipped": 0,
        "failed": 0,
    }
    if filing_symbols and not dry_run:
        try:
            res = sync_fn(
                statement_basis="both",
                symbols=filing_symbols,
                missing_current_results=True,
                missing_results_retry_cooldown_hours=0.0,
                allow_download=True,
                throttle_sec=throttle_sec,
                refresh_readmodels=False,
                refresh_insight_readmodels=False,
                db_path=resolved_screener_db,
                master_db_path=resolved_master_db,
                fundamentals_duckdb_path=resolved_fundamentals_duckdb,
                ohlcv_db_path=resolved_ohlcv_db,
                as_of_date=today.isoformat(),
            )
            filing_result.update(
                status="completed" if int(res.get("failed") or 0) == 0 else "degraded",
                sync_batch_id=res.get("sync_batch_id"),
                total=int(res.get("total") or 0),
                succeeded=int(res.get("succeeded") or 0),
                skipped=int(res.get("skipped") or 0),
                failed=int(res.get("failed") or 0),
            )
        except Exception as exc:  # noqa: BLE001
            errors.append(f"filing_sync: {type(exc).__name__}: {exc}")
            filing_result["status"] = "degraded"
            filing_result["error"] = f"{type(exc).__name__}: {exc}"

    # Phase 2: Earnings-window / Weekly sweep
    last_batch_at = _latest_completed_sync_batch_at(resolved_screener_db)
    sweep_due, sweep_reason = should_run_window_sweep(today, last_batch_at)
    if force_sweep and not sweep_due:
        sweep_due, sweep_reason = True, "forced"

    elapsed = time.monotonic() - started
    within_budget = (elapsed < budget_seconds) if budget_seconds > 0 else True
    sweep_result: dict[str, Any] = {
        "due": sweep_due,
        "reason": sweep_reason,
        "earnings_window_active": is_earnings_window(today),
        "last_completed_batch_at": last_batch_at.isoformat() if last_batch_at else None,
        "status": "skipped_not_due",
        "succeeded": 0,
        "skipped": 0,
        "failed": 0,
    }
    if sweep_due:
        if dry_run:
            sweep_result["status"] = "would_run"
        elif not within_budget:
            sweep_result["status"] = "skipped_time_budget"
        else:
            try:
                res = sync_fn(
                    statement_basis="both",
                    missing_current_results=True,
                    missing_results_retry_cooldown_hours=72.0,
                    limit=int(sweep_limit),
                    allow_download=True,
                    throttle_sec=throttle_sec,
                    refresh_readmodels=False,
                    refresh_insight_readmodels=False,
                    db_path=resolved_screener_db,
                    master_db_path=resolved_master_db,
                    fundamentals_duckdb_path=resolved_fundamentals_duckdb,
                    ohlcv_db_path=resolved_ohlcv_db,
                    as_of_date=today.isoformat(),
                )
                sweep_result.update(
                    status="completed" if int(res.get("failed") or 0) == 0 else "degraded",
                    sync_batch_id=res.get("sync_batch_id"),
                    total=int(res.get("total") or 0),
                    succeeded=int(res.get("succeeded") or 0),
                    skipped=int(res.get("skipped") or 0),
                    failed=int(res.get("failed") or 0),
                )
            except Exception as exc:  # noqa: BLE001
                errors.append(f"window_sweep: {type(exc).__name__}: {exc}")
                sweep_result["status"] = "degraded"
                sweep_result["error"] = f"{type(exc).__name__}: {exc}"

    # Phase 3: Single-pass CSV + DuckDB analytical readmodel refresh
    total_succeeded = int(filing_result.get("succeeded") or 0) + int(sweep_result.get("succeeded") or 0)
    needs_initial_duckdb = resolved_screener_db.exists() and not resolved_fundamentals_duckdb.exists()
    should_refresh = (total_succeeded > 0) or force_refresh_readmodels or needs_initial_duckdb

    readmodels_result: dict[str, Any] = {"status": "skipped_no_changes"}
    if dry_run:
        readmodels_result = {"status": "would_run" if should_refresh else "skipped_no_changes"}
    elif should_refresh and _screener_db_has_financials(resolved_screener_db):
        try:
            csv_refresher(db_path=resolved_screener_db)
            insight_summary = duckdb_refresher(
                screener_db_path=resolved_screener_db,
                fundamentals_db_path=resolved_fundamentals_duckdb,
                ohlcv_db_path=resolved_ohlcv_db,
                master_db_path=resolved_master_db,
            )
            readmodels_result = {
                "status": "completed",
                "screener_rows_mirrored": insight_summary.get("screener_rows_mirrored"),
            }
        except Exception as exc:  # noqa: BLE001
            errors.append(f"readmodel_refresh: {type(exc).__name__}: {exc}")
            readmodels_result = {"status": "degraded", "error": f"{type(exc).__name__}: {exc}"}

    overall = "degraded" if errors or filing_result["status"] == "degraded" or sweep_result["status"] == "degraded" else "completed"
    return {
        "status": overall,
        "filing_priority": filing_result,
        "window_sweep": sweep_result,
        "readmodels_refresh": readmodels_result,
        "total_succeeded": total_succeeded,
        "elapsed_seconds": round(time.monotonic() - started, 2),
        "errors": errors,
    }


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, default=str)
            handle.write("\n")
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def run_sync_supervisor(
    *,
    project_root: Path | str | None = None,
    decision_session: str | None = None,
    today: date | None = None,
    preflight_only: bool = False,
    dry_run: bool = False,
    local_publish: bool = False,
    send_telegram_alert: bool = True,
    verify_live_auth: bool = True,
    universe_cadence: str | None = None,
    force_universe_refresh: bool = False,
    force_fundamentals_sweep: bool = False,
    force_refresh_readmodels: bool = False,
    sweep_limit: int = DEFAULT_SWEEP_LIMIT,
    filing_lookback_days: int = DEFAULT_FILING_LOOKBACK_DAYS,
    throttle_sec: float = DEFAULT_THROTTLE_SEC,
    max_sync_minutes: float = DEFAULT_MAX_SYNC_MINUTES,
    market_intel_db_path: str | Path | None = None,
    market_intel_max_stale_min: int = DEFAULT_MARKET_INTEL_MAX_STALE_MIN,
) -> dict[str, Any]:
    """Execute preflight checks, due universe maintenance, and cadence fundamentals sync."""
    root = canonicalize_project_root(project_root)
    load_project_env(root)
    paths = get_domain_paths(project_root=root, data_domain="operational")
    require_data_root_available(paths)

    now_ist = datetime.now(IST)
    resolved_today = today or now_ist.date()
    if decision_session:
        resolved_session = str(decision_session)
    else:
        resolved_session = resolve_session(paths.master_db_path, now=now_ist).isoformat()

    resolved_cadence = universe_cadence or os.getenv("UNIVERSE_REFRESH_CADENCE", "monthly")
    resolved_mi_db = Path(
        market_intel_db_path
        or os.environ.get(market_intel_client._ENV_DB_PATH)
        or (paths.root_dir / "market_intel.duckdb")
    )

    preflight = run_preflight_checks(
        project_root=root,
        local_publish=local_publish,
        verify_live_auth=verify_live_auth,
        market_intel_db_path=resolved_mi_db,
        market_intel_max_stale_min=market_intel_max_stale_min,
    )
    telegram_result: dict[str, Any]
    if dry_run or local_publish or not send_telegram_alert:
        telegram_result = {"sent": False, "reason": "suppressed"}
    else:
        telegram_result = send_preflight_telegram_alert(preflight)

    if preflight_only:
        receipt = {
            "status": preflight["status"],
            "mode": "preflight_only",
            "dry_run": dry_run,
            "run_timestamp": datetime.now(timezone.utc).isoformat(),
            "maintenance_date": resolved_today.isoformat(),
            "decision_session": resolved_session,
            "preflight": preflight,
            "telegram_alert": telegram_result,
        }
        return receipt

    universe_result = run_due_universe_maintenance(
        project_root=root,
        today=resolved_today,
        decision_session=resolved_session,
        cadence=resolved_cadence,
        force=force_universe_refresh,
        dry_run=dry_run,
    )
    fundamentals_result = run_cadence_fundamentals_sync(
        project_root=root,
        today=resolved_today,
        market_intel_db_path=resolved_mi_db,
        screener_db_path=paths.fundamentals_dir / "screener_financials.db",
        master_db_path=paths.master_db_path,
        fundamentals_duckdb_path=default_fundamentals_duckdb_path(root),
        ohlcv_db_path=paths.ohlcv_db_path,
        filing_lookback_days=filing_lookback_days,
        sweep_limit=sweep_limit,
        throttle_sec=throttle_sec,
        max_sync_minutes=max_sync_minutes,
        force_sweep=force_fundamentals_sweep,
        force_refresh_readmodels=force_refresh_readmodels,
        dry_run=dry_run,
    )

    degraded = (
        preflight["status"] != "ok"
        or str(universe_result.get("status", "")).startswith("degraded")
        or fundamentals_result.get("status") == "degraded"
    )
    receipt = {
        "status": "degraded" if degraded else "completed",
        "mode": "dry_run" if dry_run else "apply",
        "dry_run": dry_run,
        "run_timestamp": datetime.now(timezone.utc).isoformat(),
        "maintenance_date": resolved_today.isoformat(),
        "decision_session": resolved_session,
        "preflight": preflight,
        "telegram_alert": telegram_result,
        "universe_maintenance": universe_result,
        "fundamentals_sync": fundamentals_result,
    }

    if not dry_run:
        supervisor_dir = paths.stage_store_dir / "sync_supervisor"
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        _write_json_atomic(supervisor_dir / "latest_status.json", receipt)
        _write_json_atomic(supervisor_dir / "runs" / f"{stamp}.json", receipt)
        receipt["receipt_path"] = str(supervisor_dir / "latest_status.json")

    return receipt


DEFAULT_CATCHUP_EARLIEST_HOUR = 18
DEFAULT_CATCHUP_EARLIEST_MINUTE = 15
DEFAULT_CATCHUP_WAIT_SECONDS = 60.0
DEFAULT_CATCHUP_MAX_ATTEMPTS = 3
DEFAULT_CATCHUP_RETRY_COOLDOWN_MINUTES = 60.0


def wait_for_runtime_readiness(
    *,
    project_root: Path | str | None = None,
    wait_seconds: float = DEFAULT_CATCHUP_WAIT_SECONDS,
    poll_interval_sec: float = 3.0,
    network_host: str = "www.nseindia.com",
    check_network: bool = True,
    sleep_fn: Callable[[float], None] = time.sleep,
    resolver_fn: Callable[..., Any] = socket.getaddrinfo,
) -> dict[str, Any]:
    """Wait up to ``wait_seconds`` for external ``DATA_ROOT`` mount and network DNS after wake/boot."""
    root = canonicalize_project_root(project_root)
    load_project_env(root)
    paths = get_domain_paths(project_root=root, data_domain="operational")

    deadline = time.monotonic() + max(0.0, float(wait_seconds))
    last_reason = "unknown"
    last_detail = ""
    attempts = 0

    while True:
        attempts += 1
        data_ok = False
        try:
            require_data_root_available(paths)
            data_ok = True
        except Exception as exc:  # noqa: BLE001
            last_reason = "data_root_unavailable"
            last_detail = f"{type(exc).__name__}: {exc}"

        if data_ok:
            if not check_network:
                return {"ready": True, "attempts": attempts}
            try:
                resolver_fn(network_host, 443)
                return {"ready": True, "attempts": attempts}
            except OSError as exc:
                last_reason = "network_unavailable"
                last_detail = f"{type(exc).__name__}: {exc}"

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return {
                "ready": False,
                "reason": last_reason,
                "detail": last_detail,
                "attempts": attempts,
            }
        sleep_fn(min(max(0.1, float(poll_interval_sec)), remaining))


def resolve_catchup_eligible_session(
    *,
    master_db_path: Path,
    now: datetime | None = None,
    earliest_hour: int = DEFAULT_CATCHUP_EARLIEST_HOUR,
    earliest_minute: int = DEFAULT_CATCHUP_EARLIEST_MINUTE,
) -> date:
    """Return the latest NSE session expected to have EOD data published by ``now``."""
    now_ist = (now or datetime.now(IST)).astimezone(IST)
    latest_closed = resolve_session(master_db_path, now=now_ist)
    cutoff = dt_time(int(earliest_hour), int(earliest_minute))
    if latest_closed == now_ist.date() and now_ist.time() < cutoff:
        prior_eod = datetime.combine(now_ist.date() - timedelta(days=1), dt_time(23, 59), tzinfo=IST)
        return resolve_session(master_db_path, now=prior_eod)
    return latest_closed


def _session_runs(control_plane_path: Path, session: date) -> list[dict[str, Any]]:
    """Newest-first runs for ``session`` with core/research status; [] if unreadable."""
    if not control_plane_path.exists():
        return []
    try:
        registry = RegistryStore(
            control_plane_path.parent, db_path=control_plane_path, initialize=False, allow_migrations=False
        )
        return registry.session_runs(run_date=session.isoformat())
    except Exception:  # noqa: BLE001
        return []


def is_session_completed(
    *,
    control_plane_path: Path,
    catchup_state_path: Path,
    session: date,
) -> tuple[bool, str]:
    """Check whether ``session`` has already completed in control_plane or catchup_state."""
    session_iso = session.isoformat()
    if any(
        run["core"] == "completed" and run["research"] in {"completed", "not_expected"}
        for run in _session_runs(control_plane_path, session)
    ):
        return True, "control_plane_completed"

    if catchup_state_path.exists():
        try:
            state = json.loads(catchup_state_path.read_text(encoding="utf-8"))
            completed = [str(s) for s in list(state.get("completed_sessions") or [])]
            if session_iso in completed:
                return True, "catchup_state_completed"
        except Exception:  # noqa: BLE001
            pass

    return False, "not_completed"


def evaluate_catchup_decision(
    *,
    project_root: Path | str | None = None,
    now: datetime | None = None,
    earliest_hour: int = DEFAULT_CATCHUP_EARLIEST_HOUR,
    earliest_minute: int = DEFAULT_CATCHUP_EARLIEST_MINUTE,
    max_attempts_per_session: int = DEFAULT_CATCHUP_MAX_ATTEMPTS,
    retry_cooldown_minutes: float = DEFAULT_CATCHUP_RETRY_COOLDOWN_MINUTES,
) -> dict[str, Any]:
    """Decide whether a launchd/boot catch-up evening run should execute now."""
    root = canonicalize_project_root(project_root)
    load_project_env(root)
    paths = get_domain_paths(project_root=root, data_domain="operational")
    require_data_root_available(paths)

    now_ist = (now or datetime.now(IST)).astimezone(IST)
    eligible = resolve_catchup_eligible_session(
        master_db_path=paths.master_db_path,
        now=now_ist,
        earliest_hour=earliest_hour,
        earliest_minute=earliest_minute,
    )
    session_iso = eligible.isoformat()
    catchup_state_path = paths.stage_store_dir / "sync_supervisor" / "catchup_state.json"
    control_plane_path = paths.root_dir / "control_plane.duckdb"

    completed, completion_source = is_session_completed(
        control_plane_path=control_plane_path,
        catchup_state_path=catchup_state_path,
        session=eligible,
    )
    if completed:
        return {
            "should_run": False,
            "reason": "already_completed",
            "completion_source": completion_source,
            "eligible_session": session_iso,
        }

    # Core incomplete -> run everything; core complete but research not -> research
    # only for that run id. Each has its own attempt count and cooldown.
    core_run = next((run for run in _session_runs(control_plane_path, eligible) if run["core"] == "completed"), None)
    mode = "research" if core_run else "full"
    run_id = core_run["run_id"] if core_run else None
    plan = {"mode": mode, "run_id": run_id, "eligible_session": session_iso}

    if catchup_state_path.exists():
        try:
            state = json.loads(catchup_state_path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            state = {}
        bucket = "research_failed_attempts" if mode == "research" else "failed_attempts"
        failures = (state.get(bucket) or {}).get(session_iso) or {}
        attempts = int(failures.get("attempts") or 0)
        if attempts >= int(max_attempts_per_session):
            return {
                "should_run": False,
                "reason": "max_attempts_reached",
                "attempts": attempts,
                **plan,
            }
        last_attempt_raw = failures.get("last_attempt_at")
        if last_attempt_raw and float(retry_cooldown_minutes) > 0:
            try:
                last_dt = datetime.fromisoformat(str(last_attempt_raw))
                if last_dt.tzinfo is None:
                    last_dt = last_dt.replace(tzinfo=timezone.utc)
                elapsed_min = (now_ist.astimezone(timezone.utc) - last_dt.astimezone(timezone.utc)).total_seconds() / 60.0
                if elapsed_min < float(retry_cooldown_minutes):
                    return {
                        "should_run": False,
                        "reason": "retry_cooldown",
                        "attempts": attempts,
                        "retry_in_minutes": round(float(retry_cooldown_minutes) - elapsed_min, 1),
                        **plan,
                    }
            except ValueError:
                pass

    return {
        "should_run": True,
        "reason": "catchup_due",
        **plan,
    }


def record_catchup_outcome(
    catchup_state_path: Path,
    *,
    session: str,
    succeeded: bool,
    exit_code: int,
    now: datetime | None = None,
    phase: str = "core",
) -> dict[str, Any]:
    """Persist completion or bounded-retry state for catch-up triggers.

    ``phase="research"`` counts a failure against the separate research-only
    attempts; core failures use ``failed_attempts`` as before.
    """
    now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    state: dict[str, Any] = {}
    if catchup_state_path.exists():
        try:
            state = json.loads(catchup_state_path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            state = {}

    completed = [str(s) for s in list(state.get("completed_sessions") or []) if str(s) != session]
    failed_attempts = dict(state.get("failed_attempts") or {})
    research_failed_attempts = dict(state.get("research_failed_attempts") or {})

    if succeeded:
        completed.append(session)
        completed = completed[-30:]
        failed_attempts.pop(session, None)
        research_failed_attempts.pop(session, None)
    else:
        if phase == "research":
            failed_attempts.pop(session, None)  # core finished; only research is outstanding
            bucket = research_failed_attempts
        else:
            bucket = failed_attempts
        prev = dict(bucket.get(session) or {})
        bucket[session] = {
            "attempts": int(prev.get("attempts") or 0) + 1,
            "last_attempt_at": now_utc.isoformat(),
            "last_exit_code": int(exit_code),
        }

    updated = {
        "updated_at": now_utc.isoformat(),
        "last_session": session,
        "last_exit_code": int(exit_code),
        "completed_sessions": completed,
        "failed_attempts": failed_attempts,
        "research_failed_attempts": research_failed_attempts,
    }
    _write_json_atomic(catchup_state_path, updated)
    return updated


@contextmanager
def _try_catchup_lock(lock_path: Path):
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+", encoding="utf-8")
    acquired = False
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except BlockingIOError:
            acquired = False
        yield acquired
    finally:
        if acquired:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        handle.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ai-trading-evening-run",
        description="Unified pre-pipeline Auto-Sync Supervisor and Evening Run entrypoint.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--project-root", type=Path, default=None, help="Repository root override.")
    parser.add_argument("--decision-session", default=None, help="Completed NSE session YYYY-MM-DD.")
    parser.add_argument("--today", type=date.fromisoformat, default=None, help="Override maintenance date (YYYY-MM-DD).")
    parser.add_argument("--sync-only", action="store_true", help="Run pre-pipeline sync supervisor only (skip pipeline).")
    parser.add_argument("--preflight-only", action="store_true", help="Run preflight auth & source health check only.")
    parser.add_argument("--catchup", action="store_true", help="Launchd/boot catch-up mode: wait for drive/network and run once per eligible session.")
    parser.add_argument("--earliest-hour", type=int, default=DEFAULT_CATCHUP_EARLIEST_HOUR, help="Earliest IST hour for today's EOD catch-up.")
    parser.add_argument("--earliest-minute", type=int, default=DEFAULT_CATCHUP_EARLIEST_MINUTE, help="Earliest IST minute for today's EOD catch-up.")
    parser.add_argument("--wait-seconds", type=float, default=DEFAULT_CATCHUP_WAIT_SECONDS, help="Seconds to wait for DATA_ROOT mount and network in --catchup mode.")
    parser.add_argument("--max-catchup-attempts", type=int, default=DEFAULT_CATCHUP_MAX_ATTEMPTS, help="Max failed catch-up attempts per session.")
    parser.add_argument("--dry-run", action="store_true", help="Evaluate cadence/preflight without downloading or writing.")
    parser.add_argument("--local-publish", action="store_true", help="Suppress Telegram alerts and forward --local-publish to pipeline.")
    parser.add_argument("--strict-preflight", action="store_true", help="Exit 1 if any preflight check is action_required or down.")
    parser.add_argument("--no-telegram-alert", action="store_true", help="Disable Telegram alert on preflight failures.")
    parser.add_argument("--no-verify-live-auth", action="store_true", help="Skip live HTTP check of Screener cookie.")
    parser.add_argument("--universe-cadence", choices=["monthly", "28-days"], default=None)
    parser.add_argument("--force-universe-refresh", action="store_true")
    parser.add_argument("--force-fundamentals-sweep", action="store_true")
    parser.add_argument("--force-refresh-readmodels", action="store_true")
    parser.add_argument("--sweep-limit", type=int, default=DEFAULT_SWEEP_LIMIT)
    parser.add_argument("--filing-lookback-days", type=int, default=DEFAULT_FILING_LOOKBACK_DAYS)
    parser.add_argument("--throttle-sec", type=float, default=DEFAULT_THROTTLE_SEC)
    parser.add_argument("--max-sync-minutes", type=float, default=DEFAULT_MAX_SYNC_MINUTES)
    parser.add_argument("--market-intel-db", type=Path, default=None)
    parser.add_argument("--market-intel-max-stale-min", type=int, default=DEFAULT_MARKET_INTEL_MAX_STALE_MIN)
    parser.add_argument("--json", action="store_true", help="Print JSON supervisor summary.")
    return parser


def _format_human(receipt: dict[str, Any]) -> str:
    lines = [
        f"[sync-supervisor] status={receipt['status']} session={receipt['decision_session']} dry_run={receipt['dry_run']}"
    ]
    checks = (receipt.get("preflight") or {}).get("checks") or {}
    for name, item in checks.items():
        lines.append(f"  preflight.{name}: {item.get('status')} — {item.get('detail')}")
    if "universe_maintenance" in receipt:
        um = receipt["universe_maintenance"]
        err = f" — {um['error']}" if um.get("error") else ""
        lines.append(
            f"  universe_maintenance: {um.get('status')} (updated={len(um.get('updated_symbols') or [])}){err}"
        )
    if "fundamentals_sync" in receipt:
        fs = receipt["fundamentals_sync"]
        fp = fs.get("filing_priority") or {}
        ws = fs.get("window_sweep") or {}
        rm = fs.get("readmodels_refresh") or {}
        errs = f" — {'; '.join(fs['errors'])}" if fs.get("errors") else ""
        lines.append(
            "  fundamentals_sync: "
            f"{fs.get('status')} filing_symbols={len((fp.get('discovery') or {}).get('symbols') or [])} "
            f"filing_ok={fp.get('succeeded', 0)} sweep={ws.get('status')} "
            f"sweep_ok={ws.get('succeeded', 0)} readmodels={rm.get('status')}{errs}"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args, extra_pipeline_args = parser.parse_known_args(argv)
    if "--auto-sync" in extra_pipeline_args:
        extra_pipeline_args = [arg for arg in extra_pipeline_args if arg != "--auto-sync"]

    if args.catchup:
        return _run_catchup_entrypoint(args, extra_pipeline_args)

    if args.dry_run or args.preflight_only:
        return _execute_supervisor_and_pipeline(args, extra_pipeline_args)

    try:
        root = canonicalize_project_root(args.project_root)
        load_project_env(root)
        paths = get_domain_paths(project_root=root, data_domain="operational")
        require_data_root_available(paths)
    except Exception as exc:  # noqa: BLE001
        print(f"[sync-supervisor] fatal error: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 2

    lock_path = paths.stage_store_dir / "sync_supervisor" / "supervisor.lock"
    with _try_catchup_lock(lock_path) as acquired:
        if not acquired:
            print(
                "Another sync supervisor or universe refresh is already running — aborting to avoid DuckDB lock conflict",
                file=sys.stderr,
                flush=True,
            )
            return 1
        return _execute_supervisor_and_pipeline(args, extra_pipeline_args)


def _run_catchup_entrypoint(args: argparse.Namespace, extra_pipeline_args: list[str]) -> int:
    readiness = wait_for_runtime_readiness(
        project_root=args.project_root,
        wait_seconds=args.wait_seconds,
        check_network=not args.dry_run,
    )
    if not readiness.get("ready"):
        if args.json:
            print(json.dumps({"status": "deferred", **readiness}, indent=2, default=str))
        else:
            print(
                f"[sync-supervisor] catchup deferred ({readiness.get('reason')}): {readiness.get('detail')}",
                flush=True,
            )
        return 0

    root = canonicalize_project_root(args.project_root)
    paths = get_domain_paths(project_root=root, data_domain="operational")
    supervisor_dir = paths.stage_store_dir / "sync_supervisor"

    def _evaluate_and_run() -> int:
        try:
            decision = evaluate_catchup_decision(
                project_root=root,
                now=(
                    datetime.combine(args.today, dt_time(args.earliest_hour, args.earliest_minute), tzinfo=IST)
                    if args.today is not None
                    else None
                ),
                earliest_hour=args.earliest_hour,
                earliest_minute=args.earliest_minute,
                max_attempts_per_session=args.max_catchup_attempts,
            )
        except Exception as exc:  # noqa: BLE001
            print(f"[sync-supervisor] catchup evaluation failed: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
            return 2

        if not decision.get("should_run"):
            if args.json:
                print(json.dumps({"status": "skipped", **decision}, indent=2, default=str))
            else:
                print(
                    f"[sync-supervisor] catchup skipped session={decision.get('eligible_session')} "
                    f"reason={decision.get('reason')} mode={decision.get('mode')} run_id={decision.get('run_id')}",
                    flush=True,
                )
            return 0

        if args.dry_run:
            if args.json:
                print(json.dumps({"status": "would_run", **decision}, indent=2, default=str))
            else:
                print(
                    f"[sync-supervisor] catchup would_run session={decision.get('eligible_session')} "
                    f"mode={decision.get('mode')} run_id={decision.get('run_id')}",
                    flush=True,
                )
            return 0

        args.decision_session = args.decision_session or str(decision["eligible_session"])
        research_run_id = decision["run_id"] if decision.get("mode") == "research" else None
        rc = _execute_supervisor_and_pipeline(args, extra_pipeline_args, research_run_id=research_run_id)
        _record_session_outcome(root, supervisor_dir, args.decision_session, rc, research_run_id)
        return rc

    if args.dry_run:
        return _evaluate_and_run()

    with _try_catchup_lock(supervisor_dir / "supervisor.lock") as acquired:
        if not acquired:
            print("[sync-supervisor] catchup skipped: another sync supervisor run holds the lock", flush=True)
            return 0
        return _evaluate_and_run()


def _record_session_outcome(
    root: Path, supervisor_dir: Path, session: str, rc: int, research_run_id: str | None
) -> None:
    """Record catch-up state from the wrapper's core exit code and the registry's research status."""
    paths = get_domain_paths(project_root=root, data_domain="operational")
    runs = _session_runs(paths.root_dir / "control_plane.duckdb", date.fromisoformat(session))
    run = next((r for r in runs if r["run_id"] == research_run_id), None) if research_run_id else (runs[0] if runs else None)
    if run is None:  # registry unreadable: fall back to the exit code alone
        run = {"run_id": research_run_id, "core": "completed" if rc == 0 else "failed", "research": "completed"}
    research_ok = run["research"] in {"completed", "not_expected"}
    if research_run_id:
        phase, succeeded = "research", rc == 0 and research_ok
    elif rc != 0 or run["core"] != "completed":
        phase, succeeded = "core", False
    else:
        phase, succeeded = ("core" if research_ok else "research"), research_ok
    if run["core"] == "completed" and not research_ok:
        print(f"[sync-supervisor] research {run['research']} for run_id={run['run_id']} (core completed)", flush=True)
    record_catchup_outcome(
        supervisor_dir / "catchup_state.json",
        session=session,
        succeeded=succeeded,
        exit_code=rc,
        phase=phase,
    )


def _execute_supervisor_and_pipeline(
    args: argparse.Namespace, extra_pipeline_args: list[str], research_run_id: str | None = None
) -> int:
    if research_run_id:
        # Research-only catch-up: core is done, so skip universe refresh and fundamentals sync.
        return _run_wrapper(args, extra_pipeline_args, research_run_id)
    try:
        receipt = run_sync_supervisor(
            project_root=args.project_root,
            decision_session=args.decision_session,
            today=args.today,
            preflight_only=args.preflight_only,
            dry_run=args.dry_run,
            local_publish=args.local_publish,
            send_telegram_alert=not args.no_telegram_alert,
            verify_live_auth=not args.no_verify_live_auth,
            universe_cadence=args.universe_cadence,
            force_universe_refresh=args.force_universe_refresh,
            force_fundamentals_sweep=args.force_fundamentals_sweep,
            force_refresh_readmodels=args.force_refresh_readmodels,
            sweep_limit=args.sweep_limit,
            filing_lookback_days=args.filing_lookback_days,
            throttle_sec=args.throttle_sec,
            max_sync_minutes=args.max_sync_minutes,
            market_intel_db_path=args.market_intel_db,
            market_intel_max_stale_min=args.market_intel_max_stale_min,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"[sync-supervisor] fatal error: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 2

    if args.json:
        print(json.dumps(receipt, indent=2, default=str))
    else:
        print(_format_human(receipt))

    if args.strict_preflight and receipt["preflight"]["action_required"]:
        return 1

    if args.sync_only or args.preflight_only or args.dry_run:
        return 0

    return _run_wrapper(args, extra_pipeline_args, None)


def _run_wrapper(args: argparse.Namespace, extra_pipeline_args: list[str], research_run_id: str | None) -> int:
    root = canonicalize_project_root(args.project_root)
    shadow_script = root / "scripts" / "run_daily_shadow.sh"
    if not shadow_script.exists():
        print(f"[sync-supervisor] error: pipeline wrapper not found at {shadow_script}", file=sys.stderr)
        return 2

    cmd = ["bash", str(shadow_script)]
    if args.local_publish:
        cmd.append("--local-publish")
    cmd.extend(extra_pipeline_args)

    env = dict(os.environ)
    env["AUTO_SYNC"] = "0"
    if research_run_id:
        env["STAGE_SET"] = "research"
        env["RUN_ID"] = research_run_id
    if args.decision_session and "RUN_DATE" not in env:
        env["RUN_DATE"] = args.decision_session
    proc = subprocess.run(cmd, cwd=root, env=env)
    return int(proc.returncode)


if __name__ == "__main__":
    raise SystemExit(main())
