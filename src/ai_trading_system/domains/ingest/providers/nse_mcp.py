"""Client for NSE's public Bhavcopy MCP server (backup and cross-validation only).

Endpoint: ``https://mcp.nseindia.in/bhavcopy/cm/mcp`` (Streamable HTTP, no API key).
This client does not replace the official bulk NSE bhavcopy archive as source of
record; it supports read-only OHLCV cross-validation and opt-in backup fallback
when bhavcopy archives are missing. Note that the server does not expose delivery
quantity/percentage data (``deliveryQty`` is reported as 0).
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import os
import time
from datetime import date, datetime, timedelta
from typing import Any, Callable, Sequence

import pandas as pd

from ai_trading_system.platform.logging.logger import logger

DEFAULT_NSE_MCP_BHAVCOPY_URL = "https://mcp.nseindia.in/bhavcopy/cm/mcp"
MAX_BULK_QUOTE_SYMBOLS = 50
MAX_HISTORY_MONTHS = 3
NORMALIZED_COLUMNS = [
    "symbol_id",
    "exchange",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "prev_close",
    "provider",
]


class NSEMCPClientError(RuntimeError):
    """Raised when an NSE Bhavcopy MCP request fails or returns an invalid payload."""


def _iso_date(value: str | date | datetime) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    if text.lower() == "today":
        return text.lower()
    return date.fromisoformat(text[:10]).isoformat()


def _normalize_symbols(symbols: Sequence[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for raw in symbols:
        sym = str(raw or "").strip().upper()
        if sym and sym not in seen:
            seen.add(sym)
            out.append(sym)
    return out


def _empty_frame() -> pd.DataFrame:
    return pd.DataFrame(columns=NORMALIZED_COLUMNS)


def _extract_json_payload(result: Any, *, tool_name: str) -> Any:
    if getattr(result, "isError", False) or getattr(result, "is_error", False):
        msg = _first_text(result) or "tool returned error flag"
        raise NSEMCPClientError(f"NSE MCP tool '{tool_name}' returned error: {msg}")
    raw = _first_text(result)
    if not raw:
        raise NSEMCPClientError(f"NSE MCP tool '{tool_name}' returned empty content")
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise NSEMCPClientError(
            f"NSE MCP tool '{tool_name}' returned invalid JSON: {exc}"
        ) from exc
    if isinstance(payload, dict) and payload.get("error"):
        raise NSEMCPClientError(
            f"NSE MCP tool '{tool_name}' error: {payload['error']}"
        )
    return payload


def _first_text(result: Any) -> str:
    for item in getattr(result, "content", None) or []:
        text = getattr(item, "text", None)
        if text is not None:
            return str(text)
    return ""


def _run_sync(coro: Any) -> Any:
    """Execute an async coroutine safely whether or not an event loop is active."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


class NSEMCPClient:
    """Bounded synchronous wrapper around NSE's Streamable HTTP Bhavcopy MCP server."""

    def __init__(
        self,
        endpoint_url: str | None = None,
        *,
        timeout_seconds: float = 30.0,
        max_retries: int = 2,
        retry_backoff_seconds: float = 1.0,
        tool_caller: Callable[[str, dict[str, Any]], Any] | None = None,
    ) -> None:
        self.endpoint_url = (
            endpoint_url
            or os.getenv("NSE_MCP_BHAVCOPY_URL")
            or DEFAULT_NSE_MCP_BHAVCOPY_URL
        ).strip()
        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = max(0, int(max_retries))
        self.retry_backoff_seconds = max(0.0, float(retry_backoff_seconds))
        self._tool_caller = tool_caller

    # ------------------------------------------------------------------ transport

    def _call_batch(self, calls: Sequence[tuple[str, dict[str, Any]]]) -> list[Any]:
        """Run one or more tool calls inside a single MCP session."""
        if not calls:
            return []
        if self._tool_caller is not None:
            results: list[Any] = []
            for tool_name, arguments in calls:
                payload = self._tool_caller(tool_name, arguments)
                if isinstance(payload, dict) and payload.get("error"):
                    raise NSEMCPClientError(
                        f"NSE MCP tool '{tool_name}' error: {payload['error']}"
                    )
                results.append(payload)
            return results

        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                return _run_sync(self._call_batch_async(calls))
            except NSEMCPClientError:
                raise
            except Exception as exc:  # noqa: BLE001 — transient network/MCP errors
                last_exc = exc
                if attempt >= self.max_retries:
                    break
                sleep_s = self.retry_backoff_seconds * (2**attempt)
                logger.warning(
                    "NSE MCP batch attempt %d/%d failed (%s); retrying in %.1fs",
                    attempt + 1,
                    self.max_retries + 1,
                    exc,
                    sleep_s,
                )
                if sleep_s > 0:
                    time.sleep(sleep_s)
        raise NSEMCPClientError(
            f"NSE MCP request failed after {self.max_retries + 1} attempts: {last_exc}"
        ) from last_exc

    async def _call_batch_async(
        self, calls: Sequence[tuple[str, dict[str, Any]]]
    ) -> list[Any]:
        from mcp import ClientSession
        from mcp.client.streamable_http import streamable_http_client

        async def _execute() -> list[Any]:
            async with streamable_http_client(self.endpoint_url) as streams:
                # mcp SDK versions yield either (read, write) or (read, write, get_session_id).
                read, write = streams[0], streams[1]
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    out: list[Any] = []
                    for tool_name, arguments in calls:
                        result = await asyncio.wait_for(
                            session.call_tool(tool_name, arguments),
                            timeout=self.timeout_seconds,
                        )
                        out.append(_extract_json_payload(result, tool_name=tool_name))
                    return out

        return await asyncio.wait_for(
            _execute(),
            timeout=self.timeout_seconds * max(1, len(calls)) + 15.0,
        )

    # ------------------------------------------------------------------ public API

    def get_cache_status(self) -> dict[str, Any]:
        payload = self._call_batch([("get_cache_status", {})])[0]
        if not isinstance(payload, dict):
            raise NSEMCPClientError("NSE MCP get_cache_status returned non-object payload")
        return payload

    def get_bulk_quotes(
        self,
        symbols: Sequence[str],
        *,
        batch_size: int = MAX_BULK_QUOTE_SYMBOLS,
        expected_date: str | date | None = None,
    ) -> pd.DataFrame:
        cleaned = _normalize_symbols(symbols)
        if not cleaned:
            return _empty_frame()
        size = max(1, min(int(batch_size), MAX_BULK_QUOTE_SYMBOLS))
        calls = [
            ("get_bulk_quote", {"symbols": cleaned[i : i + size]})
            for i in range(0, len(cleaned), size)
        ]
        payloads = self._call_batch(calls)
        target_date = _iso_date(expected_date) if expected_date is not None else None
        rows: list[dict[str, Any]] = []
        mismatched_dates = 0
        for payload in payloads:
            quotes = payload.get("quotes") if isinstance(payload, dict) else None
            if not isinstance(quotes, list):
                continue
            for q in quotes:
                if not isinstance(q, dict):
                    continue
                q_date = str(q.get("date") or "").strip()[:10]
                sym = str(q.get("symbol") or "").strip().upper()
                if not sym or not q_date:
                    continue
                if target_date is not None and q_date != target_date:
                    mismatched_dates += 1
                    continue
                rows.append(
                    {
                        "symbol_id": sym,
                        "exchange": "NSE",
                        "timestamp": pd.to_datetime(q_date),
                        "open": q.get("open"),
                        "high": q.get("high"),
                        "low": q.get("low"),
                        "close": q.get("close"),
                        "volume": q.get("volume", 0),
                        "prev_close": q.get("prev_close"),
                        "provider": "nse_mcp",
                    }
                )
        if mismatched_dates:
            logger.warning(
                "NSE MCP get_bulk_quote dropped %d row(s) whose date != %s",
                mismatched_dates,
                target_date,
            )
        if not rows:
            return _empty_frame()
        df = pd.DataFrame(rows, columns=NORMALIZED_COLUMNS)
        df = df.drop_duplicates(subset=["symbol_id", "timestamp"], keep="last")
        return df.sort_values(["timestamp", "symbol_id"]).reset_index(drop=True)

    def get_stock_history(
        self,
        symbol: str,
        *,
        from_date: str | date,
        to_date: str | date,
        allowed_series: Sequence[str] = ("EQ",),
        max_chunks: int = 24,
    ) -> pd.DataFrame:
        sym = str(symbol or "").strip().upper()
        if not sym:
            return _empty_frame()
        start_iso = _iso_date(from_date)
        end_iso = _iso_date(to_date)
        start_dt = date.fromisoformat(start_iso)
        end_dt = date.fromisoformat(end_iso)
        if start_dt > end_dt:
            return _empty_frame()

        series_filter = {s.strip().upper() for s in allowed_series if str(s).strip()}
        cursor = end_iso
        rows: list[dict[str, Any]] = []
        seen_cursors: set[str] = set()

        for _ in range(max(1, int(max_chunks))):
            if cursor in seen_cursors:
                break
            seen_cursors.add(cursor)
            cursor_dt = date.fromisoformat(cursor)
            span_days = max(1, (cursor_dt - start_dt).days)
            chunk_months = min(MAX_HISTORY_MONTHS, max(1, (span_days + 29) // 30))
            payload = self._call_batch(
                [
                    (
                        "get_stock_history",
                        {"symbol": sym, "months": chunk_months, "endDate": cursor},
                    )
                ]
            )[0]
            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, list) or not data:
                break

            earliest_in_chunk: date | None = None
            for rec in data:
                if not isinstance(rec, dict):
                    continue
                rec_date_str = str(rec.get("date") or "").strip()[:10]
                if not rec_date_str:
                    continue
                rec_dt = date.fromisoformat(rec_date_str)
                if earliest_in_chunk is None or rec_dt < earliest_in_chunk:
                    earliest_in_chunk = rec_dt
                rec_series = str(rec.get("series") or "").strip().upper()
                if series_filter and rec_series and rec_series not in series_filter:
                    continue
                if start_dt <= rec_dt <= end_dt:
                    rows.append(
                        {
                            "symbol_id": str(rec.get("symbol") or sym).strip().upper(),
                            "exchange": "NSE",
                            "timestamp": pd.to_datetime(rec_date_str),
                            "open": rec.get("open"),
                            "high": rec.get("high"),
                            "low": rec.get("low"),
                            "close": rec.get("close"),
                            "volume": rec.get("volume", 0),
                            "prev_close": rec.get("prevClose", rec.get("prev_close")),
                            "provider": "nse_mcp",
                        }
                    )

            if earliest_in_chunk is None or earliest_in_chunk <= start_dt:
                break
            next_cursor = str(payload.get("next_end_date") or "").strip()[:10]
            if not next_cursor:
                next_cursor = (earliest_in_chunk - timedelta(days=1)).isoformat()
            if next_cursor >= cursor:
                break
            cursor = next_cursor

        if not rows:
            return _empty_frame()
        df = pd.DataFrame(rows, columns=NORMALIZED_COLUMNS)
        df = df.drop_duplicates(subset=["symbol_id", "timestamp"], keep="last")
        return df.sort_values(["symbol_id", "timestamp"]).reset_index(drop=True)

    def get_bhavcopy_backup(
        self,
        symbols: Sequence[str],
        *,
        trade_date: str | date,
        batch_size: int = MAX_BULK_QUOTE_SYMBOLS,
    ) -> pd.DataFrame:
        cleaned = _normalize_symbols(symbols)
        if not cleaned:
            return _empty_frame()
        target_iso = _iso_date(trade_date)
        status = self.get_cache_status()
        cache_from = str(status.get("cache_from") or "").strip()[:10]
        cache_to = str(status.get("cache_to") or "").strip()[:10]
        if (cache_from and target_iso < cache_from) or (cache_to and target_iso > cache_to):
            logger.warning(
                "NSE MCP requested date %s outside server cache range [%s, %s]",
                target_iso,
                cache_from or "?",
                cache_to or "?",
            )
            return _empty_frame()

        if cache_to and target_iso == cache_to:
            return self.get_bulk_quotes(
                cleaned, batch_size=batch_size, expected_date=target_iso
            )

        calls = [
            (
                "get_stock_history",
                {"symbol": sym, "months": 1, "endDate": target_iso},
            )
            for sym in cleaned
        ]
        payloads = self._call_batch(calls)
        rows: list[dict[str, Any]] = []
        for sym, payload in zip(cleaned, payloads):
            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, list):
                continue
            for rec in data:
                if not isinstance(rec, dict):
                    continue
                rec_date = str(rec.get("date") or "").strip()[:10]
                if rec_date != target_iso:
                    continue
                rec_series = str(rec.get("series") or "").strip().upper()
                if rec_series and rec_series != "EQ":
                    continue
                rows.append(
                    {
                        "symbol_id": str(rec.get("symbol") or sym).strip().upper(),
                        "exchange": "NSE",
                        "timestamp": pd.to_datetime(rec_date),
                        "open": rec.get("open"),
                        "high": rec.get("high"),
                        "low": rec.get("low"),
                        "close": rec.get("close"),
                        "volume": rec.get("volume", 0),
                        "prev_close": rec.get("prevClose", rec.get("prev_close")),
                        "provider": "nse_mcp",
                    }
                )
        if not rows:
            return _empty_frame()
        df = pd.DataFrame(rows, columns=NORMALIZED_COLUMNS)
        df = df.drop_duplicates(subset=["symbol_id", "timestamp"], keep="last")
        return df.sort_values(["timestamp", "symbol_id"]).reset_index(drop=True)

    def get_corporate_actions(
        self,
        symbol: str,
        *,
        from_date: str | date,
        to_date: str | date,
    ) -> list[dict[str, Any]]:
        sym = str(symbol or "").strip().upper()
        if not sym:
            return []
        payload = self._call_batch(
            [
                (
                    "get_corporate_actions",
                    {
                        "symbol": sym,
                        "fromDate": _iso_date(from_date),
                        "toDate": _iso_date(to_date),
                    },
                )
            ]
        )[0]
        actions = payload.get("actions") if isinstance(payload, dict) else None
        return list(actions) if isinstance(actions, list) else []

    def get_index_snapshot(
        self,
        trade_date: str | date = "today",
        *,
        name_filter: str = "",
    ) -> pd.DataFrame:
        payload = self._call_batch(
            [
                (
                    "get_index_snapshot",
                    {"date": _iso_date(trade_date), "filter": str(name_filter or "")},
                )
            ]
        )[0]
        if isinstance(payload, list):
            records = payload
        elif isinstance(payload, dict):
            records = (
                payload.get("indices")
                or payload.get("data")
                or payload.get("rows")
                or []
            )
        else:
            records = []
        return pd.DataFrame(records) if isinstance(records, list) else pd.DataFrame()
