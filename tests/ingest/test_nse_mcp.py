"""Offline unit tests for NSE Bhavcopy MCP client, validator, fallback, and trust accounting."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pandas as pd
import pytest

from ai_trading_system.domains.ingest import daily_update_runner
from ai_trading_system.domains.ingest.nse_mcp_validator import (
    backup_preview,
    validate_ohlcv_against_nse_mcp,
)
from ai_trading_system.domains.ingest.providers.nse_mcp import (
    MAX_BULK_QUOTE_SYMBOLS,
    NORMALIZED_COLUMNS,
    NSEMCPClient,
    NSEMCPClientError,
    _extract_json_payload,
)
from ai_trading_system.domains.ingest.trust import load_data_trust_summary


def _quote(symbol: str, d: str, close: float = 100.0, volume: int = 1000) -> dict:
    return {
        "symbol": symbol,
        "date": d,
        "open": close - 1.0,
        "high": close + 2.0,
        "low": close - 2.0,
        "close": close,
        "prev_close": close - 0.5,
        "volume": volume,
    }


def _hist_row(symbol: str, d: str, close: float = 100.0, volume: int = 1000, series: str = "EQ") -> dict:
    return {
        "symbol": symbol,
        "series": series,
        "date": d,
        "open": close - 1.0,
        "high": close + 2.0,
        "low": close - 2.0,
        "close": close,
        "prevClose": close - 0.5,
        "volume": volume,
    }


def _make_ohlcv_db(path: Path, rows: list[tuple]) -> None:
    conn = duckdb.connect(str(path))
    try:
        conn.execute(
            """
            CREATE TABLE _catalog (
                symbol_id VARCHAR,
                security_id VARCHAR,
                exchange VARCHAR,
                timestamp TIMESTAMP,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                volume BIGINT,
                provider VARCHAR,
                validation_status VARCHAR,
                is_benchmark BOOLEAN
            )
            """
        )
        conn.executemany(
            """
            INSERT INTO _catalog VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
    finally:
        conn.close()


# ---- payload parsing & error handling -------------------------------------------------------


def test_extract_json_payload_errors() -> None:
    with pytest.raises(NSEMCPClientError, match="returned error"):
        _extract_json_payload(SimpleNamespace(isError=True, content=[SimpleNamespace(text="boom")]), tool_name="t")
    with pytest.raises(NSEMCPClientError, match="empty content"):
        _extract_json_payload(SimpleNamespace(isError=False, content=[]), tool_name="t")
    with pytest.raises(NSEMCPClientError, match="invalid JSON"):
        _extract_json_payload(SimpleNamespace(isError=False, content=[SimpleNamespace(text="{bad")]), tool_name="t")
    with pytest.raises(NSEMCPClientError, match="upstream fail"):
        _extract_json_payload(
            SimpleNamespace(isError=False, content=[SimpleNamespace(text=json.dumps({"error": "upstream fail"}))]),
            tool_name="t",
        )


# ---- client API -----------------------------------------------------------------------------


def test_get_bulk_quotes_batches_and_filters_expected_date() -> None:
    calls: list[tuple[str, dict]] = []

    def caller(name: str, args: dict):
        calls.append((name, args))
        quotes = [_quote(sym, "2026-12-18", close=100.0 + i) for i, sym in enumerate(args["symbols"])]
        if quotes:
            quotes.append(_quote("STALE", "2026-12-17", close=50.0))
        return {"quotes": quotes}

    symbols = [f"SYM{i:02d}" for i in range(55)] + ["sym00"]
    client = NSEMCPClient(tool_caller=caller)
    df = client.get_bulk_quotes(symbols, expected_date="2026-12-18")

    assert len(calls) == 2
    assert len(calls[0][1]["symbols"]) == MAX_BULK_QUOTE_SYMBOLS
    assert len(calls[1][1]["symbols"]) == 5
    assert list(df.columns) == NORMALIZED_COLUMNS
    assert len(df) == 55
    assert "STALE" not in set(df["symbol_id"])
    assert set(df["provider"]) == {"nse_mcp"}


def test_get_stock_history_paginates_and_filters_series() -> None:
    calls: list[dict] = []

    def caller(name: str, args: dict):
        assert name == "get_stock_history"
        calls.append(args)
        if args["endDate"] == "2026-12-18":
            return {
                "next_end_date": "2026-09-30",
                "data": [
                    _hist_row("RELIANCE", "2026-12-18", 1250.0, series="EQ"),
                    _hist_row("RELIANCE", "2026-12-18", 1251.0, series="BE"),
                    _hist_row("RELIANCE", "2026-10-01", 1200.0, series="EQ"),
                ],
            }
        return {
            "data": [
                _hist_row("RELIANCE", "2026-09-25", 1180.0, series="EQ"),
                _hist_row("RELIANCE", "2026-08-01", 1100.0, series="EQ"),
            ]
        }

    client = NSEMCPClient(tool_caller=caller)
    df = client.get_stock_history("reliance", from_date="2026-09-01", to_date="2026-12-18")

    assert len(calls) == 2
    assert df["timestamp"].dt.strftime("%Y-%m-%d").tolist() == ["2026-09-25", "2026-10-01", "2026-12-18"]
    assert df["close"].tolist() == [1180.0, 1200.0, 1250.0]


def test_get_bhavcopy_backup_routes_latest_historical_and_out_of_range() -> None:
    seen: list[str] = []

    def caller(name: str, args: dict):
        seen.append(name)
        if name == "get_cache_status":
            return {"cache_from": "2021-12-20", "cache_to": "2026-12-18"}
        if name == "get_bulk_quote":
            return {"quotes": [_quote(s, "2026-12-18", 200.0) for s in args["symbols"]]}
        if name == "get_stock_history":
            return {"data": [_hist_row(args["symbol"], "2026-12-10", 190.0), _hist_row(args["symbol"], "2026-12-10", 191.0, series="BE")]}
        raise AssertionError(name)

    client = NSEMCPClient(tool_caller=caller)

    latest = client.get_bhavcopy_backup(["TCS"], trade_date="2026-12-18")
    assert len(latest) == 1 and latest.iloc[0]["close"] == 200.0
    assert seen == ["get_cache_status", "get_bulk_quote"]

    seen.clear()
    hist = client.get_bhavcopy_backup(["TCS"], trade_date="2026-12-10")
    assert len(hist) == 1 and hist.iloc[0]["close"] == 190.0
    assert seen == ["get_cache_status", "get_stock_history"]

    seen.clear()
    oor = client.get_bhavcopy_backup(["TCS"], trade_date="2020-01-02")
    assert oor.empty
    assert seen == ["get_cache_status"]


def test_corporate_actions_and_index_snapshot() -> None:
    def caller(name: str, args: dict):
        if name == "get_corporate_actions":
            return {"actions": [{"exDate": "2026-11-03", "actionType": "DIVIDEND"}]}
        if name == "get_index_snapshot":
            return {"indices": [{"name": "Nifty 50", "close": 24000.0}]}
        raise AssertionError(name)

    client = NSEMCPClient(tool_caller=caller)
    actions = client.get_corporate_actions("INFY", from_date="2026-01-01", to_date="2026-12-19")
    assert len(actions) == 1 and actions[0]["actionType"] == "DIVIDEND"
    idx = client.get_index_snapshot("2026-12-18", name_filter="Nifty 50")
    assert len(idx) == 1 and idx.iloc[0]["name"] == "Nifty 50"


# ---- validator & backup preview -------------------------------------------------------------


def test_validate_ohlcv_against_nse_mcp_statuses_and_special_symbols(tmp_path: Path) -> None:
    db_path = tmp_path / "ohlcv.duckdb"
    ts = datetime(2026, 12, 18)
    _make_ohlcv_db(
        db_path,
        [
            ("M&M", "1", "NSE", ts, 2999.0, 3002.0, 2998.0, 3000.0, 10000, "nse_bhavcopy", "trusted_primary", False),
            ("BAJAJ-AUTO", "2", "NSE", ts, 999.0, 1002.0, 998.0, 1000.0, 5000, "nse_bhavcopy", "trusted_primary", False),
            ("VOLBAD", "3", "NSE", ts, 99.0, 102.0, 98.0, 100.0, 1000, "nse_bhavcopy", "trusted_primary", False),
            ("ONLYLOC", "4", "NSE", ts, 49.0, 52.0, 48.0, 50.0, 2000, "nse_bhavcopy", "trusted_primary", False),
        ],
    )

    def caller(name: str, args: dict):
        if name == "get_cache_status":
            return {"cache_from": "2021-12-20", "cache_to": "2026-12-18"}
        return {
            "quotes": [
                _quote("M&M", "2026-12-18", close=3000.0, volume=10000),
                _quote("BAJAJ-AUTO", "2026-12-18", close=1010.0, volume=5000),  # price mismatch
                _quote("VOLBAD", "2026-12-18", close=100.0, volume=1200),       # volume mismatch
            ]
        }

    report = validate_ohlcv_against_nse_mcp(
        db_path=db_path,
        trade_date="2026-12-18",
        symbols=["M&M", "BAJAJ-AUTO", "VOLBAD", "ONLYLOC"],
        client=NSEMCPClient(tool_caller=caller),
    )

    assert report["ok"] is False
    assert report["checked_symbols"] == 4
    assert report["matched"] == 1
    assert report["price_mismatches"] == 1
    assert report["volume_mismatches"] == 1
    assert report["missing_in_nse_mcp"] == 1
    by_sym = {m["symbol_id"]: m["status"] for m in report["mismatches"]}
    assert by_sym == {
        "BAJAJ-AUTO": "price_mismatch",
        "VOLBAD": "volume_mismatch",
        "ONLYLOC": "missing_in_nse_mcp",
    }


def test_backup_preview_validates_and_writes_csv(tmp_path: Path) -> None:
    def caller(name: str, args: dict):
        if name == "get_cache_status":
            return {"cache_from": "2021-12-20", "cache_to": "2026-12-18"}
        return {"quotes": [_quote("RELIANCE", "2026-12-18", close=1246.0, volume=14151721)]}

    out_csv = tmp_path / "preview.csv"
    df = backup_preview(
        trade_date="2026-12-18",
        symbols=["RELIANCE"],
        security_map={"RELIANCE": "2885"},
        client=NSEMCPClient(tool_caller=caller),
        out_csv=out_csv,
    )
    assert len(df) == 1
    assert df.iloc[0]["security_id"] == "2885"
    assert out_csv.exists()
    assert len(pd.read_csv(out_csv)) == 1


# ---- daily_update_runner opt-in fallback & trust accounting ---------------------------------


def test_fetch_nse_mcp_rows_and_default_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("NSE_ALLOW_MCP_FALLBACK", raising=False)
    assert daily_update_runner._resolve_nse_mcp_fallback(None) is False
    monkeypatch.setenv("NSE_ALLOW_MCP_FALLBACK", "1")
    assert daily_update_runner._resolve_nse_mcp_fallback(None) is True
    assert daily_update_runner._resolve_nse_mcp_fallback(False) is False

    def caller(name: str, args: dict):
        if name == "get_cache_status":
            return {"cache_from": "2021-12-20", "cache_to": "2026-12-18"}
        return {"quotes": [_quote("RELIANCE", "2026-12-18", close=1246.0, volume=1000)]}

    rows = daily_update_runner._fetch_nse_mcp_rows(
        symbol_rows=[{"symbol_id": "RELIANCE", "security_id": "2885", "exchange": "NSE"}],
        trade_dates=["2026-12-18"],
        client=NSEMCPClient(tool_caller=caller),
    )
    assert len(rows) == 1
    assert rows.iloc[0]["symbol_id"] == "RELIANCE"
    assert rows.iloc[0]["security_id"] == "2885"


def test_summarize_data_trust_counts_nse_mcp_as_fallback(tmp_path: Path) -> None:
    db_path = tmp_path / "ohlcv.duckdb"
    ts = datetime(2026, 12, 18)
    _make_ohlcv_db(
        db_path,
        [
            ("AAA", "1", "NSE", ts, 99.0, 102.0, 98.0, 100.0, 1000, "nse_bhavcopy", "trusted_primary", False),
            ("BBB", "2", "NSE", ts, 49.0, 52.0, 48.0, 50.0, 500, "nse_mcp", "trusted_fallback", False),
        ],
    )
    summary = load_data_trust_summary(db_path, run_date="2026-12-18")
    stats = summary["latest_provider_stats"]
    assert stats["primary_rows"] == 1
    assert stats["fallback_rows"] == 1
    assert stats["unknown_rows"] == 0
