"""Read-only OHLCV cross-validator and dry-run backup preview using NSE Bhavcopy MCP."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any, Mapping, Sequence

import duckdb
import pandas as pd

from ai_trading_system.domains.ingest.providers.nse_mcp import NSEMCPClient
from ai_trading_system.domains.ingest.validation import validate_ohlcv_frame
from ai_trading_system.platform.db.paths import get_domain_paths
from ai_trading_system.platform.utils.env import load_project_env


def _rel_diff_pct(local_val: float, ref_val: float) -> float:
    if ref_val == 0:
        return 0.0 if local_val == 0 else 100.0
    return abs(local_val - ref_val) / abs(ref_val) * 100.0


def _parse_symbols(raw: str | Sequence[str] | None) -> list[str]:
    if raw is None:
        return []
    items = raw.split(",") if isinstance(raw, str) else list(raw)
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        sym = str(item or "").strip().upper()
        if sym and sym not in seen:
            seen.add(sym)
            out.append(sym)
    return out


def validate_ohlcv_against_nse_mcp(
    *,
    db_path: Path | str,
    trade_date: str | date | None = None,
    symbols: Sequence[str] | None = None,
    sample_size: int = 50,
    price_tol_pct: float = 0.05,
    volume_tol_pct: float = 1.0,
    client: NSEMCPClient | None = None,
) -> dict[str, Any]:
    """Compare local ``_catalog`` NSE OHLCV rows against NSE Bhavcopy MCP (read-only)."""
    conn = duckdb.connect(str(db_path), read_only=True)
    try:
        if trade_date is None:
            row = conn.execute(
                "SELECT MAX(CAST(timestamp AS DATE)) FROM _catalog WHERE exchange = ?",
                ["NSE"],
            ).fetchone()
            if not row or row[0] is None:
                return {
                    "ok": False,
                    "trade_date": None,
                    "error": "No NSE rows found in _catalog",
                    "checked_symbols": 0,
                    "matched": 0,
                    "price_mismatches": 0,
                    "volume_mismatches": 0,
                    "missing_in_local": 0,
                    "missing_in_nse_mcp": 0,
                    "max_price_diff_pct": 0.0,
                    "max_volume_diff_pct": 0.0,
                    "mismatches": [],
                }
            resolved_date = str(row[0])[:10]
        else:
            resolved_date = (
                trade_date.isoformat()
                if isinstance(trade_date, date)
                else date.fromisoformat(str(trade_date)[:10]).isoformat()
            )

        requested_symbols = _parse_symbols(symbols)
        if requested_symbols:
            placeholders = ", ".join("?" for _ in requested_symbols)
            local_df = conn.execute(
                f"""
                SELECT symbol_id, open, high, low, close, volume
                FROM _catalog
                WHERE exchange = ?
                  AND CAST(timestamp AS DATE) = ?
                  AND symbol_id IN ({placeholders})
                ORDER BY symbol_id
                """,
                ["NSE", resolved_date, *requested_symbols],
            ).fetchdf()
            target_symbols = requested_symbols
        else:
            limit = max(1, int(sample_size))
            local_df = conn.execute(
                """
                SELECT symbol_id, open, high, low, close, volume
                FROM _catalog
                WHERE exchange = ?
                  AND CAST(timestamp AS DATE) = ?
                  AND close > 0
                ORDER BY (close * COALESCE(volume, 0)) DESC, symbol_id ASC
                LIMIT ?
                """,
                ["NSE", resolved_date, limit],
            ).fetchdf()
            target_symbols = [str(s).strip().upper() for s in local_df["symbol_id"].tolist()]
    finally:
        conn.close()

    mcp_client = client or NSEMCPClient()
    mcp_df = mcp_client.get_bhavcopy_backup(target_symbols, trade_date=resolved_date)

    local_map: dict[str, dict[str, float]] = {}
    if not local_df.empty:
        for r in local_df.to_dict("records"):
            sym = str(r["symbol_id"]).strip().upper()
            local_map[sym] = {
                "open": float(r["open"] or 0.0),
                "high": float(r["high"] or 0.0),
                "low": float(r["low"] or 0.0),
                "close": float(r["close"] or 0.0),
                "volume": float(r["volume"] or 0.0),
            }

    mcp_map: dict[str, dict[str, float]] = {}
    if not mcp_df.empty:
        for r in mcp_df.to_dict("records"):
            sym = str(r["symbol_id"]).strip().upper()
            mcp_map[sym] = {
                "open": float(r["open"] or 0.0),
                "high": float(r["high"] or 0.0),
                "low": float(r["low"] or 0.0),
                "close": float(r["close"] or 0.0),
                "volume": float(r["volume"] or 0.0),
            }

    matched = 0
    price_mismatches = 0
    volume_mismatches = 0
    missing_in_local = 0
    missing_in_nse_mcp = 0
    max_price_diff_pct = 0.0
    max_volume_diff_pct = 0.0
    mismatches: list[dict[str, Any]] = []

    for sym in target_symbols:
        loc = local_map.get(sym)
        ref = mcp_map.get(sym)
        if loc is None and ref is None:
            missing_in_local += 1
            mismatches.append({"symbol_id": sym, "status": "missing_in_local"})
            continue
        if loc is None:
            missing_in_local += 1
            mismatches.append({"symbol_id": sym, "status": "missing_in_local", "nse_mcp": ref})
            continue
        if ref is None:
            missing_in_nse_mcp += 1
            mismatches.append({"symbol_id": sym, "status": "missing_in_nse_mcp", "local": loc})
            continue

        price_diffs = {
            col: _rel_diff_pct(loc[col], ref[col])
            for col in ("open", "high", "low", "close")
            if ref[col] > 0
        }
        ohlc_max = max(price_diffs.values()) if price_diffs else 0.0
        close_diff = _rel_diff_pct(loc["close"], ref["close"])
        vol_diff = _rel_diff_pct(loc["volume"], ref["volume"])
        max_price_diff_pct = max(max_price_diff_pct, ohlc_max)
        max_volume_diff_pct = max(max_volume_diff_pct, vol_diff)

        if ohlc_max > float(price_tol_pct):
            price_mismatches += 1
            mismatches.append(
                {
                    "symbol_id": sym,
                    "status": "price_mismatch",
                    "ohlc_max_diff_pct": round(ohlc_max, 6),
                    "close_diff_pct": round(close_diff, 6),
                    "volume_diff_pct": round(vol_diff, 6),
                    "local": loc,
                    "nse_mcp": ref,
                }
            )
        elif vol_diff > float(volume_tol_pct):
            volume_mismatches += 1
            mismatches.append(
                {
                    "symbol_id": sym,
                    "status": "volume_mismatch",
                    "ohlc_max_diff_pct": round(ohlc_max, 6),
                    "close_diff_pct": round(close_diff, 6),
                    "volume_diff_pct": round(vol_diff, 6),
                    "local": loc,
                    "nse_mcp": ref,
                }
            )
        else:
            matched += 1

    ok = price_mismatches == 0 and volume_mismatches == 0 and missing_in_local == 0
    return {
        "ok": ok,
        "trade_date": resolved_date,
        "price_tol_pct": float(price_tol_pct),
        "volume_tol_pct": float(volume_tol_pct),
        "checked_symbols": len(target_symbols),
        "matched": matched,
        "price_mismatches": price_mismatches,
        "volume_mismatches": volume_mismatches,
        "missing_in_local": missing_in_local,
        "missing_in_nse_mcp": missing_in_nse_mcp,
        "max_price_diff_pct": round(max_price_diff_pct, 6),
        "max_volume_diff_pct": round(max_volume_diff_pct, 6),
        "mismatches": mismatches,
    }


def backup_preview(
    *,
    trade_date: str | date,
    symbols: Sequence[str],
    security_map: Mapping[str, str] | None = None,
    client: NSEMCPClient | None = None,
    out_csv: Path | str | None = None,
) -> pd.DataFrame:
    """Fetch and validate backup OHLCV rows from NSE MCP without mutating DuckDB."""
    mcp_client = client or NSEMCPClient()
    frame = mcp_client.get_bhavcopy_backup(_parse_symbols(symbols), trade_date=trade_date)
    if frame.empty:
        return frame
    sec_map = {str(k).strip().upper(): str(v) for k, v in (security_map or {}).items()}
    frame = frame.copy()
    frame["security_id"] = frame["symbol_id"].map(lambda s: sec_map.get(str(s).upper(), str(s)))
    validated = validate_ohlcv_frame(frame, source_label="nse_mcp_backup_preview")
    if out_csv is not None:
        out_path = Path(out_csv)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        validated.to_csv(out_path, index=False)
    return validated


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only NSE Bhavcopy MCP status, cross-validation, and backup preview CLI."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_status = sub.add_parser("status", help="Show NSE Bhavcopy MCP server cache status.")
    p_status.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_val = sub.add_parser("validate", help="Cross-validate local _catalog OHLCV vs NSE MCP.")
    p_val.add_argument("--db", default=None, help="Path to ohlcv.duckdb (defaults to DATA_ROOT).")
    p_val.add_argument("--date", default=None, help="Trade date YYYY-MM-DD (defaults to latest NSE date).")
    p_val.add_argument("--symbols", default=None, help="Comma-separated NSE symbols.")
    p_val.add_argument("--sample", type=int, default=50, help="Top-turnover sample size when --symbols omitted.")
    p_val.add_argument("--price-tol-pct", type=float, default=0.05, help="Max allowed OHLC relative diff %%.")
    p_val.add_argument("--volume-tol-pct", type=float, default=1.0, help="Max allowed volume relative diff %%.")
    p_val.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_prev = sub.add_parser("backup-preview", help="Fetch and validate NSE MCP backup rows (dry-run).")
    p_prev.add_argument("--date", required=True, help="Trade date YYYY-MM-DD.")
    p_prev.add_argument("--symbols", required=True, help="Comma-separated NSE symbols.")
    p_prev.add_argument("--out", default=None, help="Optional CSV output path.")
    p_prev.add_argument("--json", action="store_true", help="Emit JSON output.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    load_project_env()
    args = _build_parser().parse_args(argv)
    client = NSEMCPClient()

    if args.command == "status":
        status = client.get_cache_status()
        if args.json:
            print(json.dumps(status, indent=2))
        else:
            print(
                f"NSE MCP cache: {status.get('cache_from')} -> {status.get('cache_to')} "
                f"({status.get('total_symbols')} symbols, {status.get('total_dates')} dates, "
                f"{status.get('total_records')} records)"
            )
        return 0

    if args.command == "validate":
        db_path = Path(args.db) if args.db else get_domain_paths().ohlcv_db_path
        report = validate_ohlcv_against_nse_mcp(
            db_path=db_path,
            trade_date=args.date,
            symbols=_parse_symbols(args.symbols) if args.symbols else None,
            sample_size=args.sample,
            price_tol_pct=args.price_tol_pct,
            volume_tol_pct=args.volume_tol_pct,
            client=client,
        )
        if args.json:
            print(json.dumps(report, indent=2))
        else:
            print(
                f"NSE MCP validate ({report['trade_date']}): ok={report['ok']} "
                f"checked={report['checked_symbols']} matched={report['matched']} "
                f"price_mismatches={report['price_mismatches']} "
                f"volume_mismatches={report['volume_mismatches']} "
                f"missing_in_local={report['missing_in_local']} "
                f"missing_in_nse_mcp={report['missing_in_nse_mcp']} "
                f"max_price_diff_pct={report['max_price_diff_pct']} "
                f"max_volume_diff_pct={report['max_volume_diff_pct']}"
            )
            for item in report["mismatches"][:10]:
                print(f"  - {item['symbol_id']}: {item['status']} {item.get('ohlc_max_diff_pct', '')}")
        return 0 if report["ok"] else 1

    if args.command == "backup-preview":
        df = backup_preview(
            trade_date=args.date,
            symbols=_parse_symbols(args.symbols),
            client=client,
            out_csv=args.out,
        )
        if args.json:
            print(df.to_json(orient="records", date_format="iso", indent=2))
        else:
            print(df.to_string(index=False) if not df.empty else "No rows returned.")
            if args.out and not df.empty:
                print(f"Wrote {len(df)} validated row(s) to {args.out}")
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
