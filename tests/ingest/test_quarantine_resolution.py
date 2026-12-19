from __future__ import annotations

import duckdb
import pandas as pd

from ai_trading_system.domains.ingest import reconcile_quarantine
from ai_trading_system.domains.ingest.trust import (
    ensure_data_trust_schema,
    resolve_quarantine_for_rows,
)

D = "2026-03-02"


def _db(tmp_path, quarantine, bars):
    path = tmp_path / "t.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute(
        "CREATE TABLE _catalog (symbol_id VARCHAR, exchange VARCHAR, timestamp TIMESTAMP, "
        "validation_status VARCHAR, provider_discrepancy_flag BOOLEAN)"
    )
    ensure_data_trust_schema(conn)
    for sym, exch, d, status, flag in bars:
        conn.execute("INSERT INTO _catalog (symbol_id, exchange, timestamp, validation_status, provider_discrepancy_flag) VALUES (?,?,?,?,?)", [sym, exch, d, status, flag])
    for sym, exch, d, status in quarantine:
        conn.execute(
            "INSERT INTO _catalog_quarantine (symbol_id, exchange, trade_date, status) VALUES (?,?,?,?)",
            [sym, exch, d, status],
        )
    conn.close()
    return path


def _statuses(path):
    conn = duckdb.connect(str(path), read_only=True)
    try:
        return dict(conn.execute("SELECT symbol_id, status FROM _catalog_quarantine").fetchall())
    finally:
        conn.close()


def _case(tmp_path):
    q = [
        ("ACT", "NSE", D, "active"), ("OBS", "NSE", D, "observed"),
        ("FB", "NSE", D, "active"), ("LEG", "NSE", D, "observed"),
        ("DISC", "NSE", D, "active"), ("MISS", "NSE", D, "active"),
        ("OTHEX", "NSE", D, "active"), ("OTHDT", "NSE", D, "active"),
        ("PERM", "NSE", D, "permanently_unavailable"),
    ]
    bars = [
        ("ACT", "NSE", D, "trusted_primary", False), ("OBS", "NSE", D, "trusted_repaired", None),
        ("FB", "NSE", D, "trusted_fallback", False), ("LEG", "NSE", D, "legacy_unverified", False),
        ("DISC", "NSE", D, "trusted_primary", True),
        ("OTHEX", "BSE", D, "trusted_primary", False),
        ("OTHDT", "NSE", "2026-03-03", "trusted_primary", False),
        ("PERM", "NSE", D, "trusted_primary", False),
    ]
    return _db(tmp_path, q, bars)


def test_resolve_for_rows_only_trusted_matching_bars(tmp_path):
    path = _case(tmp_path)
    rows = pd.DataFrame(
        {"symbol_id": [s for s in ["ACT", "OBS", "FB", "LEG", "DISC", "MISS", "OTHEX", "OTHDT", "PERM"]],
         "exchange": "NSE", "timestamp": pd.Timestamp(D)}
    )
    assert resolve_quarantine_for_rows(path, rows, note="n") == 2
    got = _statuses(path)
    assert got["ACT"] == got["OBS"] == "resolved"
    assert got["FB"] == got["DISC"] == got["MISS"] == "active"
    assert got["LEG"] == "observed"
    assert got["OTHEX"] == got["OTHDT"] == "active"
    assert got["PERM"] == "permanently_unavailable"


def test_resolve_for_rows_ignores_keys_not_passed(tmp_path):
    path = _case(tmp_path)
    rows = pd.DataFrame({"symbol_id": ["ACT"], "exchange": "NSE", "timestamp": pd.Timestamp(D)})
    assert resolve_quarantine_for_rows(path, rows) == 1
    assert _statuses(path)["OBS"] == "observed"


def test_reconcile_dry_run_writes_nothing_then_apply_is_idempotent(tmp_path, capsys):
    path = _case(tmp_path)
    before = _statuses(path)
    assert reconcile_quarantine.main(["--db", str(path)]) == 0
    out = capsys.readouterr().out
    assert "rows that resolve: 2 across 2 symbols" in out
    assert "no bar: 3" in out  # MISS, OTHEX, OTHDT
    assert "discrepancy: 1" in out
    assert "bar not trusted: legacy_unverified: 1" in out
    assert "bar not trusted: trusted_fallback: 1" in out
    assert _statuses(path) == before

    assert reconcile_quarantine.main(["--db", str(path), "--apply"]) == 0
    assert "applied: 2 rows resolved" in capsys.readouterr().out
    after = _statuses(path)
    assert after["ACT"] == after["OBS"] == "resolved"
    assert after["PERM"] == "permanently_unavailable"

    assert reconcile_quarantine.main(["--db", str(path), "--apply"]) == 0
    assert "applied: 0 rows resolved" in capsys.readouterr().out
    assert _statuses(path) == after

