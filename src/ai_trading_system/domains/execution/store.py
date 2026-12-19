"""Persistent execution store for orders, fills, and trade journal notes."""

from __future__ import annotations

import json
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, List, Optional

import duckdb

from ai_trading_system.domains.execution.models import FillRecord, OrderRecord
from ai_trading_system.platform.db.paths import get_domain_paths

_FALLBACK_EXECUTION_LOCK = threading.RLock()


@dataclass(frozen=True, slots=True)
class PositionCycle:
    """Read-only fill-derived position cycle used by shadow monitoring."""

    symbol_id: str
    exchange: str
    net_quantity: int
    cycle_opened_at: str | None
    last_exited_at: str | None
    active: bool
    average_price: float | None = None

    @property
    def position_cycle_id(self) -> str | None:
        if not self.cycle_opened_at:
            return None
        from ai_trading_system.domains.opportunities.position_monitoring import (
            make_position_cycle_id,
        )

        return make_position_cycle_id(
            exchange=self.exchange,
            symbol_id=self.symbol_id,
            position_opened_at=self.cycle_opened_at,
        )


def _load_json(value: str | None) -> dict:
    if not value:
        return {}
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return {}


class ExecutionStore:
    """Lightweight DuckDB-backed store for execution events."""

    def __init__(self, project_root: Path | str, db_path: Optional[Path | str] = None, *, initialize: bool = True):
        self.project_root = Path(project_root)
        self.db_path = Path(db_path) if db_path else get_domain_paths(self.project_root).root_dir / "execution.duckdb"
        if initialize:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self._init_db()

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def _init_db(self) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution_order (
                    order_id TEXT PRIMARY KEY,
                    broker TEXT NOT NULL,
                    symbol_id TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    side TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    order_type TEXT NOT NULL,
                    product_type TEXT NOT NULL,
                    validity TEXT NOT NULL,
                    status TEXT NOT NULL,
                    submitted_at TIMESTAMP NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    correlation_id TEXT,
                    broker_order_id TEXT,
                    limit_price DOUBLE,
                    stop_price DOUBLE,
                    requested_price DOUBLE,
                    avg_fill_price DOUBLE,
                    filled_quantity INTEGER NOT NULL,
                    metadata_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution_submission_intent (
                    correlation_id TEXT PRIMARY KEY,
                    payload_hash TEXT NOT NULL,
                    status TEXT NOT NULL,
                    order_id TEXT,
                    created_at TIMESTAMP NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    last_error TEXT,
                    payload_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution_fill (
                    fill_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    broker TEXT NOT NULL,
                    symbol_id TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    price DOUBLE NOT NULL,
                    filled_at TIMESTAMP NOT NULL,
                    side TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    broker_fill_id TEXT,
                    metadata_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution_trade_note (
                    trade_ref TEXT PRIMARY KEY,
                    symbol_id TEXT,
                    exchange TEXT,
                    thesis TEXT,
                    setup_note TEXT,
                    exit_note TEXT,
                    lesson_learned TEXT,
                    tags TEXT,
                    created_at TIMESTAMP NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    metadata_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution_position_stop (
                    position_key TEXT PRIMARY KEY,
                    symbol_id TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    entry_price DOUBLE NOT NULL,
                    stop_price DOUBLE NOT NULL,
                    atr_multiplier DOUBLE NOT NULL,
                    status TEXT NOT NULL DEFAULT 'ACTIVE',
                    created_at TIMESTAMP NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    metadata_json TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution_drawdown (
                    run_id TEXT NOT NULL,
                    timestamp TIMESTAMP NOT NULL,
                    snapshot_type TEXT NOT NULL DEFAULT 'intraday',
                    portfolio_value DOUBLE NOT NULL,
                    peak_value DOUBLE NOT NULL,
                    drawdown_pct DOUBLE NOT NULL,
                    portfolio_heat DOUBLE,
                    metadata_json TEXT,
                    PRIMARY KEY (run_id, timestamp, snapshot_type)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution_decision (
                    decision_id TEXT PRIMARY KEY,
                    submission_scope TEXT,
                    symbol_id TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    planned_action TEXT NOT NULL,
                    execution_status TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    correlation_id TEXT,
                    order_id TEXT,
                    decided_at TIMESTAMP NOT NULL,
                    payload_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                )
                """
            )
            for table in ("execution_order", "execution_fill"):
                conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS book_id TEXT")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS paper_book_session (
                    book_id TEXT NOT NULL,
                    session DATE NOT NULL,
                    run_id TEXT NOT NULL,
                    state_json TEXT NOT NULL,
                    summary_json TEXT NOT NULL,
                    created_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (book_id, session)
                )
                """
            )
        finally:
            conn.close()

    @contextmanager
    def _file_lock(self, suffix: str):
        lock_path = self.db_path.with_suffix(f"{self.db_path.suffix}.{suffix}.lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = lock_path.open("a+")
        try:
            try:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            except ImportError:  # pragma: no cover - Windows fallback
                _FALLBACK_EXECUTION_LOCK.acquire()
            yield
        finally:
            try:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except ImportError:  # pragma: no cover - Windows fallback
                _FALLBACK_EXECUTION_LOCK.release()
            handle.close()

    def submission_lock(self):
        return self._file_lock("submission")

    def execution_batch_lock(self):
        return self._file_lock("batch")

    def record_execution_decision(self, decision: dict[str, Any]) -> None:
        """Persist exactly one normalized decision for a planned action."""
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO execution_decision (
                    decision_id, submission_scope, symbol_id, exchange,
                    planned_action, execution_status, reason_code,
                    correlation_id, order_id, decided_at, payload_hash,
                    payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(decision_id) DO UPDATE SET
                    execution_status = excluded.execution_status,
                    reason_code = excluded.reason_code,
                    correlation_id = excluded.correlation_id,
                    order_id = excluded.order_id,
                    decided_at = excluded.decided_at,
                    payload_hash = excluded.payload_hash,
                    payload_json = excluded.payload_json
                """,
                [
                    decision["decision_id"],
                    decision.get("submission_scope"),
                    decision["symbol_id"],
                    decision.get("exchange") or "NSE",
                    decision["planned_action"],
                    decision["execution_status"],
                    decision["reason_code"],
                    decision.get("correlation_id"),
                    decision.get("order_id"),
                    decision["decided_at"],
                    decision["payload_hash"],
                    json.dumps(decision, sort_keys=True, default=str),
                ],
            )
        finally:
            conn.close()

    def list_execution_decisions(
        self, *, submission_scope: str | None = None
    ) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            if submission_scope:
                rows = conn.execute(
                    """
                    SELECT *
                    FROM execution_decision
                    WHERE submission_scope = ?
                    ORDER BY decided_at, decision_id
                    """,
                    [submission_scope],
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT *
                    FROM execution_decision
                    ORDER BY decided_at DESC, decision_id DESC
                    """
                ).fetchall()
            columns = [item[0] for item in conn.description]
            return [dict(zip(columns, row, strict=True)) for row in rows]
        finally:
            conn.close()

    def reserve_submission_intent(
        self,
        *,
        correlation_id: str,
        payload_hash: str,
        payload: dict,
    ) -> tuple[dict, bool]:
        conn = self._connect()
        try:
            inserted = conn.execute(
                """
                INSERT INTO execution_submission_intent (
                    correlation_id, payload_hash, status, order_id,
                    created_at, updated_at, last_error, payload_json
                )
                VALUES (?, ?, 'reserved', NULL,
                        (current_timestamp AT TIME ZONE 'UTC'),
                        (current_timestamp AT TIME ZONE 'UTC'), NULL, ?)
                ON CONFLICT(correlation_id) DO NOTHING
                RETURNING correlation_id
                """,
                [correlation_id, payload_hash, json.dumps(payload, sort_keys=True)],
            ).fetchone()
            row = conn.execute(
                """
                SELECT correlation_id, payload_hash, status, order_id,
                       created_at, updated_at, last_error, payload_json
                FROM execution_submission_intent
                WHERE correlation_id = ?
                """,
                [correlation_id],
            ).fetchone()
            columns = [item[0] for item in conn.description]
            return dict(zip(columns, row)), inserted is not None
        finally:
            conn.close()

    def complete_submission(
        self,
        *,
        correlation_id: str,
        order: OrderRecord,
        fills: Iterable[FillRecord],
    ) -> None:
        fill_rows = list(fills)
        conn = self._connect()
        try:
            conn.begin()
            self._upsert_order_on_connection(conn, order)
            for fill in fill_rows:
                self._append_fill_on_connection(conn, fill)
            conn.execute(
                """
                UPDATE execution_submission_intent
                SET status = 'completed', order_id = ?,
                    updated_at = (current_timestamp AT TIME ZONE 'UTC'),
                    last_error = NULL
                WHERE correlation_id = ?
                """,
                [order.order_id, correlation_id],
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def mark_submission_reconciliation_required(
        self,
        correlation_id: str,
        error: str,
    ) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """
                UPDATE execution_submission_intent
                SET status = 'reconciliation_required',
                    updated_at = (current_timestamp AT TIME ZONE 'UTC'),
                    last_error = ?
                WHERE correlation_id = ? AND order_id IS NULL
                """,
                [str(error), correlation_id],
            )
        finally:
            conn.close()

    def get_submission_intent(self, correlation_id: str) -> dict | None:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT correlation_id, payload_hash, status, order_id,
                       created_at, updated_at, last_error, payload_json
                FROM execution_submission_intent
                WHERE correlation_id = ?
                """,
                [str(correlation_id).strip()],
            ).fetchone()
            if row is None:
                return None
            columns = [item[0] for item in conn.description]
            return dict(zip(columns, row))
        finally:
            conn.close()

    def upsert_order(self, order: OrderRecord) -> None:
        conn = self._connect()
        try:
            self._upsert_order_on_connection(conn, order)
        finally:
            conn.close()

    @staticmethod
    def _upsert_order_on_connection(
        conn: duckdb.DuckDBPyConnection, order: OrderRecord, book_id: str | None = None
    ) -> None:
        conn.execute(
                """
                INSERT INTO execution_order (
                    order_id, broker, symbol_id, quantity, side, exchange, order_type,
                    product_type, validity, status, submitted_at, updated_at,
                    correlation_id, broker_order_id, limit_price, stop_price,
                    requested_price, avg_fill_price, filled_quantity, metadata_json, book_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(order_id) DO UPDATE SET
                    broker = excluded.broker,
                    symbol_id = excluded.symbol_id,
                    quantity = excluded.quantity,
                    side = excluded.side,
                    exchange = excluded.exchange,
                    order_type = excluded.order_type,
                    product_type = excluded.product_type,
                    validity = excluded.validity,
                    status = excluded.status,
                    submitted_at = excluded.submitted_at,
                    updated_at = excluded.updated_at,
                    correlation_id = excluded.correlation_id,
                    broker_order_id = excluded.broker_order_id,
                    limit_price = excluded.limit_price,
                    stop_price = excluded.stop_price,
                    requested_price = excluded.requested_price,
                    avg_fill_price = excluded.avg_fill_price,
                    filled_quantity = excluded.filled_quantity,
                    metadata_json = excluded.metadata_json,
                    book_id = excluded.book_id
                """,
                [
                    order.order_id,
                    order.broker,
                    order.symbol_id,
                    order.quantity,
                    order.side,
                    order.exchange,
                    order.order_type,
                    order.product_type,
                    order.validity,
                    order.status,
                    order.submitted_at,
                    order.updated_at,
                    order.correlation_id,
                    order.broker_order_id,
                    order.limit_price,
                    order.stop_price,
                    order.requested_price,
                    order.avg_fill_price,
                    order.filled_quantity,
                    json.dumps(order.metadata or {}, sort_keys=True),
                    book_id,
                ],
            )

    def append_fills(self, fills: Iterable[FillRecord]) -> None:
        rows = list(fills)
        if not rows:
            return
        conn = self._connect()
        try:
            for fill in rows:
                self._append_fill_on_connection(conn, fill)
        finally:
            conn.close()

    @staticmethod
    def _append_fill_on_connection(
        conn: duckdb.DuckDBPyConnection, fill: FillRecord, book_id: str | None = None
    ) -> None:
        conn.execute(
                    """
                    INSERT INTO execution_fill (
                        fill_id, order_id, broker, symbol_id, quantity, price,
                        filled_at, side, exchange, broker_fill_id, metadata_json, book_id
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(fill_id) DO NOTHING
                    """,
                    [
                        fill.fill_id,
                        fill.order_id,
                        fill.broker,
                        fill.symbol_id,
                        fill.quantity,
                        fill.price,
                        fill.filled_at,
                        fill.side,
                        fill.exchange,
                        fill.broker_fill_id,
                        json.dumps(fill.metadata or {}, sort_keys=True),
                        book_id,
                    ],
                )

    def get_order(self, order_id: str) -> Optional[OrderRecord]:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT *
                FROM execution_order
                WHERE order_id = ?
                """,
                [order_id],
            ).fetchone()
            if row is None:
                return None
            columns = [item[0] for item in conn.description]
            return self._order_from_row(dict(zip(columns, row)))
        finally:
            conn.close()

    def get_order_by_correlation_id(self, correlation_id: str) -> Optional[OrderRecord]:
        normalized_id = str(correlation_id or "").strip()
        if not normalized_id:
            return None
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT *
                FROM execution_order
                WHERE trim(correlation_id) = ?
                ORDER BY submitted_at ASC, order_id ASC
                LIMIT 1
                """,
                [normalized_id],
            ).fetchone()
            if row is None:
                return None
            columns = [item[0] for item in conn.description]
            return self._order_from_row(dict(zip(columns, row)))
        finally:
            conn.close()

    def list_orders(self) -> List[dict]:
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT *
                FROM execution_order
                ORDER BY submitted_at DESC, order_id DESC
                """
            ).fetchall()
            columns = [item[0] for item in conn.description]
            return [self._order_from_row(dict(zip(columns, row))).to_dict() for row in rows]
        finally:
            conn.close()

    def list_fills(self, order_id: Optional[str] = None) -> List[dict]:
        conn = self._connect()
        try:
            if order_id:
                rows = conn.execute(
                    """
                    SELECT *
                    FROM execution_fill
                    WHERE order_id = ?
                    ORDER BY filled_at ASC, fill_id ASC
                    """,
                    [order_id],
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT *
                    FROM execution_fill
                    ORDER BY filled_at DESC, fill_id DESC
                    """
                ).fetchall()
            columns = [item[0] for item in conn.description]
            return [self._fill_from_row(dict(zip(columns, row))).to_dict() for row in rows]
        finally:
            conn.close()

    def list_position_snapshot(self) -> List[dict]:
        """Return simple net position state derived from fills."""
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT
                    symbol_id,
                    exchange,
                    SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END) AS net_quantity,
                    MAX(filled_at) AS last_filled_at
                FROM execution_fill
                GROUP BY 1, 2
                HAVING SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END) <> 0
                ORDER BY symbol_id
                """
            ).fetchall()
            return [
                {
                    "symbol_id": row[0],
                    "exchange": row[1],
                    "net_quantity": int(row[2]),
                    "last_filled_at": _coerce_dt(row[3]).isoformat() if row[3] is not None else None,
                }
                for row in rows
            ]
        finally:
            conn.close()

    def list_position_cycles(self) -> List[PositionCycle]:
        """Reconstruct active cycles and the latest flat transition from fills."""
        if not self.db_path.exists():
            return []
        fills = self.list_fills()
        by_symbol: dict[tuple[str, str], list[dict]] = {}
        for fill in fills:
            key = (str(fill.get("symbol_id") or "").upper(), str(fill.get("exchange") or "NSE").upper())
            by_symbol.setdefault(key, []).append(fill)
        cycles: list[PositionCycle] = []
        for (symbol, exchange), rows in sorted(by_symbol.items()):
            rows.sort(key=lambda row: (str(row.get("filled_at") or ""), str(row.get("fill_id") or "")))
            net = 0
            opened: str | None = None
            last_exit: str | None = None
            average_price: float | None = None
            position_cost = 0.0
            for row in rows:
                before = net
                quantity = int(row.get("quantity") or 0)
                side = str(row.get("side") or "").upper()
                price = float(row.get("price") or 0.0)
                if side == "BUY":
                    if before >= 0:
                        position_cost += quantity * price
                    net += quantity
                else:
                    if before > 0:
                        position_cost -= min(quantity, before) * (position_cost / before)
                    net -= quantity
                filled_at = str(row.get("filled_at") or "") or None
                if before == 0 and net != 0:
                    opened = filled_at
                    position_cost = abs(net) * price
                if before != 0 and net == 0:
                    last_exit = filled_at
                    opened = None
                    position_cost = 0.0
            if net > 0:
                average_price = position_cost / net
            cycles.append(
                PositionCycle(
                    symbol, exchange, net, opened, last_exit, net != 0, average_price
                )
            )
        return cycles

    def list_recently_exited_positions(
        self,
        *,
        ohlcv_db_path: Path | str,
        as_of: str,
        cooling_sessions: int = 15,
    ) -> List[PositionCycle]:
        """Return currently flat cycles whose last exit is inside a trading-session window."""
        candidates = [cycle for cycle in self.list_position_cycles() if not cycle.active and cycle.last_exited_at]
        if not candidates or not Path(ohlcv_db_path).exists():
            return []
        conn = duckdb.connect(str(ohlcv_db_path), read_only=True)
        try:
            sessions = [row[0] for row in conn.execute(
                """SELECT DISTINCT CAST(timestamp AS DATE) AS session_date FROM _catalog
                   WHERE CAST(timestamp AS DATE) <= CAST(? AS DATE)
                   ORDER BY session_date DESC LIMIT ?""",
                [as_of, int(cooling_sessions)],
            ).fetchall()]
        finally:
            conn.close()
        if not sessions:
            return []
        first = min(sessions)
        return [
            cycle for cycle in candidates
            if datetime.fromisoformat(str(cycle.last_exited_at).replace("Z", "+00:00")).date() >= first
        ]

    def upsert_trade_note(
        self,
        *,
        trade_ref: str,
        symbol_id: str | None = None,
        exchange: str | None = None,
        thesis: str | None = None,
        setup_note: str | None = None,
        exit_note: str | None = None,
        lesson_learned: str | None = None,
        tags: str | list[str] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        normalized_ref = str(trade_ref or "").strip()
        if not normalized_ref:
            raise ValueError("trade_ref is required")

        now = datetime.now(timezone.utc)
        existing = self.get_trade_note(normalized_ref) or {}
        tags_value = tags
        if isinstance(tags_value, list):
            tags_value = ", ".join(str(item).strip() for item in tags_value if str(item).strip())
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO execution_trade_note (
                    trade_ref, symbol_id, exchange, thesis, setup_note, exit_note,
                    lesson_learned, tags, created_at, updated_at, metadata_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(trade_ref) DO UPDATE SET
                    symbol_id = excluded.symbol_id,
                    exchange = excluded.exchange,
                    thesis = excluded.thesis,
                    setup_note = excluded.setup_note,
                    exit_note = excluded.exit_note,
                    lesson_learned = excluded.lesson_learned,
                    tags = excluded.tags,
                    updated_at = excluded.updated_at,
                    metadata_json = excluded.metadata_json
                """,
                [
                    normalized_ref,
                    (symbol_id if symbol_id is not None else existing.get("symbol_id")) or None,
                    (exchange if exchange is not None else existing.get("exchange")) or None,
                    thesis if thesis is not None else existing.get("thesis"),
                    setup_note if setup_note is not None else existing.get("setup_note"),
                    exit_note if exit_note is not None else existing.get("exit_note"),
                    lesson_learned if lesson_learned is not None else existing.get("lesson_learned"),
                    tags_value if tags is not None else existing.get("tags"),
                    _coerce_dt(existing["created_at"]) if existing.get("created_at") else now,
                    now,
                    json.dumps(metadata or existing.get("metadata") or {}, sort_keys=True),
                ],
            )
        finally:
            conn.close()

    def get_trade_note(self, trade_ref: str) -> Optional[dict]:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT *
                FROM execution_trade_note
                WHERE trade_ref = ?
                """,
                [trade_ref],
            ).fetchone()
            if row is None:
                return None
            columns = [item[0] for item in conn.description]
            return self._trade_note_from_row(dict(zip(columns, row)))
        finally:
            conn.close()

    def list_trade_notes(self) -> List[dict]:
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT *
                FROM execution_trade_note
                ORDER BY updated_at DESC, trade_ref DESC
                """
            ).fetchall()
            columns = [item[0] for item in conn.description]
            return [self._trade_note_from_row(dict(zip(columns, row))) for row in rows]
        finally:
            conn.close()

    def upsert_position_stop(
        self,
        *,
        position_key: str,
        symbol_id: str,
        exchange: str,
        quantity: int,
        entry_price: float,
        stop_price: float,
        atr_multiplier: float,
        status: str = "ACTIVE",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        now = datetime.now(timezone.utc)
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO execution_position_stop (
                    position_key, symbol_id, exchange, quantity, entry_price,
                    stop_price, atr_multiplier, status, created_at, updated_at, metadata_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(position_key) DO UPDATE SET
                    quantity = excluded.quantity,
                    entry_price = excluded.entry_price,
                    stop_price = excluded.stop_price,
                    atr_multiplier = excluded.atr_multiplier,
                    status = excluded.status,
                    updated_at = excluded.updated_at,
                    metadata_json = excluded.metadata_json
                """,
                [
                    position_key,
                    symbol_id,
                    exchange,
                    quantity,
                    entry_price,
                    stop_price,
                    atr_multiplier,
                    status,
                    now,
                    now,
                    json.dumps(metadata or {}, sort_keys=True),
                ],
            )
        finally:
            conn.close()

    def get_position_stop(self, position_key: str) -> Optional[dict]:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT *
                FROM execution_position_stop
                WHERE position_key = ?
                """,
                [position_key],
            ).fetchone()
            if row is None:
                return None
            columns = [item[0] for item in conn.description]
            return dict(zip(columns, row))
        finally:
            conn.close()

    def list_active_stops(self) -> List[dict]:
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT *
                FROM execution_position_stop
                WHERE status = 'ACTIVE'
                ORDER BY symbol_id
                """
            ).fetchall()
            columns = [item[0] for item in conn.description]
            return [dict(zip(columns, row)) for row in rows]
        finally:
            conn.close()

    def deactivate_stop(self, position_key: str) -> None:
        now = datetime.now(timezone.utc)
        conn = self._connect()
        try:
            conn.execute(
                """
                UPDATE execution_position_stop
                SET status = 'INACTIVE', updated_at = ?
                WHERE position_key = ?
                """,
                [now, position_key],
            )
        finally:
            conn.close()

    def record_drawdown_snapshot(
        self,
        *,
        run_id: str,
        portfolio_value: float,
        peak_value: float,
        portfolio_heat: float | None = None,
        snapshot_type: str = "intraday",
        metadata: dict[str, Any] | None = None,
    ) -> dict:
        now = datetime.now(timezone.utc)
        drawdown_pct = ((portfolio_value - peak_value) / peak_value * 100) if peak_value > 0 else 0.0
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO execution_drawdown (
                    run_id, timestamp, snapshot_type, portfolio_value, peak_value,
                    drawdown_pct, portfolio_heat, metadata_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, timestamp, snapshot_type) DO UPDATE SET
                    portfolio_value = excluded.portfolio_value,
                    peak_value = excluded.peak_value,
                    drawdown_pct = excluded.drawdown_pct,
                    portfolio_heat = excluded.portfolio_heat,
                    metadata_json = excluded.metadata_json
                """,
                [
                    run_id,
                    now,
                    snapshot_type,
                    portfolio_value,
                    peak_value,
                    drawdown_pct,
                    portfolio_heat,
                    json.dumps(metadata or {}, sort_keys=True),
                ],
            )
        finally:
            conn.close()
        return {
            "run_id": run_id,
            "timestamp": now.isoformat(),
            "snapshot_type": snapshot_type,
            "portfolio_value": portfolio_value,
            "peak_value": peak_value,
            "drawdown_pct": round(drawdown_pct, 2),
            "portfolio_heat": portfolio_heat,
        }

    def get_latest_drawdown(self, run_id: str, snapshot_type: str | None = None) -> dict | None:
        conn = self._connect()
        try:
            if snapshot_type:
                row = conn.execute(
                    """
                    SELECT * FROM execution_drawdown
                    WHERE run_id = ? AND snapshot_type = ?
                    ORDER BY timestamp DESC
                    LIMIT 1
                    """,
                    [run_id, snapshot_type],
                ).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT * FROM execution_drawdown
                    WHERE run_id = ?
                    ORDER BY timestamp DESC
                    LIMIT 1
                    """,
                    [run_id],
                ).fetchone()
            if row is None:
                return None
            columns = [item[0] for item in conn.description]
            return dict(zip(columns, row))
        finally:
            conn.close()

    def get_drawdown_history(
        self,
        run_id: str,
        snapshot_type: str | None = None,
        limit: int = 100,
    ) -> List[dict]:
        conn = self._connect()
        try:
            if snapshot_type:
                rows = conn.execute(
                    """
                    SELECT * FROM execution_drawdown
                    WHERE run_id = ? AND snapshot_type = ?
                    ORDER BY timestamp DESC
                    LIMIT ?
                    """,
                    [run_id, snapshot_type, limit],
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM execution_drawdown
                    WHERE run_id = ?
                    ORDER BY timestamp DESC
                    LIMIT ?
                    """,
                    [run_id, limit],
                ).fetchall()
            columns = [item[0] for item in conn.description]
            return [dict(zip(columns, row)) for row in rows]
        finally:
            conn.close()

    # ---- paper book (one row per processed session) ----------------------

    def load_paper_session(self, book_id: str, session: date | None = None) -> Optional[dict]:
        """Latest stored session of a book, or the given one: session, run_id, state, summary."""
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT session, run_id, state_json, summary_json
                FROM paper_book_session
                WHERE book_id = ? AND (? IS NULL OR session = ?)
                ORDER BY session DESC
                LIMIT 1
                """,
                [book_id, session, session],
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        return {
            "session": row[0],
            "run_id": row[1],
            "state": json.loads(row[2]),
            "summary": json.loads(row[3]),
        }

    def list_legacy_open_positions(self) -> List[dict]:
        """Open quantity per symbol from fills that belong to no book (the pre-core_v1 ledger)."""
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT
                    symbol_id,
                    exchange,
                    SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END) AS net_quantity,
                    arg_max(price, filled_at) AS last_price
                FROM execution_fill
                WHERE book_id IS NULL
                GROUP BY 1, 2
                HAVING SUM(CASE WHEN side = 'BUY' THEN quantity ELSE -quantity END) > 0
                ORDER BY symbol_id
                """
            ).fetchall()
        finally:
            conn.close()
        return [
            {"symbol_id": r[0], "exchange": r[1], "quantity": int(r[2]), "last_price": float(r[3])}
            for r in rows
        ]

    def save_paper_session(
        self,
        *,
        book_id: str,
        session: date,
        run_id: str,
        state: dict,
        summary: dict,
        orders: Iterable[OrderRecord],
        fills: Iterable[FillRecord],
        stops: Iterable[dict],
        closed_stop_keys: Iterable[str],
        drawdown: dict,
        cutover_orders: Iterable[OrderRecord] = (),
        cutover_fills: Iterable[FillRecord] = (),
    ) -> bool:
        """Write one session in a single transaction; the caller holds ``execution_batch_lock``.

        Returns False and writes nothing when the session is already stored. Cutover
        orders/fills close the legacy ledger (book_id stays NULL) and switch off every
        legacy stop; they are only passed on the book's first session.
        """
        conn = self._connect()
        try:
            conn.execute("BEGIN TRANSACTION")
            try:
                if conn.execute(
                    "SELECT 1 FROM paper_book_session WHERE book_id = ? AND session = ?",
                    [book_id, session],
                ).fetchone():
                    conn.execute("ROLLBACK")
                    return False
                now = datetime.now(timezone.utc)
                cutover_orders, cutover_fills = list(cutover_orders), list(cutover_fills)
                if cutover_orders or cutover_fills:
                    conn.execute(
                        "UPDATE execution_position_stop SET status = 'INACTIVE', updated_at = ? "
                        "WHERE status = 'ACTIVE'",
                        [now],
                    )
                for order in cutover_orders:
                    self._upsert_order_on_connection(conn, order)
                for fill in cutover_fills:
                    self._append_fill_on_connection(conn, fill)
                for order in orders:
                    self._upsert_order_on_connection(conn, order, book_id)
                for fill in fills:
                    self._append_fill_on_connection(conn, fill, book_id)
                for key in closed_stop_keys:
                    conn.execute(
                        "UPDATE execution_position_stop SET status = 'INACTIVE', updated_at = ? "
                        "WHERE position_key = ?",
                        [now, key],
                    )
                for stop in stops:
                    conn.execute(
                        """
                        INSERT INTO execution_position_stop (
                            position_key, symbol_id, exchange, quantity, entry_price,
                            stop_price, atr_multiplier, status, created_at, updated_at, metadata_json
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?, ?)
                        ON CONFLICT(position_key) DO UPDATE SET
                            quantity = excluded.quantity,
                            entry_price = excluded.entry_price,
                            stop_price = excluded.stop_price,
                            atr_multiplier = excluded.atr_multiplier,
                            status = 'ACTIVE',
                            updated_at = excluded.updated_at,
                            metadata_json = excluded.metadata_json
                        """,
                        [
                            stop["position_key"], stop["symbol_id"], stop["exchange"],
                            stop["quantity"], stop["entry_price"], stop["stop_price"],
                            stop["atr_multiplier"], now, now,
                            json.dumps(stop.get("metadata") or {}, sort_keys=True),
                        ],
                    )
                peak = drawdown["peak_value"]
                conn.execute(
                    """
                    INSERT INTO execution_drawdown (
                        run_id, timestamp, snapshot_type, portfolio_value, peak_value,
                        drawdown_pct, portfolio_heat, metadata_json
                    )
                    VALUES (?, ?, 'eod', ?, ?, ?, ?, ?)
                    """,
                    [
                        run_id, now, drawdown["portfolio_value"], peak,
                        (drawdown["portfolio_value"] / peak - 1.0) * 100.0 if peak > 0 else 0.0,
                        drawdown["portfolio_heat"],
                        json.dumps({"book_id": book_id, "session": session.isoformat()}),
                    ],
                )
                conn.execute(
                    "INSERT INTO paper_book_session VALUES (?, ?, ?, ?, ?, ?)",
                    [book_id, session, run_id, json.dumps(state), json.dumps(summary, default=str), now],
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()
        return True

    @staticmethod
    def _order_from_row(row: dict) -> OrderRecord:
        return OrderRecord(
            order_id=row["order_id"],
            broker=row["broker"],
            symbol_id=row["symbol_id"],
            quantity=int(row["quantity"]),
            side=row["side"],
            exchange=row["exchange"],
            order_type=row["order_type"],
            product_type=row["product_type"],
            validity=row["validity"],
            status=row["status"],
            submitted_at=_coerce_dt(row["submitted_at"]),
            updated_at=_coerce_dt(row["updated_at"]),
            correlation_id=row.get("correlation_id"),
            broker_order_id=row.get("broker_order_id"),
            limit_price=row.get("limit_price"),
            stop_price=row.get("stop_price"),
            requested_price=row.get("requested_price"),
            avg_fill_price=row.get("avg_fill_price"),
            filled_quantity=int(row.get("filled_quantity") or 0),
            metadata=_load_json(row.get("metadata_json")),
        )

    @staticmethod
    def _fill_from_row(row: dict) -> FillRecord:
        return FillRecord(
            fill_id=row["fill_id"],
            order_id=row["order_id"],
            broker=row["broker"],
            symbol_id=row["symbol_id"],
            quantity=int(row["quantity"]),
            price=float(row["price"]),
            filled_at=_coerce_dt(row["filled_at"]),
            side=row["side"],
            exchange=row["exchange"],
            broker_fill_id=row.get("broker_fill_id"),
            metadata=_load_json(row.get("metadata_json")),
        )

    @staticmethod
    def _trade_note_from_row(row: dict) -> dict:
        created_at = row.get("created_at")
        updated_at = row.get("updated_at")
        return {
            "trade_ref": row.get("trade_ref"),
            "symbol_id": row.get("symbol_id"),
            "exchange": row.get("exchange"),
            "thesis": row.get("thesis") or "",
            "setup_note": row.get("setup_note") or "",
            "exit_note": row.get("exit_note") or "",
            "lesson_learned": row.get("lesson_learned") or "",
            "tags": row.get("tags") or "",
            "created_at": _coerce_dt(created_at).isoformat() if created_at is not None else None,
            "updated_at": _coerce_dt(updated_at).isoformat() if updated_at is not None else None,
            "metadata": _load_json(row.get("metadata_json")),
        }


def _coerce_dt(value: datetime | str) -> datetime:
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value))
