"""``00_Today`` page, its Telegram form, and the never-delete workbook tidy-up.

Everything runs against a fake workbook and a fake Telegram reporter: no
network call is made and no real credential is read.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from ai_trading_system.analytics.registry import RegistryStore
from ai_trading_system.domains.publish.channels import today
from ai_trading_system.domains.publish.channels.google_sheets_manager import GoogleSheetsManager
from ai_trading_system.domains.publish.delivery_manager import PublisherDeliveryManager
from ai_trading_system.pipeline.contracts import StageArtifact, StageContext
from ai_trading_system.pipeline.stages.publish import PublishStage

KEPT = {"00_Today", "02_Watchlist_Current", "03_Portfolio", "04_Sector_Leadership", "05_Market_Breadth"}
USER_TABS = {
    "00_Daily_Review_Pilot": [["Symbol", "Operator note"], ["AAA", "my own note"]],
    "09_Final_Review_Pilot": [["Symbol", "Operator Decision"], ["BBB", "watch"]],
    "10_Breakout_Pattern_Review": [["Symbol", "Why"], ["CCC", "tight base"]],
}
OLD_TABS = [
    "00_Decision", "01_Daily_Report", "Diagnostics", "Model_Feedback", "Stage1 Current", "investigator",
    "99_Run_Log", "2026-12-18", "05_Market_Breadth", "02_Watchlist_Current",
]
PORTFOLIO_VALUES = [["Symbol", "Qty"], ["HDFC", "10"]]


class FakeWorksheet:
    def __init__(self, book, title, sheet_id, values=None):
        self.book, self.title, self.id = book, title, sheet_id
        self.hidden = False
        self.values = values or []
        self.writes = []
        self.row_count, self.col_count = 1000, 26

    @property
    def isSheetHidden(self):
        return self.hidden

    def update(self, values, range_name="A1", raw=False):
        self.writes.append((range_name, values))
        self.values = values

    def clear(self):
        self.writes.append(("clear", None))
        self.values = []

    def resize(self, rows=None, cols=None):
        self.row_count, self.col_count = rows or self.row_count, cols or self.col_count

    def append_rows(self, rows, **kwargs):
        self.values = self.values + [list(r) for r in rows]

    def get_all_values(self):
        return self.values

    def row_values(self, n):
        return list(self.values[n - 1]) if len(self.values) >= n else []


class FakeBook:
    """Stand-in for a gspread Spreadsheet."""

    title = "fake workbook"

    def __init__(self):
        self.sheets: list[FakeWorksheet] = []
        self.deleted: list[str] = []
        self.fail_hide = False
        self._next_id = 100

    def add(self, title, values=None, hidden=False):
        sheet = FakeWorksheet(self, title, self._next_id, values)
        sheet.hidden = hidden
        self._next_id += 1
        self.sheets.append(sheet)
        return sheet

    def worksheets(self):
        return list(self.sheets)

    def worksheet(self, title):
        return next(s for s in self.sheets if s.title == title)

    def add_worksheet(self, title, rows, cols):
        return self.add(title)

    def del_worksheet(self, sheet):
        self.deleted.append(sheet.title)
        self.sheets.remove(sheet)

    def fetch_sheet_metadata(self):
        return {"sheets": [{"properties": {"sheetId": s.id}, "charts": []} for s in self.sheets]}

    def batch_update(self, body):
        for request in body["requests"]:
            props = (request.get("updateSheetProperties") or {}).get("properties") or {}
            if "hidden" in props and self.fail_hide:
                raise RuntimeError("hide failed")
            sheet = next((s for s in self.sheets if s.id == props.get("sheetId")), None)
            if sheet is None:
                continue
            if "hidden" in props:
                sheet.hidden = props["hidden"]
            if "index" in props:
                self.sheets.remove(sheet)
                self.sheets.insert(props["index"], sheet)

    def titles(self):
        return [s.title for s in self.sheets]

    def visible(self):
        return {s.title for s in self.sheets if not s.hidden}


@pytest.fixture
def book(monkeypatch, tmp_path):
    """Fake workbook behind every GoogleSheetsManager; no credentials are loaded."""
    fake = FakeBook()
    for name in ("GOOGLE_SPREADSHEET_ID", "GOOGLE_CREDENTIALS_PATH", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GOOGLE_SPREADSHEET_ID", "fake-workbook")
    monkeypatch.setenv("DATA_ROOT", str(tmp_path / "data_root"))

    def fake_init(self, *args, **kwargs):
        self.spreadsheet = fake
        self.client = object()
        self.last_error = None
        self.max_retries = 0
        self.write_interval_seconds = 0.0
        self.requests_attempted = 0
        self.rows_written = 0
        self.quota_limited = False
        self.retry_recommended_after_seconds = None
        self.last_retryable_error = None

    monkeypatch.setattr(GoogleSheetsManager, "__init__", fake_init)
    monkeypatch.setattr(GoogleSheetsManager, "open_spreadsheet", lambda self, spreadsheet_id=None: fake)
    monkeypatch.setattr(
        "ai_trading_system.pipeline.daily_pipeline.run_portfolio_analysis", lambda: {"ok": True, "positions": 1}
    )
    return fake


class FakeTelegram:
    sent: list[str] = []

    def __init__(self, *args, **kwargs):
        self.last_error = None
        self.last_health_check = None

    def send_message(self, text, parse_mode="HTML"):
        FakeTelegram.sent.append(text)
        return True


@pytest.fixture
def telegram(monkeypatch):
    FakeTelegram.sent = []
    monkeypatch.setattr("ai_trading_system.domains.publish.channels.telegram.TelegramReporter", FakeTelegram)
    return FakeTelegram


def _book(**overrides):
    base = {
        "book_id": "paper", "session": "2026-12-19", "equity": 105000.0, "return_pct": 5.04,
        "market_return_pct": 3.11, "vs_market_pct": 1.93, "drawdown_pct": -2.26, "gross_exposure_pct": 31.2,
        "heat_pct": 3.46, "regime": "bull", "entries_allowed": True, "entries_blocked_reason": None,
        "positions": [
            {"symbol": "HOLD2", "exchange": "NSE", "sector": "Metals", "shares": 10, "entry_date": "2026-12-01",
             "entry_price": 100.0, "stop_price": 90.0, "last_price": 110.0, "pnl_pct": 10.0, "rank_position": 7,
             "bars_held": 12, "pending_sell_reason": None},
            {"symbol": "HOLD1", "exchange": "NSE", "sector": "IT", "shares": 5, "entry_date": "2026-12-02",
             "entry_price": 200.0, "stop_price": 180.0, "last_price": 210.0, "pnl_pct": 5.0, "rank_position": 2,
             "bars_held": 11, "pending_sell_reason": None},
            {"symbol": "EXIT1", "exchange": "NSE", "sector": "Banks", "shares": 8, "entry_date": "2026-11-20",
             "entry_price": 50.0, "stop_price": 45.0, "last_price": 44.0, "pnl_pct": -12.0, "rank_position": 60,
             "bars_held": 20, "pending_sell_reason": "close below 200-day average"},
        ],
        "pending_orders": [
            {"symbol": "EXIT1", "exchange": "NSE", "side": "SELL", "shares": 8, "reason": "close below 200-day average"},
            {"symbol": "N03", "exchange": "NSE", "side": "BUY", "shares": 12, "reason": "entry"},
        ],
    }
    return {**base, **overrides}


def _ranked(n=20):
    # Deliberately not in rank order, so the page has to sort.
    rows = [
        {"symbol_id": f"N{i:02d}", "exchange": "NSE", "rank_position": i, "close": 100.0 + i, "atr_pct": 2.0,
         "weekly_stage_label": "STAGE_2", "sector_name": "IT", "composite_score": 100 - i}
        for i in range(1, n + 1)
    ]
    return pd.DataFrame(rows[::-1])


def _page(**overrides):
    args = dict(
        run_date="2026-12-19", ranked=_ranked(), payload={"summary": {"data_trust_status": "trusted", "latest_trade_date": "2026-12-19"}},
        paper_book=_book(), sync_freshness={"strip": "OHLCV: 0d | Delivery: 0d"}, core_status="all 7 earlier core stages completed",
        last_research={"run_date": "2026-12-18", "run_id": "r-1218"}, atr_multiple=2.5,
    )
    args.update(overrides)
    return today.build_today_page(**args)


def _flat(grid):
    return [str(cell) for row in grid for cell in row]


# ---- page content ---------------------------------------------------------------------------


def test_twenty_names_give_fifteen_rows_in_rank_order():
    names = _page()["names"]
    assert [n[3] for n in names] == list(range(1, 16))
    assert names[0][0] == "N01"


def test_stop_level_uses_core_profile_multiple_not_a_literal():
    multiple = today.load_stop_atr_multiple()
    assert multiple is not None  # config/risk_profiles/core_v1.yaml
    row = _page(atr_multiple=multiple)["names"][0]
    assert row[5] == round(101.0 - multiple * 0.02 * 101.0, 2)
    assert _page(atr_multiple=None)["names"][0][5] == ""  # no profile, no invented stop


def test_pending_order_shown_against_name():
    names = {n[0]: n for n in _page()["names"]}
    assert names["N03"][6] == "Paper BUY 12 sh"
    assert names["N01"][6] == ""


def test_pending_sells_first_then_holds_by_rank():
    positions = _page()["positions"]
    assert [p[0] for p in positions] == ["EXIT1", "HOLD1", "HOLD2"]
    assert positions[0][9] == "Paper sell pending: close below 200-day average"
    assert positions[1][9] == "Hold"
    assert positions[1][1:9] == ["IT", 5, 200.0, 210.0, 5.0, 180.0, 2, 11]


def test_blocked_entries_show_reason():
    page = _page(paper_book=_book(entries_allowed=False, entries_blocked_reason="market regime is bearish"))
    assert ["New paper entries", "Blocked: market regime is bearish"] in page["book"]
    assert ["New paper entries", "Allowed"] in _page()["book"]


def test_missing_paper_book_still_builds_and_says_unavailable():
    page = _page(paper_book=None)
    grid, _ = today.build_today_grid(page)
    text = _flat(grid)
    assert today.NO_BOOK in text
    assert "Paper positions unavailable." in text
    assert page["names"] and page["names"][0][6] == ""  # names still come from rank


def test_health_section_and_numbers():
    page = _page()
    health = dict(page["health"])
    assert health["Data trust"] == "trusted"
    assert health["Last completed research run"] == "2026-12-18 (run r-1218)"
    assert dict(_page(last_research=None)["health"])["Last completed research run"] == "none yet"
    book = dict(page["book"])
    assert book["Equity"] == 105000 and book["Return %"] == 5.0 and book["Drawdown %"] == -2.3
    grid, marks = today.build_today_grid(page)
    assert "Sync Freshness" in _flat(grid)
    assert "PAPER" in grid[0][0]
    # one-decimal format on the % cells of the book (6 rows) and on P&L % (3 positions)
    assert len(marks["percent"]) == 6 + 3
    assert all(grid[r][c0] != "" for r, c0, _ in marks["percent"])


def test_registry_lookups_are_read_only_and_tolerate_absence():
    class Registry:
        def get_run(self, run_id):
            return {"metadata": {"expected_core_stages": ["ingest", "rank", "execute", "publish"]}}

        def latest_stage_status_map(self, run_id):
            return {"ingest": {"status": "completed"}, "rank": {"status": "completed"}, "execute": {"status": "failed"}}

        def session_runs(self, *, run_date, data_domain="operational", canary=False):
            return [{"run_id": "r9", "status": "completed", "core": "completed", "research": "completed"}] if run_date == "2026-12-17" else []

    assert today.core_status_so_far(Registry(), "r") == "not complete: execute"
    assert today.last_research_run(Registry(), "2026-12-19") == {"run_date": "2026-12-17", "run_id": "r9"}
    assert today.core_status_so_far(None, "r") == "unknown"
    assert today.last_research_run(None, "2026-12-19") is None


# ---- Telegram -------------------------------------------------------------------------------


def test_telegram_has_sections_top_five_and_escapes_text():
    page = _page(paper_book=_book(entries_allowed=False, entries_blocked_reason="a<b & c"))
    message = today.render_today_telegram(page)
    assert "Paper" in message
    assert "a&lt;b &amp; c" in message and "a<b" not in message
    assert "EXIT1" in message and "close below 200-day average" in message
    assert "5. N05" in message and "6. N06" not in message
    assert "trust trusted" in message and "none yet" not in message


def test_telegram_stays_under_message_limit_with_many_positions():
    many = [dict(_book()["positions"][1], symbol=f"P{i:03d}", rank_position=i) for i in range(150)]
    message = today.render_today_telegram(_page(paper_book=_book(positions=many, entries_blocked_reason="x" * 200)))
    assert len(message) < 3800
    assert "more on the 00_Today tab" in message


def test_telegram_without_paper_book():
    message = today.render_today_telegram(_page(paper_book=None))
    assert "Paper book" in message and "unavailable" in message and "Top 5 ranked names" in message


# ---- hiding ---------------------------------------------------------------------------------


def test_hide_worksheets_tolerates_missing_and_never_hides_last_visible(book):
    book.add("only_visible")
    book.add("already", hidden=True)
    manager = GoogleSheetsManager()
    result = manager.hide_worksheets(["only_visible", "already", "not_there"])
    assert result["hidden"] == [] and result["kept_visible"] == ["only_visible"]
    assert result["missing"] == ["not_there"]
    book.add("second")
    result = manager.hide_worksheets(["only_visible", "second"])
    assert result["hidden"] == ["only_visible"] and result["kept_visible"] == ["second"]
    assert book.deleted == []


def test_hide_failure_is_reported_not_raised(book):
    book.add("a")
    book.add("b")
    book.fail_hide = True
    result = GoogleSheetsManager().hide_worksheets(["a"])
    assert result["failed"] == ["a"] and result["hidden"] == []


def test_no_publish_path_deletes_worksheets():
    root = Path(today.__file__).resolve().parents[1]
    offenders = [str(p) for p in root.rglob("*.py") if "del_worksheet" in p.read_text() or "delete_worksheet" in p.read_text()]
    assert offenders == []


# ---- full publish against the fake workbook -------------------------------------------------


def _context(tmp_path, *, paper_book=None, params=None, name="r-today"):
    context = StageContext(
        project_root=tmp_path, db_path=tmp_path / "data" / "operational" / "ohlcv.duckdb", run_id=name,
        run_date="2026-12-19", stage_name="publish", attempt_number=1, registry=RegistryStore(tmp_path),
        params={"data_domain": "operational", "publish_quantstats": False, **(params or {})},
    )
    rank_dir = tmp_path / "data" / "pipeline_runs" / name / "rank" / "attempt_1"
    rank_dir.mkdir(parents=True, exist_ok=True)
    ranked = rank_dir / "ranked_signals.csv"
    _ranked().to_csv(ranked, index=False)
    payload = rank_dir / "dashboard_payload.json"
    payload.write_text(json.dumps({"summary": {"run_date": "2026-12-19", "data_trust_status": "trusted"}}), encoding="utf-8")
    watchlist = rank_dir / "watchlist_candidates.csv"
    pd.DataFrame([{"symbol_id": "N01", "score": 90.0}]).to_csv(watchlist, index=False)
    sectors = rank_dir / "sector_dashboard.csv"
    pd.DataFrame([{"Sector": "IT", "RS_rank": 1, "RS": 1.2, "Momentum": 0.3, "Quadrant": "Leading"}]).to_csv(sectors, index=False)
    context.artifacts = {
        "rank": {
            "ranked_signals": StageArtifact.from_file("ranked_signals", ranked, row_count=20, attempt_number=1),
            "dashboard_payload": StageArtifact.from_file("dashboard_payload", payload, attempt_number=1),
            "watchlist_candidates": StageArtifact.from_file("watchlist_candidates", watchlist, row_count=1, attempt_number=1),
            "sector_dashboard": StageArtifact.from_file("sector_dashboard", sectors, row_count=1, attempt_number=1),
        }
    }
    if paper_book is not None:
        execute_dir = tmp_path / "data" / "pipeline_runs" / name / "execute" / "attempt_1"
        execute_dir.mkdir(parents=True, exist_ok=True)
        path = execute_dir / "paper_book.json"
        path.write_text(json.dumps(paper_book), encoding="utf-8")
        context.artifacts["execute"] = {"paper_book": StageArtifact.from_file("paper_book", path, attempt_number=1)}
    return context


def _run(context):
    stage = PublishStage(delivery_manager=PublisherDeliveryManager(max_attempts=1, base_delay_seconds=0, sleep_fn=lambda _s: None))
    return stage.run(context)


def _seed_workbook(book):
    for title in OLD_TABS:
        book.add(title)
    for title, values in USER_TABS.items():
        book.add(title, values)
    portfolio = book.add("03_Portfolio", [list(r) for r in PORTFOLIO_VALUES])
    return portfolio


def test_normal_publish_leaves_exactly_five_tabs_plus_user_tabs(book, telegram, tmp_path):
    portfolio = _seed_workbook(book)
    before = set(book.titles())
    result = _run(_context(tmp_path, paper_book=_book()))

    statuses = {t["channel"]: t["status"] for t in result.metadata["targets"]}
    assert statuses["google_sheets_today"] == "delivered" and statuses["telegram_summary"] == "delivered"
    assert statuses["google_sheets_watchlist"] == "delivered" and statuses["google_sheets_dashboard"] == "delivered"
    assert book.visible() == KEPT | set(USER_TABS)
    assert before <= set(book.titles())  # nothing deleted
    assert book.deleted == []
    # 03_Portfolio belongs to the user's Zerodha read-back: never written or hidden.
    assert portfolio.writes == [] and portfolio.values == PORTFOLIO_VALUES and not portfolio.hidden
    for title, values in USER_TABS.items():
        sheet = book.worksheet(title)
        assert sheet.writes == [] and sheet.values == values and not sheet.hidden
    assert book.titles()[0] == "00_Today"
    today_text = _flat(book.worksheet("00_Today").values)
    assert "Paper sell pending: close below 200-day average" in today_text
    assert "N15" in today_text and "N16" not in today_text
    assert len(FakeTelegram.sent) == 1 and "Paper" in FakeTelegram.sent[0]


def test_publish_without_research_artifacts_or_paper_book(book, telegram, tmp_path):
    _seed_workbook(book)
    result = _run(_context(tmp_path, paper_book=None))
    assert all(t["status"] == "delivered" for t in result.metadata["targets"] if t["channel"] != "google_sheets_portfolio"), result.metadata["targets"]
    assert today.NO_BOOK in _flat(book.worksheet("00_Today").values)
    assert "unavailable" in FakeTelegram.sent[0]
    assert result.metadata["top_symbol"] is not None


def test_hide_failure_does_not_fail_publish(book, telegram, tmp_path):
    _seed_workbook(book)
    book.fail_hide = True
    result = _run(_context(tmp_path, paper_book=_book()))
    statuses = {t["channel"]: t["status"] for t in result.metadata["targets"]}
    assert statuses["google_sheets_dashboard"] == "delivered"
    assert "non_blocking_failures" not in result.metadata
    assert book.deleted == []


def test_weekly_pdf_works_without_research_artifacts(book, telegram, tmp_path):
    result = _run(_context(tmp_path, paper_book=_book(), params={"publish_weekly_pdf": True}))
    statuses = {t["channel"]: t["status"] for t in result.metadata["targets"]}
    assert statuses["weekly_pdf"] == "delivered", result.metadata["targets"]
