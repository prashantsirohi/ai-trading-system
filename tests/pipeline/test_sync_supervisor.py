from __future__ import annotations

import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pytest

from ai_trading_system.domains.fundamentals.screener_client import ScreenerRateLimitError
from ai_trading_system.pipeline import sync_supervisor


def _make_repo(tmp_path: Path) -> tuple[Path, Path]:
    repo = tmp_path / "repo"
    (repo / "src" / "ai_trading_system").mkdir(parents=True)
    (repo / "pyproject.toml").write_text("[project]\nname='ai-trading-system'\n", encoding="utf-8")
    data_root = tmp_path / "data"
    data_root.mkdir(parents=True)
    (data_root / "fundamentals" / "cache").mkdir(parents=True)
    (data_root / "stage_store" / "universe_refresh").mkdir(parents=True)
    return repo, data_root


def _seed_run(
    repo: Path, data_root: Path, run_id: str, *, core: str, research: str | None,
    status: str = "completed", session: str = "2026-11-27",
) -> None:
    """Register a run whose core/research stage records have the given latest status."""
    from ai_trading_system.pipeline.registry import RegistryStore

    registry = RegistryStore(repo, db_path=data_root / "control_plane.duckdb")
    registry.create_run(
        run_id, "daily_pipeline", session, status=status,
        metadata={
            "expected_core_stages": ["execute", "publish"],
            "expected_research_stages": ["insight"],
            "params": {},
        },
    )
    for names, state in ((["execute", "publish"], core), (["insight"], research)):
        for name in names if state else []:
            stage_run = registry.start_stage(run_id, name, 1)
            if state != "running":
                registry.finish_stage(stage_run, status=state)


def _create_master_db(path: Path) -> None:
    with sqlite3.connect(path) as conn:
        conn.execute(
            "CREATE TABLE symbols (symbol_id TEXT, nse_symbol TEXT, bse_symbol TEXT, isin TEXT, exchange TEXT)"
        )
        conn.executemany(
            "INSERT INTO symbols VALUES (?, ?, ?, ?, ?)",
            [
                ("RELIANCE", "RELIANCE", "RELIANCE", "INE002A01018", "NSE"),
                ("VIPULORG", None, "VIPULORG", "INE864B01010", "BSE"),
                ("TCS", "TCS", "TCS", "INE467B01029", "NSE"),
            ],
        )
        conn.execute("CREATE TABLE nse_holidays (date TEXT)")
        conn.execute("INSERT INTO nse_holidays VALUES ('2026-01-26')")


def _create_market_intel_db(path: Path, *, heartbeat_at: datetime | None, events: list[tuple]) -> None:
    with duckdb.connect(str(path)) as conn:
        conn.execute(
            """
            CREATE TABLE scheduler_state (
                id INTEGER PRIMARY KEY,
                last_heartbeat TIMESTAMP,
                last_cycle_at TIMESTAMP,
                error_count INTEGER DEFAULT 0
            )
            """
        )
        if heartbeat_at is not None:
            conn.execute(
                "INSERT INTO scheduler_state VALUES (1, ?, ?, 0)",
                [heartbeat_at.replace(tzinfo=None), heartbeat_at.replace(tzinfo=None)],
            )
        conn.execute(
            """
            CREATE TABLE raw_event (
                raw_event_id INTEGER PRIMARY KEY,
                symbol VARCHAR,
                isin VARCHAR,
                source VARCHAR,
                published_at TIMESTAMP,
                event_date TIMESTAMP,
                ingested_at TIMESTAMP
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE resolved_event (
                resolved_event_id INTEGER PRIMARY KEY,
                raw_event_id INTEGER,
                primary_category VARCHAR
            )
            """
        )
        for idx, (symbol, isin, source, category, ts) in enumerate(events, start=1):
            naive = ts.replace(tzinfo=None)
            conn.execute(
                "INSERT INTO raw_event VALUES (?, ?, ?, ?, ?, ?, ?)",
                [idx, symbol, isin, source, naive, naive, naive],
            )
            conn.execute(
                "INSERT INTO resolved_event VALUES (?, ?, ?)",
                [idx, idx, category],
            )


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2026, 1, 9), False),
        (date(2026, 1, 10), True),
        (date(2026, 2, 20), True),
        (date(2026, 2, 21), False),
        (date(2026, 4, 10), True),
        (date(2026, 6, 15), True),
        (date(2026, 6, 16), False),
        (date(2026, 7, 10), True),
        (date(2026, 8, 20), True),
        (date(2026, 10, 10), True),
        (date(2026, 11, 20), True),
        (date(2026, 11, 27), False),
    ],
)
def test_is_earnings_window_boundaries(day: date, expected: bool) -> None:
    assert sync_supervisor.is_earnings_window(day) is expected


def test_should_run_window_sweep_cadence() -> None:
    assert sync_supervisor.should_run_window_sweep(date(2026, 5, 1), datetime(2026, 4, 30, tzinfo=timezone.utc)) == (
        True,
        "earnings_window",
    )
    assert sync_supervisor.should_run_window_sweep(date(2026, 9, 7), None) == (True, "weekly_initial")
    assert sync_supervisor.should_run_window_sweep(
        date(2026, 9, 10), datetime(2026, 9, 3, tzinfo=timezone.utc)
    ) == (True, "weekly_due")
    # Monday (weekday=0), 6 days since last batch -> weekly scheduled day
    assert sync_supervisor.should_run_window_sweep(
        date(2026, 9, 7), datetime(2026, 9, 1, tzinfo=timezone.utc)
    ) == (True, "weekly_scheduled_day")
    # Wednesday outside earnings window, synced 2 days ago -> skip
    assert sync_supervisor.should_run_window_sweep(
        date(2026, 9, 9), datetime(2026, 9, 7, tzinfo=timezone.utc)
    ) == (False, "outside_earnings_window_not_due")


def test_find_filing_triggered_symbols_resolves_nse_bse_and_isin(tmp_path: Path) -> None:
    master_db = tmp_path / "masterdata.db"
    mi_db = tmp_path / "market_intel.duckdb"
    _create_master_db(master_db)
    target = date(2026, 11, 27)
    _create_market_intel_db(
        mi_db,
        heartbeat_at=datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc),
        events=[
            ("RELIANCE", "INE002A01018", "nse_api", "results", datetime(2026, 11, 27, 11, 0)),
            ("530627", "INE864B01010", "bse_corp", "results", datetime(2026, 11, 27, 10, 0)),
            ("TCS", "INE467B01029", "nse_rss", "major_order_win", datetime(2026, 11, 27, 9, 0)),
            ("RELIANCE", "INE002A01018", "nse_api", "results", datetime(2026, 11, 20, 9, 0)),
        ],
    )

    res = sync_supervisor.find_filing_triggered_symbols(
        market_intel_db_path=mi_db,
        master_db_path=master_db,
        target_date=target,
        lookback_days=1,
    )
    assert res["status"] == "ok"
    assert res["symbols"] == ["RELIANCE", "VIPULORG"]

    missing = sync_supervisor.find_filing_triggered_symbols(
        market_intel_db_path=tmp_path / "missing.duckdb",
        master_db_path=master_db,
        target_date=target,
    )
    assert missing["status"] == "missing"
    assert missing["symbols"] == []


def test_preflight_checks_telegram_alert_and_secret_redaction(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    monkeypatch.setenv("DHAN_CLIENT_ID", "100001")
    monkeypatch.setenv("SCREENER_USERNAME", "user@example.com")
    monkeypatch.setenv("SCREENER_PASSWORD", "super-secret-password-999")
    monkeypatch.setenv("GOOGLE_SPREADSHEET_ID", "sheet-123")
    token_path = tmp_path / "token.json"
    token_path.write_text('{"refresh_token": "r"}', encoding="utf-8")
    monkeypatch.setenv("GOOGLE_TOKEN_PATH", str(token_path))

    auth_state = data_root / "fundamentals" / "cache" / "screener_auth_state.json"
    auth_state.write_text(
        json.dumps(
            {
                "cookies": [
                    {
                        "name": "sessionid",
                        "value": "secret-cookie-value-xyz",
                        "domain": ".screener.in",
                        "expires": time.time() + 3600 if "time" in globals() else 9999999999.0,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    class FakeCreds:
        valid = False
        refresh_token = "rt"

        def refresh(self, _req):
            self.valid = True

        def to_json(self):
            return '{"token": "refreshed-oauth-token"}'

    class FakeResp:
        status_code = 302

    mi_db = data_root / "market_intel.duckdb"
    _create_market_intel_db(mi_db, heartbeat_at=None, events=[])

    report = sync_supervisor.run_preflight_checks(
        project_root=repo,
        local_publish=False,
        verify_live_auth=True,
        market_intel_db_path=mi_db,
        http_get=lambda *_a, **_kw: FakeResp(),
        sheets_credentials_loader=lambda _p, _s: FakeCreds(),
        sheets_request_factory=lambda: object(),
    )

    assert report["status"] == "action_required"
    assert "dhan_auth" not in report["checks"]
    assert report["checks"]["screener_auth"]["status"] == "needs_relogin"
    assert report["checks"]["google_sheets_auth"]["status"] == "ok"
    assert report["checks"]["market_intel_freshness"]["status"] == "down"

    sent_messages: list[str] = []

    class FakeTelegram:
        def send_message(self, text: str, parse_mode: str = "HTML") -> bool:
            sent_messages.append(text)
            return True

    alert_res = sync_supervisor.send_preflight_telegram_alert(report, telegram_factory=FakeTelegram)
    assert alert_res["sent"] is True
    assert len(sent_messages) == 1
    assert "dhan_auth" not in sent_messages[0]
    assert "market_intel_freshness" in sent_messages[0]
    # Secrets must never appear in report or Telegram alert.
    serialized = json.dumps(report) + sent_messages[0]
    assert "super-secret-password-999" not in serialized
    assert "secret-cookie-value-xyz" not in serialized
    assert "refreshed-oauth-token" not in serialized


def test_due_universe_maintenance_retries_and_degrades_gracefully(tmp_path: Path) -> None:
    repo, _ = _make_repo(tmp_path)

    # Not due -> no apply call
    called = []
    res_skip = sync_supervisor.run_due_universe_maintenance(
        project_root=repo,
        today=date(2026, 11, 27),
        decision_session="2026-11-27",
        status_fn=lambda **_kw: {"status": "not_due", "last_success": "2026-11-15", "reasons": []},
        refresh_fn=lambda **kw: called.append(kw) or {},
    )
    assert res_skip["status"] == "not_due"
    assert called == []

    # Transient rate limit retries boundedly and degrades gracefully without raising
    attempts = []

    def always_throttled(**_kw):
        attempts.append(1)
        raise ScreenerRateLimitError(429, "https://www.screener.in/screens/3553765/", retry_after=0.0)

    res_deg = sync_supervisor.run_due_universe_maintenance(
        project_root=repo,
        today=date(2026, 11, 27),
        decision_session="2026-11-27",
        max_attempts=2,
        retry_backoff_sec=0.0,
        status_fn=lambda **_kw: {"status": "maintenance_required", "last_success": None, "reasons": ["cadence_due"]},
        refresh_fn=always_throttled,
    )
    assert len(attempts) == 2
    assert res_deg["status"] == "degraded_throttled"
    assert res_deg["proceeding_with_existing_universe"] is True


def test_cadence_fundamentals_sync_priority_sweep_and_single_pass_refresh(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    master_db = data_root / "masterdata.db"
    mi_db = data_root / "market_intel.duckdb"
    screener_db = data_root / "fundamentals" / "screener_financials.db"
    _create_master_db(master_db)
    _create_market_intel_db(
        mi_db,
        heartbeat_at=datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc),
        events=[("RELIANCE", "INE002A01018", "nse_api", "results", datetime(2026, 11, 10, 11, 0))],
    )
    with sqlite3.connect(screener_db) as conn:
        conn.execute("CREATE TABLE screener_financials (symbol TEXT)")
        conn.execute("INSERT INTO screener_financials VALUES ('RELIANCE')")

    sync_calls: list[dict] = []

    def fake_sync(**kwargs):
        sync_calls.append(kwargs)
        return {"sync_batch_id": f"b-{len(sync_calls)}", "total": 1, "succeeded": 1, "skipped": 0, "failed": 0}

    csv_calls: list[Path] = []
    duckdb_calls: list[dict] = []

    res = sync_supervisor.run_cadence_fundamentals_sync(
        project_root=repo,
        today=date(2026, 11, 10),  # inside Oct 10 - Nov 20 earnings window
        market_intel_db_path=mi_db,
        screener_db_path=screener_db,
        master_db_path=master_db,
        fundamentals_duckdb_path=data_root / "fundamentals.duckdb",
        ohlcv_db_path=data_root / "ohlcv.duckdb",
        sweep_limit=75,
        throttle_sec=0.0,
        sync_runner=fake_sync,
        readmodel_refresher=lambda *, db_path: csv_calls.append(Path(db_path)),
        insight_refresher=lambda **kw: duckdb_calls.append(kw) or {"screener_rows_mirrored": 10},
    )

    assert res["status"] == "completed"
    assert len(sync_calls) == 2
    # Phase 1: filing-triggered priority (cooldown=0)
    assert sync_calls[0]["symbols"] == ["RELIANCE"]
    assert sync_calls[0]["missing_results_retry_cooldown_hours"] == 0.0
    assert sync_calls[0]["refresh_readmodels"] is False
    assert sync_calls[0]["refresh_insight_readmodels"] is False
    # Phase 2: earnings window sweep (cooldown=72h, limit=75)
    assert sync_calls[1].get("symbols") is None
    assert sync_calls[1]["missing_results_retry_cooldown_hours"] == 72.0
    assert sync_calls[1]["limit"] == 75
    assert sync_calls[1]["refresh_readmodels"] is False
    assert sync_calls[1]["refresh_insight_readmodels"] is False
    # Phase 3: single-pass CSV + DuckDB refresh
    assert csv_calls == [screener_db]
    assert len(duckdb_calls) == 1


def test_run_sync_supervisor_writes_receipts_and_honors_dry_run(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    _create_master_db(data_root / "masterdata.db")
    _create_market_intel_db(
        data_root / "market_intel.duckdb",
        heartbeat_at=datetime.now(timezone.utc),
        events=[],
    )
    (data_root / "stage_store" / "universe_refresh" / "state.json").write_text(
        json.dumps({"pending": {}, "last_success": "2026-11-27"}), encoding="utf-8"
    )
    monkeypatch.setattr(sync_supervisor, "_latest_completed_sync_batch_at", lambda _p: datetime.now(timezone.utc))

    dry_receipt = sync_supervisor.run_sync_supervisor(
        project_root=repo,
        decision_session="2026-11-27",
        today=date(2026, 11, 27),
        dry_run=True,
        local_publish=True,
        verify_live_auth=False,
    )
    assert dry_receipt["dry_run"] is True
    assert not (data_root / "stage_store" / "sync_supervisor" / "latest_status.json").exists()

    apply_receipt = sync_supervisor.run_sync_supervisor(
        project_root=repo,
        decision_session="2026-11-27",
        today=date(2026, 11, 27),
        dry_run=False,
        local_publish=True,
        verify_live_auth=False,
    )
    latest = data_root / "stage_store" / "sync_supervisor" / "latest_status.json"
    assert latest.exists()
    assert apply_receipt["receipt_path"] == str(latest)
    assert len(list((data_root / "stage_store" / "sync_supervisor" / "runs").glob("*.json"))) == 1


def test_resolve_catchup_eligible_session_across_times_and_holidays(tmp_path: Path) -> None:
    master_db = tmp_path / "masterdata.db"
    _create_master_db(master_db)
    with sqlite3.connect(master_db) as conn:
        # 2026-11-27 is Friday; 2026-11-26 is Thursday
        conn.execute("INSERT INTO nse_holidays VALUES ('2026-11-26')")

    ist = sync_supervisor.IST
    # 1) Pre-close Friday 14:00 -> Thursday was a holiday -> Wednesday Nov 25
    assert (
        sync_supervisor.resolve_catchup_eligible_session(
            master_db_path=master_db,
            now=datetime(2026, 11, 27, 14, 0, tzinfo=ist),
        )
        == date(2026, 11, 25)
    )
    # 2) Post-close Friday 16:00 (before 18:15 bhavcopy readiness) -> still prior session Nov 25
    assert (
        sync_supervisor.resolve_catchup_eligible_session(
            master_db_path=master_db,
            now=datetime(2026, 11, 27, 16, 0, tzinfo=ist),
        )
        == date(2026, 11, 25)
    )
    # 3) Post-18:15 Friday 19:00 -> Friday Nov 27 is eligible
    assert (
        sync_supervisor.resolve_catchup_eligible_session(
            master_db_path=master_db,
            now=datetime(2026, 11, 27, 19, 0, tzinfo=ist),
        )
        == date(2026, 11, 27)
    )
    # 4) Saturday morning 09:30 after missed Friday -> Friday Nov 27 is eligible
    assert (
        sync_supervisor.resolve_catchup_eligible_session(
            master_db_path=master_db,
            now=datetime(2026, 11, 28, 9, 30, tzinfo=ist),
        )
        == date(2026, 11, 27)
    )


def test_wait_for_runtime_readiness_polls_and_times_out(monkeypatch, tmp_path: Path) -> None:
    repo, _ = _make_repo(tmp_path)
    missing_root = tmp_path / "unmounted_drive"
    monkeypatch.setenv("DATA_ROOT", str(missing_root))

    sleeps: list[float] = []

    def mount_on_second_sleep(sec: float) -> None:
        sleeps.append(sec)
        missing_root.mkdir(parents=True, exist_ok=True)

    res_ok = sync_supervisor.wait_for_runtime_readiness(
        project_root=repo,
        wait_seconds=10.0,
        poll_interval_sec=1.0,
        sleep_fn=mount_on_second_sleep,
        resolver_fn=lambda *_a: [("ok",)],
    )
    assert res_ok == {"ready": True, "attempts": 2}
    assert len(sleeps) == 1

    # Network failure times out cleanly without raising
    def always_offline(*_a):
        raise OSError("network down")

    res_offline = sync_supervisor.wait_for_runtime_readiness(
        project_root=repo,
        wait_seconds=0.0,
        poll_interval_sec=0.1,
        sleep_fn=lambda _s: None,
        resolver_fn=always_offline,
    )
    assert res_offline["ready"] is False
    assert res_offline["reason"] == "network_unavailable"


def test_evaluate_catchup_decision_and_outcome_tracking(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    _create_master_db(data_root / "masterdata.db")
    ist = sync_supervisor.IST
    friday_evening = datetime(2026, 11, 27, 20, 0, tzinfo=ist)

    # 1) No runs yet -> catchup_due
    d1 = sync_supervisor.evaluate_catchup_decision(project_root=repo, now=friday_evening)
    assert d1["should_run"] is True
    assert d1["eligible_session"] == "2026-11-27"

    # 2) Record failure -> within retry_cooldown -> skips
    state_path = data_root / "stage_store" / "sync_supervisor" / "catchup_state.json"
    sync_supervisor.record_catchup_outcome(
        state_path,
        session="2026-11-27",
        succeeded=False,
        exit_code=1,
        now=friday_evening,
    )
    d2 = sync_supervisor.evaluate_catchup_decision(
        project_root=repo,
        now=friday_evening + timedelta(minutes=15),
        retry_cooldown_minutes=60.0,
    )
    assert d2["should_run"] is False
    assert d2["reason"] == "retry_cooldown"

    # 3) After cooldown, still due until max attempts reached
    d3 = sync_supervisor.evaluate_catchup_decision(
        project_root=repo,
        now=friday_evening + timedelta(minutes=90),
        retry_cooldown_minutes=60.0,
        max_attempts_per_session=3,
    )
    assert d3["should_run"] is True

    # 4) Completed in control_plane.duckdb -> already_completed
    _seed_run(repo, data_root, "shadow-1", core="completed", research="completed")

    d4 = sync_supervisor.evaluate_catchup_decision(project_root=repo, now=friday_evening)
    assert d4["should_run"] is False
    assert d4["reason"] == "already_completed"
    assert d4["completion_source"] == "control_plane_completed"


def test_catchup_cli_dry_run_exits_zero(monkeypatch, tmp_path: Path, capsys) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    _create_master_db(data_root / "masterdata.db")

    rc = sync_supervisor.main(
        [
            "--catchup",
            "--dry-run",
            "--project-root",
            str(repo),
            "--today",
            "2026-11-27",
            "--wait-seconds",
            "0",
            "--json",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "would_run"
    assert out["eligible_session"] == "2026-11-27"


def test_format_human_surfaces_universe_and_fundamentals_errors() -> None:
    rendered = sync_supervisor._format_human(
        {
            "status": "degraded",
            "decision_session": "2026-11-27",
            "dry_run": False,
            "preflight": {"checks": {}},
            "universe_maintenance": {
                "status": "degraded_error",
                "updated_symbols": [],
                "error": "ValueError: Refresh date precedes last successful refresh",
            },
            "fundamentals_sync": {
                "status": "degraded",
                "filing_priority": {},
                "window_sweep": {},
                "readmodels_refresh": {},
                "errors": ["window_sweep: RuntimeError: rate limited"],
            },
        }
    )
    assert "ValueError: Refresh date precedes last successful refresh" in rendered
    assert "window_sweep: RuntimeError: rate limited" in rendered


def test_supervisor_lock_blocks_overlapping_sync_only_and_skips_catchup(monkeypatch, tmp_path: Path, capsys) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    _create_master_db(data_root / "masterdata.db")
    lock_path = data_root / "stage_store" / "sync_supervisor" / "supervisor.lock"

    import fcntl

    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            rc_sync = sync_supervisor.main(
                ["--sync-only", "--project-root", str(repo), "--today", "2026-11-27"]
            )
            assert rc_sync == 1
            assert "already running" in capsys.readouterr().err

            rc_catchup = sync_supervisor.main(
                [
                    "--catchup",
                    "--project-root",
                    str(repo),
                    "--today",
                    "2026-11-27",
                    "--wait-seconds",
                    "0",
                ]
            )
            assert rc_catchup == 0
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def test_catchup_decision_covers_full_research_and_complete_with_separate_attempts(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    _create_master_db(data_root / "masterdata.db")
    evening = datetime(2026, 11, 27, 20, 0, tzinfo=sync_supervisor.IST)
    state_path = data_root / "stage_store" / "sync_supervisor" / "catchup_state.json"

    def decide(minutes: int = 0) -> dict:
        return sync_supervisor.evaluate_catchup_decision(
            project_root=repo, now=evening + timedelta(minutes=minutes),
            retry_cooldown_minutes=60.0, max_attempts_per_session=2,
        )

    # Core incomplete (failed publish) -> run everything.
    _seed_run(repo, data_root, "run-1", core="failed", research=None, status="completed_with_publish_errors")
    full = decide()
    assert (full["should_run"], full["mode"], full["run_id"]) == (True, "full", None)

    # Two core failures exhaust the core attempts.
    for _ in range(2):
        sync_supervisor.record_catchup_outcome(state_path, session="2026-11-27", succeeded=False, exit_code=1, now=evening)
    assert decide(90)["reason"] == "max_attempts_reached"

    # Core complete, research never started -> research only for that run id; the
    # exhausted core attempts do not block it.
    _seed_run(repo, data_root, "run-2", core="completed", research=None)
    research = decide(90)
    assert (research["should_run"], research["mode"], research["run_id"]) == (True, "research", "run-2")

    # Research failures use their own count and cooldown.
    sync_supervisor.record_catchup_outcome(
        state_path, session="2026-11-27", succeeded=False, exit_code=1, now=evening, phase="research"
    )
    state = json.loads(state_path.read_text())
    assert state["research_failed_attempts"]["2026-11-27"]["attempts"] == 1
    assert "2026-11-27" not in state["failed_attempts"]  # core finished; only research outstanding
    assert decide(30)["reason"] == "retry_cooldown"
    assert decide(30)["mode"] == "research"
    assert decide(90)["should_run"] is True
    sync_supervisor.record_catchup_outcome(
        state_path, session="2026-11-27", succeeded=False, exit_code=1, now=evening + timedelta(minutes=90), phase="research"
    )
    assert decide(200)["reason"] == "max_attempts_reached"

    # Core and research both complete -> skip.
    _seed_run(repo, data_root, "run-3", core="completed", research="completed", status="completed_with_dq_relaxations")
    done = decide(200)
    assert (done["should_run"], done["reason"]) == (False, "already_completed")


def test_catchup_state_file_from_before_the_split_still_loads(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    _create_master_db(data_root / "masterdata.db")
    state_path = data_root / "stage_store" / "sync_supervisor" / "catchup_state.json"
    state_path.parent.mkdir(parents=True)
    state_path.write_text(json.dumps({"completed_sessions": ["2026-11-27"], "failed_attempts": {}}))
    decision = sync_supervisor.evaluate_catchup_decision(
        project_root=repo, now=datetime(2026, 11, 27, 20, 0, tzinfo=sync_supervisor.IST)
    )
    assert decision["reason"] == "already_completed"
    updated = sync_supervisor.record_catchup_outcome(state_path, session="2026-11-26", succeeded=True, exit_code=0)
    assert updated["completed_sessions"] == ["2026-11-27", "2026-11-26"]


def test_catchup_dry_run_reports_mode_and_run_id(monkeypatch, tmp_path: Path, capsys) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    _create_master_db(data_root / "masterdata.db")
    _seed_run(repo, data_root, "run-core", core="completed", research=None)
    rc = sync_supervisor.main(
        ["--catchup", "--dry-run", "--project-root", str(repo), "--today", "2026-11-27", "--wait-seconds", "0", "--json"]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert (out["status"], out["mode"], out["run_id"]) == ("would_run", "research", "run-core")


def test_research_only_catchup_skips_sync_and_passes_stage_set(monkeypatch, tmp_path: Path) -> None:
    repo, data_root = _make_repo(tmp_path)
    (repo / "scripts").mkdir()
    (repo / "scripts" / "run_daily_shadow.sh").write_text("#!/bin/bash\n")
    monkeypatch.setattr(
        sync_supervisor, "run_sync_supervisor",
        lambda **_: pytest.fail("research-only catch-up must skip the pre-pipeline sync"),
    )
    seen: dict = {}

    def fake_run(cmd, cwd, env):
        seen.update(env=env)
        return type("Proc", (), {"returncode": 0})()

    monkeypatch.setattr(sync_supervisor.subprocess, "run", fake_run)
    args = sync_supervisor.build_parser().parse_args(["--project-root", str(repo), "--decision-session", "2026-11-27"])
    assert sync_supervisor._execute_supervisor_and_pipeline(args, [], research_run_id="run-core") == 0
    assert seen["env"]["STAGE_SET"] == "research"
    assert seen["env"]["RUN_ID"] == "run-core"
    assert seen["env"]["AUTO_SYNC"] == "0"


def test_session_outcome_records_research_failure_after_successful_core(monkeypatch, tmp_path: Path, capsys) -> None:
    repo, data_root = _make_repo(tmp_path)
    monkeypatch.setenv("DATA_ROOT", str(data_root))
    _seed_run(repo, data_root, "run-core", core="completed", research="failed")
    supervisor_dir = data_root / "stage_store" / "sync_supervisor"
    sync_supervisor._record_session_outcome(repo, supervisor_dir, "2026-11-27", 0, None)
    state = json.loads((supervisor_dir / "catchup_state.json").read_text())
    assert state["completed_sessions"] == []
    assert state["research_failed_attempts"]["2026-11-27"]["attempts"] == 1
    assert "research failed" in capsys.readouterr().out
    # Research-only retry that now succeeds completes the session.
    _seed_run(repo, data_root, "run-ok", core="completed", research="completed", session="2026-11-28")
    sync_supervisor._record_session_outcome(repo, supervisor_dir, "2026-11-28", 0, "run-ok")
    state = json.loads((supervisor_dir / "catchup_state.json").read_text())
    assert state["completed_sessions"] == ["2026-11-28"]
