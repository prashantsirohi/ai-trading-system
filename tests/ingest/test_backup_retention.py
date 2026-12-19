import json
from types import SimpleNamespace

from ai_trading_system.domains.ingest.backup_retention import log_retention_dry_run, prune_backups


def _mk(root, name, size=10):
    path = root / name
    path.mkdir()
    (path / "f.bin").write_bytes(b"x" * size)
    return path


def _names(items):
    return sorted(e.name for e in items)


def test_per_family_keep_last_and_monthly(tmp_path):
    backups = tmp_path / "backups"
    backups.mkdir()
    bse = [f"bse-bhavcopy-2026{m}{d}T100000Z" for m, d in [("08", "01"), ("08", "02"), ("09", "01"), ("09", "02"),
                                                          ("09", "03"), ("09", "04"), ("10", "05")]]
    ob = ["symbol-onboarding-20260101T000000Z", "symbol-onboarding-20260102T000000Z"]
    for name in bse + ob:
        _mk(backups, name)
    result = prune_backups(backups, dry_run=True)
    # bse: newest 3 = 10/05, 09/04, 09/03; monthly adds 08/02 (newest in Aug)
    assert _names(result.pruned) == sorted(["bse-bhavcopy-20260801T100000Z", "bse-bhavcopy-20260901T100000Z",
                                            "bse-bhavcopy-20260902T100000Z"])
    assert "bse-bhavcopy-20260802T100000Z" in _names(result.kept)
    # onboarding family is independent: 2 items, both kept (no reports -> skipped, not pruned)
    assert not [e for e in result.pruned if e.family == "symbol-onboarding"]
    assert result.kept[0].size_bytes == 10


def test_unknown_names_symlinks_and_files_untouched(tmp_path):
    backups = tmp_path / "backups"
    backups.mkdir()
    for i in range(6):
        _mk(backups, f"bse-bhavcopy-2026010{i + 1}T000000Z")
    for name in ("bse-bhavcopy-notadate", "bse-bhavcopy-20269999T000000Z", "demerger-repair-X-20260101T000000Z",
                 "pre_migration_039_20260716_104025", "operational_valuation_backfill_20260527T121705Z"):
        _mk(backups, name)
    (backups / "bse-bhavcopy-20250101T000000Z").symlink_to(backups / "demerger-repair-X-20260101T000000Z")
    (backups / "bse-bhavcopy-20250102T000000Z").write_text("loose file")
    result = prune_backups(backups, dry_run=False)
    assert _names(result.pruned) == [f"bse-bhavcopy-2026010{i}T000000Z" for i in (1, 2, 3)]
    left = {p.name for p in backups.iterdir()}
    assert {"bse-bhavcopy-notadate", "bse-bhavcopy-20269999T000000Z", "demerger-repair-X-20260101T000000Z",
            "pre_migration_039_20260716_104025", "operational_valuation_backfill_20260527T121705Z",
            "bse-bhavcopy-20250101T000000Z", "bse-bhavcopy-20250102T000000Z"} <= left
    assert (backups / "bse-bhavcopy-20250101T000000Z").is_symlink()


def test_dry_run_deletes_nothing_and_real_run_deletes_exactly_listed(tmp_path):
    backups = tmp_path / "backups"
    backups.mkdir()
    for i in range(5):
        _mk(backups, f"bse-bhavcopy-2026010{i + 1}T000000Z")
    before = {p.name for p in backups.iterdir()}
    dry = prune_backups(backups)
    assert {p.name for p in backups.iterdir()} == before
    real = prune_backups(backups, dry_run=False)
    assert _names(real.pruned) == _names(dry.pruned) == ["bse-bhavcopy-20260101T000000Z", "bse-bhavcopy-20260102T000000Z"]
    assert {p.name for p in backups.iterdir()} == before - set(_names(real.pruned))


def test_unfinished_or_unreadable_jobs_keep_backups(tmp_path):
    data = tmp_path / "data"
    backups = data / "backups"
    backups.mkdir(parents=True)
    reports = tmp_path / "reports"
    (reports / "symbol_onboarding").mkdir(parents=True)
    refresh = data / "stage_store" / "universe_refresh"
    names = [f"symbol-onboarding-2026010{i}T000000Z" for i in range(1, 8)]
    for n in names:
        _mk(backups, n)
    # 01: finished (prunable); 02: running (no terminal status); 03: unreadable; 04: no report; 05-07 finished (newest 3)
    for n, status in ((names[0], "completed"), (names[1], "running"), (names[4], "completed"),
                      (names[5], "completed_with_gaps"), (names[6], "completed")):
        (reports / "symbol_onboarding" / f"{n}.json").write_text(json.dumps({"status": status}))
    (reports / "symbol_onboarding" / f"{names[2]}.json").write_text("{not json")
    ur = [f"universe-refresh-2026010{i}T000000-abcdef0{i}" for i in range(1, 6)]
    for n in ur:
        _mk(backups, n)
        (refresh / n).mkdir(parents=True)
    (refresh / ur[0] / "report.json").write_text(json.dumps({"status": "completed"}))
    (refresh / ur[1] / "report.json").write_text(json.dumps({"status": "completed"}))
    (refresh / ur[2] / "report.json").write_text(json.dumps({"status": "completed"}))
    (refresh / ur[3] / "report.json").write_text(json.dumps({"status": "completed"}))
    # ur[4] has no report.json (job still running)
    result = prune_backups(backups, dry_run=False, reports_dir=reports)
    assert _names(result.skipped) == sorted([names[1], names[2], names[3], ur[4]])
    assert _names(result.pruned) == sorted([names[0], ur[0]])
    for n in (names[1], names[2], names[3], ur[4]):
        assert (backups / n).exists()
    assert not (backups / names[0]).exists()


def test_log_hook_never_raises(tmp_path, caplog):
    log_retention_dry_run(SimpleNamespace(root_dir=tmp_path))  # no reports_dir attribute
    (tmp_path / "backups").write_text("x")
    log_retention_dry_run(SimpleNamespace(root_dir=tmp_path, reports_dir=None))
