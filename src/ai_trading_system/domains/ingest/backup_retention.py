"""Retention for the ingest writers' pre-mutation backups under ``$DATA_ROOT/backups``.

Only bse-bhavcopy-*, universe-refresh-* and symbol-onboarding-* directories with a valid
timestamp in the name are ever considered; everything else is left alone. Per family the
newest ``keep_last`` plus the newest backup of each calendar month are kept. A backup is
skipped (kept) unless a readable job report proves its job finished.

CLI (dry run only, never deletes): ``python -m ai_trading_system.domains.ingest.backup_retention``
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

LOGGER = logging.getLogger(__name__)
FAMILIES = {
    "bse-bhavcopy": re.compile(r"^bse-bhavcopy-(\d{8}T\d{6})Z$"),
    "universe-refresh": re.compile(r"^universe-refresh-(\d{8}T\d{6})-[0-9a-f]{8}$"),
    "symbol-onboarding": re.compile(r"^symbol-onboarding-(\d{8}T\d{6})Z$"),
}
FINISHED_STATUSES = {"completed", "completed_with_gaps", "failed"}


@dataclass
class Entry:
    name: str
    family: str
    size_bytes: int
    reason: str = ""


@dataclass
class RetentionResult:
    dry_run: bool
    kept: list[Entry] = field(default_factory=list)
    pruned: list[Entry] = field(default_factory=list)  # would-prune when dry_run
    skipped: list[Entry] = field(default_factory=list)

    def summary(self) -> str:
        gb = lambda items: sum(e.size_bytes for e in items) / 1e9  # noqa: E731
        verb = "would_prune" if self.dry_run else "pruned"
        return (
            f"backup retention: kept={len(self.kept)} ({gb(self.kept):.2f} GB) "
            f"{verb}={len(self.pruned)} ({gb(self.pruned):.2f} GB) skipped={len(self.skipped)}"
        )


def _parse(name: str) -> tuple[str, datetime] | None:
    for family, pattern in FAMILIES.items():
        match = pattern.match(name)
        if match:
            try:
                return family, datetime.strptime(match.group(1), "%Y%m%dT%H%M%S")
            except ValueError:
                return None
    return None


def _size(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path, followlinks=False):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_size
            except OSError:
                pass
    return total


def _finished(report_path: Path) -> bool:
    try:
        return json.loads(report_path.read_text()).get("status") in FINISHED_STATUSES
    except Exception:  # noqa: BLE001 - unreadable checkpoint means keep the backup
        return False


def _finished_backups(backups_dir: Path, reports_dir: Path | None) -> set[str]:
    """Names of backups whose owning job has a readable, terminal report.

    Both writers name the backup after the job's run_id: universe refresh records it in
    stage_store/universe_refresh/<run_id>/report.json, onboarding in
    <reports_dir>/symbol_onboarding/<run_id>.json (``checkpoint.backup_dir`` agrees).
    """
    finished = set()
    refresh_dir = backups_dir.parent / "stage_store" / "universe_refresh"
    candidates = [(p.name, p / "report.json") for p in refresh_dir.glob("universe-refresh-*") if p.is_dir()]
    if reports_dir is not None:
        onboarding_dir = Path(reports_dir) / "symbol_onboarding"
        candidates += [(p.stem, p) for p in onboarding_dir.glob("symbol-onboarding-*.json")]
    for name, report in candidates:
        if _finished(report):
            finished.add(name)
    return finished


def prune_backups(
    backups_dir: Path,
    *,
    keep_last: int = 3,
    monthly: bool = True,
    dry_run: bool = True,
    reports_dir: Path | None = None,
) -> RetentionResult:
    backups_dir = Path(backups_dir)
    result = RetentionResult(dry_run=dry_run)
    if not backups_dir.is_dir():
        return result
    finished = _finished_backups(backups_dir, reports_dir)
    by_family: dict[str, list[tuple[datetime, Path]]] = {}
    for path in backups_dir.iterdir():
        parsed = _parse(path.name)
        if parsed is None or path.is_symlink() or not path.is_dir():
            continue
        family, stamp = parsed
        if family == "bse-bhavcopy" or path.name in finished:
            by_family.setdefault(family, []).append((stamp, path))
        else:
            result.skipped.append(Entry(path.name, family, _size(path), "no finished job report"))
    for family, items in by_family.items():
        items.sort(key=lambda item: (item[0], item[1].name), reverse=True)
        keep = {path for _stamp, path in items[:keep_last]}
        if monthly:
            seen: set[tuple[int, int]] = set()
            for stamp, path in items:  # newest first
                if (stamp.year, stamp.month) not in seen:
                    seen.add((stamp.year, stamp.month))
                    keep.add(path)
        for _stamp, path in sorted(items, key=lambda item: item[1].name):
            entry = Entry(path.name, family, _size(path))
            if path in keep:
                result.kept.append(entry)
            else:
                result.pruned.append(entry)
                if not dry_run:
                    shutil.rmtree(path)
    return result


def log_retention_dry_run(paths) -> None:
    """Writer hook: log what retention would do. Always dry-run; never raises."""
    try:
        result = prune_backups(Path(paths.root_dir) / "backups", dry_run=True, reports_dir=paths.reports_dir)
        LOGGER.info(result.summary())
    except Exception as exc:  # noqa: BLE001 - retention must never fail a job
        LOGGER.warning("backup retention dry run failed: %s", exc)


def main() -> None:
    from ai_trading_system.platform.db.paths import get_domain_paths

    parser = argparse.ArgumentParser(description="Dry-run list of backups retention would prune. Never deletes.")
    parser.add_argument("--backups-dir", type=Path)
    parser.add_argument("--reports-dir", type=Path)
    args = parser.parse_args()
    paths = get_domain_paths(project_root=Path(__file__).resolve().parents[4], data_domain="operational")
    result = prune_backups(
        args.backups_dir or paths.root_dir / "backups",
        dry_run=True,
        reports_dir=args.reports_dir or paths.reports_dir,
    )
    for label, items in (("KEEP", result.kept), ("WOULD_PRUNE", result.pruned), ("SKIP", result.skipped)):
        for e in sorted(items, key=lambda e: (e.family, e.name)):
            print(f"{label}\t{e.family}\t{e.name}\t{e.size_bytes / 1e9:.3f} GB\t{e.reason}")
    print(result.summary())


if __name__ == "__main__":
    main()
