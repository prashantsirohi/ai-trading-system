"""The opportunity stage exports only the current session of the convergence history."""
from __future__ import annotations

import csv
from types import SimpleNamespace

from ai_trading_system.pipeline.stages import opportunities as stage_module


def test_convergence_history_csvs_hold_only_the_current_session(tmp_path, monkeypatch):
    rows = {
        "opportunity_convergence_observations": (
            {"observation_id": "old", "session_date": "2026-11-26"},
            {"observation_id": "new", "session_date": "2026-11-27"},
        ),
        "opportunity_convergence_anchors": (
            {"anchor_id": "a-old", "observation_id": "old"},
            {"anchor_id": "a-new", "observation_id": "new"},
        ),
        "opportunity_convergence_horizons": (
            {"anchor_id": "a-old", "observation_id": "old", "horizon_sessions": 3},
            {"anchor_id": "a-new", "observation_id": "new", "horizon_sessions": 3},
        ),
        "current_candidate_state": ({"symbol_id": "AAA"}, {"symbol_id": "BBB"}),
    }
    result = SimpleNamespace(
        status="completed", dry_run=False, summary={"observed_session": "2026-11-27"}, artifact_rows=rows
    )

    class _Orchestrator:
        def __init__(self, _registry):
            pass

        def run(self, **_kwargs):
            return result

    monkeypatch.setattr(stage_module, "OpportunityShadowOrchestrator", _Orchestrator)
    monkeypatch.setattr(stage_module, "compute_policy_snapshot", lambda _p: SimpleNamespace(
        policy_snapshot_id="p", metadata=lambda: {}))
    monkeypatch.setattr(stage_module, "register_or_verify_policy_snapshots", lambda *a, **k: None)
    monkeypatch.setattr(stage_module, "append_policy_snapshot_event", lambda *a, **k: None)
    monkeypatch.setattr(
        "ai_trading_system.pipeline.stages.final_review.materialize_final_review",
        lambda _context: SimpleNamespace(artifacts=[], metadata={}),
    )
    out = tmp_path / "out"
    out.mkdir()
    ranked = SimpleNamespace(uri="ranked.csv")
    context = SimpleNamespace(
        params={"opportunity_registry_mode": "shadow"}, registry=None, performance=None,
        run_id="run-1", run_date="2026-11-27", attempt_number=1, db_path=tmp_path / "ohlcv.duckdb",
        artifact_for=lambda stage, name: ranked if (stage, name) == ("rank", "ranked_signals") else None,
        output_dir=lambda: out, write_json=lambda name, payload: _write(out / name),
        report_task=lambda **_: None,
    )

    def _write(path):
        path.write_text("{}")
        return path

    stage_module.OpportunityStage().run(context)

    def read(name):
        with (out / f"{name}.csv").open() as handle:
            return list(csv.DictReader(handle))

    assert [r["observation_id"] for r in read("opportunity_convergence_observations")] == ["new"]
    assert [r["anchor_id"] for r in read("opportunity_convergence_anchors")] == ["a-new"]
    assert [r["anchor_id"] for r in read("opportunity_convergence_horizons")] == ["a-new"]
    assert len(read("current_candidate_state")) == 2  # non-history artifacts are untouched
