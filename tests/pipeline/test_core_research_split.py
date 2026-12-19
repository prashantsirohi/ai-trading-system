"""Core finishes first and counts on its own; research runs afterwards in the same run id."""
from __future__ import annotations

from pathlib import Path

import pytest

from ai_trading_system.pipeline.contracts import StageResult
from ai_trading_system.pipeline.orchestrator import (
    CORE_STAGES,
    PIPELINE_ORDER,
    RESEARCH_STAGES,
    PipelineOrchestrator,
)

RUN_DATE = "2026-12-01"
CORE = ["execute", "publish"]  # core stages that need no DQ engine
RESEARCH = ["investigator", "insight"]
PARAMS = {"preflight": False, "local_publish": True}


class _Stage:
    def __init__(self, calls: list[str], name: str, *, error: BaseException | None = None):
        self.calls, self.name, self.error = calls, name, error

    def run(self, _context):
        self.calls.append(self.name)
        if self.error is not None:
            raise self.error
        return StageResult(metadata={"status": "completed"})


def _orchestrator(tmp_path: Path, monkeypatch, calls: list[str], **errors: BaseException):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path / "runtime"))
    stages = {name: _Stage(calls, name, error=errors.get(name)) for name in CORE + RESEARCH}
    return PipelineOrchestrator(tmp_path, allow_control_plane_migrations=True, stages=stages)


def _run(orchestrator, **kwargs):
    return orchestrator.run_pipeline(
        stage_names=CORE + RESEARCH, run_date=RUN_DATE, params=PARAMS, **kwargs
    )


def test_stage_sets_partition_pipeline_order() -> None:
    assert PIPELINE_ORDER == CORE_STAGES + RESEARCH_STAGES
    assert not set(CORE_STAGES) & set(RESEARCH_STAGES)
    assert CORE_STAGES[-2:] == ["execute", "publish"]


def test_all_run_records_expected_sets_and_completes(tmp_path, monkeypatch) -> None:
    calls: list[str] = []
    orchestrator = _orchestrator(tmp_path, monkeypatch, calls)
    result = _run(orchestrator)
    assert calls == CORE + RESEARCH
    assert result["status"] == "completed"
    metadata = result["run"]["metadata"]
    assert metadata["expected_core_stages"] == CORE
    assert metadata["expected_research_stages"] == RESEARCH
    assert metadata["research_status"]["status"] == "completed"
    assert orchestrator.registry.session_stage_status(result["run_id"]) == {
        "core": "completed",
        "research": "completed",
    }


def test_core_invocation_leaves_core_complete_and_research_never_started(tmp_path, monkeypatch) -> None:
    calls: list[str] = []
    orchestrator = _orchestrator(tmp_path, monkeypatch, calls)
    result = _run(orchestrator, stage_set="core")
    run_id = result["run_id"]
    assert calls == CORE
    assert result["status"] == "completed"
    assert orchestrator.registry.session_stage_status(run_id) == {"core": "completed", "research": "incomplete"}
    # A research that never started is found for resume.
    assert orchestrator.registry.find_latest_resumable_run(run_date=RUN_DATE) == run_id


def test_failing_research_stage_keeps_status_completed(tmp_path, monkeypatch) -> None:
    calls: list[str] = []
    orchestrator = _orchestrator(tmp_path, monkeypatch, calls, insight=RuntimeError("boom"))
    with pytest.raises(RuntimeError, match="boom"):
        _run(orchestrator)
    run_id = orchestrator.registry.session_runs(run_date=RUN_DATE)[0]["run_id"]
    run = orchestrator.registry.get_run(run_id)
    assert run["status"] == "completed"
    assert run["metadata"]["research_status"]["status"] == "failed"
    assert run["metadata"]["research_status"]["stage"] == "insight"
    assert "boom" in run["metadata"]["research_status"]["error"]
    assert orchestrator.registry.session_stage_status(run_id) == {"core": "completed", "research": "failed"}


def test_kill_between_core_and_research_leaves_core_completed(tmp_path, monkeypatch) -> None:
    calls: list[str] = []
    orchestrator = _orchestrator(tmp_path, monkeypatch, calls, investigator=KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt):
        _run(orchestrator)
    run_id = orchestrator.registry.session_runs(run_date=RUN_DATE)[0]["run_id"]
    assert orchestrator.registry.get_run(run_id)["status"] == "completed"
    assert orchestrator.registry.session_stage_status(run_id) == {"core": "completed", "research": "incomplete"}
    assert orchestrator.registry.find_latest_resumable_run(run_date=RUN_DATE) == run_id


def test_resume_runs_only_missing_research_stages(tmp_path, monkeypatch) -> None:
    calls: list[str] = []
    orchestrator = _orchestrator(tmp_path, monkeypatch, calls, insight=RuntimeError("boom"))
    with pytest.raises(RuntimeError):
        _run(orchestrator)
    run_id = orchestrator.registry.session_runs(run_date=RUN_DATE)[0]["run_id"]
    calls.clear()
    orchestrator.stages["insight"] = _Stage(calls, "insight")
    # Resume with a narrower explicit list must not shrink the expected sets.
    result = orchestrator.run_pipeline(
        run_id=run_id, stage_names=CORE + RESEARCH, stage_set="research", run_date=RUN_DATE, params=PARAMS
    )
    assert calls == ["insight"]
    assert result["status"] == "completed"
    metadata = orchestrator.registry.get_run(run_id)["metadata"]
    assert metadata["expected_core_stages"] == CORE
    assert metadata["expected_research_stages"] == RESEARCH
    assert metadata["research_status"]["status"] == "completed"
    assert orchestrator.registry.session_stage_status(run_id)["research"] == "completed"
    assert orchestrator.registry.find_latest_resumable_run(run_date=RUN_DATE) is None


def test_research_stage_set_requires_completed_core(tmp_path, monkeypatch) -> None:
    orchestrator = _orchestrator(tmp_path, monkeypatch, [])
    with pytest.raises(ValueError, match="core has not run"):
        _run(orchestrator, stage_set="research")


def test_disabled_optional_stages_are_not_missing(tmp_path, monkeypatch) -> None:
    orchestrator = _orchestrator(tmp_path, monkeypatch, [])
    names = orchestrator._normalize_stage_names(None)  # optional stages stay disabled
    assert "opportunities" not in names and "daily_review" not in names
    assert names.index("publish") < names.index("insight")
    assert names[: len(CORE_STAGES)] == CORE_STAGES
    # Expected research is built from the enabled list only, so a run that
    # completed every enabled stage is complete although opportunities never ran.
    result = _run(orchestrator)
    assert orchestrator.registry.session_stage_status(result["run_id"])["research"] == "completed"


def test_explicit_partial_stages_do_not_expect_research(tmp_path, monkeypatch) -> None:
    calls: list[str] = []
    orchestrator = _orchestrator(tmp_path, monkeypatch, calls)
    result = _run(orchestrator, partial_run=True)
    run_id = result["run_id"]
    assert orchestrator.registry.get_run(run_id)["metadata"]["expected_research_stages"] == []
    assert orchestrator.registry.session_stage_status(run_id)["research"] == "not_expected"
    assert orchestrator.registry.find_latest_resumable_run(run_date=RUN_DATE) is None


def test_publish_error_means_core_not_complete(tmp_path, monkeypatch) -> None:
    from ai_trading_system.pipeline.contracts import PublishStageError

    calls: list[str] = []
    orchestrator = _orchestrator(tmp_path, monkeypatch, calls, publish=PublishStageError("down"))
    result = _run(orchestrator)
    assert result["status"] == "completed_with_publish_errors"
    assert calls == ["execute", "publish"]  # research never started
    assert orchestrator.registry.session_stage_status(result["run_id"])["core"] == "failed"


def test_dq_relaxed_run_counts_as_core_complete(tmp_path, monkeypatch) -> None:
    calls: list[str] = []
    orchestrator = _orchestrator(tmp_path, monkeypatch, calls)
    monkeypatch.setattr(orchestrator, "_run_had_dq_relaxations", lambda _run_id: True)
    result = _run(orchestrator, stage_set="core")
    assert result["status"] == "completed_with_dq_relaxations"
    run_id = result["run_id"]
    assert orchestrator.registry.session_stage_status(run_id)["core"] == "completed"
    # Research running afterwards keeps the relaxed status.
    after = orchestrator.run_pipeline(
        run_id=run_id, stage_names=CORE + RESEARCH, stage_set="research", run_date=RUN_DATE, params=PARAMS
    )
    assert after["status"] == "completed_with_dq_relaxations"


@pytest.mark.parametrize(
    ("status", "expected_core", "expected_research"),
    [
        ("completed", "completed", "completed"),
        ("completed_with_dq_relaxations", "completed", "completed"),
        ("completed_with_opportunity_errors", "completed", "completed"),
        ("completed_with_publish_errors", "failed", "incomplete"),
        ("failed", "failed", "incomplete"),
        ("running", "incomplete", "incomplete"),
    ],
)
def test_runs_from_before_the_split_use_their_status(
    tmp_path, monkeypatch, status, expected_core, expected_research
) -> None:
    orchestrator = _orchestrator(tmp_path, monkeypatch, [])
    registry = orchestrator.registry
    registry.create_run("old-run", "daily_pipeline", RUN_DATE, status=status, metadata={"params": {}})
    assert registry.session_stage_status("old-run") == {"core": expected_core, "research": expected_research}
    if status == "completed":
        assert registry.find_latest_resumable_run(run_date=RUN_DATE) is None


def test_latest_attempt_wins_and_skipped_counts_as_completed(tmp_path, monkeypatch) -> None:
    orchestrator = _orchestrator(tmp_path, monkeypatch, [])
    registry = orchestrator.registry
    registry.create_run(
        "run-x", "daily_pipeline", RUN_DATE, status="completed",
        metadata={"expected_core_stages": ["rank"], "expected_research_stages": ["insight"], "params": {}},
    )
    first = registry.start_stage("run-x", "rank", 1)
    registry.finish_stage(first, status="failed")
    second = registry.start_stage("run-x", "rank", 2)
    registry.finish_stage(second, status="completed")
    skipped = registry.start_stage("run-x", "insight", 1)
    registry.finish_stage(skipped, status="skipped")
    assert registry.session_stage_status("run-x") == {"core": "completed", "research": "completed"}
