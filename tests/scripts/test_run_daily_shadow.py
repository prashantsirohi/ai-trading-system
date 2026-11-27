"""Exercise the shell wrapper without running a pipeline or opening live stores."""
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


@pytest.mark.parametrize('pipeline_rc', [0, 7])
def test_review_form_preserves_notes_and_pipeline_exit(tmp_path, pipeline_rc):
    scripts = tmp_path / 'scripts'
    scripts.mkdir()
    source = Path(__file__).resolve().parents[2] / 'scripts/run_daily_shadow.sh'
    shutil.copy2(source, scripts / source.name)
    interpreter = tmp_path / '.venv/bin/python'
    interpreter.parent.mkdir(parents=True)
    interpreter.write_text(
        f'#!{sys.executable}\n'
        'import os, sys\n'
        'if sys.argv[1:2] == ["-m"]:\n'
        '    if sys.argv[2].endswith("resolve_shadow_session"):\n'
        '        print(os.environ["RUN_DATE"])\n'
        '        sys.exit(int(os.environ.get("TEST_CALENDAR_RC", "0")))\n'
        '    if sys.argv[2].endswith("pipeline.orchestrator"):\n'
        '        assert os.environ["UNIVERSE_REFRESH_ENABLED"] == "0"\n'
        '        sys.exit(int(os.environ["TEST_PIPELINE_RC"]))\n'
        '    sys.exit(1)  # No session-gate verdict: still leave a review form.\n'
        'os.execv(sys.executable, [sys.executable, *sys.argv[1:]])\n'
    )
    interpreter.chmod(0o755)
    env = {**os.environ, 'RUN_ID': 'review-run-1', 'RUN_DATE': '2026-09-09',
           'TMPDIR': str(tmp_path), 'TEST_PIPELINE_RC': str(pipeline_rc)}

    def run():
        return subprocess.run(['bash', str(scripts / source.name)], env=env,
                              capture_output=True, text=True, timeout=20)

    first = run()
    assert first.returncode == pipeline_rc, first.stderr
    out = tmp_path / 'reports/research/shadow_sessions/2026-09-09'
    form, = out.glob('operator_review_*.md')
    assert 'Run ID: review-run-1' in form.read_text()
    assert 'Review status: NOT RECORDED' in form.read_text()
    assert '- Active review minutes (exclude interruptions):\n' in form.read_text()
    assert str(form) in first.stdout
    form.write_text(form.read_text() + '\nOperator notes: 12 minutes, two unresolved listings.\n')
    before = form.read_bytes()
    assert run().returncode == pipeline_rc
    assert form.read_bytes() == before

    # Reject invalid dates before the pipeline, gate, lock or review artifacts.
    before_files = set(out.iterdir())
    env['TEST_CALENDAR_RC'] = '2'
    env['RUN_ID'] = 'invalid-date-run'
    assert run().returncode == 2
    assert set(out.iterdir()) == before_files
    assert not (tmp_path / 'run_daily_shadow.lock').exists()
    overridden = subprocess.run(['bash', str(scripts / source.name), '--run-date', '2026-10-02'],
                                env=env, capture_output=True, text=True, timeout=20)
    assert overridden.returncode == 2
    assert 'use RUN_DATE' in overridden.stderr
    env.pop('TEST_CALENDAR_RC')
    env['RUN_ID'] = 'review-run-2'
    assert run().returncode == pipeline_rc
    assert len(list(out.glob('operator_review_*.md'))) == 2
    assert form.read_bytes() == before


def test_auto_sync_runs_before_pipeline_and_strips_wrapper_flags(tmp_path):
    scripts = tmp_path / 'scripts'
    scripts.mkdir()
    source = Path(__file__).resolve().parents[2] / 'scripts/run_daily_shadow.sh'
    shutil.copy2(source, scripts / source.name)
    log_file = tmp_path / 'calls.log'
    interpreter = tmp_path / '.venv/bin/python'
    interpreter.parent.mkdir(parents=True)
    interpreter.write_text(
        f'#!{sys.executable}\n'
        'import os, sys\n'
        'if sys.argv[1:2] == ["-m"]:\n'
        '    with open(os.environ["TEST_CALL_LOG"], "a") as fh:\n'
        '        fh.write(" ".join(sys.argv[2:]) + "\\n")\n'
        '    if sys.argv[2].endswith("resolve_shadow_session"):\n'
        '        print(os.environ["RUN_DATE"])\n'
        '        sys.exit(0)\n'
        '    if sys.argv[2].endswith("sync_supervisor"):\n'
        '        sys.exit(int(os.environ.get("TEST_SYNC_RC", "0")))\n'
        '    if sys.argv[2].endswith("pipeline.orchestrator"):\n'
        '        assert "--auto-sync" not in sys.argv\n'
        '        assert "--sync-only" not in sys.argv\n'
        '        sys.exit(0)\n'
        '    sys.exit(0)\n'
        'os.execv(sys.executable, [sys.executable, *sys.argv[1:]])\n'
    )
    interpreter.chmod(0o755)
    env = {
        **os.environ,
        'RUN_ID': 'auto-sync-run-1',
        'RUN_DATE': '2026-11-27',
        'TMPDIR': str(tmp_path),
        'TEST_CALL_LOG': str(log_file),
    }

    res = subprocess.run(
        ['bash', str(scripts / source.name), '--auto-sync', '--local-publish'],
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert res.returncode == 0, res.stderr
    calls = log_file.read_text().splitlines()
    sync_idx = next(i for i, line in enumerate(calls) if 'sync_supervisor' in line)
    orch_idx = next(i for i, line in enumerate(calls) if 'pipeline.orchestrator' in line)
    assert sync_idx < orch_idx
    assert '--sync-only' in calls[sync_idx]
    assert '--local-publish' in calls[sync_idx]
    assert '--local-publish' in calls[orch_idx]

    # --sync-only exits after sync_supervisor without launching orchestrator.
    log_file.unlink()
    only = subprocess.run(
        ['bash', str(scripts / source.name), '--sync-only'],
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert only.returncode == 0, only.stderr
    only_calls = log_file.read_text().splitlines()
    assert any('sync_supervisor' in line for line in only_calls)
    assert not any('pipeline.orchestrator' in line for line in only_calls)

    # Non-zero sync_supervisor aborts before launching orchestrator.
    log_file.unlink()
    env_fail = {**env, 'TEST_SYNC_RC': '3'}
    failed = subprocess.run(
        ['bash', str(scripts / source.name), '--auto-sync'],
        env=env_fail,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert failed.returncode == 3
    fail_calls = log_file.read_text().splitlines()
    assert not any('pipeline.orchestrator' in line for line in fail_calls)
