"""Exercise the shell wrapper without running a pipeline or opening live stores."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import pytest


SOURCE = Path(__file__).resolve().parents[2] / 'scripts/run_daily_shadow.sh'


def _wrapper(tmp_path):
    """Copy the wrapper next to a stub interpreter that logs calls and fakes exit codes."""
    scripts = tmp_path / 'scripts'
    scripts.mkdir()
    shutil.copy2(SOURCE, scripts / SOURCE.name)
    interpreter = tmp_path / '.venv/bin/python'
    interpreter.parent.mkdir(parents=True)
    interpreter.write_text(
        f'#!{sys.executable}\n'
        'import os, sys\n'
        'if sys.argv[1:2] == ["-m"]:\n'
        '    module, args = sys.argv[2], sys.argv[3:]\n'
        '    with open(os.environ["TEST_CALL_LOG"], "a") as fh:\n'
        '        fh.write(module + " " + " ".join(args) + "\\n")\n'
        '    if module.endswith("resolve_shadow_session"):\n'
        '        print(os.environ["RUN_DATE"])\n'
        '        sys.exit(int(os.environ.get("TEST_CALENDAR_RC", "0")))\n'
        '    if module.endswith("pipeline.orchestrator"):\n'
        '        assert os.environ["UNIVERSE_REFRESH_ENABLED"] == "0"\n'
        '        stage_set = args[args.index("--stage-set") + 1]\n'
        '        sys.exit(int(os.environ["TEST_" + stage_set.upper() + "_RC"]))\n'
        '    sys.exit(1)  # no gate verdict, no advisor\n'
        'os.execv(sys.executable, [sys.executable, *sys.argv[1:]])\n'
    )
    interpreter.chmod(0o755)
    log = tmp_path / 'calls.log'
    env = {**os.environ, 'RUN_ID': 'run-1', 'RUN_DATE': '2026-09-09', 'TMPDIR': str(tmp_path),
           'TEST_CALL_LOG': str(log), 'TEST_CORE_RC': '0', 'TEST_RESEARCH_RC': '0'}
    env.pop('STAGE_SET', None)
    env.pop('AI_ADVISOR_ENABLED', None)

    def run(*args, **overrides):
        return subprocess.run(['bash', str(scripts / SOURCE.name), *args], env={**env, **overrides},
                              capture_output=True, text=True, timeout=20)

    def calls():
        return log.read_text().splitlines() if log.exists() else []

    return run, calls


@pytest.mark.parametrize(('core_rc', 'research_rc', 'exit_rc', 'research_line'), [
    (0, 0, 0, 'Research: SUCCESS'),
    (0, 5, 0, 'Research: FAILED'),
    (7, 0, 7, 'Research: SKIPPED (core failed)'),
])
def test_core_then_research_share_run_id_and_exit_with_core_code(
        tmp_path, core_rc, research_rc, exit_rc, research_line):
    run, calls = _wrapper(tmp_path)
    res = run(TEST_CORE_RC=str(core_rc), TEST_RESEARCH_RC=str(research_rc))
    assert res.returncode == exit_rc, res.stderr
    orchestrator = [c for c in calls() if 'pipeline.orchestrator' in c]
    assert [c.split('--stage-set ')[1].split()[0] for c in orchestrator] == (
        ['core', 'research'] if core_rc == 0 else ['core'])
    assert all('--run-id run-1 ' in c for c in orchestrator)
    assert f"Core: {'SUCCESS' if core_rc == 0 else 'FAILED'}" in res.stdout
    assert research_line in res.stdout
    # The blank operator review form is gone.
    assert not list(tmp_path.rglob('operator_review_*'))


def test_research_only_mode_runs_research_and_exits_with_its_code(tmp_path):
    run, calls = _wrapper(tmp_path)
    res = run(STAGE_SET='research', TEST_RESEARCH_RC='5')
    assert res.returncode == 5
    assert [c for c in calls() if 'pipeline.orchestrator' in c] == [
        c for c in calls() if 'pipeline.orchestrator' in c and '--stage-set research' in c]
    assert len([c for c in calls() if 'pipeline.orchestrator' in c]) == 1
    assert 'Core: not run' in res.stdout and 'Research: FAILED' in res.stdout
    missing_id = run(STAGE_SET='research', RUN_ID='')
    assert missing_id.returncode == 2 and 'requires RUN_ID' in missing_id.stderr
    assert run(STAGE_SET='core').returncode == 2


@pytest.mark.parametrize(('core_rc', 'research_rc', 'advisor_rc'), [(0, 5, '5'), (0, 0, '0'), (7, 0, '7')])
def test_advisor_gets_research_code_or_core_code_when_core_failed(tmp_path, core_rc, research_rc, advisor_rc):
    run, calls = _wrapper(tmp_path)
    run(TEST_CORE_RC=str(core_rc), TEST_RESEARCH_RC=str(research_rc), AI_ADVISOR_ENABLED='1')
    advisor, = [c for c in calls() if 'strategy_agent.cli' in c]
    assert advisor.endswith(f'--run-id run-1 --pipeline-exit-code {advisor_rc}')


def test_invalid_calendar_date_stops_before_pipeline_and_lock(tmp_path):
    run, calls = _wrapper(tmp_path)
    assert run(TEST_CALENDAR_RC='2').returncode == 2
    assert not any('pipeline.orchestrator' in c for c in calls())
    assert not (tmp_path / 'run_daily_shadow.lock').exists()
    overridden = run('--run-date', '2026-10-02')
    assert overridden.returncode == 2 and 'use RUN_DATE' in overridden.stderr


def _orchestrator_calls(calls):
    return [c for c in calls() if 'pipeline.orchestrator' in c]


def test_live_lock_blocks_and_is_left_alone(tmp_path):
    run, calls = _wrapper(tmp_path)
    lock = tmp_path / 'run_daily_shadow.lock'
    lock.mkdir()
    (lock / 'pid').write_text(str(os.getpid()))  # this test process is alive
    res = run()
    assert res.returncode == 1 and 'another run is in progress' in res.stderr
    assert not _orchestrator_calls(calls)
    assert (lock / 'pid').read_text() == str(os.getpid())


def test_dead_pid_lock_is_replaced_and_released(tmp_path):
    run, calls = _wrapper(tmp_path)
    dead = subprocess.Popen([sys.executable, '-c', 'pass'])
    dead.wait()
    lock = tmp_path / 'run_daily_shadow.lock'
    lock.mkdir()
    (lock / 'pid').write_text(str(dead.pid))
    res = run()
    assert res.returncode == 0, res.stderr
    assert 'removing stale lock' in res.stderr
    assert len(_orchestrator_calls(calls)) == 2
    assert not lock.exists() and not (tmp_path / 'run_daily_shadow.lock.reap').exists()


def test_lock_without_pid_is_stale_only_after_twelve_hours(tmp_path):
    run, calls = _wrapper(tmp_path)
    lock = tmp_path / 'run_daily_shadow.lock'
    lock.mkdir()
    assert run().returncode == 1  # fresh lock, owner may still be writing its pid
    assert not _orchestrator_calls(calls)
    old = time.time() - 13 * 3600
    os.utime(lock, (old, old))
    assert run().returncode == 0
    assert len(_orchestrator_calls(calls)) == 2


def test_two_starters_cannot_both_take_a_stale_lock(tmp_path):
    run, calls = _wrapper(tmp_path)
    dead = subprocess.Popen([sys.executable, '-c', 'pass'])
    dead.wait()
    lock = tmp_path / 'run_daily_shadow.lock'
    lock.mkdir()
    (lock / 'pid').write_text(str(dead.pid))
    script = tmp_path / 'scripts' / SOURCE.name
    env = {**os.environ, 'RUN_ID': 'run-1', 'RUN_DATE': '2026-09-09', 'TMPDIR': str(tmp_path),
           'TEST_CALL_LOG': str(tmp_path / 'calls.log'), 'TEST_CORE_RC': '0', 'TEST_RESEARCH_RC': '0'}
    procs = [subprocess.Popen(['bash', str(script)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
             for _ in range(2)]
    codes = sorted(p.wait(timeout=30) for p in procs)
    for p in procs:
        p.stdout.close(), p.stderr.close()
    assert codes in ([0, 0], [0, 1])  # a loser aborts; a later starter may run after the winner released
    assert len(_orchestrator_calls(calls)) % 2 == 0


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
