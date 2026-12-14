"""E10 G5: one public invocation per isolated Current handoff fault."""
import copy
import json
from pathlib import Path

import pytest

import test_btc5m_reusable_restart as restart

launch, guard, live = restart.launch, restart.guard, restart.live
# Last production site before propagation (including the call into failing I/O).
SITES = {
    'lock': (2175, 'ALREADY_RUNNING'),
    'guard': (2185, 'UNEXPECTED_BARRIER'),
    'activation': (566, 'UNEXPECTED_ACTIVATION'),
    'host-drift': (2333, 'BARRIER_DRIFT'),
    'armed-drift': (2333, 'BARRIER_DRIFT'),
    'activation-drift': (1804, 'ACTIVATION_DRIFT'),
    'pending-readback': (2297, 'ACTIVATION_WRITE'),
    'replace': (2299, None),
    'fsync': (2300, None),
    'activation-readback': (2303, 'ACTIVATION_WRITE'),
    'before-cas': (2282, None),
    'cas-miss': (2318, 'BARRIER_ROTATION'),
    'cas-unknown': (2316, None),
    'cas-readback-present': (2318, 'BARRIER_ROTATION'),
    'cas-readback-error': (2317, None),
    'rotation-evidence': (2282, None),
    'dispatch-evidence': (2282, None),
}


def _last_site(error):
    node = error.__traceback__
    site = None
    while node is not None:
        if node.tb_frame.f_globals is vars(launch):
            site = node.tb_lineno
        node = node.tb_next
    return site


def _check_files(attempt, case, old, baseline, trace, run):
    count, published, cas, _ = restart.RR27_HANDOFF_CASES[case]
    current = guard.ACTIVATION_PATH.read_bytes()
    assert attempt.exists() == bool(count)
    assert trace['published'] == ([current] if published else [])
    if published:
        assert live.strict_json(current)['risk_window_id'] == run + '-window'
    else:
        assert current == baseline
    pending = attempt / 'next-activation.json'
    staged = case in ('pending-readback', 'replace')
    assert pending.exists() == staged
    if staged:
        raw = pending.read_bytes()
        value = live.strict_json(raw)
        assert value['risk_window_id'] == run + '-window'
        assert raw == live.canonical(value) + (b'\n\n' if case == 'pending-readback' else b'\n')
    backup = attempt / 'superseded-activation.json'
    assert backup.exists() == (published or staged)
    if backup.exists():
        assert backup.read_bytes() == baseline
    before = attempt / 'barrier-before-rotation.json'
    assert before.exists() == bool(cas)
    if cas:
        assert before.read_bytes() == live.canonical(old) + b'\n'
    rotation = attempt / 'barrier-rotation.json'
    assert rotation.exists() == (case == 'dispatch-evidence')
    if rotation.exists():
        assert live.strict_json(rotation.read_bytes()) == dict(
            previous_run_id=old['run_id'], new_run_id=run, deleted_count=1, readback_absent=True)


@pytest.mark.parametrize('case', tuple(restart.RR27_HANDOFF_CASES))
def test_rr27_public_handoff(monkeypatch, capsys, measured_origin_rotation, case: str) -> None:
    """Keep the original injector and its checks, including real delete vs returned CAS."""
    paths = {'tools/predictfun/tests/' + name for name in
             (Path(__file__).name, 'test_btc5m_rr27_restart_refusals.py')}
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | paths)))
    env = restart.rr27_ordinary_e_environment(monkeypatch, capsys)
    run = 'rr27-handoff-next'
    old = copy.deepcopy(env.collection.record)
    original = guard.ACTIVATION_PATH.read_bytes()
    children = len(env.children)
    main = launch._main
    observations = []
    prior_reader = env.readers[0]

    class ReaderView:
        # public_next allocates the real bridge lazily, never on early rejection.
        @property
        def receipts(self):
            return [] if env.readers[0] is prior_reader else env.readers[0].receipts

    def observed(args):
        assert args.run_id == run and not observations
        check, trace = restart.rr27_handoff_injection(
            step, case, args, env.collection, old, original, ReaderView(), env.calls, env.guard_reads)
        baseline = guard.ACTIVATION_PATH.read_bytes()
        try:
            return main(args)
        except (launch.Refused, guard.GuardRefused, OSError) as error:
            observations.append((error, _last_site(error), check, trace, baseline))
            raise

    held = None
    try:
        with monkeypatch.context() as step:
            step.setattr(launch, '_main', observed)
            if case == 'lock':
                held = guard.AccountLock(env.account, restart.control.MODE_SIGNED_FUTURE_LIVE).acquire()
            record = restart.rr27_public_next(env, step, capsys, run)
    finally:
        if held is not None:
            held.close()
    (error, site, check, trace, baseline), = observations
    expected_site, reason = SITES[case]
    assert site == expected_site
    assert type(error) is (OSError if reason is None else
                           guard.GuardRefused if case == 'lock' else launch.Refused)
    assert record['public_exit'] == 1
    assert json.loads(record['stdout']) == {
        'status': 'STOPPED_NO_RETRY' if reason is None else 'REFUSED_NO_RETRY',
        'reason': reason or 'LAUNCH_PREPARATION_FAILED',
    }
    check(error)
    count, _, _, deleted = restart.RR27_HANDOFF_CASES[case]
    assert record['predecessor'] == old and record['cold_reads'] == count
    assert record['native_reader_exits'] == ([0] if count else [])
    assert [[row['operation'] for row in batch] for batch in record['native_requests']] == (
        [['observe', 'verify']] if count else [])
    assert record['cas_attempts'] == ([old] if deleted else [])  # inside the injected transport
    assert record['controller_calls'] == 0 and len(env.children) == children
    _check_files(env.root / 'launch-attempts' / run, case, old, baseline, trace, run)
