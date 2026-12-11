"""R27 public restart refusals, using the existing isolated normal-origin fixture."""
import copy
import hashlib
import json
import shutil
from pathlib import Path

import pytest

import test_btc5m_reusable_restart as restart


@pytest.fixture(autouse=True)
def measured_origin_rotation(monkeypatch):
    """Complete the old synthetic origin callback with its measured CAS receipt."""
    original_launch = restart.launch.launch

    def launch(args, **kwargs):
        if args.run_id == 'rr27-public-origin':
            collection = restart.launch._barrier_collection()[2][
                '07_trading_btc5m_live_guard']
            original_delete = collection.delete_one
            results = []

            def delete(query):
                result = original_delete(query)
                results.append(result.deleted_count)
                return result

            monkeypatch.setattr(collection, 'delete_one', delete)
            original_rotate = kwargs['rotate_barrier']

            def rotate(record):
                original_rotate(record)
                absent = kwargs['read_barrier'](record['scope']) is None
                assert results == [1] and absent
                kwargs['write_evidence']('barrier-rotation.json', {
                    'previous_run_id': record['run_id'], 'new_run_id': args.run_id,
                    'deleted_count': results[0], 'readback_absent': absent})

            kwargs['rotate_barrier'] = rotate
        return original_launch(args, **kwargs)

    monkeypatch.setattr(restart.launch, 'launch', launch)


def test_rr27_rotation_legal_public_chain(monkeypatch, capsys):
    """Run the original full E/N2/N3 assertions with the measured origin callback."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    restart.test_rr27_public_e_n2_n3(monkeypatch, capsys)


@pytest.mark.parametrize('fault', ['wrong-window', 'wrong-guard'])
def test_rr27_public_cross_window_refusals(monkeypatch, capsys, fault):
    """Reject mismatched stopped identities before any new reader or child exists."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env, anchor, timeline = restart.rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + restart.dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + restart.dt.timedelta(hours=12, seconds=2)
    original_guard = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    original = env.root / original_guard['run_id']
    original_files = {str(path.relative_to(original)): hashlib.sha256(path.read_bytes()).hexdigest()
                      for path in original.rglob('*') if path.is_file()}
    run = 'rr27-cross-' + fault
    injected = {}

    def before_main():
        if fault == 'wrong-window':
            other = 'rr27-copied-e'
            shutil.copytree(original, env.root / other)
            env.collection.record['run_id'] = other
            safety_path = env.root / (run + '-safety') / 'attempt-reserved.json'
            safety = restart.live.strict_json(safety_path.read_bytes())
            safety['old_run_id'] = other
            safety_path.write_bytes(restart.live.canonical(safety) + b'\n')
        else:
            env.collection.record['risk_window_id'] = 'rr27-other-window'
        injected.update(copy.deepcopy(env.collection.record))

    record = restart.rr27_public_next(env, monkeypatch, capsys, run, before_main=before_main)
    output = json.loads(record['stdout'])
    reason = 'HISTORY_IDENTITY' if fault == 'wrong-window' else 'UNEXPECTED_ACTIVATION'
    assert record['public_exit'] == 1 and output['status'] == 'REFUSED_NO_RETRY', record
    assert output['reason'] == reason, record
    stack = '\n'.join(record['main_errors'])
    assert '_main' in stack and reason in stack, record
    assert ('_stopped_window' if fault == 'wrong-window' else '_old_activation') in stack
    assert record['cold_reads'] == record['controller_calls'] == 0, record
    for key in ('native_requests', 'native_receipts', 'native_reader_exits',
                'native_reader_output', 'effects', 'cas_attempts'):
        assert record[key] == [], record
    assert env.collection.record == injected
    assert restart.guard.ACTIVATION_PATH.read_bytes() == activation
    assert not (env.root / run).exists()
    attempts = list((restart.ROOT / 'data/reports').glob(
        f'*/evidence/launch-attempts/{run}'))
    assert attempts == []
    assert not (env.root / (run + '-safety') / 'account-read-config.json').exists()
    assert {str(path.relative_to(original)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in original.rglob('*') if path.is_file()} == original_files
    record.update(injected_guard=injected, guard_readback=copy.deepcopy(env.collection.record),
                  activation_sha256=hashlib.sha256(activation).hexdigest(),
                  activation_readback_sha256=hashlib.sha256(
                      restart.guard.ACTIVATION_PATH.read_bytes()).hexdigest(),
                  original_files=original_files, new_run_exists=(env.root / run).exists(),
                  test_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    restart.put(env.root / (run + '-proof.json'), record)


@pytest.mark.parametrize('fault', [
    'rotation-old', 'rotation-new', 'rotation-delete', 'rotation-readback',
    'rotation-old-type', 'rotation-new-type', 'rotation-delete-bool',
    'rotation-delete-float', 'rotation-delete-text', 'rotation-delete-negative',
    'rotation-delete-many', 'rotation-readback-int', 'rotation-readback-text',
    'rotation-readback-null', 'rotation-missing', 'rotation-duplicate',
    'rotation-nonobject', 'rotation-extra', 'rotation-field-missing',
    'rotation-symlink', 'rotation-hardlink',
    'rotation-oversize', 'rotation-unstable',
    'dispatch-argv', 'dispatch-repeat', 'dispatch-retry', 'missing-seed', 'duplicate-seed',
])
def test_rr27_public_predecessor_handoff_refusals(monkeypatch, capsys, fault):
    """Check G2 predecessor handoff evidence without substituting its consumers."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env, anchor, timeline = restart.rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + restart.dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + restart.dt.timedelta(hours=12, seconds=2)
    old_guard = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    attempt = env.root / 'launch-attempts' / old_guard['run_id']
    run = 'rr27-handoff-input-' + fault
    changed = {}

    def mutate():
        if fault == 'missing-seed':
            (attempt / 'attempt-reserved.json').unlink()
        elif fault == 'duplicate-seed':
            restart.put(restart.ROOT / 'data/reports/rr27-duplicate/evidence/launch-attempts' /
                        old_guard['run_id'] / 'attempt-reserved.json',
                        (attempt / 'attempt-reserved.json').read_bytes())
        else:
            rotation = fault.startswith('rotation-')
            path = attempt / ('barrier-rotation.json' if rotation else 'launch-dispatch.json')
            value = restart.live.strict_json(path.read_bytes())
            changed.update(path=str(path), original=copy.deepcopy(value))
            if fault == 'rotation-missing':
                path.unlink()
                return
            if fault in ('rotation-symlink', 'rotation-hardlink'):
                target = path.with_name('rotation-input-original.json')
                path.rename(target)
                if fault == 'rotation-symlink':
                    path.symlink_to(target)
                else:
                    path.hardlink_to(target)
                return
            if fault == 'rotation-duplicate':
                path.write_bytes(path.read_bytes().rstrip()[:-1] + b',"deleted_count":1}\n')
                return
            if fault == 'rotation-nonobject':
                path.write_bytes(b'[]\n')
                return
            if fault in ('rotation-extra', 'rotation-field-missing'):
                if fault == 'rotation-extra':
                    value['extra'] = True
                else:
                    del value['deleted_count']
                path.write_bytes(restart.live.canonical(value) + b'\n')
                return
            if fault == 'rotation-oversize':
                path.write_bytes(path.read_bytes() + b' ' * 65536)
                return
            if fault == 'rotation-unstable':
                original_read = restart.launch._read_direct_source
                original_fstat = restart.launch.os.fstat
                def read(source, limit):
                    if source != path:
                        return original_read(source, limit)
                    calls = []
                    def fstat(fd):
                        info = original_fstat(fd)
                        if info.st_ino == path.stat().st_ino:
                            calls.append(True)
                            if len(calls) == 2:
                                path.write_bytes(path.read_bytes() + b' ')
                                changed['unstable_injected'] = True
                                return original_fstat(fd)
                        return info
                    with monkeypatch.context() as race:
                        race.setattr(restart.launch.os, 'fstat', fstat)
                        return original_read(source, limit)
                monkeypatch.setattr(restart.launch, '_read_direct_source', read)
                return
            field, replacement = {
                'rotation-old-type': ('previous_run_id', 1),
                'rotation-new-type': ('new_run_id', True),
                'rotation-delete-bool': ('deleted_count', True),
                'rotation-delete-float': ('deleted_count', 1.0),
                'rotation-delete-text': ('deleted_count', '1'),
                'rotation-delete-negative': ('deleted_count', -1),
                'rotation-delete-many': ('deleted_count', 2),
                'rotation-readback-int': ('readback_absent', 1),
                'rotation-readback-text': ('readback_absent', 'true'),
                'rotation-readback-null': ('readback_absent', None),
                'rotation-old': ('previous_run_id', 'wrong'),
                'rotation-new': ('new_run_id', 'wrong'),
                'rotation-delete': ('deleted_count', 0),
                'rotation-readback': ('readback_absent', False),
                'dispatch-argv': ('controller_argv', []),
                'dispatch-repeat': ('controller_invocations', 2),
                'dispatch-retry': ('automatic_retry', True),
            }[fault]
            changed.update(path=str(path), original=copy.deepcopy(value),
                           field=field, replacement=replacement)
            value[field] = replacement
            path.write_bytes(restart.live.canonical(value) + b'\n')

    record = restart.rr27_public_next(env, monkeypatch, capsys, run, before_main=mutate)
    restart.put(env.root / (run + '-observation.json'), dict(record=record, changed=changed,
                guard_readback=copy.deepcopy(env.collection.record),
                activation_readback_sha256=hashlib.sha256(
                    restart.guard.ACTIVATION_PATH.read_bytes()).hexdigest()))
    output = json.loads(record['stdout'])
    expected = ('HISTORY_MISSING_OR_AMBIGUOUS' if fault in ('missing-seed', 'duplicate-seed')
                else 'HISTORY_IDENTITY')
    assert record['public_exit'] == 1 and output['reason'] == expected, record
    assert output['status'] == 'REFUSED_NO_RETRY', record
    assert record['cold_reads'] == record['controller_calls'] == 0, record
    for key in ('native_requests', 'native_receipts', 'native_reader_exits',
                'native_reader_output', 'effects', 'cas_attempts'):
        assert record[key] == [], record
    assert env.collection.record == old_guard
    assert restart.guard.ACTIVATION_PATH.read_bytes() == activation
    assert not (env.root / run).exists()
    assert list((restart.ROOT / 'data/reports').glob(
        f'*/evidence/launch-attempts/{run}')) == []


@pytest.mark.parametrize('fault', [
    'run', 'risk', 'auth', 'digest', 'account', 'missing', 'duplicate',
    'event', 'permit', 'ack', 'unknown', 'late-fill', 'missing-events', 'exit-type',
])
def test_rr27_public_predecessor_input_refusals(monkeypatch, capsys, fault):
    """Exercise remaining G1 raw predecessor inputs through the real public main."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env, anchor, timeline = restart.rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + restart.dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + restart.dt.timedelta(hours=12, seconds=2)
    original_guard = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    previous = env.root / original_guard['run_id']
    before_files = {path.name: path.read_bytes() for path in previous.iterdir() if path.is_file()}
    run = 'rr27-input-' + fault
    injected = {}

    def mutate():
        if fault in ('run', 'risk', 'auth', 'digest'):
            option = {'run': '--old-run', 'risk': '--old-risk-window',
                      'auth': '--old-authorization-ref', 'digest': '--old-digest'}[fault]
            actual_main = restart.launch.main
            def main(argv):
                return actual_main([*argv, option, '0' * 64])
            monkeypatch.setattr(restart.launch, 'main', main)
        elif fault == 'account':
            env.collection.record['scope']['chain_id'] = 1
        elif fault == 'missing':
            (previous / 'started.json').unlink()
        elif fault == 'duplicate':
            restart.put(restart.ROOT / 'data/reports/rr27-duplicate/evidence' /
                        original_guard['run_id'] / 'started.json', before_files['started.json'])
        elif fault in ('event', 'permit', 'ack', 'unknown', 'late-fill'):
            payload = {'event_kind': {'event': 'reconciliation', 'permit': 'permit',
                       'ack': 'ack', 'unknown': 'order', 'late-fill': 'fill'}[fault]}
            if fault == 'unknown':
                payload['submission'] = 'UNKNOWN'
            (previous / 'events.jsonl').write_bytes(restart.live.canonical(payload) + b'\n')
        elif fault == 'missing-events':
            (previous / 'events.jsonl').unlink()
        else:
            ended = restart.live.strict_json(before_files['ended.json'])
            ended['exit_facts']['launcher_exit'] = True
            (previous / 'ended.json').write_bytes(restart.live.canonical(ended) + b'\n')
        injected.update(copy.deepcopy(env.collection.record))

    record = restart.rr27_public_next(env, monkeypatch, capsys, run, before_main=mutate)
    output = json.loads(record['stdout'])
    expected = ('UNEXPECTED_BARRIER' if fault in ('run', 'risk', 'auth', 'digest') else
                'HISTORY_MISSING_OR_AMBIGUOUS' if fault in ('missing', 'duplicate') else
                'LAUNCH_PREPARATION_FAILED' if fault == 'account' else
                'HISTORY_REQUIRES_TAKEOVER')
    assert record['public_exit'] == 1 and output['reason'] == expected, record
    assert output['status'] == ('STOPPED_NO_RETRY' if fault == 'account' else
                                'REFUSED_NO_RETRY'), record
    assert record['cold_reads'] == record['controller_calls'] == 0, record
    for key in ('native_requests', 'native_receipts', 'native_reader_exits',
                'native_reader_output', 'effects', 'cas_attempts'):
        assert record[key] == [], record
    assert env.collection.record == injected
    assert restart.guard.ACTIVATION_PATH.read_bytes() == activation
    assert not (env.root / run).exists()
    assert list((restart.ROOT / 'data/reports').glob(
        f'*/evidence/launch-attempts/{run}')) == []
    if fault == 'missing-events':
        assert all((previous / name).read_bytes() == raw
                   for name, raw in before_files.items() if name != 'events.jsonl')
    record.update(fault=fault, injected_guard=injected,
                  guard_readback=copy.deepcopy(env.collection.record),
                  activation_sha256=hashlib.sha256(activation).hexdigest(),
                  activation_readback_sha256=hashlib.sha256(
                      restart.guard.ACTIVATION_PATH.read_bytes()).hexdigest(),
                  test_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    restart.put(env.root / (run + '-proof.json'), record)
