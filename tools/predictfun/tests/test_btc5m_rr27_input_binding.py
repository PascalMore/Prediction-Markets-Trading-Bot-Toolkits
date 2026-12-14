"""E10: Current predecessor input binding, one fresh sandbox per parameter."""
import copy
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

import test_btc5m_reusable_restart as restart
import test_btc5m_rr27_machine_protection as machine

launch, live = restart.launch, restart.live
RUN = 'rr27-binding-next'
FLAGS = {'run': '--old-run', 'risk': '--old-risk-window', 'auth': '--old-authorization-ref',
         'digest': '--old-digest'}
CALLER = ('caller-order', 'caller-reordered', 'caller-duplicated')
AMBIGUOUS = 'HISTORY_MISSING_OR_AMBIGUOUS'
DRIFT = 'RESTART_APPROVAL_DRIFT'
UNKNOWN = 'RESTART_OCCUPANCY_UNKNOWN'


def _origin(patch, capsys, normal=False):
    paths = {'tools/predictfun/tests/' + name for name in
             (Path(__file__).name, Path(machine.__file__).name, 'test_btc5m_rr27_restart_refusals.py')}
    patch.setattr(restart.control, 'LIVE_PATHS', tuple(sorted(set(restart.control.LIVE_PATHS) | paths)))
    env, _, kind = machine._predecessor(patch, capsys, 'normal' if normal else 'exit-loss')
    assert kind == ('NORMAL_COMPLETE' if normal else 'PRE_NATIVE_CONTROL_CHANNEL_EXIT')
    return env


def _site(error, module):
    node = error.__traceback__
    line = None
    while node is not None:
        if node.tb_frame.f_globals is vars(module):
            line = node.tb_lineno
        node = node.tb_next
    return line


def _invoke(env, patch, capsys, setup, reason, site, phase='entry', cause=None):
    main = launch._main
    activation = restart.guard.ACTIVATION_PATH
    baseline = activation.read_bytes()
    children = len(env.children)
    failures, published, deleted = [], [], []
    replace, delete = os.replace, env.collection.delete_one

    def publish(source, target, *args, **kwargs):
        result = replace(source, target, *args, **kwargs)
        if target == activation:
            published.append(activation.read_bytes())
        return result

    def rotate(query):
        result = delete(query)
        deleted.append((result.deleted_count, env.collection.record is None))
        return result

    def observed(args):
        try:
            return main(args)
        except (launch.Refused, live.LiveInvalid) as error:
            internal = None
            if cause is not None:
                rejection = error.__context__
                assert type(rejection) is restart.recovery.Rejected and rejection.reason == reason
                node = rejection.__traceback__
                while node is not None:
                    if node.tb_frame.f_code is restart.recovery._reusable_bound.__code__:
                        internal = node.tb_lineno
                    node = node.tb_next
            failures.append((_site(error, launch), type(error), error.reason, internal))
            raise

    def before():
        step.setattr(os, 'replace', publish)
        setup(step)
        initial.append(copy.deepcopy(env.collection.record))

    initial = []
    with patch.context() as step:
        step.setattr(launch, '_main', observed)
        step.setattr(env.collection, 'delete_one', rotate)
        record = restart.rr27_public_next(env, step, capsys, RUN, before_main=before)
    invalid = reason == 'OUTPUT_INVALID'
    assert failures == [(site, live.LiveInvalid if invalid else launch.Refused, reason, cause)]
    assert record['public_exit'] == 1
    assert json.loads(record['stdout']) == {
        'status': 'STOPPED_NO_RETRY' if invalid else 'REFUSED_NO_RETRY',
        'reason': 'LAUNCH_PREPARATION_FAILED' if invalid else reason,
    }
    old, = initial
    if phase == 'read1':
        assert record['cold_reads'] == 1 and record['native_reader_exits'] == [0]
        requests, = record['native_requests']
        assert [item['operation'] for item in requests] == ['observe']
        (receipt,), = record['native_receipts']
        assert receipt['restart_preparation']['phase'] == 'OBSERVATION'
        assert all(receipt['reusable_slot'][key] == 0 for key in ('signatures', 'posts', 'reserves'))
        assert record['effects'] == record['cas_attempts'] == published == deleted == []
        assert record['controller_calls'] == 0 and len(env.children) == children
        assert old == env.collection.record and activation.read_bytes() == baseline
        assert not (env.root / 'launch-attempts' / RUN).exists() and not (env.root / RUN).exists()
    else:
        machine._check_effects(record, env, RUN, phase, old, baseline, published, deleted, children)


@pytest.mark.parametrize('case', (*FLAGS, *CALLER, 'account', 'missing', 'duplicate',
                                  'missing-seed', 'duplicate-seed', 'old-read-declarations',
                                  'second-config', 'signal', 'forced', 'exit-type'))
def test_rr27_entry_binding(monkeypatch, capsys, measured_origin_rotation, case: str) -> None:
    """Inject after clean qualification; bind the CLI at the actual argument parser."""
    env = _origin(monkeypatch, capsys)
    old = env.collection.record['run_id']
    directory = env.root / old
    attempt = env.root / 'launch-attempts' / old
    reason, site = 'UNEXPECTED_BARRIER', 2197
    if case in CALLER:
        reason, site = 'DECLARED_ORDERS_MISMATCH', 2223
    elif case == 'account':
        reason, site = 'OUTPUT_INVALID', 579
    elif case in ('missing', 'duplicate', 'missing-seed', 'duplicate-seed'):
        reason, site = AMBIGUOUS, 1069 if case.endswith('-seed') else 1151
    elif case in ('signal', 'forced', 'exit-type'):
        reason, site = machine.TAKEOVER, 1127
    elif case in ('old-read-declarations', 'second-config'):
        reason, site = 'HISTORY_IDENTITY', 994 if case == 'old-read-declarations' else 1127

    def setup(step):
        if case in FLAGS or case in CALLER:
            public = launch.main
            source = env.root / (RUN + '-safety') / 'attempt-reserved.json'
            orders = live.strict_json(source.read_bytes())['declared_orders']
            assert len(orders) >= 2 and len(set(orders)) == len(orders)
            if case in FLAGS:
                extra = [FLAGS[case], '0' * 64]
            else:
                wrong = dict(zip(CALLER, (orders[:-1], orders[::-1], orders + orders[:1])))
                extra = [part for order in wrong[case] for part in ('--declared-order', order)]
            step.setattr(launch, 'main', lambda argv: public([*argv, *extra]))
        elif case == 'account':
            env.collection.record['scope']['chain_id'] = 1
        elif case.startswith(('missing', 'duplicate')):
            target = (attempt / 'attempt-reserved.json' if case.endswith('-seed') else
                      directory / 'started.json')
            if case.startswith('missing'):
                target.unlink()
            else:
                base = directory.parent
                destination = restart.ROOT / 'data/reports/dup/evidence' / target.relative_to(base)
                restart.put(destination, target.read_bytes())
        else:
            if case == 'old-read-declarations':
                target = attempt / 'reconciliation-pass-1.json'
                value = live.strict_json(target.read_bytes())
                value['reconciliation'] = {}
            elif case == 'second-config':
                target = attempt / 'public-config.json'
                value = live.strict_json(target.read_bytes())
                value['controlled_run'] = {'budget_usdt': '0'}
            else:
                target = directory / 'ended.json'
                value = live.strict_json(target.read_bytes())
                assert type(value['exit_facts']['launcher_exit']) is int
                key, replacement = {'signal': ('child_signal', 15), 'forced': ('forced_cleanup', True),
                                    'exit-type': ('launcher_exit', True)}[case]
                value['exit_facts'][key] = replacement
            target.write_bytes(live.canonical(value) + b'\n')

    cause = 608 if case in ('signal', 'forced', 'exit-type') else 603 if case == 'second-config' else None
    _invoke(env, monkeypatch, capsys, setup, reason, site, cause=cause)


@pytest.mark.parametrize('case,site', [
    ('seed-bytes', 960), ('first-bytes', 994), ('rotation-count', 1006),
    ('rotation-absent', 1006), ('rotation-previous', 1006), ('rotation-next', 1006),
    ('activation-bytes', 991), ('old-guard', 991), ('producer', 1127),
])
def test_rr27_writer_binding(monkeypatch, capsys, measured_origin_rotation, case: str,
                             site: int) -> None:
    """Bind one real writer output at a time without changing an approval or its digest."""
    env = _origin(monkeypatch, capsys)
    attempt = env.root / 'launch-attempts' / env.collection.record['run_id']
    changed = []

    def setup(step):
        if case == 'producer':
            qualify = restart.recovery.qualify_reusable_pre_send

            def source(evidence, facts, **kwargs):
                key = 'tools/predictfun/btc5m_pre_send_exit_recovery.py'
                producers = facts['producer_sources'].copy()
                assert producers[key] != '0' * 64
                producers[key] = '0' * 64
                try:
                    return qualify(evidence, dict(facts, producer_sources=producers), **kwargs)
                except restart.recovery.Rejected as error:
                    node = error.__traceback__
                    while node is not None:
                        if node.tb_frame.f_code is restart.recovery._reusable_bound.__code__:
                            changed.append((node.tb_lineno, error.reason))
                        node = node.tb_next
                    raise

            step.setattr(restart.recovery, 'qualify_reusable_pre_send', source)
            return
        files = {'seed-bytes': 'attempt-reserved.json', 'first-bytes': 'reconciliation-pass-1.json',
                 'activation-bytes': 'superseded-activation.json', 'old-guard': 'barrier-before-rotation.json'}
        path = attempt / files.get(case, 'barrier-rotation.json')
        original = path.read_bytes()
        if case.endswith('-bytes'):
            modified = original + b'\n'
        else:
            key, replacement = {
                'rotation-count': ('deleted_count', True),
                'rotation-absent': ('readback_absent', 1),
                'rotation-previous': ('previous_run_id', 'wrong-previous'),
                'rotation-next': ('new_run_id', 'wrong-next'),
                'old-guard': ('risk_window_id', 'wrong-window'),
            }[case]
            value = live.strict_json(original)
            assert key in value
            value[key] = replacement
            modified = live.canonical(value) + b'\n'
        assert modified != original
        path.write_bytes(modified)
        changed.append((path, modified))

    reason = machine.TAKEOVER if case == 'producer' else 'HISTORY_IDENTITY'
    _invoke(env, monkeypatch, capsys, setup, reason, site)
    if case == 'producer':
        assert changed == [(579, machine.TAKEOVER)]
    else:
        (path, modified), = changed
        assert path.read_bytes() == modified


PER_FILE = ('first', 'read1', 'read2', 'activate', 'rotate', 'dispatch', 'unreadable', 'owner',
            'symlink', 'hardlink', 'oversize', 'bad-json', 'identity', 'unstable-fd',
            'read2-missing', 'rotate-missing', 'dispatch-missing', 'read2-inode')
SHARED = ('duplicate-run', 'event-sequence', 'event-final-conflict', 'event-unknown-reason',
          'activate-duplicate')
CASES = [(stage, name) for stage in PER_FILE for name in machine.MACHINE] + [
    (stage, 'started.json' if 'duplicate' in stage else 'events.jsonl') for stage in SHARED]


def _file_fault(step, stage, path, original):
    if stage in ('unreadable', 'owner', 'unstable-fd'):
        opening, metadata = os.open, os.fstat
        watched = {}

        def open_source(name, *args, **kwargs):
            target = name == path or name == str(path)
            if target and stage == 'unreadable':
                raise PermissionError('synthetic unreadable')
            fd = opening(name, *args, **kwargs)
            watched.pop(fd, None)
            if target:
                watched[fd] = 0
            return fd

        def stat_source(fd):
            actual = metadata(fd)
            if fd not in watched:
                return actual
            watched[fd] += 1
            fields = {key: getattr(actual, key) for key in dir(actual) if key.startswith('st_')}
            if stage == 'owner':
                fields['st_uid'] += 1
            elif watched[fd] > 1:
                fields['st_mtime_ns'] += 1
            return SimpleNamespace(**fields)

        step.setattr(os, 'open', open_source)
        step.setattr(os, 'fstat', stat_source)
    elif stage == 'first' or stage.endswith('-missing'):
        path.unlink()
    elif stage == 'symlink':
        previous = path.rename(path.with_suffix('.original'))
        path.symlink_to(previous.name)
    elif stage == 'hardlink':
        os.link(path, path.with_suffix('.linked'))
    elif stage == 'oversize':
        limit = 65536 if path.name in ('ended.json', 'live-context.json') else 1048576
        path.write_bytes(b' ' * (limit + 1))
    elif stage == 'bad-json':
        path.write_bytes(b'{"duplicate":1,"duplicate":2}\n')
    elif stage in ('duplicate-run', 'activate-duplicate'):
        duplicate = restart.ROOT / 'data/reports/rr27-duplicate/evidence' / path.parent.name
        for name in machine.MACHINE if stage == 'duplicate-run' else ('started.json',):
            restart.put(duplicate / name, (path.parent / name).read_bytes())
    elif stage == 'identity':
        value = live.strict_json(original.splitlines()[0])
        if path.name == 'public-config.json':
            value['bot']['enable_trading'] = False
        else:
            value['run_id'] = 'wrong-direct-predecessor'
        path.write_bytes(live.canonical(value) + b'\n')
    elif stage.startswith('event-'):
        events = [live.strict_json(line) for line in original.splitlines()]
        if stage == 'event-sequence':
            events[0]['event_seq'] += 1
        elif stage == 'event-unknown-reason':
            events[-1]['payload']['stop_reason'] = 'UNSUPPORTED_REASON'
        else:
            ended = path.with_name('ended.json')
            value = live.strict_json(ended.read_bytes())
            value['final_event_seq'] += 1
            ended.write_bytes(live.canonical(value) + b'\n')
        path.write_bytes(b''.join(live.canonical(event) + b'\n' for event in events))
    elif stage == 'read2-inode':
        previous = path.rename(path.with_suffix('.previous'))
        restart.put(path, original)
        assert path.stat().st_ino != previous.stat().st_ino
    else:
        path.write_bytes(original if path.name == 'events.jsonl' else original + b'\n')


@pytest.mark.parametrize('stage,name', CASES)
def test_rr27_source_binding(monkeypatch, capsys, measured_origin_rotation, stage: str,
                             name: str) -> None:
    """F21: isolate the protection read from the earlier mandatory qualification."""
    env = _origin(monkeypatch, capsys, normal=stage.startswith('event-') or
                  (stage == 'identity' and name == 'events.jsonl'))
    target = env.root / env.collection.record['run_id'] / name
    original = target.read_bytes()
    phase = stage.partition('-')[0]
    if phase not in ('read1', 'read2', 'activate', 'rotate', 'dispatch'):
        phase = 'first'
    invalid = phase == 'first' or stage.endswith(('-missing', '-duplicate'))
    fired = []

    def setup(step):
        def inject():
            assert not fired and target.read_bytes() == original
            _file_fault(step, stage, target, original)
            fired.append(stage)

        if phase == 'first':
            scan = launch._read_predecessor_protection

            def first(*args, **kwargs):
                inject()
                return scan(*args, **kwargs)

            step.setattr(launch, '_read_predecessor_protection', first)
        elif phase in ('read1', 'read2'):
            fresh = launch._restart_fresh

            def after(*args, **kwargs):
                value = fresh(*args, **kwargs)
                slot = 'observe' if phase == 'read1' else 'verify'
                if value['reusable_slot']['operation'] == slot:
                    inject()
                return value

            step.setattr(launch, '_restart_fresh', after)
            if phase == 'read1':
                close = restart.NativeBridge.close

                def cleanup(reader):
                    try:
                        if fired and len(reader.receipts) == 1 and not hasattr(reader, 'refusal'):
                            reader.finish_refusal()  # EOF and test exit only; observe succeeded
                    finally:
                        close(reader)

                step.setattr(restart.NativeBridge, 'close', cleanup)
        else:
            enter = launch.launch

            def at_callback(*args, **kwargs):
                key = next(key for key, value in machine.CALLBACKS.items() if value == phase)
                original_callback = kwargs[key]

                def boundary(*values, **options):
                    inject()
                    return original_callback(*values, **options)

                kwargs[key] = boundary
                return enter(*args, **kwargs)

            step.setattr(launch, 'launch', at_callback)

    _invoke(env, monkeypatch, capsys, setup, UNKNOWN if invalid else DRIFT,
            1787 if invalid else 1807, phase)
    assert fired == [stage]
