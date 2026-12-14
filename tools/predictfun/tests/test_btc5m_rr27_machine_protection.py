"""D6g E9: fresh isolated case per node; load -p test_btc5m_rr27_restart_refusals.

The plugin supplies measured_origin_rotation. Never collect the producer tests here.
"""
import copy
import hashlib
import json
import os
from pathlib import Path

import pytest

import test_btc5m_reusable_restart as restart

launch, live = restart.launch, restart.live
HARD = (
    'SOURCE_NOT_ALLOWED', 'INPUT_CHANGED', 'RECONCILIATION_REQUIRED', 'FACT_INCOMPLETE',
    'FACT_CONFLICT', 'READ_UNAVAILABLE', 'DATA_UNAVAILABLE', 'AUDIT_UNAVAILABLE',
    'PARENT_LOST', 'CONTROL_CHANNEL', 'TOTAL_CAP',
)
EARLY_TRUE = ('event-accounting', 'loss-event', 'stop-event')
LOSS = ('LOSS_LATCH', *EARLY_TRUE, 'final-accounting', 'exit-loss')
RISKS = (*LOSS, 'conflict-accounting', *HARD, *('stop/' + item for item in HARD))
STAGES = ('first', 'read2', 'activate', 'rotate', 'dispatch')
MACHINE = ('started.json', 'public-config.json', 'live-context.json', 'ended.json', 'events.jsonl')
CALLBACKS = {'write_activation': 'activate', 'rotate_barrier': 'rotate', 'controller': 'dispatch'}
TAKEOVER = 'HISTORY_REQUIRES_TAKEOVER'
UNKNOWN = 'RESTART_OCCUPANCY_UNKNOWN'


def _predecessor(patch, capsys, risk):
    # Retain both measured fixture and new leaf in the original binder's union.
    paths = {'tools/predictfun/tests/' + name for name in
             (Path(__file__).name, 'test_btc5m_rr27_restart_refusals.py')}
    patch.setattr(restart.control, 'LIVE_PATHS', tuple(sorted(set(restart.control.LIVE_PATHS) | paths)))
    env, anchor, timeline = restart.rr27_public_ordinary_e(patch, capsys)
    assert env.collection.record['run_id'] == 'rr27-public-e'
    timeline[:] = [anchor + restart.dt.timedelta(hours=hours, seconds=2) for hours in (6, 12)]
    if risk == 'exit-loss':
        # E has no final; this is the only way to vary just exit_facts.stop_reason.
        return env, 'rr27-public-n2', 'PRE_NATIVE_CONTROL_CHANNEL_EXIT'
    with patch.context() as step:
        result = restart.rr27_public_next(env, step, capsys, 'rr27-public-n2')
    assert result['public_exit'] == 0 and result['controller_calls'] == 1
    assert result['qualification']['qualification']['kind'] == 'PRE_NATIVE_CONTROL_CHANNEL_EXIT'
    assert env.collection.record['run_id'] == 'rr27-public-n2'
    timeline[:] = [anchor + restart.dt.timedelta(hours=hours, seconds=3) for hours in (12, 18)]
    return env, 'rr27-public-n3', 'NORMAL_COMPLETE'


def _stop(reason):
    return ('MANUAL_STOP', 'TOTAL_CAP') if reason == 'TOTAL_CAP' else (reason, None)


def _prior_event(final, risk):
    event = copy.deepcopy(final)
    event.update(market_id=None, token=None, event_kind='recovery',
                 payload=dict(policy='COLD_START_REFUSE', state='ARMED', reason='NONE'))
    if risk in EARLY_TRUE:
        event['accounting']['loss_latched'] = True
    if risk == 'conflict-accounting':
        event['accounting'].update(status='CONFLICT', reason='FACT_CONFLICT')
    elif risk == 'loss-event':
        event.update(event_kind='loss_latch', payload=dict(
            latched=True, trigger_net_pnl_atoms=None, reason='LOSS_LATCH'))
    elif risk == 'stop-event' or risk.startswith('stop/'):
        reason, detail = _stop('LOSS_LATCH' if risk == 'stop-event' else risk.removeprefix('stop/'))
        event.update(event_kind='stop', payload=dict(
            stop_new_risk=True, reason=reason, takeover_required=True,
            alert_status='LOCAL_RECORDED', stop_detail=detail))
    else:
        assert risk == 'event-accounting'
    return event


def _variant(original, risk):
    """Preserve the real prefix and all unrelated final/ended fields, including completion."""
    started = live.strict_json(original['started.json'])
    ended = live.strict_json(original['ended.json'])
    lines = original['events.jsonl'].splitlines(keepends=True)
    changed = original.copy()
    if risk == 'exit-loss':
        assert not lines and ended['final_accounting'] is None and ended['final_event_seq'] is None
        assert ended['exit_facts']['stop_reason'] == 'PROCESS_FAILED'
        ended['exit_facts']['stop_reason'] = 'LOSS_LATCH'
    else:
        final = live.strict_json(lines.pop())
        assert final['event_kind'] == 'final' and final['event_seq'] == len(lines) + 1
        assert final['accounting']['loss_latched'] is False
        assert final['accounting']['status'] == 'COMPLETE' and final['accounting']['reason'] == 'NONE'
        assert final['payload']['stop_reason'] in ('DEADLINE', 'NONE', 'MANUAL_STOP')
        assert final['payload']['stop_detail'] is None
        if risk in HARD or risk == 'LOSS_LATCH':
            reason, detail = _stop(risk)
            final['payload'].update(stop_reason=reason, stop_detail=detail)
            ended['exit_facts']['stop_reason'] = reason
            ended['incomplete_detail'] = detail
        elif risk == 'final-accounting':
            final['accounting']['loss_latched'] = True
            ended['final_accounting']['loss_latched'] = True
        else:
            prior = _prior_event(final, risk)
            lines.append(live.canonical(prior) + b'\n')
            final['event_seq'] += 1
            ended['final_event_seq'] = final['event_seq']
        lines.append(live.canonical(final) + b'\n')
        changed['events.jsonl'] = b''.join(lines)
    changed['ended.json'] = live.canonical(ended) + b'\n'
    assert changed['ended.json'] != original['ended.json']
    assert (changed['events.jsonl'] == original['events.jsonl']) == (risk == 'exit-loss')
    return changed


def _check_sources(raw, risk):
    """Check the exact risk vector, independently of the launcher's reason projection."""
    started = live.strict_json(raw['started.json'])
    ended = live.strict_json(raw['ended.json'])
    events = [live.validate_live_event(live.EVENT_PREFIX + line, started['public_config_identity'])
              for line in raw['events.jsonl'].splitlines(keepends=True)]
    assert [event['event_seq'] for event in events] == list(range(1, len(events) + 1))
    assert all(event['run_id'] == started['run_id'] and
               event['risk_window_id'] == started['risk_window_id'] for event in events)
    if risk == 'exit-loss':
        assert not events and ended['exit_facts']['stop_reason'] == 'LOSS_LATCH'
        assert ended['final_accounting'] is None and ended['final_event_seq'] is None
        return
    final = events[-1]
    assert final['event_kind'] == 'final' and ended['final_event_seq'] == len(events)
    assert ended['final_accounting'] == final['accounting']
    assert ended['exit_facts']['stop_reason'] == final['payload']['stop_reason']
    assert ended['incomplete_detail'] == final['payload']['stop_detail']
    assert all(ended[key] == final['payload'][key] for key in
               ('execution_complete', 'cash_complete', 'audit_complete', 'takeover_required'))
    locks = [event['event_seq'] for event in events if event['accounting']['loss_latched']]
    conflicts = [event['event_seq'] for event in events if event['accounting']['status'] == 'CONFLICT'
                 or event['accounting']['reason'] == 'FACT_CONFLICT']
    assert locks == ([len(events) - 1] if risk in EARLY_TRUE else
                     [len(events)] if risk == 'final-accounting' else [])
    assert conflicts == ([len(events) - 1] if risk == 'conflict-accounting' else [])
    if risk in HARD or risk == 'LOSS_LATCH':
        assert (final['payload']['stop_reason'], final['payload']['stop_detail']) == _stop(risk)
    elif risk != 'final-accounting':
        prior = events[-2]
        assert final['accounting']['loss_latched'] is False
        assert final['accounting']['status'] == 'COMPLETE' and final['accounting']['reason'] == 'NONE'
        if risk == 'loss-event':
            assert prior['event_kind'] == 'loss_latch' and prior['payload']['latched'] is True
            assert prior['payload']['reason'] == 'LOSS_LATCH'
        elif risk in ('event-accounting', 'conflict-accounting'):
            assert prior['event_kind'] == 'recovery'
            if risk == 'conflict-accounting':
                assert prior['accounting']['status'] == 'CONFLICT'
                assert prior['accounting']['reason'] == 'FACT_CONFLICT'
        else:
            assert prior['event_kind'] == 'stop'
            code = 'LOSS_LATCH' if risk == 'stop-event' else risk.split('/')[1]
            assert (prior['payload']['reason'], prior['payload']['stop_detail']) == _stop(code)


def _at(node, function, line):
    return node is not None and node.tb_frame.f_code is function.__code__ and node.tb_lineno == line


def _sites(node, *expected):
    # Only the bounded predicate sites; no exception text, stack dump or frame locals.
    for function, line in expected:
        if not _at(node, function, line):
            return False
        node = node.tb_next
    return node is None


def _entry_failure(error, risk, stopped, requirement):
    node = error.__traceback__.tb_next  # observer -> original stopped window
    if risk in EARLY_TRUE:
        return (type(error) is live.LiveInvalid and error.reason == 'OUTPUT_INVALID'
                and _sites(node, (stopped, 1250), (live.LiveRelations.stage, 414),
                           (live.LiveRelations._apply, 423), (live.require, 73)))
    if type(error) is not launch.Refused or error.reason != TAKEOVER:
        return False
    if risk == 'final-accounting':
        return _sites(node, (stopped, 1378))
    if risk != 'exit-loss' or not _sites(node, (stopped, 1175), (launch._reusable_exit_window, 1127)):
        return False
    cause = error.__context__  # from None suppresses display, not the original Rejected
    recovery = restart.recovery
    return (type(cause) is recovery.Rejected and cause.reason == TAKEOVER
            and _sites(cause.__traceback__, (launch._reusable_exit_window, 1122),
                       (recovery.qualify_reusable_pre_send, 516), (recovery._reusable_bound, 608),
                       (recovery._require, 1681), (requirement, 149)))


def _exercise(monkeypatch, capsys, risk, stage):
    env, run, kind = _predecessor(monkeypatch, capsys, risk)
    old = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH
    old_bytes = activation.read_bytes()
    directory = env.root / old['run_id']  # retain predecessor root across a date change
    children = len(env.children)
    original = {name: (directory / name).read_bytes() for name in MACHINE}
    changed = _variant(original, risk)
    early = stage == 'entry' and risk in (*EARLY_TRUE, 'final-accounting', 'exit-loss')
    reason = 'LOSS_LATCH' if risk in LOSS else UNKNOWN
    line = 1744 if risk in LOSS else 1746 if risk == 'conflict-accounting' else 1784
    trace, failures, propagated, published, deleted = [], [], [], [], []
    safety_bytes = {}
    main, stopped = launch._main, launch._stopped_window
    requirement = restart.recovery._require
    scan, freeze = launch._read_predecessor_protection, launch._freeze_direct_sources
    fresh, replace = launch._restart_fresh, os.replace
    delete = env.collection.delete_one

    def inject():
        assert 'inject' not in trace
        for name in MACHINE:
            path = directory / name
            assert path.read_bytes() == original[name]
            if original[name] != changed[name]:
                assert not path.is_symlink() and path.stat().st_nlink == 1
                path.write_bytes(changed[name])
        trace.append('inject')

    def observe_main(args):
        trace.append('main')
        try:
            return main(args)
        except (launch.Refused, live.LiveInvalid) as error:
            site = 2214 if early else 2236 if stage in ('entry', 'first') else (
                2342 if stage == 'read2' else 2344)
            propagated.append(len(failures) == 1 and failures[0][0] is error
                              and _at(error.__traceback__.tb_next, main, site))
            raise

    def observe_window(*args, **kwargs):
        trace.append('qualify')
        try:
            return stopped(*args, **kwargs)
        except (launch.Refused, live.LiveInvalid) as error:
            failures.append((error, early and _entry_failure(error, risk, stopped, requirement)))
            raise

    def observe_freeze(qualification):
        rows = freeze(qualification)
        assert qualification['kind'] == kind
        expected = changed if stage == 'entry' else original
        for name in MACHINE:
            key = str((directory / name).relative_to(restart.ROOT))
            assert qualification['source_sha256'][key] == hashlib.sha256(expected[name]).hexdigest()
        trace.append('frozen')
        return rows

    def observe_scan(existing, raw, safety, now, **kwargs):
        if stage == 'first' and 'scan' not in trace:
            inject()
        assert existing == old and raw == old_bytes
        assert live.canonical(safety) + b'\n' == safety_bytes['attempt-reserved.json']
        trace.append('scan')
        try:
            result = scan(existing, raw, safety, now, **kwargs)
        except launch.Refused as error:
            node = error.__traceback__.tb_next
            failures.append((error, not early and type(error) is launch.Refused
                             and error.reason == reason and _at(node, scan, line)
                             and node.tb_next is None))
            raise
        rows, recovery = result
        assert recovery is None and len(rows) == len(MACHINE)
        assert {Path(path): data for path, data, _, _ in rows} == {
            directory / name: original[name] for name in MACHINE}
        return result

    def observe_fresh(*args, **kwargs):
        result = fresh(*args, **kwargs)
        operation = result['reusable_slot']['operation']
        trace.append(operation)
        if stage == 'read2' and operation == 'verify':
            inject()
        return result

    def observe_replace(source, target, *args, **kwargs):
        result = replace(source, target, *args, **kwargs)
        if target == activation:
            published.append(activation.read_bytes())
            trace.append('published')
        return result

    def observe_delete(query):
        result = delete(query)
        deleted.append((result.deleted_count, env.collection.record is None))
        trace.append('deleted')
        return result

    def before_main():
        source = env.root / (run + '-safety')
        for name in ('attempt-reserved.json', 'operator.json'):
            safety_bytes[name] = (source / name).read_bytes()
        safety = live.strict_json(safety_bytes['attempt-reserved.json'])
        assert safety['schema_version'] == 'btc5m-restart-safety-facts/3'
        assert safety['old_loss_latched'] is False and safety['other_hard_stop'] is False
        assert safety['old_run_id'] == old['run_id']
        assert safety['old_activation_sha256'] == hashlib.sha256(old_bytes).hexdigest()
        assert not (env.root / run).exists() and not (env.root / 'launch-attempts' / run).exists()
        # Install only after the helper's clean precheck. Delegate every callback once.
        enter = launch.launch

        def boundary(callback, name):
            def measured(*args, **kwargs):
                trace.append(name)
                if stage == name:
                    inject()
                return callback(*args, **kwargs)
            return measured

        def observe_launch(*args, **kwargs):
            for key, name in CALLBACKS.items():
                kwargs[key] = boundary(kwargs[key], name)
            return enter(*args, **kwargs)

        step.setattr(launch, 'launch', observe_launch)
        step.setattr(launch, '_stopped_window', observe_window)
        step.setattr(launch, '_freeze_direct_sources', observe_freeze)
        step.setattr(launch, '_read_predecessor_protection', observe_scan)
        step.setattr(launch, '_restart_fresh', observe_fresh)
        step.setattr(os, 'replace', observe_replace)
        if stage == 'entry':
            inject()

    with monkeypatch.context() as step:
        step.setattr(launch, '_main', observe_main)
        step.setattr(env.collection, 'delete_one', observe_delete)
        record = restart.rr27_public_next(env, step, capsys, run, before_main=before_main)
    assert record['qualification']['qualification']['kind'] == kind
    assert record['predecessor'] == old
    assert propagated == [True] and [matched for _, matched in failures] == [True]
    status = 'REFUSED_NO_RETRY'
    if early:
        reason = TAKEOVER
        if risk in EARLY_TRUE:
            status, reason = 'STOPPED_NO_RETRY', 'LAUNCH_PREPARATION_FAILED'
    assert record['public_exit'] == 1
    assert json.loads(record['stdout']) == {'status': status, 'reason': reason}
    assert trace == _expected_trace(stage, early)
    actual = {name: (directory / name).read_bytes() for name in MACHINE}
    assert all(actual[name] == changed[name] for name in MACHINE)
    _check_sources(actual, risk)
    assert all((env.root / (run + '-safety') / name).read_bytes() == raw
               for name, raw in safety_bytes.items())
    _check_effects(record, env, run, stage, old, old_bytes, published, deleted, children)


def _expected_trace(stage, early):
    prefix = ['main', 'qualify']
    if stage == 'entry':
        return ['inject', *prefix] + ([] if early else ['frozen', 'scan'])
    steps = {
        'first': ['scan', 'observe', 'scan', 'qualify', 'frozen', 'verify'],
        'read2': ['scan', 'qualify', 'frozen', 'activate'],
        'activate': ['scan', 'qualify', 'frozen', 'published', 'rotate'],
        'rotate': ['scan', 'qualify', 'frozen', 'deleted', 'dispatch'],
    }
    prefix.append('frozen')
    for previous in STAGES[:STAGES.index(stage)]:
        prefix.extend(steps[previous])
    return prefix + ['inject', 'scan']


def _check_effects(record, env, run, stage, old, old_bytes, published, deleted, children):
    reads = stage not in ('entry', 'first')
    publish = stage in ('rotate', 'dispatch')
    rotate = stage == 'dispatch'
    assert record['cold_reads'] == (2 if reads else 0)
    assert record['native_reader_exits'] == ([0] if reads else [])
    assert [[row['operation'] for row in batch] for batch in record['native_requests']] == (
        [['observe', 'verify']] if reads else [])
    assert len(record['native_receipts']) == int(reads)
    if reads:
        receipts = record['native_receipts'][0]
        assert [row['restart_preparation']['phase'] for row in receipts] == ['OBSERVATION', 'FINAL']
        slots = [row['reusable_slot'] for row in receipts]
        assert [slot['operation'] for slot in slots] == ['observe', 'verify']
        for slot in slots:
            assert slot['cache_before'] == {'bound_orders': [], 'history_proven': []}
            assert all(slot[key] == 0 for key in ('signatures', 'posts', 'reserves'))
    attempt = env.root / 'launch-attempts' / run
    assert attempt.exists() == reads and (attempt / 'attempt-reserved.json').exists() == reads
    assert record['effects'] == (['write_activation', 'rotate_barrier'] if publish else
                                 ['write_activation'] if stage == 'activate' else [])
    current = restart.guard.ACTIVATION_PATH.read_bytes()
    assert published == ([current] if publish else []) and (current != old_bytes) == publish
    assert not (attempt / 'next-activation.json').exists()
    backup = attempt / 'superseded-activation.json'
    assert backup.exists() == publish
    if publish:
        assert backup.read_bytes() == old_bytes
        assert live.strict_json(current)['risk_window_id'] == run + '-window'
    assert record['cas_attempts'] == ([old] if rotate else [])
    assert deleted == ([(1, True)] if rotate else [])
    assert env.collection.record == (None if rotate else old)
    rotation = attempt / 'barrier-rotation.json'
    assert rotation.exists() == rotate and (attempt / 'barrier-before-rotation.json').exists() == rotate
    if rotate:
        assert live.strict_json(rotation.read_bytes()) == dict(
            previous_run_id=old['run_id'], new_run_id=run, deleted_count=1, readback_absent=True)
    assert record['controller_calls'] == 0 and len(env.children) == children
    assert not (env.root / run).exists() and not (env.root / run / 'rr27-seed-consumption.json').exists()


@pytest.mark.parametrize('risk', RISKS)
@pytest.mark.parametrize('stage', STAGES)
def test_rr27_machine_protection(monkeypatch, capsys, measured_origin_rotation, stage: str,
                                 risk: str) -> None:
    """Exercise each F20 protection read after a clean, frozen direct qualification."""
    _exercise(monkeypatch, capsys, risk, stage)


@pytest.mark.parametrize('risk', RISKS)
def test_rr27_machine_entry(monkeypatch, capsys, measured_origin_rotation, risk: str) -> None:
    """Inject before public main and distinguish real qualification refusals from scans."""
    _exercise(monkeypatch, capsys, risk, 'entry')
