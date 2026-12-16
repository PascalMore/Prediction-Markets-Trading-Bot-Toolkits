"""E10: exercise original cold transport inputs on a fresh ordinary E, never a replayed origin."""
import copy
import hashlib
import json
from pathlib import Path

import pytest

import test_btc5m_reusable_restart as restart

launch, guard, live = restart.launch, restart.guard, restart.live
DRIFT = 'RESTART_APPROVAL_DRIFT'
OCCUPIED = 'RESTART_OCCUPANCY_UNKNOWN'
CASH = 'CASH_BUDGET_MISMATCH'
OWNER = 'AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH'
OPEN = 'RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED'
SLOTS = ('observe', 'verify', 'seed')
RUN = 'rr27-cold-binding'
# Preserve distinct causes even when public materialization maps them to the same exit.
FAILURES = {
    'machine_unknown': ('ReadUnavailable at eth_getBlockByNumber: UNKNOWN_BLOCK',) * 3,
    'pagination': ('READ_UNAVAILABLE:PAGINATION_LOOP',) * 2 + ('PAGINATION_LOOP',),
    'terminal_owner': (f'{OWNER}: {OWNER}',) * 2 + (OWNER,),
    'inflight': (f'{OPEN}: {OPEN}',) * 2 + ('HISTORY_NOT_CLOSED',),
    'redeemable': (OCCUPIED,) * 3,
    'bool/old_loss_latched/conflict': (OCCUPIED,) * 3,
    'bool/other_hard_stop/conflict': (OCCUPIED,) * 3,
    'bool/occupancy_known_clear/conflict': (OCCUPIED,) * 3,
    'cash_plus': (None, CASH, CASH),
    'cash_minus': (None, CASH, CASH),
    'gas_q1': (None, DRIFT, DRIFT),
    'K0': (None, CASH, CASH),
    'B': (None, DRIFT, DRIFT),
    'R': (None, DRIFT, DRIFT),
    'mode': (None, DRIFT, DRIFT),
    'deadline': (None, DRIFT, DRIFT),
    'mirror': (None, DRIFT, DRIFT),
    'expired': ('RESTART_APPROVAL_EXPIRED',) * 3,
    'replay': ('RESTART_APPROVAL_REPLAYED',) * 3,
    'latch': (OCCUPIED,) * 3,
    'source_shape': (DRIFT,) * 3,
    'identity': ('InvalidInput at run_context: ' + DRIFT, DRIFT, DRIFT),
    'declaration': (DRIFT, None, None),
    'chain': (DRIFT,) * 3,
    'account-mode': (DRIFT,) * 3,
    'signer': ('InvalidInput at run_context: ' + DRIFT, DRIFT, DRIFT),
    'deployment': (None, DRIFT, DRIFT),
    'old-candidate': (None, DRIFT, DRIFT),
    'old-activation': (None, DRIFT, DRIFT),
}
PARAMETERS = [(fault, SLOTS[index]) for fault, reasons in FAILURES.items()
              for index, reason in enumerate(reasons) if reason is not None]


def _bind_paths(patch):
    paths = {'tools/predictfun/tests/' + name for name in
             (Path(__file__).name, 'test_btc5m_rr27_restart_refusals.py')}
    bound = set(restart.control.LIVE_PATHS) | paths
    patch.setattr(restart.control, 'LIVE_PATHS', tuple(sorted(bound)))


def _current(patch, capsys):
    _bind_paths(patch)
    return restart.rr27_ordinary_e_environment(patch, capsys)


def _binding(directory, receipts):
    first = (directory / 'reconciliation-pass-1.json').read_bytes()
    assert live.strict_json(first) == receipts[0]
    raw = (directory / 'attempt-reserved.json').read_bytes()
    proof = live.strict_json(raw)['restart_preparation']
    assert proof['first_read_sha256'] == hashlib.sha256(first).hexdigest()
    approval = live.strict_json((directory / 'public-config.json').read_bytes())[launch.RESTART_KEY]
    assert approval['verified_evidence_sha256'] == hashlib.sha256(raw).hexdigest()
    assert approval['declared_orders'] == receipts[0]['reconciliation']['declared_orders']
    assert approval['cash_atoms'] == receipts[0]['account']['collateral_atoms']
    assert proof['current_takeover_facts_sha256'] == approval['current_takeover_facts_sha256']


@pytest.mark.parametrize('fault,stage', PARAMETERS)
def test_rr27_bound_native_input(monkeypatch, capsys, measured_origin_rotation, fault: str,
                                 stage: str) -> None:
    """F16/17/25/28: exercise the original frame/config or trader in the specified slot."""
    env = _current(monkeypatch, capsys)
    old = copy.deepcopy(env.collection.record)
    activation = guard.ACTIVATION_PATH.read_bytes()
    env.fault = (stage, fault)
    index = SLOTS.index(stage)
    reason = FAILURES[fault][index]
    responses = []
    response = restart.NativeBridge.response

    def measured(reader):
        result = response(reader)
        if 'refused' in result:
            responses.append(result['measurement'])
        return result

    monkeypatch.setattr(restart.NativeBridge, 'response', measured)
    children = len(env.children)
    try:
        if stage == 'seed':
            # Only the original seed transport calls this selector for the third slot.
            with pytest.raises(ValueError) as refused:
                restart.run_successor(env, monkeypatch, RUN, 0)
            bridge, = env.bridges
            failure = refused.value
            bridge.finish_refusal()
        else:
            read = restart.NativeBridge.read
            failures = []

            def cold(reader, operation, *args, **kwargs):
                reader.fault = env.fault
                try:
                    return read(reader, operation, *args, **kwargs)
                except ValueError as error:
                    failures.append((reader, error))
                    raise

            monkeypatch.setattr(restart.NativeBridge, 'read', cold)
            record = restart.rr27_public_next(env, monkeypatch, capsys, RUN)
            (bridge, failure), = failures
            assert record['public_exit'] == 1 and record['native_reader_exits'] == [0]
            assert json.loads(record['stdout']) == dict(
                status='STOPPED_NO_RETRY', reason='LAUNCH_PREPARATION_FAILED')
            assert record['cold_reads'] == index + 1
            assert record['controller_calls'] == 0 and len(env.children) == children
            assert record['effects'] == record['cas_attempts'] == []
        assert type(failure) is ValueError
        assert str(failure) == 'NATIVE_REFUSED:' + reason and bridge.refusal == reason
        assert bridge.process.returncode == 0
        assert [request['operation'] for request in bridge.requests] == list(SLOTS[:index + 1])
        assert [request['fault'] for request in bridge.requests] == [''] * index + [fault]
        assert [row['reusable_slot']['operation'] for row in bridge.receipts] == list(SLOTS[:index])
        for receipt in bridge.receipts:
            slot = receipt['reusable_slot']
            assert slot['cache_before'] == {'bound_orders': [], 'history_proven': []}
            assert all(slot[key] == 0 for key in ('signatures', 'posts', 'reserves'))
        measurement, = responses
        assert measurement['signatures'] == measurement['posts'] == 0
        broker_faults = {'machine_unknown', 'pagination', 'terminal_owner', 'inflight', 'redeemable',
                         'cash_plus', 'cash_minus', 'gas_q1', 'K0', 'identity', 'deployment',
                         'old-activation', 'old-candidate', 'signer'}
        assert len(measurement['runtime_states']) == int(stage == 'seed' and fault in broker_faults)
        for state in measurement['runtime_states']:
            assert state['attempts'] == state['nonzero_reserves'] == 0
            assert all(int(amount) == 0 for amount in state['reservations'])
        assert not Path(bridge.requests[-1]['output']).exists()
        directory = env.root / 'launch-attempts' / RUN
        assert (directory / 'attempt-reserved.json').exists() == (index > 0)
        if index:
            _binding(directory, bridge.receipts)
        dispatched = stage == 'seed'
        assert env.calls == (['rotate', 'arm', 'seed'] if dispatched else [])
        assert (activation != guard.ACTIVATION_PATH.read_bytes()) == dispatched
        assert (directory / 'barrier-rotation.json').exists() == dispatched
        if dispatched:
            assert env.collection.record['run_id'] == RUN
            second = (directory / 'reconciliation-pass-2.json').read_bytes()
            assert live.strict_json(second) == bridge.receipts[1]
        else:
            assert env.collection.record == old and not (env.root / RUN).exists()
    finally:
        for reader in env.bridges:
            reader.close()


@pytest.mark.parametrize('fault', ['deployment', 'old-candidate', 'old-activation'])
def test_rr27_observation_binding(monkeypatch, capsys, measured_origin_rotation, fault: str) -> None:
    """Separate a successful native observe from the Python frame comparison that rejects it."""
    env = _current(monkeypatch, capsys)
    old = copy.deepcopy(env.collection.record)
    activation = guard.ACTIVATION_PATH.read_bytes()
    fresh = launch._restart_fresh
    read = restart.NativeBridge.read
    finish = restart.NativeBridge.close
    observed = []

    def request(reader, operation, *args, **kwargs):
        reader.fault = ('observe', fault)
        return read(reader, operation, *args, **kwargs)

    def compare(*args, **kwargs):
        try:
            return fresh(*args, **kwargs)
        except ValueError as error:
            assert error.__traceback__ is not None
            node = error.__traceback__.tb_next
            assert node is not None and node.tb_frame.f_code is fresh.__code__
            observed.append((node.tb_lineno, str(error)))
            raise

    def close(reader):
        try:
            if observed and len(reader.receipts) == 1 and not hasattr(reader, 'refusal'):
                reader.finish_refusal()  # EOF, bounded wait, native test summary; no second request
        finally:
            finish(reader)

    monkeypatch.setattr(restart.NativeBridge, 'read', request)
    monkeypatch.setattr(restart.NativeBridge, 'close', close)
    monkeypatch.setattr(launch, '_restart_fresh', compare)
    record = restart.rr27_public_next(env, monkeypatch, capsys, RUN)
    assert observed == [(1568, DRIFT)]
    assert record['public_exit'] == record['cold_reads'] == 1
    assert json.loads(record['stdout']) == dict(
        status='STOPPED_NO_RETRY', reason='LAUNCH_PREPARATION_FAILED')
    assert record['native_reader_exits'] == [0]
    (sent,), = record['native_requests']
    (sample,), = record['native_receipts']
    assert sent['fault'] == fault and sent['operation'] == 'observe'
    assert sample['restart_preparation']['phase'] == 'OBSERVATION'
    assert all(sample['reusable_slot'][key] == 0 for key in ('signatures', 'posts', 'reserves'))
    assert env.collection.record == old and guard.ACTIVATION_PATH.read_bytes() == activation
    assert record['controller_calls'] == 0 and record['effects'] == record['cas_attempts'] == []
    assert env.calls == [] and not (env.root / 'launch-attempts' / RUN).exists()
    assert not (env.root / RUN).exists()


NOT_COMPLETE = 'RECONCILIATION_NOT_COMPLETE'
FACTS = 'RECONCILIATION_FACTS'
# Expected first site in the unmodified launcher, not the legacy wrapper's reason.
DELIVERY_GATES = {
    'native1': (1548, NOT_COMPLETE),
    'native4': (1548, NOT_COMPLETE),
    'incomplete': (1488, NOT_COMPLETE),
    'unexplained': (1488, NOT_COMPLETE),
    'history-open': (1488, NOT_COMPLETE),
    'stale': (1556, 'STALE_RECONCILIATION'),
    'account': (1484, FACTS),
    'declarations': (1484, FACTS),
    'pagination': (1484, FACTS),
    'not-read-only': (1484, FACTS),
    'positions-nonempty': (1484, FACTS),
    'positions-missing': (1911, 'RECONCILIATION_DRIFT'),
    'positions-null': (1484, FACTS),
    'open_orders-nonempty': (1484, FACTS),
    'open_orders-missing': (1481, 'open_orders'),
    'open_orders-null': (1484, FACTS),
    'missing-history': (1911, 'RECONCILIATION_DRIFT'),
    'null-history': (2385, FACTS),
    'gas': (1496, 'CASH_OR_GAS_UNAVAILABLE'),
    'gas-drift': (1904, 'NATIVE_REFUSED:' + DRIFT),
    'cash-plus': (1904, 'NATIVE_REFUSED:' + CASH),
    'cash-minus': (1874, CASH),
}
RAW_READS = {
    'gas': 'r27-low-gas', 'gas-drift': 'r27-gas-drift',
    'cash-plus': 'r27-first-plus', 'cash-minus': 'r27-first-minus',
}
TRANSPORT_STATUS = {'native1': 1, 'native4': 4}
DELIVERIES = [(fault, boundary) for fault in DELIVERY_GATES for boundary in (1, 2)
              if not (boundary == 1 and fault in ('null-history', 'gas-drift'))
              and not (boundary == 2 and fault in ('cash-plus', 'cash-minus'))]


def _delivery_delta(fault, sample, orders, prior):
    account, reconciliation = sample['account'], sample['reconciliation']
    current = sample['restart_preparation']['current_takeover_facts']['account_facts']
    assert sample['read_only'] is (fault != 'not-read-only')
    assert sample['account_identity']['chain_id'] == (1 if fault == 'account' else 56)
    assert reconciliation['complete'] is (fault != 'incomplete')
    assert reconciliation['positions_match_history'] is (fault != 'history-open')
    assert reconciliation['declared_orders'] == (orders[::-1] if fault == 'declarations' else orders)
    assert account['pagination_complete'] is (fault != 'pagination')
    assert account['positions_explained'] is (fault != 'unexplained')
    for key in ('positions', 'open_orders', 'claimed_win'):
        if fault == key + '-missing' or (key == 'claimed_win' and fault == 'missing-history'):
            assert key not in account
        elif fault == key + '-null':
            assert account[key] is None
        else:
            assert account[key] == ([{}] if fault == key + '-nonempty' else [])
    if fault == 'null-history':
        assert account['settled_zero'] is None
    else:
        assert len(account['settled_zero']) == 2
    if fault == 'stale':
        assert sample['observation'] == prior
    step = {'cash-plus': 1, 'cash-minus': -1}.get(fault, 0)
    assert account['collateral_atoms'] == current['collateral_atoms'] == str(98 * 10**18 + step)
    gas = launch.MIN_GAS_ATOMS - 1 if fault == 'gas' else 3 * 10**15
    assert account['gas_atoms'] == current['gas_atoms'] == str(gas)


@pytest.mark.parametrize('fault,boundary', DELIVERIES)
def test_rr27_cold_delivery(monkeypatch, capsys, measured_origin_rotation, fault: str,
                            boundary: int) -> None:
    """Single input on one real cold read; distinguish transport, reader and public exits."""
    env = _current(monkeypatch, capsys)
    old = copy.deepcopy(env.collection.record)
    activation = guard.ACTIVATION_PATH.read_bytes()
    children = len(env.children)
    prior = None
    if fault == 'stale':
        path = env.root / 'launch-attempts/rr27-public-e/reconciliation-pass-1.json'
        prior = live.strict_json(path.read_bytes())['observation']
    status = TRANSPORT_STATUS.get(fault, 0)
    selector = '' if status else RAW_READS.get(fault, 'r27-e10-' + fault)
    stage = SLOTS[boundary - 1]
    original_read = restart.NativeBridge.read
    prepare = launch._prepare_startup_equity
    failures, captures, delivered, refusals = [], [], [], []
    response = restart.NativeBridge.response

    def measured(reader):
        answer = response(reader)
        if 'refused' in answer:
            proof = answer['measurement']
            assert proof['signatures'] == proof['posts'] == 0
            assert proof['runtime_states'] == []
            refusals.append(answer['refused'])
        return answer

    def cold(reader, operation, *args, **kwargs):
        reader.fault = (stage, selector)
        return original_read(reader, operation, *args, **kwargs)

    def observe(*args, **kwargs):
        try:
            return prepare(*args, **kwargs)
        except Exception as error:
            sites = []
            node = error.__traceback__
            while node is not None:
                if node.tb_frame.f_code in (prepare.__code__, launch._restart_fresh.__code__,
                                            launch._cash_snapshot.__code__, launch._account_facts.__code__,
                                            launch._bind_zero.__code__):
                    sites.append(node.tb_lineno)
                node = node.tb_next
            failures.append((type(error), error.args, sites))
            raise

    def install():
        signer = restart.control.local_signer
        reconcile = signer.reconcile_account

        def transport(config, rpc_url, orders, output, **kwargs):
            result = reconcile(config, rpc_url, orders, output, **kwargs)
            raw = output.read_bytes()
            assert result['exit_code'] == 0 and live.strict_json(raw) == result['projection']
            captures.append((result, output, raw))
            if len(captures) == boundary and status:
                delivered.append(status)
                return {**result, 'exit_code': status}
            return result

        def unexpected_launch(*args, **kwargs):
            pytest.fail('cold negative control reached launch before refusal')

        monkeypatch.setattr(signer, 'reconcile_account', transport)
        monkeypatch.setattr(restart.NativeBridge, 'read', cold)
        monkeypatch.setattr(launch, '_prepare_startup_equity', observe)
        monkeypatch.setattr(launch, 'launch', unexpected_launch)

    # A one-read Python stop sends EOF rather than killing a successful native reader.
    close = restart.NativeBridge.close

    def finish(reader):
        try:
            if failures and len(reader.requests) == len(reader.receipts) == 1:
                reader.finish_refusal()
        finally:
            close(reader)

    monkeypatch.setattr(restart.NativeBridge, 'close', finish)
    monkeypatch.setattr(restart.NativeBridge, 'response', measured)
    record = restart.rr27_public_next(env, monkeypatch, capsys, RUN, before_main=install)
    site, reason = DELIVERY_GATES[fault]
    if fault == 'gas' and boundary == 2:
        site, reason = 1904, 'NATIVE_REFUSED:' + DRIFT
    assert refusals == ([reason.removeprefix('NATIVE_REFUSED:')] if site == 1904 else [])
    count = 2 if site in (1904, 1911) else boundary
    error_type = {1481: KeyError, 1874: ValueError, 1904: ValueError}.get(site, launch.Refused)
    caller = 1843 if boundary == 1 else 1905
    sites = [site] if site in (1874, 1904, 1911) else [caller, site]
    if site in (1481, 1484, 1488, 1496):
        sites.insert(1, 1564)
    elif fault == 'null-history':
        sites = [1908, site]
    assert failures == [(error_type, (reason,), sites)]
    public = (dict(status='REFUSED_NO_RETRY', reason=reason) if error_type is launch.Refused else
              dict(status='STOPPED_NO_RETRY', reason='LAUNCH_PREPARATION_FAILED'))
    assert record['public_exit'] == 1 and json.loads(record['stdout']) == public
    assert record['cold_reads'] == count and record['native_reader_exits'] == [0]
    assert delivered == ([status] if status else [])
    requests, = record['native_requests']
    receipts, = record['native_receipts']
    assert [item['operation'] for item in requests] == list(SLOTS[:count])
    assert [item['fault'] for item in requests] == [selector if op == stage else ''
                                                   for op in SLOTS[:count]]
    assert len(captures) == len(receipts) == count - int(site == 1904)
    orders = record['qualification']['orders']
    assert len(orders) == len(set(orders)) == 2
    for index, (result, output, raw) in enumerate(captures):
        assert result['exit_code'] == 0 and result['projection'] is receipts[index]
        assert output.read_bytes() == raw and live.strict_json(raw) == receipts[index]
        slot = receipts[index]['reusable_slot']
        assert slot['operation'] == SLOTS[index]
        assert slot['cache_before'] == {'bound_orders': [], 'history_proven': []}
        assert all(slot[key] == 0 for key in ('signatures', 'posts', 'reserves'))
        assert slot['transport_rpc'] > 0 and slot['transport_rest'] > 0
        _delivery_delta(fault if index + 1 == boundary else '', receipts[index], orders, prior)
    directory = env.root / 'launch-attempts' / RUN
    assert directory.exists() == (count == 2)
    if count == 2:
        _binding(directory, receipts)
        assert (directory / 'reconciliation-pass-2.json').exists() == (site != 1904)
        assert not (directory / 'reconciliation.json').exists()
        assert not (directory / 'pre-send-exit-recovery.json').exists()
        assert not (directory / 'superseded-activation.json').exists()
        assert not (directory / 'barrier-rotation.json').exists()
    assert record['controller_calls'] == 0 and len(env.children) == children
    assert record['effects'] == record['cas_attempts'] == env.calls == []
    assert guard.ACTIVATION_PATH.read_bytes() == activation and env.collection.record == old
    assert not (env.root / RUN).exists()


def _check_zero_delivery(sample, mutation):
    facts = sample['restart_preparation']['current_takeover_facts']['account_facts']
    fields = ('token', 'market_id', 'oracle_status', 'trading_status', 'outcome_status',
              'payout_millionths')
    original = [{key: row[key] for key in fields} for row in facts['settled_zero']]
    assert len(original) == 2 and all(row['token'] != '99' for row in original)
    rows = sample['account']['settled_zero']
    if mutation == 'removed':
        assert len(rows) == 1 and rows[0] in original
        return
    if mutation == 'duplicate':
        assert rows[2:] == [rows[0]]
    elif mutation == 'unseen':
        assert rows[2:] == [{**rows[0], 'token': '99'}]
    else:
        assert len(rows) == 2
    assert sorted(map(live.canonical, rows[:2])) == sorted(map(live.canonical, original))


@pytest.mark.parametrize('fault,boundary', [
    ('duplicate-read', 2), ('removed', 1), ('duplicate', 1), ('unseen', 2),
])
def test_rr27_history_delivery(monkeypatch, capsys, measured_origin_rotation, tmp_path: Path,
                               fault: str, boundary: int) -> None:
    """Exercise Current's own gates, retaining the original history rejection obligation."""
    import btc5m_startup_equity as equity

    env = _current(monkeypatch, capsys)
    old = copy.deepcopy(env.collection.record)
    activation = guard.ACTIVATION_PATH.read_bytes()
    children = len(env.children)
    replay = fault == 'duplicate-read'
    capture = tmp_path / 'rr27-verify-capture.json'
    read = restart.NativeBridge.read
    prepare = launch._prepare_startup_equity
    captures, failures = [], []
    selectors = ['r27-e10-' + fault if not replay and index >= boundary else ''
                 for index in (1, 2)]

    class ReachedLaunch(BaseException):
        """Escape main's Exception boundary without manufacturing a public exit."""

    def cold(reader, operation, *args, **kwargs):
        index = len(reader.requests)
        assert operation == SLOTS[index]
        reader.fault = (operation, selectors[index])
        return read(reader, operation, *args, **kwargs)

    def observe(*args, **kwargs):
        try:
            return prepare(*args, **kwargs)
        except Exception as error:
            sites = []
            node = error.__traceback__
            while node is not None:
                sites.append((node.tb_frame.f_code, node.tb_lineno))
                node = node.tb_next
            failures.append((type(error), error.args, sites[1:]))
            raise

    def install():
        signer = restart.control.local_signer
        reconcile = signer.reconcile_account

        def transport(config, rpc_url, orders, output, **kwargs):
            redirect = replay and len(captures) == 1
            target = capture if redirect else output
            if redirect:
                assert 'observation_intent' not in kwargs
                assert all(not parent.is_symlink() for parent in target.parents)
                assert not target.exists() and not target.is_symlink()
            result = reconcile(config, rpc_url, orders, target, **kwargs)
            raw = live._read_file(target, 1048576)
            assert result['exit_code'] == 0 and live.strict_json(raw) == result['projection']
            captures.append((target, raw, result['projection']))
            if not redirect:
                return result
            assert target.lstat().st_nlink == 1 and not target.is_symlink()
            assert result['projection']['restart_preparation']['phase'] == 'FINAL'
            first = captures[0][1]
            live._create_file(output, first)
            return {**result, 'projection': live.strict_json(first)}

        def stop(*args, **kwargs):
            raise ReachedLaunch

        monkeypatch.setattr(signer, 'reconcile_account', transport)
        monkeypatch.setattr(restart.NativeBridge, 'read', cold)
        monkeypatch.setattr(launch, '_prepare_startup_equity', observe)
        monkeypatch.setattr(launch, 'launch', stop)

    close = restart.NativeBridge.close

    def finish(reader):
        try:
            if reader.process.poll() is None and not reader.process.stdin.closed:
                if len(reader.receipts) == 2:
                    reader.finish()
                elif len(reader.requests) == len(reader.receipts) == 1:
                    reader.finish_refusal()
        finally:
            close(reader)

    monkeypatch.setattr(restart.NativeBridge, 'close', finish)
    try:
        record = restart.rr27_public_next(env, monkeypatch, capsys, RUN, before_main=install)
    except ReachedLaunch:
        record = None

    reader = env.readers[0]
    count = len(reader.requests)
    assert count in (1, 2) and count == len(captures) == len(reader.receipts)
    assert reader.process.returncode == 0
    assert [request['operation'] for request in reader.requests] == list(SLOTS[:count])
    assert [request['fault'] for request in reader.requests] == selectors[:count]
    orders = reader.metadata['orders']
    assert len(set(orders)) == len(orders) == 2
    directory = env.root / 'launch-attempts' / RUN
    assert directory.exists() == (count == 2)
    assert not (env.root / RUN).exists() and len(env.children) == children
    assert env.calls == [] and env.collection.record == old
    assert guard.ACTIVATION_PATH.read_bytes() == activation
    for name in ('superseded-activation', 'next-activation', 'barrier-rotation',
                 'pre-send-exit-recovery'):
        assert not (directory / (name + '.json')).exists()
    for index, (target, raw, sample) in enumerate(captures):
        assert target.read_bytes() == raw and sample is reader.receipts[index]
        assert sample['reconciliation']['declared_orders'] == orders
        assert sample['restart_preparation']['phase'] == ('OBSERVATION', 'FINAL')[index]
        slot = sample['reusable_slot']
        assert slot['operation'] == SLOTS[index]
        assert slot['cache_before'] == {'bound_orders': [], 'history_proven': []}
        assert slot['transport_rpc'] > 0 and slot['transport_rest'] > 0
        assert slot['signatures'] == slot['posts'] == slot['reserves'] == 0
        _check_zero_delivery(sample, fault if selectors[index] else '')
    if count == 2:
        _binding(directory, reader.receipts)
        first, second = reader.receipts
        assert (directory / 'reconciliation-pass-1.json').read_bytes() == captures[0][1]
        delivered = (directory / 'reconciliation-pass-2.json').read_bytes()
        assert delivered == captures[0 if replay else 1][1]
        assert reader.requests[1]['config'] == str(directory / 'public-config.json')
        assert reader.requests[0]['test_utc'] == reader.requests[1]['test_utc']
        for key in ('current_takeover_facts', 'current_takeover_facts_sha256'):
            assert first['restart_preparation'][key] == second['restart_preparation'][key]
    persisted = directory / 'reconciliation.json'
    if record is None:
        assert count == 2 and not failures
        assert live.strict_json(persisted.read_bytes())['account'] == reader.receipts[1]['account']
        raise AssertionError(
            f'{fault}: launch reached after two reads and reconciliation; no public refusal'
        )
    assert record['qualification']['orders'] == orders and record['cold_reads'] == count
    assert record['controller_calls'] == 0 and record['effects'] == record['cas_attempts'] == []
    assert record['public_exit'] == 1 and not persisted.exists()
    public = json.loads(record['stdout'])
    if replay:
        assert count == 2 and captures[1][0] == capture
        assert failures == [(ValueError, (DRIFT,), [
            (prepare.__code__, 1907), (equity.verify_preparation.__code__, 532),
            (equity._verify_current_preparation.__code__, 671), (equity._keys.__code__, 229),
            (equity._require.__code__, 39),
        ])]
        assert public == dict(status='STOPPED_NO_RETRY', reason='LAUNCH_PREPARATION_FAILED')
    else:
        assert count == boundary
        sites = [(prepare.__code__, 1908)] if fault == 'unseen' else [
            (prepare.__code__, 1843), (launch._restart_fresh.__code__, 1568),
            (launch._verify_observation.__code__, 2393),
        ]
        sites.append((launch._bind_zero.__code__, 2385))
        reason = 'HISTORY_REQUIRES_TAKEOVER'
        assert failures == [(launch.Refused, (reason,), sites)]
        assert public == dict(status='REFUSED_NO_RETRY', reason=reason)


def test_rr27_zero_projection() -> None:
    """Compare only the shared fields against ordered, already verified Q1 rows."""
    import btc5m_startup_equity as equity

    first = dict(token='2', market_id=1, oracle_status='RESOLVED', trading_status='CLOSED',
                 outcome_status='LOST', payout_millionths=0)
    second = dict(first, token='10', market_id=2)
    expected = [dict(first, inventory_atoms='3'), dict(second, inventory_atoms='4')]
    original = copy.deepcopy(expected)
    check = equity.zero_projection_error
    assert check({'settled_zero': []}, []) is None
    assert check({'settled_zero': [second, first]}, expected) is None
    assert expected == original
    unknown = dict(first, token='99')
    for rows in ([first], [first, second, unknown], [first, second, first],
                 [first, first], [first, unknown]):
        assert check({'settled_zero': rows}, expected) == 'HISTORY_REQUIRES_TAKEOVER'
    changes = dict(token='3', market_id=3, oracle_status='PENDING', trading_status='OPEN',
                   outcome_status='WON', payout_millionths=1)
    for key, changed in changes.items():
        altered = {**first, key: changed}
        assert check({'settled_zero': [altered, second]}, expected) == 'HISTORY_REQUIRES_TAKEOVER'
        missing = first.copy()
        del missing[key]
        for invalid in (missing, {**first, key: None}, {**first, key: False}, {**first, key: True},
                        {**first, key: 1 if isinstance(changed, str) else str(changed)}):
            assert check({'settled_zero': [invalid, second]}, expected) == FACTS
    assert check({}, []) == FACTS
    for malformed in (None, {}, (), [None], [[]], [dict(first, extra=1)]):
        assert check({'settled_zero': malformed}, expected) == FACTS


def _mixed_history(env, run, orders, *, seeded):
    reader = env.readers[0]
    assert reader.metadata['orders'] == orders
    assert [item['operation'] for item in reader.requests] == ['observe', 'verify']
    assert all(item['fault'] == '' for item in reader.requests)
    first, second = reader.receipts
    directory = env.root / 'launch-attempts' / run
    _binding(directory, reader.receipts)
    assert live.strict_json((directory / 'reconciliation-pass-2.json').read_bytes()) == second
    approval = live.strict_json((directory / 'public-config.json').read_bytes())[launch.RESTART_KEY]
    assert approval['declared_orders'] == orders
    assert approval['current_takeover_evidence']['declared_orders'] == orders
    preparations, accounts, slots = [], [], []
    for row in (first, second):
        assert row['reconciliation']['declared_orders'] == orders
        preparations.append(row['restart_preparation'])
        accounts.append(row['account'])
        slots.append(row['reusable_slot'])
    if seeded:
        seed = live.strict_json((env.root / run / 'rr27-seed-consumption.json').read_bytes())
        witness = seed['witness']
        assert seed['run_id'] == run and witness['phase'] == 'SEED'
        assert witness['qualify_calls'] == witness['success_calls'] == 1
        assert witness['same_instance'] and witness['success_same_instance']
        assert not witness['recovery'] and not witness['success_recovery']
        assert seed['context_before'] == seed['context_after']
        assert seed['context_before']['reconciled_orders'] == orders
        assert seed['claims'] == seed['attempts'] == 0 and seed['opening_claim_cash'] == '0'
        assert seed['accounting_cash_atoms'] == approval['budget_atoms'] == str(98 * 10**18)
        assert seed['baseline_open_orders'] == [] and seed['seed_snapshot']['complete']
        assert all(int(value) == 0 for value in seed['reservations'])
        preparations.append(witness['seed_preparation'])
        accounts.append(seed['seed_snapshot'])
        slots.append(seed)
    for index, slot in enumerate(slots):
        assert slot['cache_before'] == {'bound_orders': [], 'history_proven': []}
        assert slot['signatures'] == slot['posts'] == 0
        counts = slot['transport']
        assert all(counts['rest_success:GET:/orders/' + order] == 3 for order in orders)
        assert all(counts['rest_success:GET:matches:' + order] == 1 for order in orders)
        assert counts['rpc_success:eth_getTransactionReceipt'] >= 8
        assert all(counts[f'mixed_receipt:{index}'] >= 2 for index in range(4))
        assert counts['rpc_success:eth_getBlockByNumber'] > 0
        assert not any(value for key, value in counts.items() if key.startswith('rest_request:POST:'))
        original = counts.get('mixed_global_original', 0)
        permuted = counts.get('mixed_global_permuted', 0)
        assert original + permuted == counts['rest_success:GET:matches:global'] > 0
        assert (original == 0) == (index == 1) and (permuted > 0) == (index == 1)
    facts = preparations[0]['current_takeover_facts']
    for preparation in preparations:
        value = preparation['current_takeover_facts']
        assert value == facts and 'recovery_result' not in preparation
        digest = hashlib.sha256(live.canonical(value) + b'\n').hexdigest()
        assert digest == preparation['current_takeover_facts_sha256'] == approval['current_takeover_facts_sha256']
    current = facts['account_facts']
    zeros, retired = current['settled_zero'], current['retired_history_claims']
    assert [row['token'] for row in zeros] == ['1000', '1004']
    assert [row['token'] for row in retired] == ['1002', '1006']
    # Each order has the two original fills. Shared-token control: two such orders net 19.8.
    inventory = str(19_800_000_000_000_000_000 // 2)
    for index, row in enumerate((zeros[0], retired[0], zeros[1], retired[1])):
        assert row['market_id'] == 2000 + index and row['condition_id'] == '0x' + 'cc' * 32
        assert row['yes_token'] == row['token'] and row['no_token'] == str(1001 + 2 * index)
        assert row['inventory_atoms'] == inventory and row['chain_inventory_atoms'] == '0'
        if index % 2:
            assert row['payout_millionths'] == 1_000_000 and row['claim_atoms'] == inventory
        else:
            assert row['payout_millionths'] == 0 and 'claim_atoms' not in row
    fields = ('token', 'market_id', 'oracle_status', 'trading_status', 'outcome_status', 'payout_millionths')
    expected = sorted(tuple(row[key] for key in fields) for row in zeros)
    for account in accounts:
        assert account['claimed_win'] == account['positions'] == [] and account['positions_explained']
        assert account['collateral_atoms'] == current['collateral_atoms'] == approval['cash_atoms']
        assert account['gas_atoms'] == current['gas_atoms']
        assert sorted(tuple(row[key] for key in fields) for row in account['settled_zero']) == expected


def test_rr27_mixed_raw_history(monkeypatch, capsys, measured_origin_rotation) -> None:
    """C only: permute global raw order groups, not Q1, D, or paid claims."""
    _bind_paths(monkeypatch)
    assert restart.os.environ.get('RR27_EXPIRY_TEST_CASE', 'normal-origin') == 'normal-origin'
    orders = ['0x' + f'{30000 + index:064x}' for index in range(4)]
    pair = restart.RR27_PUBLIC_PREFIX + 'rr27_public_account_pair_probe'
    history = restart.RR27_PUBLIC_PREFIX + 'rr27_public_cash_pending_history_probe'
    selected, windows = [], []
    popen = restart.subprocess.Popen
    bootstrap = restart.bootstrap_public_history
    successor = restart.rr27_public_next

    def mixed(command, **options):
        # Only the two named lib-tests receive this existing fixture input. The
        # supervised test child's environment is separate from the pair reader's.
        if (isinstance(command, list) and len(command) > 1
                and command[0] == restart.os.environ['R25_NATIVE_TEST_BINARY']
                and command[1] in (pair, history)):
            assert not options['env'].get('RR27_PUBLIC_RAW_FAULT')
            options['env']['RR27_PUBLIC_RAW_FAULT'] = 'mixed'
            selected.append(command[1])
        return popen(command, **options)

    def origin(patch):
        env = bootstrap(patch)
        _mixed_history(env, 'rr27-public-origin', orders, seeded=True)
        return env

    def next_window(env, step, capture, run, **kwargs):
        record = successor(env, step, capture, run, **kwargs)
        assert record['qualification']['orders'] == orders
        _mixed_history(env, run, orders, seeded=run != 'rr27-public-e')
        windows.append(run)
        return record

    monkeypatch.setattr(restart.subprocess, 'Popen', mixed)
    monkeypatch.setattr(restart, 'bootstrap_public_history', origin)
    monkeypatch.setattr(restart, 'rr27_public_next', next_window)
    restart.test_rr27_public_e_n2_n3(monkeypatch, capsys)
    assert windows == ['rr27-public-e', 'rr27-public-n2', 'rr27-public-n3']
    assert selected == [pair, history, pair, pair, history, pair, history]


@pytest.mark.parametrize('boundary', [1, 2])
def test_rr27_prior_envelope(boundary: int) -> None:
    """B only: move a complete earlier public envelope, including its two block anchors."""
    import test_btc5m_pre_send_exit_recovery as samples

    recovery = restart.recovery
    reads, arguments = samples.public_account_read_pair_case()
    previous, prior = samples.public_account_read_pair_case()
    elapsed = restart.dt.timedelta(seconds=60)
    for row in previous:
        observation = row['observation']
        for item, key in ((observation, 'started_at'), (observation, 'finished_at'),
                          (observation['block_before'], 'time_utc'),
                          (observation['block_after'], 'time_utc')):
            item[key] = (restart.dt.datetime.fromisoformat(item[key]) - elapsed).isoformat()
    for key in ('earliest', 'reserve'):
        instant = prior[key]
        assert isinstance(instant, restart.dt.datetime)
        prior[key] = instant - elapsed
    assert recovery._check_account_read_pair(*previous, **prior) == prior['expected_history']
    assert recovery._check_account_read_pair(*reads, **arguments) == arguments['expected_history']
    reads[boundary - 1]['observation'] = copy.deepcopy(previous[0]['observation'])
    earliest, reserve, age = arguments['earliest'], arguments['reserve'], arguments['max_age']
    assert isinstance(earliest, restart.dt.datetime) and isinstance(reserve, restart.dt.datetime)
    assert type(age) is int
    with pytest.raises(recovery.Rejected, match='^STALE_RECONCILIATION$'):
        recovery.sample(reads[boundary - 1], earliest=earliest, now=reserve, max_age=age)
    with pytest.raises(recovery.Rejected, match='^HISTORY_REQUIRES_TAKEOVER$'):
        recovery._check_account_read_pair(*reads, **arguments)


@pytest.mark.parametrize('fault,boundary', [
    ('reordered', 1), ('removed', 1), ('duplicate', 1), ('unseen', 2),
    ('changed-record', 2), ('equal-sum', 1), ('equal-sum', 2), ('missing-history', 1),
    ('null-history', 2), ('declarations', 1), ('declarations', 2),
])
def test_rr27_history_multiset(fault: str, boundary: int) -> None:
    """G4 B only: freeze both nonempty multisets separately from the ordered declaration."""
    import test_btc5m_pre_send_exit_recovery as samples

    recovery = restart.recovery
    ledger = {
        'claimed_win': [dict(token_id='1', inventory_atoms='7', claim_atoms='7'),
                        dict(token_id='2', inventory_atoms='11', claim_atoms='11')],
        'settled_zero': [dict(token_id='3', inventory_atoms='13', claim_atoms='0'),
                         dict(token_id='4', inventory_atoms='17', claim_atoms='0')],
    }
    frozen = {key: sorted(live.canonical(row) for row in rows) for key, rows in ledger.items()}
    assert recovery.history(ledger) == frozen
    reads, arguments = samples.public_account_read_pair_case()
    for value in reads:
        value['account']['settled_zero'].append(ledger['settled_zero'][1].copy())
        assert all(value['account'][key] == rows for key, rows in ledger.items())
    arguments['expected_history'] = frozen
    basis = {'history': frozen}
    assert recovery._check_account_read_pair(*reads, **arguments) == frozen
    for sample in reads[boundary - 1:]:
        account = sample['account']
        zeros, claims = account['settled_zero'], account['claimed_win']
        if fault == 'reordered':
            (zeros if sample is reads[0] else claims).reverse()
        elif fault == 'removed':
            zeros.pop()
            assert zeros == ledger['settled_zero'][:1]
        elif fault == 'duplicate':
            zeros.append(zeros[0].copy())
        elif fault == 'unseen':
            zeros.append(dict(zeros[0], token_id='99'))
            assert zeros[-1] == dict(ledger['settled_zero'][0], token_id='99')
        elif fault == 'changed-record':
            claims[0]['inventory_atoms'] = '1'
        elif fault == 'equal-sum':
            claims[0]['claim_atoms'], claims[1]['claim_atoms'] = '8', '10'
            assert sum(int(item['claim_atoms']) for item in claims) == 18
        elif fault == 'missing-history':
            del account['claimed_win']
        elif fault == 'null-history':
            account['settled_zero'] = None
        else:
            sample['reconciliation']['declared_orders'].reverse()
    if fault == 'reordered':
        assert reads[0]['account']['settled_zero'] != ledger['settled_zero']
        assert reads[1]['account']['claimed_win'] != ledger['claimed_win']
        assert all(recovery.fresh_history_matches(basis, sample) for sample in reads)
        assert recovery._check_account_read_pair(*reads, **arguments) == frozen
        return
    target = reads[boundary - 1]
    if fault in ('missing-history', 'null-history'):
        with pytest.raises(recovery.Rejected, match='^RECONCILIATION_FACTS$'):
            recovery.fresh_history_matches(basis, target)
    else:
        assert recovery.fresh_history_matches(basis, target) == (fault == 'declarations')
    with pytest.raises(recovery.Rejected, match='^HISTORY_REQUIRES_TAKEOVER$'):
        recovery._check_account_read_pair(*reads, **arguments)


def test_rr27_second_raw_order(monkeypatch, capsys, measured_origin_rotation) -> None:
    """G6: both native reads complete; only the second file is replaced before raw comparison."""
    env = _current(monkeypatch, capsys)
    old = copy.deepcopy(env.collection.record)
    baseline = guard.ACTIVATION_PATH.read_bytes()
    fresh = launch._restart_fresh
    inputs, sites = [], []

    def compare(result, output, *args, **kwargs):
        raw = output.read_bytes()
        assert live.strict_json(raw) == result['projection']
        inputs.append(raw)
        if len(inputs) == 2:
            assert inputs[0] != inputs[1]
            output.write_bytes(inputs[0])
        try:
            return fresh(result, output, *args, **kwargs)
        except launch.Refused as error:
            assert error.__traceback__ is not None
            node = error.__traceback__.tb_next
            sites.append(node is not None and node.tb_frame.f_code is fresh.__code__
                         and node.tb_lineno == 1551 and node.tb_next is None
                         and error.reason == 'RECONCILIATION_DRIFT')
            raise

    monkeypatch.setattr(launch, '_restart_fresh', compare)
    record = restart.rr27_public_next(env, monkeypatch, capsys, RUN)
    assert record['public_exit'] == 1 and sites == [True]
    assert json.loads(record['stdout']) == dict(status='REFUSED_NO_RETRY', reason='RECONCILIATION_DRIFT')
    assert record['cold_reads'] == len(inputs) == 2 and record['native_reader_exits'] == [0]
    receipts, = record['native_receipts']
    assert [item['reusable_slot']['operation'] for item in receipts] == ['observe', 'verify']
    assert [live.strict_json(raw) for raw in inputs] == receipts
    directory = env.root / 'launch-attempts' / RUN
    _binding(directory, receipts)
    assert (directory / 'reconciliation-pass-2.json').read_bytes() == inputs[0]
    assert not (directory / 'reconciliation.json').exists()
    assert record['effects'] == record['cas_attempts'] == env.calls == []
    assert record['controller_calls'] == 0 and not (env.root / RUN).exists()
    assert guard.ACTIVATION_PATH.read_bytes() == baseline and env.collection.record == old


def test_rr27_cold_delivery_success(monkeypatch, capsys, measured_origin_rotation) -> None:
    """G3: the unmodified cold pair must reach the offline controller and commit this run."""
    env = _current(monkeypatch, capsys)
    old = copy.deepcopy(env.collection.record)
    activation = guard.ACTIVATION_PATH.read_bytes()
    controller = restart.control.run
    returned = []

    def observe_controller(*args, **kwargs):
        facts = controller(*args, **kwargs)
        returned.append(copy.deepcopy(facts))
        return facts

    monkeypatch.setattr(restart.control, 'run', observe_controller)
    record = restart.rr27_public_next(env, monkeypatch, capsys, RUN)
    assert record['public_exit'] == 0 and record['main_errors'] == []
    assert record['predecessor'] == old and old['run_id'] == 'rr27-public-e'
    assert record['qualification']['qualification']['kind'] == 'PRE_NATIVE_CONTROL_CHANNEL_EXIT'
    assert record['cold_reads'] == 2 and record['native_reader_exits'] == [0]
    requests, = record['native_requests']
    receipts, = record['native_receipts']
    assert [(item['operation'], item['fault']) for item in requests] == [
        ('observe', ''), ('verify', '')]
    first, second = receipts
    orders = record['qualification']['orders']
    assert len(orders) == len(set(orders)) == 2
    directory = env.root / 'launch-attempts' / RUN
    _binding(directory, receipts)
    assert live.strict_json((directory / 'reconciliation-pass-2.json').read_bytes()) == second
    assert live.strict_json((directory / 'reconciliation.json').read_bytes()) == {
        **second, 'finished_at': second['observation']['finished_at']}

    child = env.root / RUN
    raw = (directory / 'public-config.json').read_bytes()
    assert (child / 'public-config.json').read_bytes() == raw
    config = live.strict_json(raw)
    approved = config[launch.RESTART_KEY]
    assert approved['old_run_id'] == old['run_id'] and approved['declared_orders'] == orders
    seed = live.strict_json((child / 'rr27-seed-consumption.json').read_bytes())
    assert seed['run_id'] == approved['run_id'] == RUN
    assert seed['authorization_ref'] == approved['authorization_ref'] == RUN + '-auth'
    assert seed['risk_window_id'] == approved['risk_window_id'] == RUN + '-window'
    witness = seed['witness']
    assert witness['phase'] == 'SEED' and witness['qualify_calls'] == witness['success_calls'] == 1
    facts = witness['seed_preparation']['current_takeover_facts']
    digest = hashlib.sha256(live.canonical(facts) + b'\n').hexdigest()
    assert digest == approved['current_takeover_facts_sha256']
    for sample, operation, phase in ((first, 'observe', 'OBSERVATION'), (second, 'verify', 'FINAL')):
        _delivery_delta('', sample, orders, None)
        slot = sample['reusable_slot']
        assert slot['operation'] == operation and slot['transport_rpc'] > 0 and slot['transport_rest'] > 0
        assert slot['cache_before'] == {'bound_orders': [], 'history_proven': []}
        assert all(slot[key] == 0 for key in ('signatures', 'posts', 'reserves'))
        preparation = sample['restart_preparation']
        assert preparation['phase'] == phase and preparation['current_takeover_facts'] == facts
        assert preparation['current_takeover_facts_sha256'] == digest

    settings = config['controlled_run']
    assert settings == env.template['controlled_run'] and settings['budget_usdt'] == 98
    assert settings['max_loss_bps'] == approved['max_loss_bps'] == 2000
    assert settings['duration_seconds'] == approved['duration_seconds'] == 21600
    budget = str(98 * 10**18)
    assert approved['cash_atoms'] == seed['baseline_collateral_atoms'] == budget
    assert approved['budget_atoms'] == seed['context_before']['budget_atoms'] == budget
    assert seed['accounting_cash_atoms'] == budget and seed['context_before']['reconciled_orders'] == orders
    assert approved['remaining_loss_atoms'] == str(19_600_000 * 10**12)
    assert str(config['strategies']['limits']['max_loss_usd']) == '19.6'

    assert record['effects'] == ['write_activation', 'rotate_barrier']
    assert record['cas_attempts'] == [old] and record['controller_calls'] == 1
    assert (directory / 'superseded-activation.json').read_bytes() == activation
    assert live.strict_json((directory / 'barrier-rotation.json').read_bytes()) == dict(
        previous_run_id=old['run_id'], new_run_id=RUN, deleted_count=1, readback_absent=True)
    published = live.strict_json(guard.ACTIVATION_PATH.read_bytes())
    assert env.collection.record['run_id'] == RUN
    assert env.collection.record['candidate_digest'] == published['candidate_digest']
    for key in ('authorization_ref', 'risk_window_id'):
        assert env.collection.record[key] == published[key] == approved[key]
    result, = returned
    assert result['launcher_exit'] == result['child_returncode'] == 0
    assert result['child_signal'] is None and result['forced_cleanup'] is False
    assert json.loads(record['stdout']) == dict(
        status='ORIGINAL_CONTROLLER_RETURNED_INSPECT_FINAL', facts=result,
        windows=dict(run_id=RUN, authorization_ref=RUN + '-auth', risk_window_id=RUN + '-window',
                     operations_mode='supervised', started_at=published['not_before'],
                     deadline_at=published['deadline_at']))
    ledger = live.strict_json((child / 'rr27-independent-ledger.json').read_bytes())
    assert ledger['run_id'] == RUN and sorted(ledger['seed_orders']) == sorted(orders)
    assert ledger['live_hashes'] == ledger['signed'] == ledger['posted'] == []
    closing = live.strict_json((child / 'ended.json').read_bytes())['final_accounting']
    assert closing['cash'] == closing['available'] == closing['nav'] == budget
    assert all(closing[key] == '0' for key in ('cost', 'reserved', 'net_pnl', 'realized', 'unrealized'))
