"""Offline proof that the launch wrapper is import-safe and ordered."""
import copy
import datetime as dt
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import btc5m_launch as launch


NOW = dt.datetime(2026, 11, 22, 12, 0, tzinfo=dt.timezone.utc)


def test_m123_rotation_client_options_without_loader(monkeypatch):
    """Actual rotation-client helper without loader/config/network side effects."""
    import pymongo
    from pymongo.write_concern import WriteConcern
    import btc5m_live_guard as guard
    uri = 'mongodb://synthetic.invalid:27017/tradingagents?tls=false'
    constructors, databases = [], []
    database = object()
    class Client:
        def get_database(self, name, **options):
            databases.append((name, options))
            return database
    client = Client()
    def connect(value, **options):
        constructors.append((value, options))
        return client
    before = {name for name in sys.modules if name.startswith('loaders')}
    monkeypatch.setattr(pymongo, 'MongoClient', connect)
    result = launch._rotation_client(uri)
    assert result == (client, uri, database, guard, pymongo, WriteConcern)
    assert len(constructors) == 1
    value, options = constructors[0]
    assert value == uri
    assert options['retryWrites'] is False and options['connect'] is False
    for name in ('serverSelectionTimeoutMS', 'connectTimeoutMS', 'socketTimeoutMS'):
        assert 0 < options[name] <= 5000
    assert len(databases) == 1 and databases[0][0] == 'tradingagents'
    assert databases[0][1]['read_concern'].document == {'level':'majority'}
    assert {name for name in sys.modules if name.startswith('loaders')} == before
    error = RuntimeError('synthetic client construction refused')
    def refuse(*args, **kwargs):
        raise error
    monkeypatch.setattr(pymongo, 'MongoClient', refuse)
    with pytest.raises(RuntimeError) as refused:
        launch._rotation_client(uri)
    assert refused.value is error


def configured():
    data = json.loads((Path(__file__).resolve().parents[1] / 'btc5m-controlled-paper.json').read_text())
    data['bot'].update(enable_trading=True, mock_trading=False)
    data.pop('controlled_paper', None)
    data['controlled_run'] = dict(budget_usdt=97.422, duration_seconds=86400, operations_mode='unattended')
    data['strategies']['btc_arb']['order_usd'] = 1
    data['strategies']['limits'].update(max_order_usd=1, max_market_usd=1, max_total_usd=10,
                                        max_loss_usd=20)
    return data


def reconciliation(cash='97422000000000000000', gas='3000000000000000', **overrides):
    value = {'finished_at': (NOW - dt.timedelta(seconds=30)).isoformat().replace('+00:00', 'Z'),
             'read_only': True,
             'reconciliation': {'complete': True, 'positions_match_history': True,
                                'declared_orders': []},
             'account': {'pagination_complete': True, 'positions_explained': True,
                         'open_orders': [], 'collateral_atoms': cash, 'gas_atoms': gas}}
    value.update(overrides)
    return value


def write(tmp_path, data=None, facts=None):
    config = tmp_path / 'config.json'
    config.write_text(json.dumps(configured() if data is None else data))
    record = tmp_path / 'reconciliation.json'
    record.write_text(json.dumps(reconciliation() if facts is None else facts))
    return config, record


def arguments(config, record, **overrides):
    argv = ['--config', str(config), '--reconciliation', str(record),
            '--run-id', 'btc5m-unattended-live-012',
            '--authorization-ref', 'pascal-unattended-24h-20261122-012',
            '--risk-window-id', 'btc5m-unattended-24h-20261122-012',
            '--operations-mode', 'unattended', '--deployment-id', 'dep-1',
            '--takeover-ref', 'takeover-012',
            '--old-run', 'btc5m-unattended-live-011',
            '--old-risk-window', 'btc5m-unattended-24h-20261122-011',
            '--old-authorization-ref', 'pascal-unattended-24h-20261122-011',
            '--old-digest', 'a' * 64]
    args = launch.build_parser().parse_args(argv)
    # The parameters come from the configuration, never from the run's checks.
    import btc5m_control as control
    args.params = control.parameters(json.loads(Path(config).read_text()))
    for name, value in overrides.items():
        setattr(args, name, value)
    return args


def test_import_and_preflight_have_no_side_effects(tmp_path):
    config, record = write(tmp_path)
    before = sorted(path.name for path in tmp_path.iterdir())
    checked = launch.preflight(config, record, now=NOW)
    assert checked['params']['budget'] == 97422000000000000000
    assert sorted(path.name for path in tmp_path.iterdir()) == before


def test_preflight_refuses_stale_unfunded_or_unexplained_reconciliation(tmp_path):
    cases = {
        'stale': (reconciliation(finished_at=(NOW - dt.timedelta(hours=2)).isoformat()), 'STALE_RECONCILIATION'),
        # 1 USDT is not the 97.422 the window declares: a short or a high
        # balance is a mismatch, never an automatic resize.
        'mismatch': (reconciliation(cash='1000000000000000000'), 'CASH_BUDGET_MISMATCH'),
        'low_gas': (reconciliation(gas='1'), 'GAS_BELOW_MINIMUM'),
        'orders': (reconciliation(account={'pagination_complete': True, 'positions_explained': True,
                                          'open_orders': ['x'], 'collateral_atoms': '0',
                                          'gas_atoms': '1'}), 'OPEN_ORDERS_PRESENT'),
    }
    for name, (facts, reason) in cases.items():
        config, record = write(tmp_path / name if (tmp_path / name).mkdir() is None else tmp_path, facts=facts)
        with pytest.raises(launch.Refused) as refused:
            launch.preflight(config, record, now=NOW)
        assert refused.value.reason == reason, name


def test_preflight_refuses_a_cash_that_is_not_the_declared_budget(tmp_path):
    """A budget that is not the observed cash is refused atom-for-atom."""
    config, record = write(tmp_path)
    # The window declares 97.422; the venue holds one atom more.
    data = json.loads(Path(config).read_text())
    facts = reconciliation(cash='97422000000000000001')
    record.write_text(json.dumps(facts))
    with pytest.raises(launch.Refused) as refused:
        launch.preflight(config, record, now=NOW)
    assert refused.value.reason == 'CASH_BUDGET_MISMATCH'
    # A lower balance is the same mismatch, not a resize.
    facts = reconciliation(cash='97421999999999999999')
    record.write_text(json.dumps(facts))
    with pytest.raises(launch.Refused) as refused:
        launch.preflight(config, record, now=NOW)
    assert refused.value.reason == 'CASH_BUDGET_MISMATCH'
    assert data['controlled_run']['budget_usdt'] == 97.422


def test_budget_may_be_stated_at_atom_precision(tmp_path):
    """An eighteen-decimal budget string equals the observed cash to the atom."""
    import btc5m_control as control
    data = configured()
    data['controlled_run']['budget_usdt'] = '98.148096491228070176'
    config, record = write(tmp_path, data=data,
                           facts=reconciliation(cash='98148096491228070176'))
    checked = launch.preflight(config, record, now=NOW)
    assert checked['params']['budget'] == 98148096491228070176
    # One atom off is refused, never rounded or truncated.
    record.write_text(json.dumps(reconciliation(cash='98148096491228070175')))
    with pytest.raises(launch.Refused) as refused:
        launch.preflight(config, record, now=NOW)
    assert refused.value.reason == 'CASH_BUDGET_MISMATCH'
    # Sub-atom precision in the string is a public-config refusal.
    data['controlled_run']['budget_usdt'] = '98.1480964912280701761'
    with pytest.raises(control.Refused):
        control.parameters(data)


def test_preflight_accepts_a_budget_plus_the_verified_claimed_cash(tmp_path):
    """A claimed payout is the declared pre-claim C0 plus its exact atoms."""
    data = configured()
    data['controlled_run']['budget_usdt'] = '96.4245'
    claim = '1723596491228070176'
    facts = reconciliation(cash='98148096491228070176')
    facts['account']['claimed_win'] = [{
        'token': '77', 'market_id': 1, 'oracle_status': 'RESOLVED',
        'trading_status': 'CLOSED', 'outcome_status': 'WON',
        'payout_millionths': 1000000, 'inventory_atoms': claim, 'claim_atoms': claim}]
    config, record = write(tmp_path, data=data, facts=facts)
    checked = launch.preflight(config, record, now=NOW)
    assert checked['params']['budget'] == 96424500000000000000
    # One atom more cash, or one atom less claim, is a mismatch.
    facts['account']['collateral_atoms'] = '98148096491228070177'
    record.write_text(json.dumps(facts))
    with pytest.raises(launch.Refused) as refused:
        launch.preflight(config, record, now=NOW)
    assert refused.value.reason == 'CASH_BUDGET_MISMATCH'
    facts['account']['collateral_atoms'] = '98148096491228070176'
    facts['account']['claimed_win'][0]['claim_atoms'] = '1723596491228070175'
    record.write_text(json.dumps(facts))
    with pytest.raises(launch.Refused) as refused:
        launch.preflight(config, record, now=NOW)
    assert refused.value.reason == 'CASH_BUDGET_MISMATCH'
    # Malformed evidence is a facts refusal, never a silently empty claim list.
    facts['account']['claimed_win'] = 'claim'
    record.write_text(json.dumps(facts))
    with pytest.raises(launch.Refused) as refused:
        launch.preflight(config, record, now=NOW)
    assert refused.value.reason == 'RECONCILIATION_FACTS'


def test_launch_refuses_before_any_durable_action(tmp_path):
    config, record = write(tmp_path, facts=reconciliation(gas='1'))
    calls = []
    args = arguments(config, record)
    with pytest.raises(launch.Refused):
        launch.launch(args, now=NOW, fetch_account=lambda: calls.append('account') or {},
                      read_barrier=lambda address: calls.append('read'),
                      rotate_barrier=lambda record: calls.append('rotate'),
                      write_activation=lambda activation: calls.append('activation'),
                      write_evidence=lambda name, value: calls.append(name),
                      controller=lambda *a, **k: calls.append('child'),
                      read_secret=lambda: calls.append('secret') or {},
                      candidate_identity=lambda: calls.append('identity') or {},
                      validate=lambda *a: calls.append('validate'))
    assert calls == []


def test_launch_orders_qualification_rotation_secret_and_one_child(tmp_path, monkeypatch):
    real_datetime = dt.datetime
    class Clock(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW
    monkeypatch.setattr(dt, 'datetime', Clock)
    config, record = write(tmp_path)
    calls = []
    barrier = {'state': 'ARMED', 'run_id': 'btc5m-unattended-live-011',
               'risk_window_id': 'btc5m-unattended-24h-20261122-011',
               'authorization_ref': 'pascal-unattended-24h-20261122-011',
               'candidate_digest': 'a' * 64}
    args = arguments(config, record)
    result = launch.launch(
        args, now=NOW,
        fetch_account=lambda: calls.append('account') or {
            'venue': 'PREDICT_FUN', 'chain_id': 56, 'account_mode': 'predict-account',
            'trading_address': '0x' + '1' * 40, 'signer_address': '0x' + '2' * 40},
        read_barrier=lambda address: calls.append('read') or barrier,
        rotate_barrier=lambda record: calls.append('rotate'),
        write_activation=lambda activation: calls.append('activation'),
        write_evidence=lambda name, value: calls.append(name),
        controller=lambda command, environment: calls.append('child') or {'launcher_exit': 0},
        read_secret=lambda: calls.append('secret') or {'PATH': '/usr/bin:/bin'},
        candidate_identity=lambda: calls.append('identity') or {'binary_sha256': 'b' * 64},
        validate=lambda activation, context, at: calls.append('validate'))
    assert calls.index('validate') < calls.index('activation') < calls.index('rotate')
    assert calls.index('rotate') < calls.index('secret') < calls.index('child')
    assert calls.count('child') == 1
    assert result['windows']['deadline_at'] == '2026-11-23T12:00:00.000Z'
    assert launch.identity_windows(args, NOW)['operations_mode'] == 'unattended'


def test_restart_only_1d6a_missing_approval_cannot_use_normal_launch(tmp_path):
    """The fixed old-window marker must require approval even with balanced cash."""
    data = configured()
    data['controlled_run']['budget_usdt'] = '66.872000000000000002'
    config, record = write(tmp_path, data=data,
                           facts=reconciliation(cash='66872000000000000002'))
    args = arguments(config, record, old_run='btc5m-live-1d6a37813fbe4b7e')
    barrier = {'state': 'ARMED', 'run_id': args.old_run,
               'risk_window_id': args.old_risk_window,
               'authorization_ref': args.old_authorization_ref,
               'candidate_digest': args.old_digest}
    calls = []
    # All collaborators are in memory; a regression cannot write or send.
    with pytest.raises(launch.Refused):
        launch.launch(
            args, now=NOW,
            fetch_account=lambda: {'venue': 'PREDICT_FUN', 'chain_id': 56,
                'account_mode': 'predict-account', 'trading_address': '0x' + '1' * 40,
                'signer_address': '0x' + '2' * 40},
            read_barrier=lambda address: barrier,
            rotate_barrier=lambda value: calls.append('rotate'),
            write_activation=lambda value: calls.append('activation'),
            write_evidence=lambda name, value: calls.append(name),
            controller=lambda command, environment: calls.append('child') or {'launcher_exit': 0},
            read_secret=lambda: calls.append('secret') or {},
            candidate_identity=lambda: {'binary_sha256': 'b' * 64},
            validate=lambda *values: None)
    assert not calls, 'missing approval must stop before durable actions or dispatch'


def restart_only_cash_fixture():
    """Synthetic approval only; no production K, U, account or authorization."""
    import hashlib
    data = configured()
    data['controlled_run']['budget_usdt'] = '66.872000000000000002'
    data['strategies']['limits']['max_loss_usd'] = 13.0618
    account = {'venue': 'PREDICT_FUN', 'chain_id': 56, 'account_mode': 'predict-account',
               'trading_address': '0x' + '1' * 40, 'signer_address': '0x' + '2' * 40}
    data['manual_restart_1d6a'] = {
        'old_run_id': 'btc5m-live-1d6a37813fbe4b7e',
        'old_risk_window_id': 'synthetic-old-window',
        'old_authorization_ref': 'synthetic-old-auth', 'old_candidate_digest': 'a' * 64,
        'old_activation_sha256': 'c' * 64, 'account_identity': account,
        'deployment_id': 'synthetic-deployment',
        'asset': {'collateral_symbol': 'USDT', 'collateral_decimals': 18,
                  'chain_id': 56},
        'candidate_identity': {'binary_sha256': 'b' * 64},
        'declared_orders': ['0x' + 'd' * 64],
        'run_id': 'synthetic-restart-run', 'risk_window_id': 'synthetic-restart-window',
        'authorization_ref': 'synthetic-restart-auth', 'attempt_id': 'synthetic-restart-run',
        'not_before': (NOW - dt.timedelta(minutes=1)).isoformat(),
        'expires_at': (NOW + dt.timedelta(minutes=5)).isoformat(),
        'known_entrances_not_concurrent': True, 'old_loss_latched': False,
        'other_hard_stop': False, 'occupancy_known_clear': True,
        'verified_evidence_sha256': 'e' * 64,
        'cash_atoms': '70000000000000000003',
        'old_risk_atoms': '6938200000000000000',
        'remaining_loss_atoms': '13061800000000000000'}
    stable = {key: value for key, value in data.items() if key != launch.RESTART_KEY}
    data['manual_restart_1d6a']['public_config_sha256'] = hashlib.sha256(launch._canonical(stable)).hexdigest()
    facts = reconciliation(cash=data['manual_restart_1d6a']['cash_atoms'])
    facts['account_identity'] = {key: value for key, value in account.items() if key != 'venue'}
    facts['account']['positions'] = []
    facts['account']['claimed_win'] = [{
        'token': '77', 'market_id': 1, 'oracle_status': 'RESOLVED',
        'trading_status': 'CLOSED', 'outcome_status': 'WON',
        'payout_millionths': 1000000, 'inventory_atoms': '1000000000000000000',
        'claim_atoms': '1000000000000000000'}]
    facts['account']['settled_zero'] = []
    facts['reconciliation']['declared_orders'] = data['manual_restart_1d6a']['declared_orders']
    return data, facts


def test_restart_only_1d6a_preflight_uses_approved_k_not_budget_plus_old_claim(tmp_path):
    """K is independent of B and old payout; native history facts remain present."""
    data, facts = restart_only_cash_fixture()
    config, record = write(tmp_path, data=data, facts=facts)
    checked = launch.preflight(config, record, now=NOW,
                               declared_orders=data['manual_restart_1d6a']['declared_orders'])
    assert checked['params']['budget'] == 66872000000000000002
    assert checked['params']['loss'] == 13061800000000000000
    assert json.loads(config.read_text()) == data
    assert json.loads(record.read_text())['account']['claimed_win'] == facts['account']['claimed_win']


@pytest.mark.parametrize('delta', [-1, 1])
def test_restart_only_1d6a_preflight_refuses_one_atom_k_drift(tmp_path, delta):
    data, facts = restart_only_cash_fixture()
    facts['account']['collateral_atoms'] = str(int(data['manual_restart_1d6a']['cash_atoms']) + delta)
    config, record = write(tmp_path, data=data, facts=facts)
    with pytest.raises(launch.Refused):
        launch.preflight(config, record, now=NOW,
                         declared_orders=data['manual_restart_1d6a']['declared_orders'])


def test_restart_only_1d6a_native_read_must_carry_the_same_approved_k(tmp_path):
    """Each native read must return exactly K, never B plus the old payout."""
    import hashlib
    data, _ = restart_only_cash_fixture()
    now = dt.datetime.now(dt.timezone.utc)
    account = launch.account_identity()
    approval = data['manual_restart_1d6a']
    approval['account_identity'] = dict(account)
    approval['not_before'] = (now - dt.timedelta(minutes=1)).isoformat()
    approval['expires_at'] = (now + dt.timedelta(minutes=5)).isoformat()
    approval['public_config_sha256'] = hashlib.sha256(launch._canonical(
        {key: value for key, value in data.items() if key != launch.RESTART_KEY})).hexdigest()
    config = tmp_path / 'config.json'
    config.write_text(json.dumps(data))
    path = tmp_path / 'reconciliation-pass-1.json'

    def native(cash, *, finished=None, orders=None):
        finished = finished or now
        return {'read_only': True,
                'account_identity': {key: value for key, value in account.items()
                                     if key != 'venue'},
                'reconciliation': {'complete': True, 'positions_match_history': True,
                                   'declared_orders': approval['declared_orders']
                                   if orders is None else orders},
                'account': {'pagination_complete': True, 'positions_explained': True,
                            'open_orders': [], 'positions': [],
                            'collateral_atoms': cash, 'gas_atoms': '3000000000000000',
                            'claimed_win': facts_claim(), 'settled_zero': []},
                'observation': {'started_at': (finished - dt.timedelta(seconds=20)).isoformat(),
                                'finished_at': finished.isoformat()}}

    def facts_claim():
        return [{'token': '77', 'market_id': 1, 'oracle_status': 'RESOLVED',
                 'trading_status': 'CLOSED', 'outcome_status': 'WON',
                 'payout_millionths': 1000000, 'inventory_atoms': '1000000000000000000',
                 'claim_atoms': '1000000000000000000'}]

    def check(value):
        path.write_text(json.dumps(value))
        return launch._restart_fresh({'exit_code': 0, 'projection': value}, path, config,
                                     approval['declared_orders'])

    assert check(native(approval['cash_atoms']))['account']['collateral_atoms'] == approval['cash_atoms']
    # The old rule would want B + claim here; K alone is the opened cash.
    assert int(approval['cash_atoms']) != 66872000000000000002 + 1000000000000000000
    for drift in (-1, 1):
        with pytest.raises(launch.Refused) as refused:
            check(native(str(int(approval['cash_atoms']) + drift)))
        assert refused.value.reason == 'CASH_BUDGET_MISMATCH'
    with pytest.raises(launch.Refused) as refused:
        check(native(approval['cash_atoms'], finished=now - dt.timedelta(hours=1)))
    assert refused.value.reason == 'STALE_RECONCILIATION'
    with pytest.raises(launch.Refused) as refused:
        check(native(approval['cash_atoms'], orders=[]))
    assert refused.value.reason == 'RECONCILIATION_FACTS'


def test_restart_only_1d6a_original_main_two_reads_then_one_controller(native_main, monkeypatch):
    _restart_only_main_chain(native_main, monkeypatch)


def test_restart_only_1d6a_checksum_binding_rejects_real_identity_drift():
    """Address case is not identity drift; type/shape/account changes still are."""
    expected = {key: value for key, value in launch.account_identity().items() if key != 'venue'}
    observed = {**expected, 'signer_address': '0x' + expected['signer_address'][2:].upper()}
    assert launch._restart_identity_matches(observed, expected)
    for changed in (
        {**observed, 'chain_id': '56'}, {**observed, 'chain_id': 56.0},
        {**observed, 'chain_id': True}, {**observed, 'account_mode': 'eoa'},
        {**observed, 'signer_address': '0x' + '1' * 40},
        {**observed, 'trading_address': '0x' + '2' * 40},
        {**observed, 'venue': 'PREDICT_FUN'},
        {key: value for key, value in observed.items() if key != 'chain_id'}, None,
    ):
        assert not launch._restart_identity_matches(changed, expected)


def test_restart_only_1d6a_native_entry_chain(native_main, monkeypatch):
    """Real Python reconcile launcher -> lib-test reader twice -> original seed."""
    import os
    binary = os.environ.get('R24_NATIVE_TEST_BINARY')
    if not binary:
        pytest.skip('requires the explicitly built isolated native test binary')
    _restart_only_main_chain(native_main, monkeypatch, Path(binary))


def _restart_only_main_chain(native_main, monkeypatch, native_binary=None):
    """Original entry/lock/files/CAS/controller; external boundaries are explicit."""
    import hashlib
    import btc5m_control as control
    import btc5m_live_events as live
    env = native_main
    data, _ = restart_only_cash_fixture()
    approval = data[launch.RESTART_KEY]
    native_receipts = []
    if native_binary is not None:
        import os
        import subprocess
        selector = 'bot::runtime::live_control::startup_history::r24_entry_native_probe'
        native_log = env.config.parent / 'native-invocations.jsonl'

        native_argv = [str(native_binary), '--ignored', '--exact', selector, '--nocapture']
        native_process = subprocess.Popen(native_argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                          stderr=subprocess.STDOUT, text=True, bufsize=1)
        native_output = []
        env.cleanup(lambda: native_process.kill() if native_process.poll() is None else None)

        def response():
            import select
            while True:
                assert select.select([native_process.stdout], [], [], 90)[0], 'native test timeout'
                line = native_process.stdout.readline()
                native_output.append(line)
                assert line, ''.join(native_output)
                if line.startswith('R24_RESPONSE='):
                    return json.loads(line.removeprefix('R24_RESPONSE='))

        def probe(operation, config, output):
            native_process.stdin.write(json.dumps({'operation': operation, 'config': str(config),
                                                   'output': str(output)}) + '\n')
            native_process.stdin.flush()
            assert response() == {'complete': True}
            with native_log.open('a') as stream:
                stream.write(json.dumps({'argv': native_argv, 'cwd': str(Path.cwd()),
                    'operation': operation, 'config': str(config), 'output': str(output),
                    'request_ack': True, 'process_exit': 'recorded after EOF'}) + '\n')
            return json.loads(output.read_text())

        metadata = response()
        monkeypatch.setattr(control.local_signer, 'TRADING_ADDRESS', metadata['trading_address'])
        monkeypatch.setattr(control.local_signer, 'SIGNER', metadata['signer_address'])
        monkeypatch.setattr(live, 'TRADING_ADDRESS', metadata['trading_address'].lower())
        monkeypatch.setattr(live, 'SIGNER_ADDRESS', metadata['signer_address'].lower())
        env.account.update(trading_address=metadata['trading_address'].lower(),
                           signer_address=metadata['signer_address'].lower())
        env.collection.record['scope'].update(env.account)
        import btc5m_live_guard as guard
        env.collection.record['_id'] = guard.scope_id(env.account)
        activation = json.loads(env.activation.read_text())
        activation['account_identity'] = env.account
        env.activation.write_text(json.dumps(activation))
        approval.update(declared_orders=metadata['orders'], cash_atoms='95380000000000000000')
    now = dt.datetime.now(dt.timezone.utc)
    old = env.collection.record
    assert old is not None
    old['run_id'] = launch.RESTART_OLD_RUN
    old_activation = json.loads(env.activation.read_bytes())
    env.activation.write_bytes(json.dumps(old_activation).encode())
    old_bytes = env.activation.read_bytes()
    approval.update(old_run_id=old['run_id'], old_risk_window_id=old['risk_window_id'],
                    old_authorization_ref=old['authorization_ref'],
                    old_candidate_digest=old['candidate_digest'],
                    old_activation_sha256=hashlib.sha256(old_bytes).hexdigest(),
                    account_identity=env.account, deployment_id='dep-1',
                    run_id='btc5m-unattended-live-012',
                    attempt_id='btc5m-unattended-live-012',
                    risk_window_id='btc5m-unattended-24h-20261122-012',
                    authorization_ref='pascal-unattended-24h-20261122-012',
                    not_before=(now - dt.timedelta(minutes=1)).isoformat(),
                    expires_at=(now + dt.timedelta(minutes=5)).isoformat())
    approval['public_config_sha256'] = hashlib.sha256(launch._canonical(
        {key: value for key, value in data.items() if key != launch.RESTART_KEY})).hexdigest()
    env.config.write_text(json.dumps(data))
    # The deployed identity lookup is an external boundary in this offline
    # filesystem, not a production pin update or a claim about deployed bytes.
    identity = {'main_head': 'a' * 40, 'bot_head': 'b' * 40,
                'binary_sha256': 'b' * 64,
                'files': {'src/main.rs': hashlib.sha256((control.BOT / 'src/main.rs').read_bytes()).hexdigest()}}
    monkeypatch.setattr(control, 'public_identity', lambda *a, **k: identity)
    reads = []

    def read(config, rpc, orders, output, *, environment):
        observed = dt.datetime.now(dt.timezone.utc)
        facts = restart_only_cash_fixture()[1]
        facts.pop('finished_at')
        facts['account_identity'] = {key: value for key, value in env.account.items() if key != 'venue'}
        facts['observation'] = {'started_at': observed.isoformat(), 'finished_at': observed.isoformat()}
        assert control.parameters(control.read_public_config(config))['budget'] == launch.RESTART_BUDGET
        assert orders == approval['declared_orders']
        output.write_bytes(live.canonical(facts))
        reads.append((config, output))
        return {'projection': facts, 'exit_code': 0}

    if native_binary is None:
        monkeypatch.setattr(control.local_signer, 'reconcile_account', read)
    else:
        # Test executable/argv adapter only. The original Python validation,
        # child environment, process status and projection reader remain active.
        # This is a lib-test harness, explicitly not btc5m_reconcile release CLI.
        real_subprocess_run = subprocess.run
        monkeypatch.setattr(control.local_signer, 'REPORT_ROOT', env.config.parent)
        monkeypatch.setattr(control.local_signer, 'RECONCILE_BINARY', native_binary)
        monkeypatch.setattr(control.local_signer, 'RECONCILE_SHA256',
                            hashlib.sha256(native_binary.read_bytes()).hexdigest())

        def native_exec(command, **kwargs):
            if command[0] == str(native_binary) and '--config' in command:
                config = Path(command[command.index('--config') + 1])
                output = Path(command[command.index('--output') + 1])
                assert command.count('--predict-reconciled-order') == len(approval['declared_orders'])
                native_receipts.append(probe('read', config, output))
                reads.append((config, output))
                return subprocess.CompletedProcess(command, 0)
            return real_subprocess_run(command, **kwargs)

        monkeypatch.setattr(subprocess, 'run', native_exec)

        def child(command, **kwargs):
            env.calls.append('child')
            env.children.append((command, kwargs))
            config = Path(command[command.index('--config') + 1])
            native_receipts.append(probe('seed', config, env.config.parent / 'native-seed.json'))
            return SimpleNamespace(poll=lambda: 0)

        monkeypatch.setattr(control, 'run', lambda argv, **kwargs: env.real_run(argv, popen=child, **kwargs))
    argv = ['--config', str(env.config), '--auto-prepare',
            '--run-id', approval['run_id'], '--risk-window-id', approval['risk_window_id'],
            '--authorization-ref', approval['authorization_ref'], '--evidence-root', str(env.root)]
    result = launch._main(launch.build_parser().parse_args(argv))
    assert result['facts']['launcher_exit'] == 0
    assert len(reads) == 2
    assert env.calls == ['delete', 'arm', 'child']
    assert len(env.children) == 1
    prepared = json.loads(reads[-1][0].read_bytes())
    assert prepared == data, 'approved public config must not be rewritten or rebalanced'
    assert launch.main(argv) == 1, 'same attempt must never be replayed'
    assert len(env.children) == 1 and len(reads) == 2
    if native_binary is not None:
        native_process.stdin.close()
        assert native_process.wait(timeout=90) == 0
        native_output.append(native_process.stdout.read())
        assert '1 passed; 0 failed' in ''.join(native_output)
        print('R24_NATIVE_TEST_EXIT=0\n' + ''.join(native_output))
        assert len(native_receipts) == 3
        assert [r['test_receipt']['operation'] for r in native_receipts] == ['read', 'read', 'seed']
        assert sum(r['test_receipt']['seed_count'] for r in native_receipts) == 1
        assert all(r['account']['collateral_atoms'] == approval['cash_atoms'] for r in native_receipts)
        assert all(r['test_receipt']['budget_atoms'] == str(launch.RESTART_BUDGET) for r in native_receipts)
        assert native_receipts[-1]['test_receipt']['opening_claim_cash'] == '0'
        print('R24_NATIVE_ENTRY_RECEIPTS=' + json.dumps(native_receipts, sort_keys=True))
        print('R24_NATIVE_ENTRY_ARGV=' + native_log.read_text())


def test_launch_refuses_an_unexpected_barrier(tmp_path):
    config, record = write(tmp_path)
    args = arguments(config, record)
    with pytest.raises(launch.Refused) as refused:
        launch.launch(
            args, now=NOW,
            fetch_account=lambda: {'account_mode': 'predict-account', 'trading_address': '0x1',
                                   'signer_address': '0x2'},
            read_barrier=lambda address: {'state': 'ARMED', 'run_id': 'someone-else'},
            rotate_barrier=lambda record: pytest.fail('rotated'),
            write_activation=lambda activation: pytest.fail('wrote activation'),
            write_evidence=lambda name, value: pytest.fail('wrote evidence'),
            controller=lambda *a, **k: pytest.fail('dispatched'),
            read_secret=lambda: pytest.fail('read secret'),
            candidate_identity=lambda: {'binary_sha256': 'b' * 64},
            validate=lambda *a: pytest.fail('validated'))
    assert refused.value.reason == 'UNEXPECTED_BARRIER'


@pytest.fixture
def native_main(tmp_path, monkeypatch, request):
    """Real files/parser/controller/lock/guard, fake only external service and child."""
    import os
    from types import SimpleNamespace
    import btc5m_control as control
    import btc5m_live_guard as guard
    import pymongo
    from pymongo.write_concern import WriteConcern

    now = dt.datetime.now(dt.timezone.utc)
    account = {'venue': 'PREDICT_FUN', 'chain_id': 56, 'account_mode': 'predict-account',
               'trading_address': control.local_signer.TRADING_ADDRESS.lower(),
               'signer_address': control.local_signer.SIGNER.lower()}
    barrier = {'_id': guard.scope_id(account), 'state': 'ARMED',
               'schema_version': guard.GUARD_SCHEMA, 'scope': {**account, 'host': 'offline-host'},
               'armed_at': (now - dt.timedelta(minutes=1)).isoformat(timespec='milliseconds'),
               'run_id': 'btc5m-unattended-live-011',
               'risk_window_id': 'btc5m-unattended-24h-20261122-011',
               'authorization_ref': 'pascal-unattended-24h-20261122-011',
               'candidate_digest': 'a' * 64}
    observed = reconciliation(finished_at=(now - dt.timedelta(seconds=1)).isoformat())
    observed['account_identity'] = {key: value for key, value in account.items() if key != 'venue'}
    config, record = write(tmp_path, facts=observed)
    calls = []

    class Collection:
        def __init__(self):
            self.record = copy.deepcopy(barrier)

        def with_options(self, **kwargs):
            return self

        def find_one(self, query, *args):
            return copy.deepcopy(self.record)

        def delete_one(self, query):
            assert self.record and all(self.record.get(k) == v for k, v in query.items())
            calls.append('delete')
            self.record = None
            return SimpleNamespace(deleted_count=1)

        def insert_one(self, value):
            assert self.record is None
            calls.append('arm')
            self.record = copy.deepcopy(value)
            return SimpleNamespace(acknowledged=True)

    collection = Collection()

    class Database:
        def __getitem__(self, name):
            assert name == '07_trading_btc5m_live_guard'
            return collection

        def get_collection(self, name, **kwargs):
            return self[name]

        def list_collection_names(self, **kwargs):
            return ['07_trading_btc5m_live_guard']

    class Client:
        def get_database(self, *args, **kwargs):
            return Database()

        def close(self):
            pass

    uri = 'mongodb://synthetic:synthetic@172.25.240.1:27017/tradingagents?authSource=admin&tls=false'
    monkeypatch.setattr(launch, 'ROOT', tmp_path)
    monkeypatch.setattr(launch, '_barrier_collection',
                        lambda: (Client(), uri, Database(), guard, pymongo, WriteConcern))
    monkeypatch.setattr(pymongo, 'MongoClient', lambda *a, **k: Client())
    monkeypatch.setattr(guard, 'LOCK_DIRECTORY', tmp_path / 'locks')
    activation = tmp_path / 'activation.json'
    monkeypatch.setattr(guard, 'ACTIVATION_PATH', activation)
    old_activation = {'schema_version': 'btc5m-live-activation/1',
                      'authorization_ref': barrier['authorization_ref'],
                      'risk_window_id': barrier['risk_window_id'],
                      'candidate_digest': barrier['candidate_digest'], 'account_identity': account,
                      'storage_binding': {'deployment_id': 'dep-1', 'database': 'tradingagents',
                          'collection': '07_trading_btc5m_live_guard',
                          'credential_env': guard.CREDENTIAL_ENV,
                          'endpoint_id': {'scheme': 'mongodb', 'hosts': ['172.25.240.1:27017'],
                                          'replica_set': None, 'tls': False}}}
    activation.write_bytes(json.dumps(old_activation, indent=1).encode() + b'\n')
    old_bytes = activation.read_bytes()
    monkeypatch.setattr(control, 'check_environment', lambda env: 'synthetic-api-only')
    monkeypatch.setattr(control.local_signer, '_read_owned', lambda: b'synthetic-never-signed')
    child_calls = []

    def child(command, **kwargs):
        calls.append('child')
        assert collection.record['run_id'] == 'btc5m-unattended-live-012'
        assert os.environ.get(guard.CREDENTIAL_ENV) == uri
        assert kwargs['env']['PM_PREDICT_API_KEY'] == 'synthetic-api-only'
        child_calls.append((command, kwargs))
        return SimpleNamespace(poll=lambda: 0)

    real_run = control.run
    monkeypatch.setattr(control, 'run', lambda argv, **kwargs: real_run(argv, popen=child, **kwargs))
    monkeypatch.setattr(control, 'supervise', lambda *a, **k: (
        {'launcher_exit': 0, 'child_returncode': 0, 'child_signal': None,
         'forced_cleanup': False, 'stop_reason': 'DEADLINE'}, None))
    args = arguments(config, record)
    argv = [value for key, value in vars(args).items()
            if key not in ('params', 'auto_prepare') and value is not None
            for value in ('--' + key.replace('_', '-'), str(value))]
    # Exercise the unchanged canonical algorithm on a synthetic project tree.
    # This fixture uses a native test consumer, never the ordinary release ELF.
    original_bot = control.BOT
    fixture_bot = tmp_path / original_bot.relative_to(original_bot.parents[4])
    fixture_bot.mkdir(parents=True)
    for name in ('src', 'tools', 'docs', 'Cargo.toml', 'Cargo.lock'):
        (fixture_bot / name).symlink_to(original_bot / name, target_is_directory=(original_bot / name).is_dir())
    for original, target in ((original_bot.parents[4], tmp_path), (original_bot, fixture_bot)):
        if (original / '.git').exists():
            (target / '.git').symlink_to(original / '.git', target_is_directory=(original / '.git').is_dir())
    monkeypatch.setattr(control, 'BOT', fixture_bot)
    candidate_binary = Path(os.environ['R25_LIVE_BINARY'])
    monkeypatch.setattr(control, 'LIVE_BINARY', candidate_binary)
    monkeypatch.setattr(control, 'LIVE_BINARY_SHA256', __import__('hashlib').sha256(candidate_binary.read_bytes()).hexdigest())
    today = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date().isoformat()
    root = tmp_path / f'data/reports/{today}-btc5m-controlled-paper/evidence'
    argv += ['--evidence-root', str(root)]
    return SimpleNamespace(argv=argv, root=root, config=config, record=record, calls=calls,
                           children=child_calls, collection=collection, old=barrier,
                           activation=activation, old_bytes=old_bytes, account=account, uri=uri,
                           real_run=real_run, cleanup=request.addfinalizer)


@pytest.mark.parametrize('variant', ['default', 'explicit', 'entry-cross', 'handoff-cross', 'explicit-wrong-day'])
def test_rr26_calendar_original_entry(native_main, monkeypatch, variant):
    """Keep canonical ROOT/date/argv binding through both UTC+08 day boundaries."""
    import btc5m_control as control
    env = native_main
    initial = dt.datetime.combine(dt.datetime.now(dt.timezone.utc).date(),
                                  dt.time(15, 59, 59), tzinfo=dt.timezone.utc)
    # The controlled calendar may precede wall time; keep the old guard earlier.
    env.collection.record['armed_at'] = (initial - dt.timedelta(minutes=1)).isoformat(timespec='milliseconds')
    env.old['armed_at'] = env.collection.record['armed_at']
    clock = {'at': initial}
    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return clock['at'].astimezone(tz)
    calendar = SimpleNamespace(datetime=Clock, timezone=dt.timezone, timedelta=dt.timedelta)
    monkeypatch.setattr(launch, 'dt', calendar)
    monkeypatch.setattr(control, 'datetime', calendar)
    import btc5m_live_guard as calendar_guard
    monkeypatch.setattr(calendar_guard, 'dt', calendar)
    record = json.loads(env.record.read_bytes())
    def shift(value):
        if isinstance(value, dict):
            for key, item in value.items():
                if key in ('started_at', 'finished_at'):
                    value[key] = (initial - dt.timedelta(seconds=1)).isoformat()
                else:
                    shift(item)
        elif isinstance(value, list):
            for item in value:
                shift(item)
    shift(record)
    env.record.write_text(json.dumps(record))
    argv = list(env.argv)
    calendar_day = initial.astimezone(dt.timezone(dt.timedelta(hours=8))).date().isoformat()
    argv[argv.index('--evidence-root') + 1] = str(
        launch.ROOT / f'data/reports/{calendar_day}-btc5m-controlled-paper/evidence')
    if variant in ('default', 'entry-cross'):
        index = argv.index('--evidence-root')
        del argv[index:index + 2]
    account = launch.account_identity
    def fetch_account():
        if variant in ('entry-cross', 'explicit-wrong-day'):
            clock['at'] = initial + dt.timedelta(seconds=2)
        return account()
    monkeypatch.setattr(launch, 'account_identity', fetch_account)
    if variant == 'handoff-cross':
        real_run = control.run
        def handoff(*args, **kwargs):
            clock['at'] = initial + dt.timedelta(seconds=2)
            return real_run(*args, **kwargs)
        monkeypatch.setattr(control, 'run', handoff)
    if variant == 'explicit-wrong-day':
        with pytest.raises(control.Refused) as refused:
            launch._main(launch.build_parser().parse_args(argv))
        assert refused.value.reason == 'LIVE_CONTEXT_PATH'
        assert not env.children and env.activation.read_bytes() == env.old_bytes
        assert not list(launch.ROOT.glob('data/reports/*/evidence/launch-attempts/*'))
        return
    result = launch._main(launch.build_parser().parse_args(argv))
    assert result['facts']['launcher_exit'] == 0 and len(env.children) == 1
    command = env.children[0][0]
    expected = launch.ROOT / ('data/reports/' + (clock['at'] if variant == 'entry-cross' else initial).astimezone(
        dt.timezone(dt.timedelta(hours=8))).date().isoformat() + '-btc5m-controlled-paper/evidence')
    assert str(expected / 'btc5m-unattended-live-012/live-context.json') in command
    attempt = expected / 'launch-attempts/btc5m-unattended-live-012'
    assert (attempt / 'attempt-reserved.json').is_file() and (attempt / 'launch-dispatch.json').is_file()
    assert json.loads((expected / 'btc5m-unattended-live-012/started.json').read_bytes())['started_at'] == result['windows']['started_at']


@pytest.mark.parametrize('shape', ['missing-evidence', 'double-evidence', 'custom', 'bot-root', 'relative', 'symlink'])
def test_rr26_path_shape_precedes_secret(native_main, monkeypatch, shape):
    """Original entry must reject known bad shape without account/secret access."""
    import btc5m_control as control
    env = native_main
    day = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date().isoformat()
    canonical = launch.ROOT / f'data/reports/{day}-btc5m-controlled-paper/evidence'
    paths = {'missing-evidence': canonical.parent, 'double-evidence': canonical / 'evidence',
             'custom': launch.ROOT / 'data/reports/current/evidence', 'bot-root': control.BOT / f'data/reports/{day}-btc5m-controlled-paper/evidence',
             'relative': Path('data/reports') / canonical.parent.name / 'evidence'}
    if shape == 'symlink':
        canonical.parent.mkdir(parents=True, exist_ok=True)
        target = launch.ROOT / 'redirected-evidence'
        target.mkdir()
        canonical.symlink_to(target, target_is_directory=True)
        paths['symlink'] = canonical
    argv = list(env.argv)
    argv[argv.index('--evidence-root') + 1] = str(paths[shape])
    calls = []
    def forbidden(*args, **kwargs):
        calls.append('secret-or-account')
        raise AssertionError('path gate was late')
    monkeypatch.setattr(launch, 'account_identity', forbidden)
    monkeypatch.setattr(control, 'public_identity', forbidden)
    with pytest.raises(launch.Refused, match='LIVE_CONTEXT_PATH'):
        launch._main(launch.build_parser().parse_args(argv))
    assert calls == [] and not (env.root / 'launch-attempts').exists()


def _manual_st25_early_refusal(env, monkeypatch, scenario):
    """Keep the native consumer, but expect the new manual launcher gate first."""
    import btc5m_control as control
    from test_btc5m_startup_equity import test_r25_original_launcher_native_read_read_seed
    processes, initial = [], []
    actual_prepare = launch._prepare_startup_equity
    def prepare(*args, **kwargs):
        initial.append((env.activation.read_bytes(), copy.deepcopy(env.collection.record)))
        return actual_prepare(*args, **kwargs)
    monkeypatch.setattr(launch, '_prepare_startup_equity', prepare)
    actual_popen = control.subprocess.Popen
    def popen(*args, **kwargs):
        process = actual_popen(*args, **kwargs)
        processes.append(process)
        return process
    monkeypatch.setattr(control.subprocess, 'Popen', popen)
    reason = 'RESTART_APPROVAL_DRIFT' if scenario == 'prewrite' else 'RESTART_APPROVAL_EXPIRED'
    try:
        with pytest.raises(launch.Refused, match=reason):
            test_r25_original_launcher_native_read_read_seed(env, monkeypatch, None, 'current', scenario)
        assert env.children == []
        assert env.calls == ([] if scenario == 'prewrite' else ['delete'])
        assert len(initial) == 1
        assert (env.activation.read_bytes() != initial[0][0]) == (scenario == 'toctou')
        assert env.collection.record == (initial[0][1] if scenario == 'prewrite' else None)
        attempt = env.root / 'launch-attempts/btc5m-unattended-live-012'
        assert (attempt / 'launch-dispatch.json').exists() == (scenario == 'toctou')
        if scenario == 'toctou':
            assert json.loads((attempt / 'launch-dispatch.json').read_bytes())['controller_invocations'] == 1
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


def test_st25_prewrite_refusal_has_no_production_effects(native_main, monkeypatch):
    _manual_st25_early_refusal(native_main, monkeypatch, 'prewrite')


def test_st25_exact_controller_argv_prewrite(native_main, monkeypatch):
    import btc5m_control as control
    env = native_main
    calls, samples = [], []
    original_arguments, original_validate = launch.controller_arguments, control.validate_live_start
    def arguments_once(*args):
        command = original_arguments(*args)
        calls.append((command, list(command)))
        return command
    def validate(args, data, **kwargs):
        samples.append((vars(args).copy(), kwargs))
        return original_validate(args, data, **kwargs)
    monkeypatch.setattr(launch, 'controller_arguments', arguments_once)
    monkeypatch.setattr(control, 'validate_live_start', validate)
    assert launch.main(env.argv) == 0
    assert len(calls) == 1 and calls[0][0] == calls[0][1]
    assert len(samples) == 2 and samples[0][0] == samples[1][0]
    assert samples[0][1]['entry_utc'] < samples[1][1]['entry_utc']
    assert not samples[0][0]['duration_supplied']
    dispatch = json.loads((env.root / 'launch-attempts/btc5m-unattended-live-012/launch-dispatch.json').read_bytes())
    audit = calls[0][1].copy()
    audit[audit.index('--predict-rpc-url') + 1] = '[REDACTED]'
    assert dispatch['controller_argv'] == audit and dispatch['controller_invocations'] == 1
    assert len(env.children) == 1


@pytest.mark.parametrize('rpc_url,exit_code', [
    ('https://rpc.invalid/v2/synthetic-path-key', 0),
    ('https://rpc.invalid/?key=synthetic-query-key', 1),
    ('https://synthetic-user:synthetic-password@rpc.invalid/', 1),
])
def test_main_rpc_audit_redacted_only_at_persistence(native_main, monkeypatch, capsys,
                                                    rpc_url, exit_code):
    """Real launch files and controller boundary; URL policy remains unchanged."""
    import btc5m_control as control
    env = native_main
    env.argv[env.argv.index('--rpc-url') + 1] = rpc_url
    orders = ['0x' + letter * 64 for letter in 'abcd']
    record = json.loads(env.record.read_text())
    record['reconciliation']['declared_orders'] = orders
    env.record.write_text(json.dumps(record))
    for order in orders:
        env.argv += ['--declared-order', order]
    controller_calls = []
    original_run = control.run
    def controller(command, **kwargs):
        controller_calls.append(list(command))
        return original_run(command, **kwargs)
    monkeypatch.setattr(control, 'run', controller)
    original_argv = list(env.argv)
    assert launch.main(env.argv) == exit_code
    assert env.argv == original_argv and len(controller_calls) == 1
    command = controller_calls[0]
    rpc_index = command.index('--predict-rpc-url') + 1
    assert command[rpc_index] == rpc_url
    assert [command[index + 1] for index, value in enumerate(command)
            if value == '--predict-reconciled-order'] == orders
    dispatch_path = env.root / 'launch-attempts/btc5m-unattended-live-012/launch-dispatch.json'
    dispatch = json.loads(dispatch_path.read_bytes())
    expected_audit = command.copy()
    expected_audit[rpc_index] = '[REDACTED]'
    assert dispatch['controller_argv'] == expected_audit
    assert dispatch['controller_invocations'] == 1 and dispatch['automatic_retry'] is False
    assert len(env.children) == (1 if exit_code == 0 else 0)
    if env.children:
        child = env.children[0][0]
        assert child[child.index('--predict-rpc-url') + 1] == rpc_url
    output = capsys.readouterr()
    for value in (rpc_url, 'synthetic-path-key', 'synthetic-query-key',
                  'synthetic-user', 'synthetic-password'):
        assert value not in output.out + output.err
        assert all(value.encode() not in path.read_bytes()
                   for path in env.root.rglob('*') if path.is_file())


def test_st25_controller_entry_rechecks_after_prewrite(native_main, monkeypatch):
    _manual_st25_early_refusal(native_main, monkeypatch, 'toctou')


def test_main_real_files_guard_and_controller_reach_one_no_send_child(native_main):
    env = native_main
    assert launch.main(env.argv) == 0
    assert env.calls == ['delete', 'arm', 'child']
    assert len(env.children) == 1
    attempt = env.root / 'launch-attempts/btc5m-unattended-live-012'
    assert (attempt / 'superseded-activation.json').read_bytes() == env.old_bytes
    assert json.loads((attempt / 'launch-dispatch.json').read_text())['controller_invocations'] == 1
    started = json.loads((env.root / 'btc5m-unattended-live-012/started.json').read_text())
    duration = launch._parse_time(started['deadline_at']) - launch._parse_time(started['started_at'])
    assert duration == dt.timedelta(hours=24)
    assert json.loads(env.activation.read_text())['authorization_ref'].endswith('-012')


def test_main_bad_old_identity_never_writes_or_reads_key(native_main, monkeypatch):
    import btc5m_control as control
    env = native_main
    bad = json.loads(env.activation.read_text())
    bad['authorization_ref'] = 'someone-else'
    env.activation.write_text(json.dumps(bad))
    before = env.activation.read_bytes()
    monkeypatch.setattr(control.local_signer, '_read_owned', lambda: pytest.fail('secret read'))
    assert launch.main(env.argv) == 1
    assert env.activation.read_bytes() == before
    assert env.calls == []
    assert env.collection.record == env.old


def test_main_new_run_never_replays(native_main):
    env = native_main
    assert launch.main(env.argv) == 0
    before = env.activation.read_bytes()
    assert launch.main(env.argv) == 1
    assert len(env.children) == 1
    assert env.activation.read_bytes() == before


def test_main_passes_every_order_to_real_controller_child(native_main):
    env = native_main
    orders = ['0x' + letter * 64 for letter in 'abcd']
    facts = json.loads(env.record.read_text())
    facts['reconciliation']['declared_orders'] = orders
    env.record.write_text(json.dumps(facts))
    for value in orders:
        env.argv += ['--declared-order', value]
    assert launch.main(env.argv) == 0
    command = env.children[0][0]
    assert [command[i + 1] for i, value in enumerate(command)
            if value == '--predict-reconciled-order'] == orders


@pytest.fixture
def automatic_main(native_main, monkeypatch):
    import btc5m_control as control
    import btc5m_live_events as live
    from test_btc5m_live_events import native_stream, metadata, ended_from_native
    from contextlib import closing
    env = native_main
    previous = env.root / env.old['run_id']
    previous.parent.mkdir(parents=True, exist_ok=True)
    frames = native_stream('bot::runtime::live_control::candidate_tests::claim_wait::the_real_producer_pays_the_claim_and_the_reader_can_follow_it')
    started, public, context = metadata(frames[0])
    for value in (started, context):
        value.update(run_id=env.old['run_id'], risk_window_id=env.old['risk_window_id'],
                     authorization_ref=env.old['authorization_ref'])
    env.old['candidate_digest'] = live.candidate_digest(started)
    context['candidate_digest'] = env.old['candidate_digest']
    env.collection.record = copy.deepcopy(env.old)
    old_activation = json.loads(env.activation.read_text())
    old_activation.update(candidate_digest=env.old['candidate_digest'])
    env.activation.write_text(json.dumps(old_activation))
    accepted = []
    with closing(live.LiveEventStore(previous, started, public, context)) as store:
        for raw in frames:
            event = live.validate_live_event(raw)
            event.update(run_id=env.old['run_id'], risk_window_id=env.old['risk_window_id'])
            store.append(live.EVENT_PREFIX + live.canonical(event) + b'\n', ack=lambda _: None)
            if event['event_kind'] == 'order' and event['payload']['submission'] == 'ACCEPTED':
                accepted.append(event['payload']['signed_hash'])
        assert store.relations.final is not None
        ended = ended_from_native(store.relations.final)
        ended['incomplete_reason'] = None
        store.finish(ended)
    env.orders = ['0x' + f'{index:064x}' for index in (1, 2, 3)] + list(dict.fromkeys(accepted))
    assert len(env.orders) == 4
    old_attempt = env.root / 'launch-attempts' / env.old['run_id']
    old_attempt.mkdir(parents=True)
    (old_attempt / 'attempt-reserved.json').write_text(json.dumps(
        {'run_id': env.old['run_id'], 'declared_orders': env.orders[:3]}))
    template = json.loads(env.config.read_text())
    template.pop('controlled_run')
    template['bot'].update(enable_trading=False, mock_trading=True)
    template['controlled_paper'] = {'fee_model': 'paper_net_shares', 'initial_cash': 100}
    env.config.write_text(json.dumps(template))
    env.argv = ['--config', str(env.config), '--auto-prepare',
                '--run-id', 'btc5m-unattended-live-012',
                '--authorization-ref', 'pascal-unattended-24h-20261122-012',
                '--evidence-root', str(env.root)]
    env.reads = []

    def reconcile(config, rpc_url, orders, output, *, environment):
        env.reads.append((json.loads(Path(config).read_text()), list(orders)))
        facts = reconciliation(finished_at=dt.datetime.now(dt.timezone.utc).isoformat())
        facts['account_identity'] = {k: v for k, v in env.account.items() if k != 'venue'}
        facts['reconciliation']['declared_orders'] = list(orders)
        if getattr(env, 'claims', False):
            facts['account']['collateral_atoms'] = '98148096491228070176'
            facts['account']['claimed_win'] = [{'claim_atoms': '1723596491228070176'}]
        facts['observation'] = {'finished_at': facts.pop('finished_at')}
        if len(env.reads) == 2 and getattr(env, 'drift', False):
            facts['account']['collateral_atoms'] = '97422000000000000001'
        Path(output).write_text(json.dumps(facts))
        return {'exit_code': 0, 'projection': facts}

    env.real_reconcile = control.local_signer.reconcile_account
    env.fake_reconcile = reconcile
    monkeypatch.setattr(control.local_signer, 'reconcile_account', reconcile, raising=False)
    env.previous = previous
    return env


def test_auto_main_derives_cash_history_guard_and_window_without_manual_inputs(automatic_main):
    env = automatic_main
    assert launch.main(env.argv) == 0
    assert len(env.reads) == 2
    assert [orders for _, orders in env.reads] == [env.orders, env.orders]
    assert env.reads[1][0]['controlled_run']['budget_usdt'] == '97.422'
    assert env.reads[1][0]['controlled_run']['duration_seconds'] == 86400
    command = env.children[0][0]
    assert [command[i + 1] for i, value in enumerate(command)
            if value == '--predict-reconciled-order'] == env.orders
    assert len(env.children) == 1
    assert json.loads(env.activation.read_text())['risk_window_id'] != env.old['risk_window_id']


def test_auto_main_balance_drift_refuses_without_rotation(automatic_main):
    env = automatic_main
    env.drift = True
    before = env.activation.read_bytes()
    assert launch.main(env.argv) == 1
    assert env.activation.read_bytes() == before
    assert env.calls == []
    assert env.collection.record == env.old


def test_auto_main_unknown_submission_never_reads_account(automatic_main):
    env = automatic_main
    event_path = env.previous / 'events.jsonl'
    events = [json.loads(line) for line in event_path.read_text().splitlines()]
    event = next(value for value in reversed(events) if value['event_kind'] == 'order')
    event['payload']['submission'] = 'UNKNOWN'
    event_path.write_text(''.join(json.dumps(value) + '\n' for value in events))
    assert launch.main(env.argv) == 1
    assert env.reads == []
    assert env.calls == []


def test_fixed_reconciler_checks_artifact_and_invokes_only_read_binary(tmp_path, monkeypatch):
    import hashlib
    import local_signer as signer
    from types import SimpleNamespace
    binary = tmp_path / 'btc5m_reconcile'
    binary.write_bytes(b'offline fixed read-only fixture')
    binary.chmod(0o500)
    monkeypatch.setattr(signer, 'RECONCILE_BINARY', binary, raising=False)
    monkeypatch.setattr(signer, 'RECONCILE_SHA256', hashlib.sha256(binary.read_bytes()).hexdigest(),
                        raising=False)
    monkeypatch.setattr(signer, 'REPORT_ROOT', tmp_path, raising=False)
    monkeypatch.setattr(signer, '_read_owned', lambda: b'fake-never-signed')
    config = tmp_path / 'public-config.json'
    config.write_text(json.dumps(configured()))
    output = tmp_path / 'reconciliation-pass-1.json'
    calls = []

    def read(command, **kwargs):
        calls.append((command, kwargs))
        assert command[0] == str(binary)
        assert set(command[1::2]) == {'--config', '--rpc-url', '--output',
                                      '--predict-reconciled-order'}
        assert kwargs['env']['PM_PRIVATE_KEY'] == 'fake-never-signed'
        output.write_text(json.dumps({'read_only': True}))
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(signer.subprocess, 'run', read)
    result = signer.reconcile_account(config, 'https://rpc.example.invalid', ['0x' + 'a' * 64],
                                      output, environment={'YQUANT_PREDICT_FUN_TOKEN': 'fake-api'})
    assert result['exit_code'] == 0
    assert len(calls) == 1
    assert calls[0][1]['shell'] is False
    assert calls[0][1]['env'] == {}  # Child secrets are cleared after the fixed invocation.
    with pytest.raises(signer.Failure):
        signer.reconcile_account(config, 'https://rpc.example.invalid', [],
                                 tmp_path.parent / 'outside.json',
                                 environment={'YQUANT_PREDICT_FUN_TOKEN': 'fake-api'})
    assert len(calls) == 1


@pytest.mark.parametrize('kind', ['stale', 'cash_plus_atom', 'cash_minus_atom', 'account',
                                  'open_order', 'open_position', 'bad_hash', 'wrong_old_run', 'bad_run'])
def test_main_invalid_inputs_preserve_activation_barrier_and_no_secret(native_main, monkeypatch, kind):
    import local_signer
    env = native_main
    facts = json.loads(env.record.read_text())
    if kind == 'stale':
        facts['finished_at'] = NOW.isoformat()
    elif kind.startswith('cash_'):
        facts['account']['collateral_atoms'] = str(97422000000000000000 +
                                                   (1 if kind == 'cash_plus_atom' else -1))
    elif kind == 'account':
        facts['account_identity']['trading_address'] = '0x' + '0' * 40
    elif kind == 'open_order':
        facts['account']['open_orders'] = ['unknown']
    elif kind == 'open_position':
        facts['account']['positions'] = [{'token': '7', 'shares_atoms': '1'}]
    elif kind == 'bad_hash':
        env.argv += ['--declared-order', '0x123']
    elif kind == 'wrong_old_run':
        env.argv[env.argv.index('--old-run') + 1] = 'wrong-run'
    else:
        env.argv[env.argv.index('--run-id') + 1] = '../escape'
    env.record.write_text(json.dumps(facts))
    before = env.activation.read_bytes()
    monkeypatch.setattr(local_signer, '_read_owned', lambda: pytest.fail('secret read'))
    assert launch.main(env.argv) == 1
    assert env.activation.read_bytes() == before
    assert env.collection.record == env.old
    assert env.calls == []


def test_main_activation_write_failure_preserves_old_bytes(native_main, monkeypatch):
    import btc5m_live_events as live
    env = native_main
    create = live._create_file

    def fail_pending(path, content):
        if Path(path).name == 'next-activation.json':
            raise OSError('offline write failure')
        return create(path, content)

    monkeypatch.setattr(live, '_create_file', fail_pending)
    assert launch.main(env.argv) == 1
    assert env.activation.read_bytes() == env.old_bytes
    assert env.collection.record == env.old
    assert env.calls == []
    archive = env.root / 'launch-attempts/btc5m-unattended-live-012/superseded-activation.json'
    assert archive.read_bytes() == env.old_bytes


def test_main_compare_and_delete_failure_never_starts_child(native_main, monkeypatch):
    from types import SimpleNamespace
    env = native_main
    monkeypatch.setattr(env.collection, 'delete_one', lambda query: SimpleNamespace(deleted_count=0))
    assert launch.main(env.argv) == 1
    assert env.collection.record == env.old
    assert env.calls == []
    archive = env.root / 'launch-attempts/btc5m-unattended-live-012/superseded-activation.json'
    assert archive.read_bytes() == env.old_bytes


def test_main_respects_an_already_held_real_account_lock(native_main, monkeypatch):
    import btc5m_live_guard as guard
    import local_signer
    env = native_main
    monkeypatch.setattr(local_signer, '_read_owned', lambda: pytest.fail('secret read'))
    with guard.AccountLock(env.account, 'signed-future-live'):
        assert launch.main(env.argv) == 1
    assert env.calls == []
    assert env.activation.read_bytes() == env.old_bytes


@pytest.mark.parametrize('kind', ['audit', 'sequence', 'loss_latch', 'takeover', 'hash',
                                  'declaration', 'reused_authorization'])
def test_auto_invalid_history_has_zero_reads_and_zero_rotation(automatic_main, kind):
    env = automatic_main
    ended_path = env.previous / 'ended.json'
    ended = json.loads(ended_path.read_text())
    if kind == 'audit':
        ended['audit_complete'] = False
    elif kind == 'sequence':
        ended['final_event_seq'] = 2
    elif kind == 'loss_latch':
        ended['final_accounting'] = {'loss_latched': True}
    elif kind == 'takeover':
        ended['exit_facts']['stop_reason'] = 'OUTPUT_INVALID'
    elif kind == 'hash':
        path = env.previous / 'events.jsonl'
        events = [json.loads(line) for line in path.read_text().splitlines()]
        event = next(value for value in events if value['event_kind'] == 'order')
        event['payload']['signed_hash'] = '0x123'
        path.write_text(''.join(json.dumps(value) + '\n' for value in events))
    elif kind == 'declaration':
        env.argv += ['--declared-order', env.orders[0]]
    else:
        env.argv[env.argv.index('--authorization-ref') + 1] = env.old['authorization_ref']
    ended_path.write_text(json.dumps(ended))
    before = env.activation.read_bytes()
    assert launch.main(env.argv) == 1
    assert env.reads == []
    assert env.calls == []
    assert env.activation.read_bytes() == before


def test_auto_claims_are_subtracted_once_at_atom_precision(automatic_main):
    env = automatic_main
    env.claims = True
    assert launch.main(env.argv) == 0
    assert env.reads[1][0]['controlled_run']['budget_usdt'] == '96.4245'
    run = env.root / 'btc5m-unattended-live-012/public-config.json'
    assert json.loads(run.read_text())['controlled_run']['budget_usdt'] == '96.4245'


def test_auto_main_fixed_credential_reader_and_real_controller_in_one_chain(automatic_main, monkeypatch):
    import hashlib
    from types import SimpleNamespace
    import local_signer as signer
    import subprocess
    env = automatic_main
    monkeypatch.setattr(signer, 'reconcile_account', env.real_reconcile)
    binary = env.config.parent / 'btc5m_reconcile'
    binary.write_bytes(b'fixed read-only transport fixture')
    binary.chmod(0o500)
    monkeypatch.setattr(signer, 'RECONCILE_BINARY', binary)
    monkeypatch.setattr(signer, 'RECONCILE_SHA256', hashlib.sha256(binary.read_bytes()).hexdigest())
    monkeypatch.setattr(signer, 'REPORT_ROOT', env.root.parents[1])
    native_reads = []

    def transport(argv, **kwargs):
        assert argv[0] == str(binary)
        orders = [argv[index + 1] for index, name in enumerate(argv)
                  if name == '--predict-reconciled-order']
        assert orders == env.orders
        result = env.fake_reconcile(Path(argv[argv.index('--config') + 1]),
                                    argv[argv.index('--rpc-url') + 1], orders,
                                    Path(argv[argv.index('--output') + 1]), environment={})
        native_reads.append(argv)
        return SimpleNamespace(returncode=result['exit_code'])

    monkeypatch.setattr(signer, 'subprocess', SimpleNamespace(
        run=transport, DEVNULL=subprocess.DEVNULL, SubprocessError=subprocess.SubprocessError))
    assert launch.main(env.argv) == 0
    assert len(native_reads) == 2
    assert env.calls == ['delete', 'arm', 'child']
    assert len(env.children) == 1


@pytest.mark.parametrize('kind', ['binary_hash', 'binary_symlink', 'config_symlink',
                                  'output_exists', 'output_escape', 'rpc_credentials',
                                  'bad_order', 'paper_config'])
def test_fixed_reconciler_invalid_inputs_never_read_secret(tmp_path, monkeypatch, kind):
    import hashlib
    import local_signer as signer
    binary = tmp_path / 'btc5m_reconcile'
    binary.write_bytes(b'fixed read fixture')
    binary.chmod(0o500)
    monkeypatch.setattr(signer, 'RECONCILE_BINARY', binary)
    monkeypatch.setattr(signer, 'RECONCILE_SHA256', hashlib.sha256(binary.read_bytes()).hexdigest())
    monkeypatch.setattr(signer, 'REPORT_ROOT', tmp_path)
    monkeypatch.setattr(signer, '_read_owned', lambda: pytest.fail('secret read'))
    config = tmp_path / 'public-config.json'
    config.write_text(json.dumps(configured()))
    output = tmp_path / 'reconciliation-pass-1.json'
    orders, rpc = [], 'https://rpc.example.invalid'
    if kind == 'binary_hash':
        binary.chmod(0o700)
        binary.write_bytes(b'changed')
    elif kind == 'binary_symlink':
        link = tmp_path / 'binary-link'
        link.symlink_to(binary)
        monkeypatch.setattr(signer, 'RECONCILE_BINARY', link)
    elif kind == 'config_symlink':
        link = tmp_path / 'config-link.json'
        link.symlink_to(config)
        config = link
    elif kind == 'output_exists':
        output.write_text('do not replace')
    elif kind == 'output_escape':
        output = tmp_path.parent / 'reconciliation-pass-1.json'
    elif kind == 'rpc_credentials':
        rpc = 'https://user:synthetic@rpc.example.invalid'
    elif kind == 'bad_order':
        orders = ['0x' + 'a' * 63]
    else:
        data = configured()
        data['bot']['mock_trading'] = True
        config.write_text(json.dumps(data))
    with pytest.raises(signer.Failure):
        signer.reconcile_account(config, rpc, orders, output,
                                 environment={'YQUANT_PREDICT_FUN_TOKEN': 'synthetic'})


def test_launcher_root_is_the_business_project():
    assert launch.ROOT == Path(__file__).resolve().parents[8]


@pytest.fixture
def native_order_main(automatic_main, monkeypatch):
    """Replay saved native account facts; adapt only fixture time/history in memory."""
    import local_signer
    env = automatic_main
    source = (Path(__file__).resolve().parents[8] /
        'data/reports/2026-11-24-btc5m-controlled-paper/evidence/launch-attempts/'
        'btc5m-live-7a95eeeb5a04411d')
    env.native_pair = [json.loads((source / f'reconciliation-pass-{n}.json').read_text())
                       for n in (1, 2)]
    env.native_reads = []
    env.returned_payloads = []

    def replay(config, rpc_url, orders, output, *, environment):
        index = len(env.native_reads)
        assert index < 2
        value = copy.deepcopy(env.native_pair[index])
        value['observation']['finished_at'] = dt.datetime.now(dt.timezone.utc).isoformat()
        value['reconciliation']['declared_orders'] = list(orders)
        env.native_reads.append(value)
        env.returned_payloads.append(copy.deepcopy(value))
        Path(output).write_text(json.dumps(value))
        return {'exit_code': 4 if index == 0 else 0, 'projection': value}

    monkeypatch.setattr(local_signer, 'reconcile_account', replay)
    return env


@pytest.mark.parametrize('variant', ['native_pair', 'object_key_order'])
def test_native_order_only_changes_reach_one_child_without_rewriting(native_order_main, variant):
    env = native_order_main
    if variant == 'object_key_order':
        for key in ('claimed_win', 'settled_zero'):
            env.native_pair[1]['account'][key] = [dict(reversed(list(row.items())))
                                                  for row in env.native_pair[0]['account'][key]]
    before = copy.deepcopy(env.native_pair)
    assert launch.main(env.argv) == 0
    assert len(env.native_reads) == 2 and len(env.children) == 1
    assert env.native_pair == before and env.native_reads == env.returned_payloads
    attempt = env.root / 'launch-attempts/btc5m-unattended-live-012'
    for index, expected in enumerate(before, 1):
        saved = json.loads((attempt / f'reconciliation-pass-{index}.json').read_text())
        assert saved['account'] == expected['account']


def test_native_order_original_pair_replays_with_frozen_clock(native_order_main, monkeypatch):
    import local_signer
    from types import SimpleNamespace
    env = native_order_main
    before = copy.deepcopy(env.native_pair)
    observed = launch._parse_time(before[1]['observation']['finished_at'])

    class ReplayClock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return observed

    calls = []

    def original(config, rpc_url, orders, output, *, environment):
        index = len(calls)
        calls.append(str(output))
        value = copy.deepcopy(before[index])
        Path(output).write_text(json.dumps(value))
        return {'exit_code': 4 if index == 0 else 0, 'projection': value}

    monkeypatch.setattr(launch, 'dt', SimpleNamespace(datetime=ReplayClock, timezone=dt.timezone))
    monkeypatch.setattr(local_signer, 'reconcile_account', original)
    args = launch.build_parser().parse_args([*env.argv, '--operations-mode', 'unattended'])
    args.declared_order = before[0]['reconciliation']['declared_orders']
    launch.prepare_account(args, env.root / 'launch-attempts/original-pair-replay', {})
    assert len(calls) == 2 and env.native_pair == before
    assert [json.loads(Path(path).read_text()) for path in calls] == before
    assert env.children == [] and env.calls == []


@pytest.mark.parametrize('change', ['claim_amount', 'claim_token', 'claim_market', 'claim_status',
    'claim_extra', 'claim_duplicate', 'claim_remove', 'zero_market', 'zero_status',
    'zero_duplicate', 'zero_remove', 'gas', 'cash', 'extra_field', 'missing_zero',
    'empty_vs_missing', 'zero_non_list'])
def test_native_order_real_fact_changes_refuse_before_publish(native_order_main, change):
    env = native_order_main
    first, second = [value['account'] for value in env.native_pair]
    if change.startswith('claim_') or change.startswith('zero_') and change != 'zero_non_list':
        records = second['claimed_win' if change.startswith('claim_') else 'settled_zero']
        field = change.split('_', 1)[1]
        if field == 'duplicate':
            records.append(copy.deepcopy(records[0]))
        elif field == 'remove':
            records.pop()
        elif field == 'amount':
            records[0]['claim_atoms'] = str(int(records[0]['claim_atoms']) + 1)
        elif field == 'market':
            records[0]['market_id'] += 1
        elif field == 'token':
            records[0]['token'] = str(int(records[0]['token']) + 1)
        elif field == 'status':
            records[0]['outcome_status'] = 'CHANGED'
        else:
            records[0]['extra'] = True
    elif change in ('gas', 'cash'):
        field = 'gas_atoms' if change == 'gas' else 'collateral_atoms'
        second[field] = str(int(second[field]) + 1)
    elif change == 'extra_field':
        second['unexpected'] = True
    elif change in ('missing_zero', 'empty_vs_missing'):
        second.pop('settled_zero')
        if change == 'empty_vs_missing':
            first['settled_zero'] = []
    else:
        second['settled_zero'] = {'invalid': 'not-a-list'}
    before = env.activation.read_bytes()
    assert launch.main(env.argv) == 1
    assert len(env.native_reads) == 2 and env.children == [] and env.calls == []
    assert env.activation.read_bytes() == before and env.collection.record == env.old


@pytest.fixture
def saved_native_projection():
    source = (Path(__file__).resolve().parents[8] /
        'data/reports/2026-11-24-btc5m-controlled-paper/evidence/launch-attempts/'
        'btc5m-live-55bf9782c36040a4/reconciliation-pass-1.json')
    return json.loads(source.read_text())


@pytest.mark.parametrize('spelling', ['native', 'lower', 'upper'])
def test_native_address_saved_projection_replays_without_rewriting(saved_native_projection, monkeypatch, spelling):
    from types import SimpleNamespace
    value = saved_native_projection
    if spelling != 'native':
        for key in ('trading_address', 'signer_address'):
            suffix = value['account_identity'][key][2:]
            value['account_identity'][key] = '0x' + (suffix.lower() if spelling == 'lower' else suffix.upper())
    before = copy.deepcopy(value)
    observed = launch._parse_time(value['observation']['finished_at'])

    class ReplayClock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return observed

    monkeypatch.setattr(launch, 'dt', SimpleNamespace(datetime=ReplayClock, timezone=dt.timezone))
    orders = value['reconciliation']['declared_orders']
    cash, claims = launch._cash_snapshot(value, orders, require_complete=False)
    assert cash == int(value['account']['collateral_atoms']) and cash > claims
    assert value == before
    with pytest.raises(launch.Refused, match='RECONCILIATION_NOT_COMPLETE'):
        launch._cash_snapshot(value, orders, require_complete=True)


def test_native_address_saved_projection_still_rejects_stale_facts(saved_native_projection, monkeypatch):
    from types import SimpleNamespace
    value = saved_native_projection
    observed = launch._parse_time(value['observation']['finished_at'])

    class StaleClock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return observed + dt.timedelta(seconds=launch.MAX_RECONCILIATION_AGE_SECONDS + 1)

    monkeypatch.setattr(launch, 'dt', SimpleNamespace(datetime=StaleClock, timezone=dt.timezone))
    with pytest.raises(launch.Refused, match='STALE_RECONCILIATION'):
        launch._cash_snapshot(value, value['reconciliation']['declared_orders'], require_complete=False)


@pytest.mark.parametrize('shape', ['missing', 'null', 'extra'])
def test_native_address_bad_identity_shape_refuses(saved_native_projection, shape):
    value = saved_native_projection
    if shape == 'missing':
        value['account_identity'].pop('signer_address')
    elif shape == 'null':
        value['account_identity'] = None
    else:
        value['account_identity']['unexpected'] = True
    with pytest.raises(launch.Refused, match='RECONCILIATION_FACTS'):
        launch._cash_snapshot(value, value['reconciliation']['declared_orders'], require_complete=False)


@pytest.mark.parametrize('field,replacement', [
    ('trading_address', '0x' + '1' * 40), ('signer_address', '0x' + '1' * 40),
    ('trading_address', '0x123'), ('signer_address', '0x' + 'g' * 40),
    ('chain_id', '56'), ('chain_id', 56.0), ('chain_id', True), ('chain_id', 1),
    ('account_mode', 'eoa'), ('venue', 'PREDICT_FUN')])
def test_native_address_wrong_identity_stays_refused(saved_native_projection, field, replacement):
    value = saved_native_projection
    value['account_identity'][field] = replacement
    with pytest.raises(launch.Refused, match='RECONCILIATION_FACTS'):
        launch._cash_snapshot(value, value['reconciliation']['declared_orders'], require_complete=False)


def test_native_address_auto_main_accepts_both_checksum_reads(automatic_main, saved_native_projection, monkeypatch):
    import local_signer
    env = automatic_main
    payloads = []

    def native_format(config, rpc_url, orders, output, *, environment):
        result = env.fake_reconcile(config, rpc_url, orders, output, environment=environment)
        result['projection']['account_identity'] = copy.deepcopy(saved_native_projection['account_identity'])
        payloads.append(copy.deepcopy(result['projection']))
        Path(output).write_text(json.dumps(result['projection']))
        return result

    monkeypatch.setattr(local_signer, 'reconcile_account', native_format)
    assert launch.main(env.argv) == 0
    assert len(env.reads) == 2 and len(env.children) == 1
    assert all(value['account_identity'] == saved_native_projection['account_identity'] for value in payloads)
    attempt = env.root / 'launch-attempts/btc5m-unattended-live-012'
    assert all(json.loads((attempt / f'reconciliation-pass-{index}.json').read_text())['account_identity']
               == saved_native_projection['account_identity'] for index in (1, 2))


def test_native_address_explicit_main_accepts_checksum_identity(native_main, saved_native_projection):
    env = native_main
    facts = json.loads(env.record.read_text())
    facts['account_identity'] = saved_native_projection['account_identity']
    env.record.write_text(json.dumps(facts))
    assert launch.main(env.argv) == 0
    assert len(env.children) == 1


@pytest.mark.parametrize('framing', ['unterminated_final', 'crlf', 'prefix_overflow', 'exact_boundary'])
def test_history_raw_frames_match_canonical_reader_before_launch(automatic_main, framing):
    import btc5m_live_events as live
    env = automatic_main
    path = env.previous / 'events.jsonl'
    raw = path.read_bytes()
    assert raw.endswith(b'\n')
    if framing == 'unterminated_final':
        raw = raw[:-1]
    elif framing == 'crlf':
        raw = raw.replace(b'\n', b'\r\n', 1)
    else:
        lines = raw.splitlines(keepends=True)
        size = live.MAX_LINE_BYTES - (len(live.EVENT_PREFIX) if framing == 'exact_boundary' else 0)
        lines[-1] = lines[-1][:-1] + b' ' * (size - len(lines[-1])) + b'\n'
        assert len(lines[-1]) == size
        raw = b''.join(lines)
    path.write_bytes(raw)
    canonical = live.read_live_run(env.previous)
    before = env.activation.read_bytes()
    if framing == 'exact_boundary':
        assert canonical['status'] == 'COMPLETE'
        assert launch.main(env.argv) == 0
        assert len(env.children) == 1
    else:
        assert canonical['status'] == 'INCOMPLETE' and 'OUTPUT_INVALID' in canonical['reasons']
        assert launch.main(env.argv) == 1
        assert env.reads == [] and env.calls == [] and env.children == []
        assert env.activation.read_bytes() == before


@pytest.mark.parametrize('damage', ['sparse_audit', 'missing_final', 'missing_accounting',
                                  'metadata', 'ended_cash', 'exit', 'mixed_cash_fault'])
def test_m123_strict_history_refuses_before_any_account_read(automatic_main, damage):
    env = automatic_main
    path = env.previous / 'events.jsonl'
    events = [json.loads(line) for line in path.read_text().splitlines()]
    ended_path = env.previous / 'ended.json'
    ended = json.loads(ended_path.read_text())
    if damage == 'sparse_audit':
        started_path = env.previous / 'started.json'
        started = json.loads(started_path.read_text())
        started_path.write_text(json.dumps({key: started[key] for key in (
            'run_id', 'risk_window_id', 'authorization_ref', 'account_identity',
            'candidate_identity', 'public_config_identity')}))
    elif damage == 'missing_final':
        events = events[:-1]
        ended['final_event_seq'] = events[-1]['event_seq']
    elif damage == 'missing_accounting':
        ended.pop('final_accounting')
    elif damage == 'metadata':
        context_path = env.previous / 'live-context.json'
        context = json.loads(context_path.read_text())
        context['candidate_digest'] = 'f' * 64
        context_path.write_text(json.dumps(context))
    elif damage == 'ended_cash':
        ended['cash_complete'] = False
    elif damage == 'exit':
        ended['exit_facts']['child_returncode'] = 1
    else:
        ended.update(takeover_required=True, cash_complete=False, incomplete_reason='OUTPUT_INVALID')
        ended['exit_facts']['stop_reason'] = 'CASH_PENDING'
    path.write_text(''.join(json.dumps(value) + '\n' for value in events))
    ended_path.write_text(json.dumps(ended))
    before = env.activation.read_bytes()
    assert launch.main(env.argv) == 1
    assert env.reads == [] and env.calls == []
    assert env.activation.read_bytes() == before


@pytest.mark.parametrize('field', ['schema_version', 'scope', 'armed_at'])
def test_m123_full_barrier_cas_preserves_concurrent_drift(native_main, monkeypatch, field):
    from types import SimpleNamespace
    env = native_main
    queries = []

    def drift(query):
        env.collection.record[field] = ({**env.old['scope'], 'host': 'another-host'}
                                        if field == 'scope' else 'changed')
        queries.append(copy.deepcopy(query))
        matched = all(env.collection.record.get(key) == value for key, value in query.items())
        if matched:
            env.collection.record = None
        return SimpleNamespace(deleted_count=int(matched))

    monkeypatch.setattr(env.collection, 'delete_one', drift)
    assert launch.main(env.argv) == 1
    assert len(queries) == 1 and set(queries[0]) == set(env.old)
    assert env.collection.record is not None
    assert env.calls == [] and env.children == []


@pytest.mark.parametrize('field', ['schema_version', 'scope', 'armed_at'])
def test_m123_malformed_old_guard_never_writes(native_main, field):
    env = native_main
    env.collection.record[field] = {'unexpected': True} if field == 'scope' else 'invalid'
    before = env.activation.read_bytes()
    assert launch.main(env.argv) == 1
    assert env.activation.read_bytes() == before
    assert env.calls == []


@pytest.mark.parametrize('status,reason,execution,expected', [
    ('INCOMPLETE', 'FACT_INCOMPLETE', False, 'CASH_PENDING'),
    ('COMPLETE', 'NONE', True, 'CASH_PENDING'),
    ('COMPLETE', 'NONE', False, 'REFUSE'),
    ('COMPLETE', 'FACT_INCOMPLETE', True, 'REFUSE'),
    ('INCOMPLETE', 'NONE', True, 'REFUSE'),
    ('CONFLICT', 'FACT_CONFLICT', True, 'REFUSE'),
    ('UNKNOWN', 'NONE', True, 'REFUSE'),
])
def test_rr27_cash_pending_valuation_domain(status, reason, execution, expected):
    """Preserve the old legal incomplete branch, not a fabricated full-run result."""
    ended = {'incomplete_reason': 'FACT_INCOMPLETE', 'incomplete_detail': None}
    final = {'audit_complete': True, 'unresolved': [], 'takeover_required': True,
             'execution_complete': execution, 'cash_complete': False,
             'stop_reason': 'CASH_PENDING', 'stop_detail': None, 'positions': []}
    accounting = {'loss_latched': False, 'reserved': '0', 'pending_claim_value': '1',
                  'status': status, 'reason': reason}
    exits = {'launcher_exit': 0, 'child_returncode': 0, 'child_signal': None, 'forced_cleanup': False}
    assert launch._stopped_window_kind(ended, final, accounting, exits) == expected
    if expected == 'CASH_PENDING':
        for owner, field, value in (
                (accounting, 'loss_latched', True), (accounting, 'reserved', '1'),
                (accounting, 'pending_claim_value', '0'), (final, 'audit_complete', False),
                (final, 'unresolved', [{}]), (final, 'takeover_required', False),
                (final, 'cash_complete', True), (final, 'stop_reason', 'FACT_INCOMPLETE'),
                (final, 'stop_detail', 'INVENTORY_MISMATCH'),
                (ended, 'incomplete_reason', 'OUTPUT_INVALID'),
                (ended, 'incomplete_detail', 'INVENTORY_MISMATCH'),
                (exits, 'launcher_exit', 1), (exits, 'child_returncode', 1),
                (exits, 'child_signal', 9), (exits, 'forced_cleanup', True)):
            original = owner[field]
            owner[field] = value
            assert launch._stopped_window_kind(ended, final, accounting, exits) == 'REFUSE', field
            owner[field] = original


@pytest.mark.parametrize('fault', [None, 'mixed_reason', 'forced_cleanup', 'missing_accounting'])
def test_rr27_public_cash_pending_current_entry(monkeypatch, fault):
    import test_btc5m_reusable_restart as reusable
    import btc5m_live_events as live_events
    env=reusable.bootstrap_public_history(monkeypatch)
    previous=env.collection.record
    safety=reusable.n25_safety(reusable.dt.datetime.now(reusable.dt.timezone.utc))
    safety.update({'old_'+key:previous[key] for key in ('run_id','risk_window_id','authorization_ref','candidate_digest')})
    safety.update(old_activation_sha256=reusable.hashlib.sha256(reusable.guard.ACTIVATION_PATH.read_bytes()).hexdigest(),
        account_identity=env.account,declared_orders=env.args.declared_order,takeover_ref='rr27-public-cash-target')
    source=env.root/safety['takeover_ref']
    reusable.put(source/'operator.json',{'TEST_FIXTURE':'current public successor operator'})
    safety['source_evidence_sha256']=[{'path':'operator.json','sha256':reusable.hashlib.sha256((source/'operator.json').read_bytes()).hexdigest()}]
    reusable.put(source/'attempt-reserved.json',safety)
    config=env.root/'rr27-public-cash-intent.json'
    reusable.put(config,env.template)
    argv=['--config',str(config),'--operations-mode','supervised','--run-id','rr27-public-cash',
        '--risk-window-id','rr27-public-cash-window','--authorization-ref','rr27-public-cash-auth',
        '--deployment-id',safety['deployment_id'],'--takeover-ref',safety['takeover_ref'],
        '--old-run',previous['run_id'],'--old-risk-window',previous['risk_window_id'],
        '--old-authorization-ref',previous['authorization_ref'],'--old-digest',previous['candidate_digest'],
        '--auto-prepare','--evidence-root',str(env.root)]
    for order in env.args.declared_order:argv+=['--declared-order',order]
    bridge=reusable.NativeBridge(case='rr27-public',selector=reusable.RR27_PUBLIC_PREFIX+'rr27_public_account_pair_probe')
    env.readers[0]=bridge
    env.fixture_case[0]='cash-target'
    try:
        result=launch._main(launch.build_parser().parse_args(argv))
        bridge.finish()
    finally:bridge.close()
    assert result['facts']['launcher_exit']==0,json.dumps(result,default=str)
    assert len(env.children)==2 and all(child.returncode==0 for child in env.children)
    directory=env.root/'rr27-public-cash'
    run=live_events.read_live_run(directory)
    assert run['status']=='INCOMPLETE' and run['reasons']==['FACT_INCOMPLETE'],run
    ended=run['ended']
    assert ended['incomplete_reason']=='FACT_INCOMPLETE'
    accounting=ended['final_accounting']
    final=run['events'][-1]['payload']
    assert accounting['status']=='COMPLETE' and accounting['reason']=='NONE'
    assert int(accounting['pending_claim_value'])>0
    assert accounting['reserved']=='0'
    assert final['unresolved']==[]
    assert accounting['loss_latched'] is False
    ledger=live_events.strict_json((directory/'rr27-independent-ledger.json').read_bytes())
    declared=ledger['seed_orders']+ledger['live_hashes']
    assert len(declared)==len(set(declared))==4
    assert len(ledger['signed'])==len(ledger['posted'])==2
    assert launch.history_for_window(env.collection.record,env.account)==declared
    assert final['stop_reason']=='CASH_PENDING' and final['stop_detail'] is None
    assert final['audit_complete'] and final['takeover_required'] and not final['cash_complete']
    assert ended['incomplete_detail'] is None
    assert ended['exit_facts']['launcher_exit']==ended['exit_facts']['child_returncode']==0
    assert ended['exit_facts']['child_signal'] is None and not ended['exit_facts']['forced_cleanup']
    if fault is not None:
        changed=copy.deepcopy(ended)
        if fault=='mixed_reason':changed['incomplete_reason']='OUTPUT_INVALID'
        elif fault=='forced_cleanup':changed['exit_facts']['forced_cleanup']=True
        else:changed.pop('final_accounting')
        (directory/'ended.json').write_bytes(live_events.canonical(changed)+b'\n')
        with _rr27_refusal(missing=fault == 'missing_accounting'):
            launch.history_for_window(env.collection.record,env.account)


from contextlib import contextmanager


@contextmanager
def _rr27_refusal(*, missing=False):
    import btc5m_live_events as live
    expected = live.LiveInvalid if missing else launch.Refused
    reason = 'OUTPUT_INVALID' if missing else 'HISTORY_REQUIRES_TAKEOVER'
    sites = [(launch._stopped_window, 1314), (live.check_ended, 1049),
             (live.exact, 78), (live.require, 73)] if missing else [(launch._stopped_window, 1378)]
    with pytest.raises(expected) as caught:
        yield
    assert caught.type is expected and caught.value.reason == reason
    for entry, (func, line) in zip(caught.traceback[-len(sites):], sites, strict=True):
        assert entry.frame.raw.f_code is func.__code__ and entry.lineno + 1 == line


@pytest.mark.parametrize('mutation', ['missing-seed', 'extra-seed', 'duplicate-seed',
    'account', 'candidate', 'window', 'run', 'source-sha'])
def test_rr27_public_cash_history_rejects_identity_and_set_drift(monkeypatch, mutation):
    """Mutate only after the full original run and independent D ledger pass."""
    import test_btc5m_reusable_restart as reusable
    import btc5m_live_events as live_events
    test_rr27_public_cash_pending_current_entry(monkeypatch, None)
    day = reusable.dt.datetime.now(reusable.dt.timezone(reusable.dt.timedelta(hours=8))).date()
    root = reusable.ROOT / f'data/reports/{day}-btc5m-controlled-paper/evidence'
    directory = root / 'rr27-public-cash'
    started = live_events.strict_json((directory / 'started.json').read_bytes())
    account = copy.deepcopy(started['account_identity'])
    old = {key: started[key] for key in ('run_id', 'risk_window_id', 'authorization_ref')}
    old['candidate_digest'] = live_events.candidate_digest(started)
    if mutation in ('missing-seed', 'extra-seed', 'duplicate-seed', 'source-sha'):
        path = (root / 'launch-attempts/rr27-public-cash/attempt-reserved.json'
                if mutation == 'source-sha' else directory / 'public-config.json')
        seed = live_events.strict_json(path.read_bytes())
        if mutation == 'source-sha':
            seed['restart_preparation']['source_evidence_sha256'][0]['sha256'] = '0' * 64
        else:
            orders = seed[launch.RESTART_KEY]['declared_orders']
            if mutation == 'missing-seed': orders.pop()
            elif mutation == 'extra-seed': orders.append('0x' + 'f' * 64)
            else: orders.append(orders[0])
        path.write_bytes(live_events.canonical(seed) + b'\n')
    elif mutation == 'account': account['trading_address'] = '0x' + 'f' * 40
    elif mutation == 'candidate': old['candidate_digest'] = '0' * 64
    elif mutation == 'window': old['risk_window_id'] = 'different-window'
    else: old['run_id'] = 'different-run'
    with pytest.raises((launch.Refused, live_events.LiveInvalid)):
        launch.history_for_window(old, account)


@pytest.mark.parametrize('fault', ['owner', 'page', 'receipt', 'gas'])
def test_rr27_public_raw_read_refuses_before_origin(monkeypatch, fault):
    """Only raw synthetic replies change; do not replace a successful projection."""
    import test_btc5m_reusable_restart as reusable
    monkeypatch.setenv('RR27_PUBLIC_RAW_FAULT', fault)
    native_refusals = []
    original = reusable.NativeBridge.response
    def response(bridge):
        try:
            return original(bridge)
        except AssertionError:
            native_refusals.append((bridge.process.wait(timeout=10), ''.join(bridge.lines)))
            raise
    monkeypatch.setattr(reusable.NativeBridge, 'response', response)
    with pytest.raises(AssertionError):
        test_rr27_public_cash_pending_current_entry(monkeypatch, None)
    assert len(native_refusals) == 1 and native_refusals[0][0] == 101
    assert 'called `Result::unwrap()` on an `Err` value:' in native_refusals[0][1]
    assert 'rr27_cash_pending.rs:30:47' in native_refusals[0][1]
    if fault == 'gas':
        assert 'RESTART_OCCUPANCY_UNKNOWN' in native_refusals[0][1]
    day = reusable.dt.datetime.now(reusable.dt.timezone(reusable.dt.timedelta(hours=8))).date()
    root = reusable.ROOT / f'data/reports/{day}-btc5m-controlled-paper/evidence'
    assert not (root / 'rr27-public-origin').exists()
    assert not (root / 'rr27-public-cash').exists()
    reusable.put(root / 'rr27-raw-refusal.json', {'fault': fault, 'native_refusals': native_refusals})


def test_m123_rotation_client_explicitly_disables_driver_retries(tmp_path, monkeypatch):
    import pymongo
    from types import SimpleNamespace
    root = Path(__file__).resolve().parents[8]
    monkeypatch.syspath_prepend(str(root / 'skills/data/data-pipeline/scripts'))
    monkeypatch.setattr(launch, 'ROOT', tmp_path)
    (tmp_path / 'skills').mkdir()
    values = {'MONGODB_HOST': 'offline.invalid', 'MONGODB_PORT': '27017',
              'MONGODB_USERNAME': 'synthetic', 'MONGODB_PASSWORD': 'synthetic-not-a-secret',
              'MONGODB_DATABASE': 'tradingagents'}
    (tmp_path / 'skills/.env').write_text(''.join(f'{key}={value}\n' for key, value in values.items()))
    for key in values:
        monkeypatch.delenv(key, raising=False)
    constructors, databases = [], []

    def database(name, **kwargs):
        databases.append((name, kwargs))
        return object()

    def client(*args, **kwargs):
        constructors.append(kwargs)
        return SimpleNamespace(get_database=database)

    monkeypatch.setattr(pymongo, 'MongoClient', client)
    launch._barrier_collection()
    assert len(constructors) == 1
    options = constructors[0]
    assert options.get('retryWrites') is False
    assert options.get('connect') is False
    assert all(0 < options.get(key, 0) <= 5000 for key in (
        'serverSelectionTimeoutMS', 'connectTimeoutMS', 'socketTimeoutMS'))
    assert databases[0][1]['read_concern'].document == {'level': 'majority'}


def test_m123_ambiguous_delete_is_not_reissued_or_dispatched(native_main, monkeypatch):
    from pymongo.errors import AutoReconnect
    env = native_main
    attempts = []

    def ambiguous(query):
        attempts.append(query)
        raise AutoReconnect('offline ambiguous write')

    monkeypatch.setattr(env.collection, 'delete_one', ambiguous)
    assert launch.main(env.argv) == 1
    assert len(attempts) == 1
    assert env.calls == [] and env.children == []


@pytest.mark.parametrize('fault', [None, 'mixed_reason', 'forced_cleanup', 'missing_accounting'])
def test_m123_frozen_run018_cash_pending_is_not_blanket_rejected(tmp_path, monkeypatch, fault):
    import btc5m_live_events as live
    source = (Path(__file__).resolve().parents[8] /
              'data/reports/2026-11-23-btc5m-controlled-paper/evidence/btc5m-unattended-live-018')
    previous = tmp_path / 'data/reports/offline/evidence' / source.name
    previous.mkdir(parents=True)
    for name in ('started.json', 'ended.json', 'public-config.json', 'live-context.json', 'events.jsonl'):
        (previous / name).write_bytes((source / name).read_bytes())
    started = json.loads((previous / 'started.json').read_text())
    old = {key: started[key] for key in ('run_id', 'risk_window_id', 'authorization_ref')}
    old['candidate_digest'] = live.candidate_digest(started)
    dispatch_path = (Path(__file__).resolve().parents[8] /
        'data/reports/2026-11-22-btc5m-minimal-remediation/evidence/'
        'unattended-prefly/launch-018/launch-dispatch.json')
    argv = json.loads(dispatch_path.read_text())['controller_argv']
    seed = [argv[index + 1] for index, value in enumerate(argv) if value == '--predict-reconciled-order']
    attempt = previous.parent / 'launch-attempts' / source.name
    attempt.mkdir(parents=True)
    (attempt / 'attempt-reserved.json').write_text(json.dumps({'run_id': source.name, 'declared_orders': seed}))
    ended_path = previous / 'ended.json'
    ended = json.loads(ended_path.read_text())
    if fault == 'mixed_reason':
        ended['incomplete_reason'] = 'OUTPUT_INVALID'
    elif fault == 'forced_cleanup':
        ended['exit_facts']['forced_cleanup'] = True
    elif fault == 'missing_accounting':
        ended.pop('final_accounting')
    ended_path.write_text(json.dumps(ended))
    monkeypatch.setattr(launch, 'ROOT', tmp_path)
    if fault is None:
        orders = launch.history_for_window(old, started['account_identity'])
        assert orders[:len(seed)] == seed and len(orders) == 4
    else:
        with pytest.raises((launch.Refused, live.LiveInvalid)):
            launch.history_for_window(old, started['account_identity'])


@pytest.mark.parametrize('field', ['schema_version', 'scope', 'armed_at'])
def test_m123_barrier_reread_drift_never_publishes_activation(native_main, monkeypatch, field):
    env = native_main
    calls = []
    find = env.collection.find_one

    def drift(query, *args):
        calls.append(query)
        if len(calls) == 2:
            env.collection.record[field] = ({**env.old['scope'], 'host': 'another-host'}
                                            if field == 'scope' else 'changed')
        return find(query, *args)

    monkeypatch.setattr(env.collection, 'find_one', drift)
    before = env.activation.read_bytes()
    assert launch.main(env.argv) == 1
    assert len(calls) == 2
    assert env.activation.read_bytes() == before and env.calls == []


UNFILLED_ORDER = '0xf2b0bd91f5fece54686cd26ca0cdebcabf339136a146f5d5c3d282fd02cda202'
REAL_STOP = ('2026-11-24-btc5m-controlled-paper/evidence/btc5m-live-5201fd7ac6c1425b')
REAL_FRESH = ('2026-11-24-btc5m-order-closure/evidence/'
              'poststop-20261124T082516Z/reconciliation-pass-1.json')
REAL_ROOT = Path(__file__).resolve().parents[8]


@pytest.fixture
def unfilled_stop(tmp_path, monkeypatch):
    """The real stopped window: one accepted order with UNPROVEN terminal facts.

    The audit and the closing read are the frozen production evidence, not a
    hand-written imitation: a forged audit line would break the reader's own
    cross-check and prove nothing.
    """
    import btc5m_live_events as live
    source = REAL_ROOT / 'data/reports' / REAL_STOP
    previous = tmp_path / 'data/reports/offline/evidence' / source.name
    previous.mkdir(parents=True)
    for name in ('started.json', 'ended.json', 'public-config.json',
                 'live-context.json', 'events.jsonl'):
        (previous / name).write_bytes((source / name).read_bytes())
    attempt = tmp_path / 'data/reports/offline/evidence/launch-attempts' / source.name
    attempt.mkdir(parents=True)
    (attempt / 'attempt-reserved.json').write_bytes(
        (REAL_ROOT / 'data/reports/2026-11-24-btc5m-controlled-paper/evidence/'
         'launch-attempts/btc5m-live-5201fd7ac6c1425b/attempt-reserved.json').read_bytes())
    started = json.loads((previous / 'started.json').read_text())
    old = {key: started[key] for key in ('run_id', 'risk_window_id', 'authorization_ref')}
    old['candidate_digest'] = live.candidate_digest(started)
    monkeypatch.setattr(launch, 'ROOT', tmp_path)
    env = SimpleNamespace(root=tmp_path, previous=previous, old=old,
                          account=started['account_identity'],
                          fresh=json.loads((REAL_ROOT / 'data/reports' / REAL_FRESH).read_text()))
    return env


@pytest.fixture
def settled_data_unavailable_archive(tmp_path, monkeypatch):
    import btc5m_live_events as live

    run = 'btc5m-live-6f81c6cf5f724702'
    reports = Path('data/reports')
    evidence = reports / '2026-11-27-btc5m-controlled-paper/evidence'
    archive = evidence / run
    attempt = evidence / 'launch-attempts' / run
    gas = (reports / '2026-11-27-btc5m-data-unavailable-stop/evidence'
           / 'takeover-gas-6f81c6cf5f724702/chain-audit-projection.json')
    inputs = [archive / name for name in ('started.json', 'ended.json', 'events.jsonl',
                                          'public-config.json', 'live-context.json')]
    inputs.extend((attempt / 'attempt-reserved.json', attempt / 'reconciliation.json', gas))
    for path in inputs:
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((REAL_ROOT / path).read_bytes())
    started = json.loads((tmp_path / archive / 'started.json').read_bytes())
    old = {key: started[key] for key in ('run_id', 'risk_window_id', 'authorization_ref')}
    old['candidate_digest'] = live.candidate_digest(started)
    monkeypatch.setattr(launch, 'ROOT', tmp_path)
    return SimpleNamespace(root=tmp_path, old=old, account=started['account_identity'],
                           gas=tmp_path / gas, archive=tmp_path / archive,
                           attempt=tmp_path / attempt)


def test_settled_data_unavailable_enters_anchored_read_only_preparation(
        settled_data_unavailable_archive):
    env = settled_data_unavailable_archive
    result = launch._stopped_window(env.old, env.account)
    assert result['kind'] == 'ACCOUNT_READ'
    assert result['budget_atoms'] == 74839800000000000001
    assert len(set(result['orders'])) == len(result['orders']) == 32
    assert result['unresolved'] == []
    proof = result['recovery']
    assert proof['net_loss_atoms'] == '4599166666666666666'
    assert [len(proof['expected_history'][key]) for key in ('claimed_win', 'settled_zero')] == [9, 16]
    assert proof['historical_gas'] == {'original_status': 'NOT_MEASURED',
                                      'original_paid_atoms': None, 'direct_fee_atoms': '0'}


@pytest.mark.parametrize('damage', ['missing_gas', 'changed_gas', 'modified_native'])
def test_settled_data_unavailable_refuses_unbound_proof(settled_data_unavailable_archive, damage):
    env = settled_data_unavailable_archive
    if damage == 'missing_gas':
        env.gas.unlink()
    else:
        target = env.gas if damage == 'changed_gas' else env.attempt / 'reconciliation.json'
        target.write_bytes(target.read_bytes() + b' ')
    with pytest.raises(launch.Refused, match='HISTORY_REQUIRES_TAKEOVER'):
        launch._stopped_window(env.old, env.account)


@pytest.mark.parametrize('fault,read_count', [(None, 2), ('gas_missing', 0),
                                            ('first_partial', 1), ('history_drift', 2)])
def test_settled_data_unavailable_real_main(native_main, settled_data_unavailable_archive,
                                             monkeypatch, fault, read_count):
    import hashlib
    import btc5m_control as control

    env, archive = native_main, settled_data_unavailable_archive
    env.old.update(archive.old)
    env.collection.record = copy.deepcopy(env.old)
    original = json.loads(env.activation.read_bytes())
    original.update({key: env.old[key] for key in ('risk_window_id', 'authorization_ref', 'candidate_digest')})
    env.activation.write_text(json.dumps(original))
    activation_before = env.activation.read_bytes()
    replay = launch._stopped_window(env.old, env.account)
    calls = []
    digests = []

    def fake_read(config, rpc_url, orders, output, *, environment):
        assert env.collection.record == env.old and env.activation.read_bytes() == activation_before
        assert orders == replay['orders']
        assert json.loads(Path(config).read_bytes())['controlled_run']['budget_usdt'] == '74.839800000000000001'
        calls.append(output)
        facts = reconciliation(cash='92652512986227323799')
        facts['account_identity'] = {key: value for key, value in env.account.items() if key != 'venue'}
        facts['reconciliation']['declared_orders'] = list(orders)
        facts['account'].update(positions=[], **copy.deepcopy(replay['recovery']['expected_history']))
        facts['observation'] = {'finished_at': dt.datetime.now(dt.timezone.utc).isoformat()}
        if fault == 'history_drift' and len(calls) == 2:
            facts['account']['settled_zero'].pop()
        raw = json.dumps(facts).encode()
        output.write_bytes(raw)
        digests.append(hashlib.sha256(raw).hexdigest())
        return {'projection': facts, 'exit_code': 4 if fault == 'first_partial' else 0}

    monkeypatch.setattr(control.local_signer, 'reconcile_account', fake_read)
    if fault == 'gas_missing':
        archive.gas.unlink()
    args = ['--config', str(env.config), '--auto-prepare', '--run-id', 'btc5m-unattended-live-012',
            '--authorization-ref', 'pascal-unattended-24h-20261122-012', '--evidence-root', str(env.root)]
    assert launch.main(args) == (1 if fault else 0)
    assert len(calls) == read_count
    if fault:
        assert env.calls == [] and env.children == []
        assert env.activation.read_bytes() == activation_before and env.collection.record == env.old
    else:
        assert env.calls == ['delete', 'arm', 'child'] and len(env.children) == 1
        proof = json.loads((calls[0].parent / 'account-read-recovery.json').read_bytes())
        assert proof['fresh_read_sha256'] == digests
        command = env.children[0][0]
        assert [command[i + 1] for i, part in enumerate(command)
                if part == '--predict-reconciled-order'] == replay['orders']


def test_unfilled_stop_is_read_as_an_unfilled_order_not_a_takeover_refusal(unfilled_stop):
    """The real stopped window classifies as one unfilled order, not a refusal."""
    env = unfilled_stop
    stopped = launch._stopped_window(env.old, env.account)
    assert stopped['kind'] == 'UNFILLED_ORDER'
    assert stopped['budget_atoms'] == 95488500000000000000
    assert len(stopped['orders']) == 5
    assert UNFILLED_ORDER in stopped['orders']
    # The real post-stop read closes it: the order is proven and the cash
    # returns to the committed budget to the atom.
    assert launch._fresh_read_closes_window(stopped, env.fresh)


@pytest.mark.parametrize('damage', ['unproven_order', 'cash_short', 'cash_long',
                                    'open_order', 'position', 'incomplete'])
def test_unfilled_stop_refuses_a_read_that_does_not_close_it(unfilled_stop, damage):
    """A read that does not prove the order final never closes the window."""
    env = unfilled_stop
    stopped = launch._stopped_window(env.old, env.account)
    fresh = copy.deepcopy(env.fresh)
    if damage == 'unproven_order':
        fresh['reconciliation']['declared_orders'] = [
            value for value in fresh['reconciliation']['declared_orders']
            if value != UNFILLED_ORDER]
    elif damage == 'cash_short':
        fresh['account']['collateral_atoms'] = '99250496491228070175'
    elif damage == 'cash_long':
        fresh['account']['collateral_atoms'] = '99250496491228070177'
    elif damage == 'open_order':
        fresh['account']['open_orders'] = ['0x' + 'a' * 64]
    elif damage == 'position':
        fresh['account']['positions'] = [{'token': '7', 'shares_atoms': '1'}]
    else:
        fresh['reconciliation']['complete'] = False
    assert not launch._fresh_read_closes_window(stopped, fresh)


def test_other_stopped_windows_keep_their_takeover_refusal(tmp_path, monkeypatch):
    """Only an unfilled order may continue; every other fault still refuses."""
    source = REAL_ROOT / 'data/reports' / REAL_STOP
    previous = tmp_path / 'data/reports/offline/evidence' / source.name
    previous.mkdir(parents=True)
    for name in ('started.json', 'ended.json', 'public-config.json',
                 'live-context.json', 'events.jsonl'):
        (previous / name).write_bytes((source / name).read_bytes())
    attempt = tmp_path / 'data/reports/offline/evidence/launch-attempts' / source.name
    attempt.mkdir(parents=True)
    (attempt / 'attempt-reserved.json').write_bytes(
        (REAL_ROOT / 'data/reports/2026-11-24-btc5m-controlled-paper/evidence/'
         'launch-attempts/btc5m-live-5201fd7ac6c1425b/attempt-reserved.json').read_bytes())
    import btc5m_live_events as live
    started = json.loads((previous / 'started.json').read_text())
    old = {key: started[key] for key in ('run_id', 'risk_window_id', 'authorization_ref')}
    old['candidate_digest'] = live.candidate_digest(started)
    monkeypatch.setattr(launch, 'ROOT', tmp_path)
    ended_path = previous / 'ended.json'
    original = ended_path.read_bytes()
    for fault in ('loss_latch', 'forced_cleanup', 'child_exit', 'mixed_reason',
                  'audit_incomplete', 'two_orders'):
        ended = json.loads(original)
        if fault == 'loss_latch':
            ended['final_accounting']['loss_latched'] = True
        elif fault == 'forced_cleanup':
            ended['exit_facts']['forced_cleanup'] = True
        elif fault == 'child_exit':
            ended['exit_facts']['child_returncode'] = 1
        elif fault == 'mixed_reason':
            ended['incomplete_reason'] = 'OUTPUT_INVALID'
        elif fault == 'audit_incomplete':
            ended['audit_complete'] = False
        else:
            ended['final_accounting']['reserved'] = '1996800000000000000'
        ended_path.write_bytes(json.dumps(ended).encode())
        with pytest.raises((launch.Refused, live.LiveInvalid)):
            launch._stopped_window(old, started['account_identity'])
    ended_path.write_bytes(original)
    assert launch._stopped_window(old, started['account_identity'])['kind'] == 'UNFILLED_ORDER'


UNFILLED_FINAL = {'audit_complete': True, 'cash_complete': False, 'execution_complete': False,
                   'positions': [], 'run_status': 'INCOMPLETE', 'stop_detail': None,
                   'stop_reason': 'FACT_INCOMPLETE', 'takeover_required': True,
                   'unresolved': [{'attempt_id': '1', 'closure': 'UNPROVEN',
                                   'reason': 'FACT_INCOMPLETE',
                                   'reserved_atoms': '998400000000000000',
                                   'signed_hash': UNFILLED_ORDER}]}
UNFILLED_ENDED = {'incomplete_reason': 'FACT_INCOMPLETE', 'incomplete_detail': None,
                  'final_accounting': {'loss_latched': False, 'reserved': '998400000000000000',
                                       'status': 'INCOMPLETE', 'reason': 'FACT_INCOMPLETE',
                                       'pending_claim_value': None},
                  'exit_facts': {'launcher_exit': 0, 'child_returncode': 0,
                                 'child_signal': None, 'forced_cleanup': False,
                                 'stop_reason': 'FACT_INCOMPLETE'}}


def _kind(ended_overrides=None, final_overrides=None, exit_overrides=None):
    ended = copy.deepcopy(UNFILLED_ENDED)
    final = copy.deepcopy(UNFILLED_FINAL)
    ended.update(ended_overrides or {})
    final.update(final_overrides or {})
    ended['exit_facts'].update(exit_overrides or {})
    return launch._stopped_window_kind(ended, final, ended['final_accounting'],
                                       ended['exit_facts'])


@pytest.mark.parametrize('overrides,expected', [
    ({}, 'UNFILLED_ORDER'),
    # A loss latch, a forced cleanup or a failed child is never continued.
    ({'exit_facts': {'forced_cleanup': True}}, 'REFUSE'),
    ({'exit_facts': {'child_returncode': 1}}, 'REFUSE'),
    ({'exit_facts': {'launcher_exit': 1}}, 'REFUSE'),
    ({'exit_facts': {'child_signal': 9}}, 'REFUSE'),
    ({'final_accounting': {'loss_latched': True}}, 'REFUSE'),
    # An incomplete audit is never continued.
    ({'final': {'audit_complete': False}}, 'REFUSE'),
    # Another stop reason is never disguised as an unfilled order.
    ({'final': {'stop_reason': 'OUTPUT_INVALID'}}, 'REFUSE'),
    ({'final': {'stop_detail': 'DETAIL'}}, 'REFUSE'),
    ({'ended': {'incomplete_reason': 'OUTPUT_INVALID'}}, 'REFUSE'),
    ({'ended': {'incomplete_detail': 'DETAIL'}}, 'REFUSE'),
    # Two open orders, or an order of another kind, are never continued.
    ({'final': {'unresolved': UNFILLED_FINAL['unresolved'] * 2}}, 'REFUSE'),
    ({'final': {'unresolved': [{**UNFILLED_FINAL['unresolved'][0], 'closure': 'OPEN'}]}}, 'REFUSE'),
    ({'final': {'unresolved': [{**UNFILLED_FINAL['unresolved'][0], 'reason': 'OTHER'}]}}, 'REFUSE'),
    # A settled window with no open item is the healthy kind, not this one.
    ({'final_accounting': {'reserved': '0', 'status': 'COMPLETE', 'reason': 'NONE'},
      'final': {'unresolved': [], 'takeover_required': False, 'execution_complete': True,
                'cash_complete': True},
      'ended': {'incomplete_reason': None}}, 'HEALTHY'),
])
def test_stopped_window_kind_matrix(overrides, expected):
    """The classification decides by its own fields, never by the audit alone."""
    ended_overrides = overrides.get('ended', {})
    final_overrides = overrides.get('final', {})
    exit_overrides = overrides.get('exit_facts', {})
    accounting_overrides = overrides.get('final_accounting', {})
    ended = copy.deepcopy(UNFILLED_ENDED)
    final = copy.deepcopy(UNFILLED_FINAL)
    ended.update(ended_overrides)
    final.update(final_overrides)
    ended['final_accounting'].update(accounting_overrides)
    ended['exit_facts'].update(exit_overrides)
    assert launch._stopped_window_kind(ended, final, ended['final_accounting'],
                                       ended['exit_facts']) == expected


def test_rr26_hold_preserved(native_main):
    """A HOLD predecessor is never cleared by choosing a new run or cash basis."""
    env = native_main
    env.collection.record['state'] = 'HOLD'
    preserved = env.activation.read_bytes(), copy.deepcopy(env.collection.record)
    assert launch.main(env.argv) == 1
    assert (env.activation.read_bytes(), env.collection.record) == preserved
    assert not env.calls and not env.children
    assert not list(env.root.glob('launch-attempts/*'))


def test_current_history_record_a3_and_source_bindings(tmp_path):
    """Synthetic decoder unit test, not native producer/three-slot acceptance."""
    import hashlib
    import btc5m_live_events as live
    import btc5m_startup_equity as equity
    from test_btc5m_startup_equity import n25_final, n25_safety, intent
    now = dt.datetime(2026, 12, 8, 4, 0, tzinfo=dt.timezone.utc)
    safety = n25_safety(now)
    activation = b'{"synthetic":"old activation"}\n'
    safety['old_activation_sha256'] = hashlib.sha256(activation).hexdigest()
    approval = n25_final(now, safety)[equity.APPROVAL]
    binding = {key:approval[key] for key in equity.BIND_KEYS}
    intent_raw = equity.canonical(intent()) + b'\n'
    frame = equity.bind_observation(intent(), safety, binding, intent_raw, now).frame
    facts = {'schema_version':'btc5m-current-takeover-facts/1', 'binding':binding,
        'old_target':{key:safety[key] for key in equity.OLD_KEYS}, 'safety_facts_sha256':equity._sha(safety),
        'account_facts':{'collateral_atoms':approval['cash_atoms'], 'gas_atoms':'4984148700000000',
            'positions':[], 'positions_explained':True, 'settled_zero':[], 'retired_history_claims':[], 'open_orders':[]}}
    prepared = {'phase':'OBSERVATION', 'approval_cash_checked':False,
        **{key:json.loads(frame)[key] for key in ('intent_sha256', 'safety_facts_sha256')},
        'context_sha256':hashlib.sha256(frame).hexdigest(), 'current_takeover_facts':facts,
        'current_takeover_facts_sha256':equity._sha(facts)}
    first_raw = equity.canonical({'restart_preparation':prepared}) + b'\n'
    old_guard = {key:safety['old_' + key] for key in
                 ('run_id', 'risk_window_id', 'authorization_ref', 'candidate_digest')}
    record = {key:prepared[key] for key in ('intent_sha256', 'context_sha256', 'safety_facts_sha256',
                                           'current_takeover_facts_sha256')}
    record.update(source_evidence_sha256=safety['source_evidence_sha256'],
        first_read_sha256=hashlib.sha256(first_raw).hexdigest(), candidate_identity=binding['candidate_identity'],
        old_activation_sha256=safety['old_activation_sha256'],
        old_guard_sha256=hashlib.sha256(live.canonical(old_guard)).hexdigest())
    seed = {'run_id':binding['run_id'], 'restart_preparation':record}
    seed_raw = equity.canonical(seed) + b'\n'
    final = equity.materialize_final(intent(), safety, binding, int(approval['cash_atoms']), prepared,
                                     hashlib.sha256(seed_raw).hexdigest(), now)
    approval = final[equity.APPROVAL]
    started = {key:approval[key] for key in
               ('run_id', 'risk_window_id', 'authorization_ref', 'started_at', 'deadline_at', 'operations_mode')}
    started['candidate_identity'] = binding['candidate_identity']
    argv = ['--config', str(tmp_path / 'public-config.json')]
    for option, key in (('--run-id','run_id'), ('--risk-window-id','risk_window_id'),
                        ('--authorization-ref','authorization_ref'), ('--deadline-at','deadline_at')):
        argv += [option, approval[key]]
    argv += ['--predict-reconciled-order', safety['declared_orders'][0]]
    dispatch = {'run_id':binding['run_id'], 'binary_sha256':binding['candidate_identity']['binary_sha256'],
                'controller_argv':argv}
    sources = {'account-read-config.json':intent_raw, 'reconciliation-pass-1.json':first_raw,
               'launch-dispatch.json':live.canonical(dispatch) + b'\n',
               'barrier-before-rotation.json':live.canonical(old_guard) + b'\n',
               'superseded-activation.json':activation}
    for name, raw in sources.items():
        (tmp_path / name).write_bytes(raw)
    orders, actual = launch._current_history_record(final, started, seed, seed_raw, tmp_path)
    assert orders == safety['declared_orders'] and actual == sources
    assert 'declared_orders' not in seed
    for key in ('first_read_sha256', 'old_guard_sha256', 'old_activation_sha256', 'current_takeover_facts_sha256'):
        bad = copy.deepcopy(seed)
        bad['restart_preparation'][key] = 'f' * 64
        bad_raw = equity.canonical(bad) + b'\n'
        broken = copy.deepcopy(final)
        broken[equity.APPROVAL]['verified_evidence_sha256'] = hashlib.sha256(bad_raw).hexdigest()
        with pytest.raises(launch.Refused, match='HISTORY_IDENTITY'):
            launch._current_history_record(broken, started, bad, bad_raw, tmp_path)


@pytest.mark.parametrize('stage', ['read1', 'read2', 'activate', 'rotate', 'dispatch'])
@pytest.mark.parametrize('material', ['safety', 'guard', 'activation', 'candidate', 'source', 'expiry', 'orders'])
def test_rr26_manual_common_rechecks(monkeypatch, request, stage, material):
    """Original entry checks common inputs at each write, independent of N/E."""
    import hashlib
    import btc5m_control as control
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    from test_btc5m_reusable_restart import manual_environment, run_successor
    token = 'rr26-common-' + hashlib.sha256(request.node.nodeid.encode()).hexdigest()[:14]
    generator = manual_environment(monkeypatch, token)
    env = next(generator)
    old_activation = guard.ACTIVATION_PATH.read_bytes()
    fired = []
    try:
        actual = launch.launch
        def check(*args, **kwargs):
            key = {'activate':'write_activation', 'rotate':'rotate_barrier', 'dispatch':'controller'}.get(stage)
            if key:
                callback = kwargs[key]
                def writing(*arguments, **keywords):
                    mutate()
                    return callback(*arguments, **keywords)
                kwargs[key] = writing
            return actual(*args, **kwargs)
        def mutate():
            if not fired:
                fired.append(True)
                if material == 'guard':
                    env.collection.record = {**(env.collection.record or {}), 'state':'CONFLICT'}
                elif material == 'activation':
                    guard.ACTIVATION_PATH.write_bytes(guard.ACTIVATION_PATH.read_bytes() + b'\n')
                elif material == 'candidate':
                    identity = control.public_identity
                    def changed(*arguments, **keywords):
                        result = identity(*arguments, **keywords)
                        result['binary_sha256'] = 'f' * 64
                        return result
                    monkeypatch.setattr(control, 'public_identity', changed)
                else:
                    source = env.root / (token + '-b-safety') / 'attempt-reserved.json'
                    value = live.strict_json(source.read_bytes())
                    if material == 'source':
                        (source.parent / 'operator.json').write_bytes(b'{}\n')
                    elif material == 'expiry':
                        value['expires_at'] = value['not_before']
                    elif material == 'orders':
                        value['declared_orders'] = ['0x' + 'f' * 64]
                    else:
                        value['operator_confirmation']['subject'] = 'synthetic-changed-operator'
                    source.write_bytes(live.canonical(value) + b'\n')
        monkeypatch.setattr(launch, 'launch', check)
        actual_fresh = launch._restart_fresh
        def fresh(*args, **kwargs):
            value = actual_fresh(*args, **kwargs)
            if stage == {'observe':'read1', 'verify':'read2'}.get(value.get('reusable_slot', {}).get('operation')):
                mutate()
            return value
        monkeypatch.setattr(launch, '_restart_fresh', fresh)
        expected = {'guard':'BARRIER_DRIFT', 'activation':'ACTIVATION_DRIFT',
                    'candidate':'RESTART_APPROVAL_DRIFT', 'safety':'RESTART_APPROVAL_DRIFT',
                    'source':'RESTART_APPROVAL_DRIFT', 'expiry':'RESTART_APPROVAL_EXPIRED',
                    'orders':'DECLARED_ORDERS_MISMATCH'}[material]
        with pytest.raises(launch.Refused, match=expected):
            run_successor(env, monkeypatch, token + '-b', 0)
        assert fired and 'seed' not in env.calls
        assert env.calls.count('rotate') == (1 if stage == 'dispatch' else 0)
        assert (guard.ACTIVATION_PATH.read_bytes() != old_activation) == (stage in ('rotate','dispatch') or material == 'activation')
        assert len(env.bridges[-1].receipts) == (1 if stage == 'read1' else 2)
    finally:
        generator.close()
