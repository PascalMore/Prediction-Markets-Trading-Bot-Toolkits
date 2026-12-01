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


@pytest.mark.parametrize("fault", [None, "source", "binding", "inventory", "receipt",
                                   "duplicate", "in_flight", "expired", "unknown", "float",
                                   "reopened", "digest", "coverage", "wire_duplicate", "raw_drift",
                                   "risk_zero", "risk_equal", "risk_bool", "wrong_limit"])
def test_1d6a_exclusive_control_projection(fault):
    import hashlib

    import btc5m_account_recovery as recovery
    import btc5m_live_events as live

    binding = dict(run_id="btc5m-live-1d6a-cp-offline", risk_window_id="synthetic-window",
                   authorization_ref="1d6a-cp-synthetic",
                   account_identity=dict(venue="PREDICT_FUN", chain_id=56,
                                         account_mode="predict-account",
                                         trading_address="0x" + "1" * 40,
                                         signer_address="0x" + "2" * 40))
    source = "synthetic-control"
    start, end = "2026-11-22T11:59:00Z", "2026-11-22T12:10:00Z"
    writer = dict(plane="signer", writer_id="synthetic-active", capability="sign")
    revoked = dict(plane="venue", writer_id="synthetic-revoked", capability="orders")
    empty_chain = dict(plane="chain", writer_id="none", capability="none")
    guard = dict(plane="guard", writer_id="synthetic-active", capability="write")
    receipts = []
    for index, (key, kind, state) in enumerate([
        (writer, "exclusive_grant", "exclusive"), (revoked, "revocation", "revoked"),
        (empty_chain, "empty_inventory", "empty"), (guard, "exclusive_grant", "exclusive"),
    ]):
        receipts.append({**key, **binding, "source_id": source, "receipt_id": f"synthetic-{index}",
                         "kind": kind, "state": state, "effective_at_utc": start})
    receipts[0]["controller_id"] = receipts[3]["controller_id"] = "synthetic-operator"
    receipts[1].update(in_flight_count=0, cutoff_at_utc=start, terminated_at_utc=start)
    evidence = {**binding, "schema": "btc5m-1d6a-exclusive-control.v1", "control_plane_id": source,
                "effective_at_utc": start, "valid_until_utc": end,
                "inventory": [writer, revoked, guard], "receipts": receipts}
    if fault == "source":
        receipts[1]["source_id"] = "other-control"
    elif fault == "binding":
        receipts[1]["authorization_ref"] = "1d6a-cp-other"
    elif fault == "inventory":
        evidence["inventory"].remove(guard)
        receipts.pop()
    elif fault == "receipt":
        receipts.pop(2)
    elif fault == "duplicate":
        evidence["inventory"].append(writer.copy())
    elif fault == "in_flight":
        receipts[1]["in_flight_count"] = 1
    elif fault == "expired":
        evidence["valid_until_utc"] = "2026-11-22T12:00:00Z"
    elif fault == "unknown":
        receipts[0]["extra"] = "unknown"
    elif fault == "float":
        receipts[1]["in_flight_count"] = 0.0
    elif fault == "reopened":
        receipts[1]["state"] = "active"
    elif fault == "coverage":
        evidence["valid_until_utc"] = "2026-11-22T12:00:01Z"
    digest = "0" * 64 if fault == "digest" else hashlib.sha256(live.canonical(evidence)).hexdigest()
    limit = 20 * 10**18
    upper = {"risk_zero": 0, "risk_equal": limit, "risk_bool": True}.get(fault, limit - 1)
    manifest = {**binding, "exclusive_control": evidence, "U_old_atoms": upper,
                "L_old_atoms": limit + (fault == "wrong_limit")}
    raw = live.canonical(manifest) + b"\n"
    if fault == "wire_duplicate":
        raw = raw.replace(b'"schema":', b'"schema":"ignored", "schema":', 1)
    approval = {**binding, "checkpoint_manifest_bytes": len(raw),
                "checkpoint_manifest_sha256": hashlib.sha256(raw).hexdigest(),
                "exclusive_control_sha256": digest, "control_plane_id": source,
                "operator_id": "synthetic-operator"}
    if fault == "raw_drift":
        raw = raw[:-1] + b" "
    def decode():
        return recovery._decode_1d6a_manifest(raw, approval, binding=binding, now=NOW,
                                               required_from=NOW,
                                               required_until=NOW + dt.timedelta(minutes=5))

    if fault is None:
        assert decode() == manifest
    else:
        with pytest.raises(live.LiveInvalid):
            decode()


@pytest.mark.parametrize("fault", [None, "missing", "hardlink", "symlink", "symlink_parent",
                                   "writable", "writable_parent", "directory", "fifo", "oversize"])
def test_1d6a_approval_fixed_file(tmp_path, monkeypatch, fault):
    import os

    import btc5m_live_guard as guard

    deployment = tmp_path / "deployment"
    deployment.mkdir(mode=0o700)
    path = deployment / "btc5m-live-1d6a-checkpoint-approval.json"
    parent = deployment
    raw = b'{"synthetic":"approval"}\n'
    if fault == "directory":
        path.mkdir()
    elif fault == "fifo":
        os.mkfifo(path, 0o600)
    elif fault in ("hardlink", "symlink"):
        other = deployment / "other.json"
        other.write_bytes(raw)
        if fault == "symlink":
            path.symlink_to(other)
        else:
            os.link(other, path)
    elif fault != "missing":
        path.write_bytes(raw if fault != "oversize" else b"a" * (64 * 1024 + 1))
    if fault == "writable":
        path.chmod(0o666)
    elif fault == "writable_parent":
        deployment.chmod(0o777)
    elif fault == "symlink_parent":
        parent = tmp_path / "other-deployment"
        parent.symlink_to(deployment, target_is_directory=True)
    monkeypatch.setattr(guard, "ACTIVATION_PATH", parent / "btc5m-live-activation.json")
    if fault is None:
        assert launch._read_1d6a_approval() == raw
    else:
        with pytest.raises(launch.Refused, match="CHECKPOINT_APPROVAL_UNAVAILABLE"):
            launch._read_1d6a_approval()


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


def test_launch_orders_qualification_rotation_secret_and_one_child(tmp_path):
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
def native_main(tmp_path, monkeypatch):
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
    root = tmp_path / 'data/reports/current/evidence'
    argv += ['--evidence-root', str(root)]
    return SimpleNamespace(argv=argv, root=root, config=config, record=record, calls=calls,
                           children=child_calls, collection=collection, old=barrier,
                           activation=activation, old_bytes=old_bytes, account=account, uri=uri)


@pytest.mark.parametrize(('fault', 'reason'), [
    (None, 'CHECKPOINT_HANDOFF_REQUIRED'),
    ('risk_equal', 'CHECKPOINT_OLD_RISK'),
    ('expired_checkpoint', 'CHECKPOINT_STALE'),
    ('cash_atom', 'CHECKPOINT_CASH_BASIS'),
    ('approval_drift', 'OUTPUT_INVALID'),
    ('missing_receipt', 'OUTPUT_INVALID'),
    ('reader_pin_drift', 'CHECKPOINT_BINARY_IDENTITY'),
    ('missing_state_keys', 'OUTPUT_INVALID'),
    ('duplicate_state_key', 'OUTPUT_INVALID'),
    ('unbound_state_order', 'OUTPUT_INVALID'),
    ('noncanonical_token', 'OUTPUT_INVALID'),
    ('unexpected_state_rpc', 'OUTPUT_INVALID'),
    ('wrong_receipt_source', 'OUTPUT_INVALID'),
    ('wrong_receipt_block', 'OUTPUT_INVALID'),
    ('wrong_receipt_index', 'OUTPUT_INVALID'),
    ('wrong_receipt_order', 'OUTPUT_INVALID'),
    ('duplicate_receipt', 'OUTPUT_INVALID'),
    ('expiry_missing', 'OUTPUT_INVALID'),
    ('expiry_bad_digest', 'OUTPUT_INVALID'),
    ('expiry_out_of_order', 'OUTPUT_INVALID'),
    ('expiry_replaced_digest', 'OUTPUT_INVALID'),
    ('slot_digest_missing', 'OUTPUT_INVALID'),
    ('slot_digest_wrong', 'CHECKPOINT_SLOT_CONFIG'),
    ('slot_digest_without_newline', 'CHECKPOINT_SLOT_CONFIG'),
    ('slot_digest_replaced', 'OUTPUT_INVALID'),
    ('source_whitespace', 'OUTPUT_INVALID'),
])
def test_1d6a_main_protected_qualification(native_main, monkeypatch, capsys, fault, reason):
    import hashlib
    import btc5m_account_recovery as recovery
    import btc5m_control as control
    import btc5m_live_events as live

    env = native_main
    sha = lambda raw: hashlib.sha256(raw).hexdigest()
    now = dt.datetime.now(dt.timezone.utc)
    utc = lambda value: value.isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    start = utc(now - dt.timedelta(seconds=5))
    end = utc(now + dt.timedelta(days=2))
    env.old['run_id'] = recovery._1D6A_OLD_RUN
    env.collection.record = copy.deepcopy(env.old)
    bound = dict(run_id='btc5m-live-1d6a-cp-offline', risk_window_id='synthetic-window',
                 authorization_ref='1d6a-cp-synthetic', account_identity=env.account)
    source = 'synthetic-control'
    writer = dict(plane='signer', writer_id='synthetic-signer', capability='sign')
    receipts = [dict(**writer, **bound, source_id=source, receipt_id='synthetic-signer',
                     kind='exclusive_grant', state='exclusive', effective_at_utc=start,
                     controller_id='synthetic-operator')]
    for plane in ('venue', 'chain', 'guard'):
        receipts.append(dict(**bound, plane=plane, writer_id='none', capability='none',
                             source_id=source, receipt_id=f'synthetic-{plane}',
                             kind='empty_inventory', state='empty', effective_at_utc=start))
    if fault == 'missing_receipt':
        receipts.pop()
    control_evidence = dict(**bound, schema='btc5m-1d6a-exclusive-control.v1',
                            inventory=[writer], receipts=receipts, control_plane_id=source,
                            effective_at_utc=start, valid_until_utc=end)
    fixed = json.loads(env.config.read_bytes())
    fixed['controlled_run']['budget_usdt'] = '66.872000000000000002'
    params = control.parameters(fixed)
    assert params is not None
    identity = control.public_identity({}, live=True, checkpoint_1d6a=True)
    reader = env.activation.parent / 'inert-reader-fixture'
    reader.write_bytes(b'offline pin test; never executed')
    reader.chmod(0o500)
    monkeypatch.setattr(control.local_signer, 'RECONCILE_BINARY', reader)
    monkeypatch.setattr(control.local_signer, 'RECONCILE_SHA256', sha(reader.read_bytes()))
    if fault == 'reader_pin_drift':
        reader.chmod(0o700)
        reader.write_bytes(b'not the approved bytes')
    bindings = dict(old_run_id=env.old['run_id'], old_guard_sha256=sha(live.canonical(env.old)),
                    old_activation_sha256=sha(env.activation.read_bytes()), deployment_id='dep-1',
                    public_config_sha256=sha(env.config.read_bytes()),
                    candidate_sha256=launch._candidate_digest(identity, launch.public_config_identity(fixed, params)),
                    reconcile_sha256=control.local_signer.RECONCILE_SHA256,
                    controller_sha256=identity['binary_sha256'], budget_atoms=66872000000000000002,
                    usdt_address=recovery._1D6A_USDT)
    limit = 20 * 10**18
    prefix = recovery._1D6A_PREFIX
    manifest = dict(**bound, **bindings, schema='btc5m-1d6a-checkpoint.v1',
                    exclusive_control=control_evidence, P=prefix,
                    C=dict(chain=56, number=prefix['number'] + 1, hash='0x' + 'a' * 64,
                           timestamp=utc(now - dt.timedelta(seconds=60 if fault == 'expired_checkpoint' else 2))),
                    cash_C=prefix['cash_atoms'] + (fault == 'cash_atom'),
                    U_old_atoms=limit if fault == 'risk_equal' else limit - 1, L_old_atoms=limit,
                    independent_review=dict(reviewer_id='synthetic-review', evidence_sha256='b' * 64,
                                            valid_until_utc=end), declared_orders=['0x' + 'e' * 64],
                    coverage=dict(ordered_legs_sha256='c' * 64, evidence_bytes=1,
                                  evidence_sha256='d' * 64, debit_atoms=0, credit_atoms=0, cash_fee_atoms=0))
    slot_bytes = live.canonical(fixed) + b'\n'
    if fault != 'slot_digest_missing':
        manifest['slot_public_config_sha256'] = sha(slot_bytes)
    if fault == 'slot_digest_wrong':
        manifest['slot_public_config_sha256'] = '0' * 64
    elif fault == 'slot_digest_without_newline':
        manifest['slot_public_config_sha256'] = sha(slot_bytes[:-1])
    order = manifest['declared_orders'][0]
    # Checks the approval wire only; the native history fixture provides real synthetic order bytes.
    expiry = dict(order_hash=order, maker='0x' + '1' * 40, signer='0x' + '1' * 40,
                  exchange='0x' + '2' * 40, market_id=1, token_id='77', side=0,
                  expiration=int(now.timestamp()) - 60,
                  original_signed_order_sha256=sha(b'qualification-only synthetic original'))
    manifest['signed_expiries'] = [expiry]
    if fault == 'expiry_missing':
        del expiry['original_signed_order_sha256']
    elif fault == 'expiry_bad_digest':
        expiry['original_signed_order_sha256'] = 'A' * 64
    elif fault == 'expiry_out_of_order':
        other = '0x' + 'f' * 64
        manifest['declared_orders'].append(other)
        manifest['signed_expiries'].insert(0, dict(expiry, order_hash=other))
    state = dict(kind='registry', order_hash=order, market_id=1, token_id='77',
                 is_neg_risk=False, is_yield_bearing=False)
    manifest['state_keys'] = [state]
    tx = '0x' + '1' * 64
    block = manifest['C']
    header = dict(transactionHash=tx, transactionIndex='0x0',
                  blockNumber=hex(block['number']), blockHash=block['hash'])
    row = dict(tx_hash=tx, block_number=block['number'], block_hash=block['hash'], tx_index=0,
               order_hashes=[order], source_evidence_sha256=manifest['coverage']['evidence_sha256'],
               receipt=dict(**header, status='0x1', logs=[dict(
                   **header, removed=False, logIndex='0x0', address='0x' + '2' * 40,
                   topics=[], data='0x')]))
    manifest['declared_receipts'] = [row]
    if fault == 'missing_state_keys':
        del manifest['state_keys']
    elif fault == 'duplicate_state_key':
        manifest['state_keys'].append(dict(state))
    elif fault == 'unbound_state_order':
        state['order_hash'] = '0x' + 'f' * 64
    elif fault == 'noncanonical_token':
        state['token_id'] = '077'
    elif fault == 'unexpected_state_rpc':
        state['calldata'] = '0x1234'
    elif fault == 'wrong_receipt_source':
        row['source_evidence_sha256'] = '0' * 64
    elif fault == 'wrong_receipt_block':
        row['block_hash'] = row['receipt']['blockHash'] = '0x' + '0' * 64
    elif fault == 'wrong_receipt_index':
        row['receipt']['logs'][0]['transactionIndex'] = '0x1'
    elif fault == 'wrong_receipt_order':
        row['order_hashes'] = ['0x' + 'f' * 64]
    elif fault == 'duplicate_receipt':
        manifest['declared_receipts'].append(copy.deepcopy(row))
    evidence_path = env.root.parents[1] / '2026-11-29-btc5m-takeover-evidence-sample/evidence'
    evidence_path.mkdir(parents=True)
    raw = live.canonical(manifest)
    approval = dict(**bound, **bindings, schema='btc5m-1d6a-checkpoint-approval.v1',
                    effective_at_utc=start, valid_until_utc=end, control_plane_id=source,
                    operator_id='synthetic-operator', independent_reviewer_id='synthetic-review',
                    exclusive_control_sha256=sha(live.canonical(control_evidence)),
                    checkpoint_manifest_bytes=len(raw), checkpoint_manifest_sha256=sha(raw))
    if fault == 'approval_drift':
        approval['old_activation_sha256'] = 'f' * 64
    elif fault == 'expiry_replaced_digest':
        # Shape and byte count stay valid; the protected approval must detect the swap.
        expiry['original_signed_order_sha256'] = '0' * 64
        raw = live.canonical(manifest)
    elif fault == 'slot_digest_replaced':
        manifest['slot_public_config_sha256'] = '0' * 64
        raw = live.canonical(manifest)
    elif fault == 'source_whitespace':
        source_bytes = env.config.read_bytes()
        env.config.write_bytes(source_bytes + b'\n')
        assert live.strict_json(source_bytes) == live.strict_json(env.config.read_bytes())
    (evidence_path / 'public-bsc-1d6a-checkpoint-current.json').write_bytes(raw)
    (env.activation.parent / 'btc5m-live-1d6a-checkpoint-approval.json').write_bytes(live.canonical(approval))
    (env.activation.parent / 'btc5m-live-1d6a-checkpoint-approval.json').chmod(0o600)
    attempted_reads = []
    finish = utc(now)
    finalized = dict(number=block['number'], hash=block['hash'], timestamp=int(now.timestamp()))

    def slot(config, output, rpc, environment, binding, index, previous=None):
        import btc5m_live_guard as guard
        assert fault is None
        with pytest.raises(guard.GuardRefused):
            guard.AccountLock(env.account, control.MODE_SIGNED_FUTURE_LIVE).acquire()
        assert index == len(attempted_reads) + 1
        assert config.read_bytes() == slot_bytes
        assert output.name == f'reconciliation-pass-{index}.json'
        assert binding['approval_sha256'] == sha(live.canonical(approval))
        assert binding['checkpoint_manifest_sha256'] == sha(raw)
        assert binding['budget_atoms'] == '66872000000000000002'
        assert previous == (None if index == 1 else dict(receipt_sha256='1' * 64, finalized=finalized))
        attempted_reads.append(index)
        return dict(observation=dict(started_at=finish, finished_at=finish, finalized=finalized)), str(index) * 64

    monkeypatch.setattr(launch, '_read_checkpoint_slot', slot)
    argv = ['--auto-prepare', '--config', str(env.config), '--run-id', bound['run_id'],
            '--authorization-ref', bound['authorization_ref'], '--risk-window-id', bound['risk_window_id']]
    assert launch.main(argv) == 1
    assert json.loads(capsys.readouterr().out)['reason'] == reason
    assert attempted_reads == ([1, 2] if fault is None else [])
    assert env.calls == env.children == []
    assert env.collection.record == env.old
    assert env.activation.read_bytes() == env.old_bytes
    attempts = list(env.root.parents[1].glob('*/evidence/launch-attempts/*'))
    assert [path.name for path in attempts] == ([bound['run_id']] if fault is None else [])
    if attempts:
        assert {path.name for path in attempts[0].iterdir()} == {'account-read-config.json', 'public-config.json'}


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
    frames = native_stream(
        'bot::runtime::live_control::candidate_tests::claim_wait::'
        'the_real_producer_pays_the_claim_and_the_reader_can_follow_it')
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


def test_auto_main_legacy_cash_projection_at_publication_gate(automatic_main, monkeypatch, capsys):
    """Baseline comparator only: expose the legacy C0 without publishing or dispatching."""
    import os
    import btc5m_control as control

    env = automatic_main
    cash_atoms = 87644512986227323800
    fixed_budget_atoms = 66872000000000000002
    attempted_publication = []
    activation_before = env.activation.read_bytes()

    def read(config, rpc_url, orders, output, *, environment):
        result = env.fake_reconcile(config, rpc_url, orders, output, environment=environment)
        account = result['projection']['account']
        account.update(collateral_atoms=str(cash_atoms), claimed_win=[], settled_zero=[], positions=[])
        output.write_text(json.dumps(result['projection']))
        return result

    def check_publication(source, destination):
        if destination != env.activation:
            return os.replace(source, destination)
        prepared = Path(source).parent / 'public-config.json'
        parameters = control.parameters(json.loads(prepared.read_bytes()))
        assert parameters is not None
        attempted_publication.append(parameters['budget'])
        raise launch.Refused('OFFLINE_PUBLICATION_GATE')

    class OsAtPublication:
        def __getattr__(self, name):
            return getattr(os, name)

        replace = staticmethod(check_publication)

    monkeypatch.setattr(control.local_signer, 'reconcile_account', read)
    monkeypatch.setattr(launch, 'os', OsAtPublication())
    assert launch.main(env.argv) == 1
    assert json.loads(capsys.readouterr().out)['reason'] == 'OFFLINE_PUBLICATION_GATE'
    assert len(env.reads) == 2
    assert attempted_publication == [cash_atoms] and cash_atoms != fixed_budget_atoms
    assert env.activation.read_bytes() == activation_before
    assert env.collection.record == env.old and env.children == [] and env.calls == []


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


@pytest.mark.parametrize('scenario', ['exact', 'plus-one-atom', 'tail-exact', 'tail-plus-one-atom',
                                      'tail-offsetting', 'tail-risk', 'tail-two-slots', 'tail-signer-bridge',
                                      'tail-main-pair', 'tail-main-distinct',
                                      'tail-main-distinct-bad-previous', 'tail-main-distinct-guard-drift'])
def test_1d6a_first_slot_ordinary_elf(native_main, monkeypatch, scenario):
    """Exercise the ordinary reader with old settled fills and real loopback HTTP."""
    import hashlib
    import os
    import socket
    import subprocess
    from contextlib import ExitStack
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    import btc5m_account_recovery as recovery
    import btc5m_live_events as live

    scratch = os.environ.get('BTC5M_1D6A_FIXTURE_ROOT')
    if not scratch:
        pytest.skip('requires the isolated fixture-only ordinary ELF')
    root = Path(os.environ['BTC5M_1D6A_FIXTURE_ROOT'])
    bot = Path(__file__).resolve().parents[3]
    assert root == bot.parents[4] and root.is_absolute()
    assert Path('/proc/1/comm').read_text().strip() == 'bwrap'
    assert socket.if_nameindex() == [(1, 'lo')]
    assert not any(key.lower().endswith('_proxy') for key in os.environ)
    assert not Path('/etc/resolv.conf').exists()

    binary = Path(os.environ['BTC5M_1D6A_FIXTURE_ELF'])
    digest = lambda raw: hashlib.sha256(raw).hexdigest()
    assert binary.read_bytes()[:4] == b'\x7fELF'
    assert digest(binary.read_bytes()) == os.environ['BTC5M_1D6A_FIXTURE_SHA256']
    requests = []
    unexpected = []
    routes = {
        'venue': (18461, {('GET', '/v1/auth/message'), ('POST', '/v1/auth'),
                          ('GET', '/v1/account'), ('GET', '/v1/orders'),
                          ('GET', '/v1/orders/matches'), ('GET', '/v1/positions'),
                          ('GET', '/v1/markets/1'), ('GET', '/v1/categories/sports'),
                          ('GET', '/v1/orders/' + '0x' + 'e' * 64)}),
        'official': (18462, {('POST', '/')}),
        'publicnode': (18463, {('POST', '/')}),
    }

    import rlp
    from eth_hash.auto import keccak
    from eth_keys import keys

    # Only a deterministic public test key is installed in the child environment.
    fixture_key = bytes.fromhex('11' * 32)
    signer = keys.PrivateKey(fixture_key).public_key.to_address()
    owner = native_main.account['trading_address']
    at = dt.datetime.now(dt.timezone.utc).replace(microsecond=0) - dt.timedelta(seconds=2)
    height = recovery._1D6A_PREFIX['number'] + 1
    header = dict(zip(('parentHash', 'sha3Uncles', 'miner', 'stateRoot', 'transactionsRoot',
                       'receiptsRoot', 'logsBloom', 'difficulty', 'number', 'gasLimit', 'gasUsed',
                       'timestamp', 'extraData', 'mixHash', 'nonce'),
                      [bytes(32), bytes(32), bytes(20), bytes(32), bytes(32), bytes(32), bytes(256),
                       1, height, 30_000_000, 0, int(at.timestamp()), b'', bytes(32), bytes(8)]))
    raw_header = header.copy()
    block_hash = '0x' + keccak(rlp.encode(list(header.values()))).hex()
    header = {key: hex(value) if isinstance(value, int) else '0x' + value.hex()
              for key, value in header.items()}
    header.update(hash=block_hash, transactions=[])
    tail = scenario.startswith('tail-')
    cash_offset = int(scenario.endswith('plus-one-atom'))
    anchor_header = header
    cash = recovery._1D6A_PREFIX['cash_atoms']
    usdt = recovery._1D6A_USDT
    validator = '0x845adb2c711129d4f3966735ed98a9f09fc4ce57'
    word = lambda value: f'{value:064x}'
    selector = lambda signature: keccak(signature.encode())[:4].hex()
    order = '0x' + 'e' * 64
    exchange = '0x8bc070bedab741406f4b1eb65a72bee27894b689'
    ctf = '0x22da1810b194ca018378464a58f6ac2b10c9d244'
    condition = 'cc' * 32
    expiry = int(at.timestamp()) - 300
    contract = dict(hash=order, maker=owner, signer=owner, tokenId='77', side=0,
                    expiration=expiry, makerAmount=str(5 * 10**18), takerAmount=str(10 * 10**18))
    old_order = dict(id='synthetic-order', marketId=1, status='FILLED',
                     amount=str(10 * 10**18), amountFilled=str(10 * 10**18), order=contract)
    outcomes = [{'onChainId': '77', 'name': 'Up', 'status': 'LOST'},
                {'onChainId': '88', 'name': 'Down', 'status': 'WON'}]
    market = dict(id=1, question='synthetic round', tradingStatus='CLOSED', status='RESOLVED',
                  isNegRisk=False, isYieldBearing=False, feeRateBps=0, conditionId='0x' + condition,
                  categorySlug='sports', marketVariant='CRYPTO_UP_DOWN', decimalPrecision=2,
                  outcomes=outcomes)
    state = {
        (usdt, '0x' + selector('decimals()')): word(18),
        (usdt, '0x' + selector('balanceOf(address)') + word(int(owner, 16))): word(cash + cash_offset),
        (validator, '0x' + selector('isInitialized(address)') + word(int(owner, 16))): word(1),
        (validator, '0x' + selector('ecdsaValidatorStorage(address)') + word(int(owner, 16))): word(int(signer, 16)),
        (exchange, '0x' + selector('registry(uint256)') + word(77)): word(88) + condition,
        (ctf, '0x' + selector('balanceOf(address,uint256)') + word(int(owner, 16)) + word(77)): word(0),
    }
    # Reuse the original history fixture's 4+6 shares, collateral fee and share fee.
    matches, receipts = [], []
    topic = lambda address: '0x' + word(int(address, 16))
    for index, (quantity, price, fee, fee_type) in enumerate([
        (4 * 10**18, 4 * 10**17, 2 * 10**16, 'COLLATERAL'),
        (6 * 10**18, 5 * 10**17, 10**17, 'SHARES'),
    ], 1):
        tx = '0x' + word(index)
        old_height = height - 3 + index
        old_hash = '0x' + word(old_height)
        gross_cash = quantity * price // 10**18
        matches.append(dict(market=market, makers=[], transactionHash=tx,
                            executedAt='2026-11-13T00:00:00Z', taker=dict(
            hash=order, signer=owner, quoteType='Bid', amount=str(quantity), price=str(price),
            outcome=outcomes[0], fee={'amount': str(fee), 'type': fee_type})))
        identity = dict(transactionHash=tx, transactionIndex='0x0', blockNumber=hex(old_height), blockHash=old_hash)
        logs = [
            (exchange, 'OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)',
             [order, topic(owner), topic(exchange)], [0, 77, gross_cash, quantity, fee]),
            (usdt, 'Transfer(address,address,uint256)', [topic(owner), topic(exchange)],
             [gross_cash + (fee if fee_type == 'COLLATERAL' else 0)]),
            (ctf, 'TransferSingle(address,address,address,uint256,uint256)',
             [topic(exchange), topic(exchange), topic(owner)],
             [77, quantity - (fee if fee_type == 'SHARES' else 0)]),
        ]
        receipt_logs = [dict(**identity, removed=False, logIndex=hex(log_index), address=address,
                             topics=['0x' + keccak(kind.encode()).hex(), *topics],
                             data='0x' + ''.join(map(word, values)))
                        for log_index, (address, kind, topics, values) in enumerate(logs)]
        receipts.append(dict(tx_hash=tx, block_number=old_height, block_hash=old_hash, tx_index=0,
                             order_hashes=[order], source_evidence_sha256='d' * 64,
                             receipt=dict(**identity, status='0x1', logs=receipt_logs)))
    tail_receipt = None
    cash_f = cash
    if tail:
        # Move the existing second fill to F; it is no longer a manifest slice.
        entry = receipts.pop()
        tx = entry['tx_hash']
        tail_receipt = entry['receipt']
        logs = tail_receipt['logs']
        cash_f -= int(logs[1]['data'], 16)
        if scenario == 'tail-offsetting':
            debit = dict(logs[1], data='0x' + word(1))
            credit = dict(debit, topics=[debit['topics'][0], *reversed(debit['topics'][1:])])
            logs.extend([debit, credit])
        raw_logs = [[bytes.fromhex(log['address'][2:]),
                     [bytes.fromhex(topic[2:]) for topic in log['topics']],
                     bytes.fromhex(log['data'][2:])] for log in logs]
        bloom = 0
        for address, topics, _ in raw_logs:
            for item in [address, *topics]:
                hashed = keccak(item)
                for i in (0, 2, 4):
                    bloom |= 1 << (int.from_bytes(hashed[i:i + 2], 'big') & 2047)
        bloom = bloom.to_bytes(256, 'big')
        encoded = rlp.encode([1, 21000, bloom, raw_logs])
        # A single legacy receipt at trie key RLP(0) = 0x80.
        root_hash = keccak(rlp.encode([bytes.fromhex('2080'), encoded]))
        raw_header.update(parentHash=bytes.fromhex(block_hash[2:]), number=height + 1,
                          timestamp=int(at.timestamp()) + 1, gasUsed=21000,
                          receiptsRoot=root_hash, logsBloom=bloom)
        block_hash = '0x' + keccak(rlp.encode(list(raw_header.values()))).hex()
        header = {key: hex(value) if isinstance(value, int) else '0x' + value.hex()
                  for key, value in raw_header.items()}
        header.update(hash=block_hash, transactions=[tx])
        location = dict(blockNumber=header['number'], blockHash=block_hash)
        tail_receipt.update(**location, type='0x0', cumulativeGasUsed=hex(21000), logsBloom=header['logsBloom'])
        for index, log in enumerate(logs):
            log.update(**location, logIndex=hex(index))
    distinct = scenario.startswith('tail-main-distinct')
    bad_previous = scenario.endswith('-bad-previous')
    native_runs = []
    second_header = header
    if distinct:
        # Extend F1 by an empty block; slot 2 must still re-read the C→F1 leg.
        extension = {**raw_header, 'parentHash': bytes.fromhex(block_hash[2:]), 'number': height + 2,
                     'timestamp': int(at.timestamp()) + 2, 'gasUsed': 0, 'logsBloom': bytes(256),
                     'receiptsRoot': keccak(rlp.encode(b''))}
        second_header = {**{key: hex(value) if isinstance(value, int) else '0x' + value.hex()
                            for key, value in extension.items()},
                         'hash': '0x' + keccak(rlp.encode(list(extension.values()))).hex(), 'transactions': []}
    state[usdt, '0x' + selector('balanceOf(address)') + word(int(owner, 16))] = word(cash_f + cash_offset)
    by_port = {port: (role, allowed) for role, (port, allowed) in routes.items()}
    rpc_seen = []

    class Handler(BaseHTTPRequestHandler):
        def handle_request(self):
            from urllib.parse import urlsplit

            key = self.command, urlsplit(self.path).path
            role, allowed = by_port[self.connection.getsockname()[1]]
            requests.append((role, *key))
            try:
                assert key in allowed
                body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
                if role != 'venue':
                    request = json.loads(body)
                    method, params = request['method'], request['params']
                    assert request['jsonrpc'] == '2.0' and not self.headers.get('Authorization')
                    assert self.headers['Accept-Encoding'] == 'identity'
                    rpc_seen.append((role, method))
                    tip = second_header if distinct and len(native_runs) == 2 else header
                    fixed = {'blockHash': tip['hash'], 'requireCanonical': True}
                    if method == 'eth_chainId':
                        assert params == []
                        result = '0x38'
                    elif method == 'eth_getBlockByNumber':
                        if params == ['finalized', False]:
                            result = tip
                        elif tip is not header and params == [header['number'], False]:
                            result = header
                        else:
                            assert tail and params == [anchor_header['number'], False]
                            result = anchor_header
                    elif method == 'eth_getBlockReceipts':
                        assert tail and role == 'official' and params == [block_hash]
                        result = [tail_receipt]
                    elif method == 'eth_getBalance':
                        assert role == 'publicnode' and params == [signer, fixed]
                        result = hex(10**18 + int(tip is not header))
                    else:
                        assert role == 'publicnode' and method == 'eth_call' and params[1] == fixed
                        result = '0x' + state[params[0]['to'], params[0]['data']]
                    reply = dict(jsonrpc='2.0', id=request['id'], result=result)
                else:
                    cursor = None
                    if key[1] == '/v1/auth/message':
                        result = {'message': 'isolated reader fixture'}
                    elif key[1] == '/v1/auth':
                        auth = json.loads(body)
                        assert auth['signer'].lower() == owner and auth['message'] == 'isolated reader fixture'
                        assert auth['signature'].startswith('0x')
                        result = {'token': 'synthetic-loopback-token'}
                    elif key[1] == '/v1/account':
                        result = {'address': owner}
                    elif key[1] == '/v1/orders/' + order:
                        result = old_order
                    elif key[1] == '/v1/orders/matches':
                        from urllib.parse import parse_qs
                        page = parse_qs(urlsplit(self.path).query).get('after')
                        result = [matches[1] if page == ['second'] else matches[0]]
                        cursor = None if page else 'second'
                    elif key[1] == '/v1/markets/1':
                        result = market
                    elif key[1] == '/v1/categories/sports':
                        result = {'startsAt': '2026-01-01T00:00:00Z', 'endsAt': '2026-01-01T00:05:00Z',
                                  'variantData': {'startPrice': 100, 'endPrice': 90, 'priceFeedSymbol': 'BTCUSDT',
                                                  'priceFeedProvider': 'CHAINLINK'}, 'markets': []}
                    else:
                        result = []
                    reply = {'success': True, 'data': result, 'cursor': cursor}
                raw = json.dumps(reply).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            except (BrokenPipeError, ConnectionResetError):
                pass  # The other leg can fail first and cancel its remaining wait.
            except (AssertionError, KeyError, ValueError):
                unexpected.append((role, *key))
                self.send_error(503)

        do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = handle_request

        def log_message(self, format, *args):
            pass  # Do not store authentication or raw request material.

    cfg = json.loads(native_main.config.read_bytes())
    cfg['controlled_run']['budget_usdt'] = '66.872000000000000002'
    config_bytes = live.canonical(cfg) + b'\n'
    main_pair = scenario == 'tail-main-pair' or distinct
    run = ('btc5m-live-1d6a-cp-' + scenario + '-offline' if distinct else
           'btc5m-live-1d6a-cp-main-pair-offline' if main_pair else 'btc5m-live-1d6a-cp-slot-one-offline')
    # Use the original fixed path contract; pytest owns cleanup of fixture inputs.
    date = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date() if main_pair else '2026-12-01'
    attempt = (root / f'data/reports/{date}-btc5m-controlled-paper/evidence/launch-attempts' / run)
    if not main_pair:
        attempt.mkdir(parents=True, exist_ok=True)
    config = attempt / 'account-read-config.json'
    receipt = attempt / 'reconciliation-pass-1.json'
    assert not receipt.exists()
    approval = bot / 'tools/predictfun/btc5m-live-1d6a-checkpoint-approval.json'
    manifest = (root / 'data/reports/2026-11-29-btc5m-takeover-evidence-sample/evidence'
                / 'public-bsc-1d6a-checkpoint-current.json')
    manifest.parent.mkdir(parents=True, exist_ok=True)
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    common = dict(run_id=run, risk_window_id='synthetic-window',
                  authorization_ref='1d6a-cp-synthetic',
                  account_identity={**native_main.account, 'signer_address': signer},
                  deployment_id='dep-1', budget_atoms=66872000000000000002)
    checkpoint = dict(**common, declared_orders=[order], slot_public_config_sha256=digest(config_bytes),
                      C=dict(chain=56, number=height, hash=anchor_header['hash'],
                             timestamp=at.isoformat().replace('+00:00', 'Z')),
                      cash_C=cash, U_old_atoms=9 * 10**18 if scenario == 'tail-risk' else 12 * 10**18,
                      L_old_atoms=20 * 10**18)
    manifest_bytes = live.canonical(dict(
        **checkpoint, schema='btc5m-1d6a-checkpoint.v1',
        coverage={'evidence_sha256': 'd' * 64, 'debit_atoms': 0, 'cash_fee_atoms': 0},
        state_keys=[dict(kind=kind, order_hash=order, market_id=1, token_id='77',
                         is_neg_risk=False, is_yield_bearing=False) for kind in ('registry', 'inventory')],
        declared_receipts=receipts, signed_expiries=[dict(
            order_hash=order, maker=owner, signer=owner, market_id=1, token_id='77', side=0,
            exchange=exchange, expiration=expiry,
            original_signed_order_sha256=digest(live.canonical(contract)))])) + b'\n'
    approval_fields = dict(**common, schema='btc5m-1d6a-checkpoint-approval.v1',
                           effective_at_utc=(now - dt.timedelta(seconds=30)).isoformat().replace('+00:00', 'Z'),
                           valid_until_utc=(now + dt.timedelta(seconds=300)).isoformat().replace('+00:00', 'Z'))
    if main_pair:
        import btc5m_control as control
        import btc5m_live_guard as guard

        monkeypatch.setattr(launch, 'ROOT', root)
        # No controller process in this test; do not claim the dual-role pin matrix.
        monkeypatch.setattr(control, 'LIVE_BINARY', binary)
        monkeypatch.setattr(control, 'LIVE_BINARY_SHA256', digest(binary.read_bytes()))
        identity = dict(main_head='a' * 40, bot_head='b' * 40, binary_sha256=control.LIVE_BINARY_SHA256, files={})
        monkeypatch.setattr(control, 'public_identity', lambda *a, **kw: identity)
        env = native_main
        env.old.update(run_id=recovery._1D6A_OLD_RUN, scope={**common['account_identity'], 'host': 'offline-host'})
        env.collection.record = copy.deepcopy(env.old)
        old = json.loads(env.activation.read_bytes())
        old['account_identity'] = common['account_identity']
        old_raw = live.canonical(old) + b'\n'
        ref = 'synthetic-control'
        end = (now + dt.timedelta(days=2)).isoformat().replace('+00:00', 'Z')
        start = approval_fields['effective_at_utc']
        window = {key: common[key] for key in ('run_id', 'risk_window_id', 'authorization_ref', 'account_identity')}
        writer = dict(plane='signer', writer_id='test-signer', capability='sign')
        inventory_receipts = [dict(**window, **writer, source_id=ref, receipt_id='test-signer',
            kind='exclusive_grant', state='exclusive', effective_at_utc=start, controller_id='test-operator')]
        inventory_receipts.extend(dict(**window, plane=plane, writer_id='none', capability='none', source_id=ref,
            receipt_id=f'test-{plane}', kind='empty_inventory', state='empty', effective_at_utc=start)
            for plane in ('venue', 'chain', 'guard'))
        exclusive = dict(**window, schema='btc5m-1d6a-exclusive-control.v1', inventory=[writer],
            receipts=inventory_receipts, control_plane_id=ref, effective_at_utc=start, valid_until_utc=end)
        params = control.parameters(cfg)
        assert params is not None
        bindings = dict(old_run_id=env.old['run_id'], old_guard_sha256=digest(live.canonical(env.old)),
            old_activation_sha256=digest(old_raw), usdt_address=usdt,
            public_config_sha256=digest(env.config.read_bytes()),
            candidate_sha256=launch._candidate_digest(identity, launch.public_config_identity(cfg, params)),
            reconcile_sha256=digest(binary.read_bytes()), controller_sha256=identity['binary_sha256'])
        view = json.loads(manifest_bytes)
        view.update(**bindings, P=recovery._1D6A_PREFIX, exclusive_control=exclusive,
            independent_review=dict(reviewer_id='test-reviewer', evidence_sha256='b' * 64, valid_until_utc=end))
        view['coverage'].update(ordered_legs_sha256='c' * 64, evidence_bytes=1, credit_atoms=0)
        manifest_bytes = live.canonical(view) + b'\n'
        approval_fields.update(**bindings, valid_until_utc=end, control_plane_id=ref,
            operator_id='test-operator', independent_reviewer_id='test-reviewer',
            exclusive_control_sha256=digest(live.canonical(exclusive)))
    approved_bytes = live.canonical(dict(**approval_fields,
        checkpoint_manifest_bytes=len(manifest_bytes), checkpoint_manifest_sha256=digest(manifest_bytes))) + b'\n'
    binding = dict(checkpoint, approval_sha256=digest(approved_bytes),
                   checkpoint_manifest_sha256=digest(manifest_bytes))
    for field in ('budget_atoms', 'cash_C', 'U_old_atoms', 'L_old_atoms'):
        binding[field] = str(binding[field])
    stdin = live.canonical(dict(schema_version='btc5m-checkpoint-slot-input-1d6a.v1',
                                binding=binding, slot=1)) + b'\n'
    first, files = None, [(manifest, manifest_bytes), (approval, approved_bytes)]
    if main_pair:
        activation = approval.with_name('activation-1d6a-offline-fixture.json')
        monkeypatch.setattr(guard, 'ACTIVATION_PATH', activation)
        monkeypatch.setattr(live, 'SIGNER_ADDRESS', signer)
        files.append((activation, old_raw))
    else:
        files.insert(0, (config, config_bytes))
    with ExitStack() as stack:
        for path, raw in files:
            with path.open('xb') as file:
                stack.callback(path.unlink)
                file.write(raw)
            path.chmod(0o600)
        for port, _ in routes.values():
            server = stack.enter_context(ThreadingHTTPServer(('127.0.0.1', port), Handler))
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            stack.callback(thread.join, 2)
            stack.callback(server.shutdown)
        args = [str(binary), '--config', str(config), '--rpc-url', 'http://127.0.0.1:18462',
                '--predict-reconciled-order', order, '--output', str(receipt)]
        child_env = {'PM_PREDICT_ACCOUNT': owner, 'PM_PRIVATE_KEY': fixture_key.hex(),
                     'PM_PREDICT_API_KEY': 'synthetic-loopback-api'}
        if scenario == 'tail-signer-bridge' or main_pair:
            import local_signer
            from types import SimpleNamespace
            monkeypatch.setattr(local_signer, 'BOT', bot)
            monkeypatch.setattr(local_signer, 'REPORT_ROOT', attempt.parent)
            monkeypatch.setattr(local_signer, 'RECONCILE_BINARY', binary)
            monkeypatch.setattr(local_signer, 'RECONCILE_SHA256', os.environ['BTC5M_1D6A_FIXTURE_SHA256'])
            monkeypatch.setattr(local_signer, 'SIGNER', signer)
            secret_reads = []
            def read_fixture_key():
                secret_reads.append(True)
                return local_signer.validate_key(fixture_key.hex())
            monkeypatch.setattr(local_signer, '_read_owned', read_fixture_key)
            environment = {'YQUANT_PREDICT_FUN_TOKEN': 'synthetic-loopback-api'}
            if main_pair:
                from shutil import rmtree
                assert not attempt.exists()
                stack.callback(lambda: rmtree(attempt) if attempt.exists() else None)
                argv = ['--auto-prepare', '--config', str(native_main.config), '--run-id', run,
                        '--authorization-ref', common['authorization_ref'], '--risk-window-id',
                        common['risk_window_id'], '--rpc-url', args[4]]
                if distinct:
                    real_run, find_guard = subprocess.run, native_main.collection.find_one
                    if scenario.endswith('-guard-drift'):
                        monkeypatch.setattr(native_main.collection, 'find_one', lambda query:
                            dict(find_guard(query), unexpected=True) if len(native_runs) == 2 else find_guard(query))
                    def observe_reader(command, **kwargs):
                        if command[0] != str(binary):
                            return real_run(command, **kwargs)
                        wire = live.strict_json(kwargs['input'])
                        assert wire['slot'] == len(native_runs) + 1 and kwargs['cwd'] == bot
                        if bad_previous and wire['slot'] == 2:  # drift slot 1's original bytes
                            receipt.write_bytes(receipt.read_bytes() + b'\n')
                        native_runs.append([wire, len(requests), len(rpc_seen)])
                        child = real_run(command, **kwargs)
                        native_runs[-1].append(child.returncode)
                        if child.returncode:
                            kwargs['stderr'].seek(0)
                            native_runs[-1].append(live.strict_json(kwargs['stderr'].readline())['reason'])
                        return child
                    monkeypatch.setattr(subprocess, 'run', observe_reader)
                error = local_signer.Failure if bad_previous else launch.Refused
                with pytest.raises(error) as stopped:
                    launch._main(launch.build_parser().parse_args(argv))
                assert len(secret_reads) == 2
                expected_stop = 'BARRIER_DRIFT' if scenario.endswith('-guard-drift') else 'CHECKPOINT_HANDOFF_REQUIRED'
                assert bad_previous or stopped.value.reason == expected_stop
                assert activation.read_bytes() == old_raw
                assert native_main.collection.record == native_main.old
                assert native_main.calls == native_main.children == []
                assert config.read_bytes() == (attempt / 'public-config.json').read_bytes() == config_bytes
                first_raw = receipt.read_bytes()
                first_body = live.strict_json(first_raw)
                second_path = attempt / 'reconciliation-pass-2.json'
                if bad_previous:
                    assert [row[3] for row in native_runs] == [0, 2]
                    assert native_runs[1][4] == 'CHECKPOINT_PREVIOUS_BINDING'
                    assert len(requests) == native_runs[1][1] and not second_path.exists() and not unexpected
                    assert native_runs[1][0]['previous']['receipt_sha256'] == digest(first_raw[:-1])
                    assert set(path.name for path in attempt.iterdir()) == {
                        'account-read-config.json', 'public-config.json', receipt.name}
                    return
                second_raw = second_path.read_bytes()
                second_body = live.strict_json(second_raw)
                assert second_body['previous'] == dict(receipt_sha256=digest(first_raw),
                    finalized=first_body['observation']['finalized'])
                assert second_body['binding'] == first_body['binding'] == binding
                if distinct:
                    assert [row[3] for row in native_runs] == [0, 0]
                    assert first_body['observation']['finalized']['hash'] == block_hash
                    assert second_body['observation']['finalized'] == dict(number=height + 2,
                        hash=second_header['hash'], timestamp=int(at.timestamp()) + 2)
                    first_proof, second_proof = first_body['proof'], second_body['proof']
                    assert first_raw != second_raw and first_proof['legs'] == second_proof['legs']
                    assert second_proof['legs'][0]['tx_hash'] == (tail_receipt or {})['transactionHash']
                    assert len(second_proof['legs']) == 1 and second_proof['witness_sha256'] != first_proof['witness_sha256']
                    assert second_proof['cash_F'] == second_body['account']['collateral_atoms'] == str(cash_f)
                    for proof, gas in ((first_proof, 10**18), (second_proof, 10**18 + 1)):
                        assert [row['result'] for row in proof['state'] if row['method'] == 'eth_getBalance'] == [hex(gas)]
                    split = native_runs[1][2]
                    assert split == 14 and sorted(rpc_seen[split:]) == sorted([
                        *rpc_seen[:split], ('official', 'eth_getBlockByNumber'), ('publicnode', 'eth_getBlockByNumber')])
                else:
                    assert len(rpc_seen) == 28 and sorted(rpc_seen[:14]) == sorted(rpc_seen[14:])
                assert set(path.name for path in attempt.iterdir()) == {'account-read-config.json',
                    'public-config.json', 'reconciliation-pass-1.json', 'reconciliation-pass-2.json'}
                assert not unexpected and ('venue', 'POST', '/v1/orders') not in requests
                return
            for invalid in (None, b'x' * 65537):
                with pytest.raises(local_signer.Failure):
                    local_signer.reconcile_account(config, args[4], [order], receipt,
                        environment=environment, checkpoint_input=invalid)
            assert not secret_reads and not requests and not receipt.exists()
            projection, receipt_sha = launch._read_checkpoint_slot(config, receipt, args[4], environment,
                                                                  binding, 1)
            assert secret_reads == [True]
            first_raw = receipt.read_bytes()
            assert projection == json.loads(first_raw) and receipt_sha == digest(first_raw)
            result = SimpleNamespace(returncode=0, stderr=b'')
        else:
            result = subprocess.run(args, input=stdin, capture_output=True, timeout=30, env=child_env, cwd=bot)
        if scenario == 'tail-two-slots':
            assert result.returncode == 0, result.stderr
            stack.callback(receipt.unlink, missing_ok=True)
            first_raw = receipt.read_bytes()
            first = json.loads(first_raw)
            final = first['observation']['finalized']
            previous = dict(receipt_sha256=digest(first_raw), finalized=final)
            second_config = attempt / 'public-config.json'
            second_receipt = attempt / 'reconciliation-pass-2.json'
            with second_config.open('xb') as file:
                stack.callback(second_config.unlink)
                file.write(config_bytes)
            second_config.chmod(0o600)
            second_args = [str(second_config) if arg == str(config) else
                           str(second_receipt) if arg == str(receipt) else arg for arg in args]
            def second(prior):
                raw = live.canonical(dict(schema_version='btc5m-checkpoint-slot-input-1d6a.v1',
                                          binding=binding, slot=2, previous=prior)) + b'\n'
                return subprocess.run(second_args, input=raw, capture_output=True, timeout=30,
                                      env=child_env, cwd=bot), raw
            assert not second_receipt.exists()
            first_rpc = sorted(rpc_seen)
            for wrong in (dict(previous, receipt_sha256='0' * 64),
                          dict(previous, finalized=dict(final, timestamp=final['timestamp'] - 1))):
                before = list(requests)
                bad, _ = second(wrong)
                print('ordinary slot 2 refusal:', bad.returncode)
                assert bad.returncode == 2, bad.stderr
                assert json.loads(bad.stderr.splitlines()[0])['reason'] == 'CHECKPOINT_PREVIOUS_BINDING'
                assert requests == before and not second_receipt.exists()
            second_result, second_raw = second(previous)
            print('ordinary slot 2 exit:', second_result.returncode)
            assert second_result.returncode == 0, second_result.stderr
            stack.callback(second_receipt.unlink)
            second_payload = json.loads(second_receipt.read_bytes())
            assert second_payload == dict(first, slot=2, input_sha256=digest(second_raw),
                previous=previous, observation=second_payload['observation'])
            assert second_payload['observation']['finalized'] == final
            assert second_payload['observation']['started_at'] >= first['observation']['finished_at']
            assert sorted(rpc_seen[len(first_rpc):]) == first_rpc
            del rpc_seen[len(first_rpc):]
    print('ordinary ELF exit:', result.returncode, 'observed RPC methods:', sorted(rpc_seen))
    assert not unexpected
    assert ('venue', 'POST', '/v1/orders') not in requests
    tail_calls = [('official', 'eth_getBlockByNumber'), ('publicnode', 'eth_getBlockByNumber'),
                  ('official', 'eth_getBlockReceipts')] if tail else []
    assert sorted(rpc_seen) == sorted([
        ('official', 'eth_chainId'), ('official', 'eth_getBlockByNumber'),
        ('publicnode', 'eth_chainId'), ('publicnode', 'eth_getBlockByNumber'),
        ('publicnode', 'eth_getBalance'), *[('publicnode', 'eth_call')] * 6, *tail_calls,
    ]), result.stderr
    rejection = ('CHECKPOINT_CASH_MISMATCH' if cash_offset else
                 {'tail-offsetting': 'CHECKPOINT_TAIL_UNATTRIBUTED',
                  'tail-risk': 'CHECKPOINT_OLD_RISK'}.get(scenario))
    if rejection:
        assert not receipt.exists()
        assert result.returncode == 3, result.stderr
        assert json.loads(result.stderr.splitlines()[0])['reason'] == rejection
    else:
        assert result.returncode == 0, (result.stderr, requests)
        payload = first if first is not None else json.loads(receipt.read_bytes())
        receipt.unlink(missing_ok=scenario == 'tail-two-slots')
        assert payload['schema_version'] == 'btc5m-reconciliation-1d6a.v1'
        assert payload['slot'] == 1 and payload['binding'] == binding
        assert payload['input_sha256'] == digest(stdin)
        finalized = dict(number=height + int(tail), hash=block_hash,
                         timestamp=int(at.timestamp()) + int(tail))
        assert payload['observation']['finalized'] == finalized
        proof = payload['proof']
        assert proof['cash_F'] == payload['account']['collateral_atoms'] == str(cash_f)
        assert proof['legs_sha256'] == digest(live.canonical(proof['legs']))
        assert proof['witness_sha256'] == digest(live.canonical(dict(finalized=finalized,
            state=proof['state'], declared_receipts=proof['declared_receipts'])))
        if tail:
            assert tail_receipt is not None
            assert proof['legs'] == [dict(block_number=height + 1, block_hash=block_hash,
                tx_hash=tail_receipt['transactionHash'], tx_index=0, log_index=1,
                to=exchange, atoms=str(cash - cash_f),
                attribution=dict(kind='fill', market_id=1, token_id='77', order_hash=order)) | {'from': owner}]
            [row] = proof['declared_receipts']
            assert row['order_hashes'] == [order]
            assert row['source_evidence_sha256'] == digest(live.canonical(row['receipt']))
            assert row['receipt']['logs'] == tail_receipt['logs']
        else:
            assert proof['legs'] == proof['declared_receipts'] == []
        assert cash != int(binding['budget_atoms'])
        assert payload['account']['settled_zero'][0]['token'] == '77'
        assert payload['account']['positions'] == payload['account']['open_orders'] == []
        assert payload['reconciliation']['declared_orders'] == [order]
        assert payload['reconciliation']['complete'] is True
        for route in ('/v1/orders/' + order, '/v1/categories/sports', '/v1/orders/matches'):
            assert ('venue', 'GET', route) in requests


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
    args = launch.build_parser().parse_args(env.argv)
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
