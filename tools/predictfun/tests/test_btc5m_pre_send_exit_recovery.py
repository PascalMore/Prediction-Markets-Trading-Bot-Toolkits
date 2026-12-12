"""R21 through the original launcher and controller, with no external execution."""
import copy
import datetime as dt
import hashlib
import json
import os
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_btc5m_launch import launch, native_main  # noqa: F401 (pytest fixture)
import btc5m_control as control
import btc5m_live_events as live
import btc5m_live_guard as guard

RUN = 'btc5m-live-4d0577d73dee4106'
PREVIOUS = 'btc5m-live-6baf1ef8d6724dfb'
NEW = 'btc5m-unattended-live-012'
E = Path('data/reports/2026-11-27-btc5m-controlled-paper/evidence')
R = E / RUN
A = E / 'launch-attempts' / RUN
F = Path('data/reports/2026-11-27-btc5m-fact-incomplete-stop/evidence')
INTAKE = F / 'pre-send-exit-recovery-intake.json'
BINDING = F / 'context-root-production-binding.json'
BOT = control.BOT.relative_to(control.BOT.parents[4])
WRAPPER = E / 'wrapper/20261127T141559-2447-13708-btc5m-auth-20261127141559-1795760159667967068-e9ef582f/dispatch.json'
C0 = '80.760100000000000001'
EXTRA = {
    INTAKE: 'a98ce32fa6b45395ed79f1e46e7dbccfc95e8ce07099ffdf8f4ea2833456e729',
    A / 'superseded-activation.json': '70b61dba63eaa16b23dcfa8fe0adad062315be725bd24521d55b4c4f30793d5b',
    A / 'barrier-before-rotation.json': '8c495c297332114815286fbec6dea1f64b264c36851fcaa62fde3ff69d44ff51',
    E / 'launch-attempts' / PREVIOUS / 'attempt-reserved.json': '7d834efcb31b2f640da05cf8a33292095266a0b5b9a59aba352008a0d1e95276',
    **{A / name: '04f0d01e1abc9ceb42687bc4041a2afb6403ed998af5e507e4f879c938424ff6'
       for name in ('account-read-config.json', 'public-config.json')},
    WRAPPER: '5bd1cd098de01cdd73bd9011cd68752bc17de79994d61a0ae61117fc0001e05a',
    F / 'closed-reread-bound-candidate/polymarket-toolkits': '06954cb544d700c5c18933018aca949d897e67182c5a28668a2cb9b8834e8543',
    F / 'closed-reread-bound-candidate/btc5m_reconcile': '178b251f0e23fdbc6a282471418b75aeecccc20a155ecbce316bd7c23b259f08',
    F / 'context-root-fixed-candidate/polymarket-toolkits': '66f1286dae49bfc9b4ce2d7e66897c42d1034d20cccd341bfeac8f65d3482f21',
    F / 'context-root-fixed-candidate/validation.md': 'c4147bc64ac4dc6e587bb966ba79a83ec49f42e3bf392416de9dc981f64189fc',
    BOT / 'src/main.rs': '87d586b342e99ca9a7fab620cb62b96209d8a5b482c8f3cbb853c88651a79d3b',
    BOT / 'src/config/controlled_live.rs': '3f4b297a207c65207766d4ad961289bd6812b9bc7298c087d370eeb026138883',
    Path('scripts/start-btc5m-live.sh'): 'd34fc27601941c242f3c9dce34c4b98c307b80c7de45891d0e4f89dbbf30cd66',
}


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def raw(data):
    return live.canonical(data) + b'\n'


def load(path):
    return live.strict_json(path.read_bytes())


def public_account_read_pair_case():
    """Independent component ledger, not a frozen/native recovery qualification."""
    import btc5m_pre_send_exit_recovery as recovery
    now = dt.datetime(2026, 12, 10, 8, 0, tzinfo=dt.timezone.utc)
    account = dict(venue='PREDICT_FUN', chain_id=56,
        trading_address=live.TRADING_ADDRESS, signer_address=live.SIGNER_ADDRESS,
        account_mode='predict-account')
    orders = ['0x' + f'{index:064x}' for index in (101, 102, 103)]
    ledger = dict(claimed_win=[dict(token_id='1', inventory_atoms='7', claim_atoms='7'),
                               dict(token_id='2', inventory_atoms='11', claim_atoms='11')],
                  settled_zero=[dict(token_id='3', inventory_atoms='13', claim_atoms='0')])
    anchor = 98 * 10**18
    values = []
    for slot in (1, 2):
        instant = (now - dt.timedelta(seconds=3-slot)).isoformat()
        point = dict(number=slot, hash='0x' + f'{slot:064x}', time_utc=instant)
        values.append(dict(schema_version='btc5m-reconciliation-read.v2', venue='predict_fun',
            read_only=True, account_identity={k:v for k,v in account.items() if k != 'venue'},
            observation=dict(chain_id=56, anchor_semantics='NATIVE_FIXED_BLOCK_WITHIN_OBSERVED_RANGE',
                started_at=(now-dt.timedelta(seconds=3-slot,milliseconds=1)).isoformat(),
                finished_at=instant, block_before=point.copy(), block_after=point.copy()),
            reconciliation=dict(complete=True, positions_match_history=True, declared_orders=orders.copy()),
            account=dict(pagination_complete=True, positions_explained=True, positions=[], open_orders=[],
                gas_atoms='3000000000000000', collateral_atoms=str(anchor+18), **copy.deepcopy(ledger))))
    return values, dict(orders=orders, account=account, expected_history=recovery.history(ledger),
        cash_anchor_atoms=anchor, earliest=now-dt.timedelta(seconds=4), reserve=now, max_age=30)


@pytest.mark.parametrize('boundary', [1, 2])
@pytest.mark.parametrize('fault', [None, 'reordered', 'schema', 'observation', 'chain', 'account',
    'declarations', 'incomplete', 'history-open', 'pagination', 'unexplained', 'not-read-only',
    'positions', 'positions-missing', 'positions-null', 'open_orders', 'open_orders-missing',
    'open_orders-null', 'gas', 'cash-plus', 'cash-minus', 'removed', 'duplicate', 'unseen',
    'inventory', 'equal-sum', 'missing-history', 'null-history', 'stale', 'future',
    'gas-drift', 'duplicate-read'])
def test_public_account_read_pair_contract(boundary, fault):
    """Exercise the actual common loop; expected facts predate both input envelopes."""
    import btc5m_pre_send_exit_recovery as recovery
    values, arguments = public_account_read_pair_case()
    value = values[boundary-1]
    facts = value['account']
    if fault == 'reordered':
        facts['claimed_win'].reverse()
        facts['settled_zero'].reverse()
    elif fault == 'schema': value['schema_version'] = 'wrong'
    elif fault == 'observation': value['observation'] = {}
    elif fault == 'chain': value['account_identity']['chain_id'] = 1
    elif fault == 'account': value['account_identity']['trading_address'] = '0x'+'1'*40
    elif fault == 'declarations': value['reconciliation']['declared_orders'].reverse()
    elif fault == 'incomplete': value['reconciliation']['complete'] = False
    elif fault == 'history-open': value['reconciliation']['positions_match_history'] = False
    elif fault == 'pagination': facts['pagination_complete'] = False
    elif fault == 'unexplained': facts['positions_explained'] = False
    elif fault == 'not-read-only': value['read_only'] = False
    elif fault in ('positions', 'open_orders'): facts[fault] = [{}]
    elif fault in ('positions-missing', 'open_orders-missing'): facts.pop(fault.removesuffix('-missing'))
    elif fault in ('positions-null', 'open_orders-null'): facts[fault.removesuffix('-null')] = None
    elif fault == 'gas': facts['gas_atoms'] = '1999999999999999'
    elif fault in ('cash-plus', 'cash-minus'):
        facts['collateral_atoms'] = str(int(facts['collateral_atoms'])+(1 if fault=='cash-plus' else -1))
    elif fault == 'removed': facts['settled_zero'].pop()
    elif fault == 'duplicate': facts['settled_zero'].append(copy.deepcopy(facts['settled_zero'][0]))
    elif fault == 'unseen': facts['settled_zero'].append(dict(token_id='99',inventory_atoms='1',claim_atoms='0'))
    elif fault == 'inventory': facts['claimed_win'][0]['inventory_atoms'] = '1'
    elif fault == 'equal-sum':
        facts['claimed_win'][0]['claim_atoms'] = '8'
        facts['claimed_win'][1]['claim_atoms'] = '10'
    elif fault == 'missing-history': facts.pop('claimed_win')
    elif fault == 'null-history': facts['settled_zero'] = None
    elif fault in ('stale', 'future'):
        instant = arguments['reserve']+dt.timedelta(seconds=-31 if fault=='stale' else 1)
        value['observation']['started_at'] = instant.isoformat()
        value['observation']['finished_at'] = instant.isoformat()
        for key in ('block_before','block_after'): value['observation'][key]['time_utc'] = instant.isoformat()
    elif fault == 'gas-drift': facts['gas_atoms'] = '3000000000000001'
    elif fault == 'duplicate-read':
        # Replay the first envelope into the second cold slot, regardless of boundary label.
        values[1] = copy.deepcopy(values[0])
    if fault in (None, 'reordered'):
        assert recovery._check_account_read_pair(*values, **arguments) == arguments['expected_history']
    else:
        with pytest.raises(recovery.Rejected, match='^HISTORY_REQUIRES_TAKEOVER$'):
            recovery._check_account_read_pair(*values, **arguments)


@pytest.fixture
def frozen(native_main, tmp_path, monkeypatch):
    env = native_main
    source = Path(os.environ['BTC5M_TEST_PROJECT_ROOT'])
    assert sha(source / INTAKE) == EXTRA[INTAKE]
    hashes = {Path(name): digest for name, digest in load(source / INTAKE)['source_sha256'].items()}
    hashes.update(EXTRA)
    source_hashes = {path:sha(source / path) for path in hashes}
    # Exercise the real identity consumer on this candidate's ordinary ELF,
    # separately from the archived source bytes used by legacy recovery.
    identity_consumer = control.public_identity
    candidate_binary = Path(os.environ['R25_LIVE_BINARY'])
    monkeypatch.setattr(control, 'LIVE_BINARY', candidate_binary)
    monkeypatch.setattr(control, 'LIVE_BINARY_SHA256', sha(candidate_binary))
    def current_identity(*args, **kwargs):
        with monkeypatch.context() as context:
            context.setattr(control, 'BOT', source / BOT)
            return identity_consumer(*args, **kwargs)
    monkeypatch.setattr(control, 'public_identity', current_identity)
    # Preserve the historical fixed hashes: these three inputs belong to the
    # archived release, not today's dirty candidate. Read their recorded Git
    # objects, and detach the temporary source link before writing the fixture.
    import subprocess
    (tmp_path / BOT / 'src').unlink()
    historical = {
        BOT / 'src/main.rs': (source / BOT, '5616a56e8d7540783ebdc40d6245230f1a7729bb', 'src/main.rs'),
        BOT / 'src/config/controlled_live.rs': (source / BOT, '5616a56e8d7540783ebdc40d6245230f1a7729bb', 'src/config/controlled_live.rs'),
        Path('scripts/start-btc5m-live.sh'): (source, '08beb4d11092192f87a89352f32f0233c9cb9558', 'scripts/start-btc5m-live.sh'),
    }
    for path, digest in hashes.items():
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        if path in historical:
            repo, commit, leaf = historical[path]
            target.write_bytes(subprocess.run(['/usr/bin/git', '-C', str(repo), 'show', f'{commit}:{leaf}'],
                check=True, capture_output=True, env={'PATH':'/usr/bin:/bin'}, timeout=10).stdout)
        else:
            shutil.copy2(source / path, target)
        assert sha(target) == digest
    context = load(tmp_path / R / 'live-context.json')
    prior = load(tmp_path / A / 'superseded-activation.json')
    activation = {key: context[key] for key in ('authorization_ref', 'risk_window_id',
        'candidate_digest', 'account_identity', 'deadline_at', 'gas_policy', 'operations_mode')}
    activation.update(schema_version='btc5m-live-activation/1', not_before=context['started_at'],
                      takeover_ref=context['authorization_ref'], storage_binding=prior['storage_binding'])
    env.old_bytes = raw(activation)
    assert hashlib.sha256(env.old_bytes).hexdigest() == load(tmp_path / BINDING)['activation_sha256_unchanged']
    env.activation.write_bytes(env.old_bytes)
    env.old.update({key: context[key] for key in ('run_id', 'risk_window_id',
                                                  'authorization_ref', 'candidate_digest')},
                   armed_at='2026-11-27T06:17:17.000Z')
    env.collection.record = copy.deepcopy(env.old)
    env.argv = ['--auto-prepare', '--config', str(env.config), '--run-id', NEW,
                '--authorization-ref', 'offline-r21', '--evidence-root', str(env.root)]
    env.attempt = env.root / 'launch-attempts' / NEW
    env.orders = load(tmp_path / A / 'attempt-reserved.json')['declared_orders']
    env.frozen = tmp_path
    env.hashes = hashes
    env.inputs, env.readbacks, env.cas = [], [], []
    env.mutate = lambda index, value: 0
    env.now = dt.datetime.now(dt.timezone.utc)
    env.started_reads = []

    def reader(config, rpc_url, orders, output, *, environment):
        index = len(env.inputs) + 1
        env.inputs.append((load(config)['controlled_run']['budget_usdt'], orders[:], output))
        env.calls.append(f'read{index}')
        assert env.collection.record == env.old and env.activation.read_bytes() == env.old_bytes
        value = load(tmp_path / A / f'reconciliation-pass-{index}.json')
        start = dt.datetime.now(dt.timezone.utc)
        value['observation'].update(started_at=start.isoformat(),
                                    finished_at=dt.datetime.now(dt.timezone.utc).isoformat())
        env.started_reads.append(copy.deepcopy(value))
        status = env.mutate(index, value)
        live._create_file(output, raw(value))
        return {'projection': value, 'exit_code': status}

    monkeypatch.setattr(control.local_signer, 'reconcile_account', reader)
    env.published_bytes, env.activation_readbacks = [], []
    replace, read = os.replace, live._read_file

    def observe_replace(source, target):
        if target != env.activation:
            return replace(source, target)
        staged = Path(source).read_bytes()
        replace(source, target)
        env.published_bytes.append(staged)
        env.calls.append('publish')

    def observe_activation_read(path, limit):
        data = read(path, limit)
        # Count launcher readback only, not the pre-publication reads or the
        # controller's own activation validation after the handoff.
        if path == env.activation and env.published_bytes and 'dispatch' not in env.calls:
            env.activation_readbacks.append(data)
            env.calls.append('activation-readback')
        return data

    monkeypatch.setattr(os, 'replace', observe_replace)
    monkeypatch.setattr(live, '_read_file', observe_activation_read)
    delete, find = env.collection.delete_one, env.collection.find_one

    def full_cas(query):
        env.calls.append('cas')
        env.cas.append(copy.deepcopy(query))
        assert query == env.old
        assert load(env.activation)['risk_window_id'] == NEW
        return delete(query)

    def observe(query, *args):
        record = find(query, *args)
        env.readbacks.append(None if record is None else record['run_id'])
        return record

    monkeypatch.setattr(env.collection, 'delete_one', full_cas)
    monkeypatch.setattr(env.collection, 'find_one', observe)
    dispatch = control.run

    def original_controller(argv, **kwargs):
        env.calls.append('dispatch')
        assert env.readbacks[-1] is None
        return dispatch(argv, **kwargs)

    monkeypatch.setattr(control, 'run', original_controller)
    yield env
    assert all(sha(source / path) == digest for path, digest in source_hashes.items())


def test_frozen_window_reaches_original_main_once(frozen, capsys):
    env = frozen
    exit_code = launch.main(env.argv)
    report = json.loads(capsys.readouterr().out)
    assert exit_code == 0, (report.get('status'), report.get('reason'), env.calls)
    assert report['status'] == 'ORIGINAL_CONTROLLER_RETURNED_INSPECT_FINAL'
    assert env.calls == ['read1', 'read2', 'publish', 'activation-readback', 'cas',
                         'delete', 'dispatch', 'arm', 'child']
    assert env.published_bytes == env.activation_readbacks == [env.activation.read_bytes()]
    assert env.cas == [env.old]
    assert env.readbacks[:3] == [RUN, RUN, None]
    assert env.inputs == [(C0, env.orders, env.attempt / f'reconciliation-pass-{i}.json') for i in (1, 2)]
    assert len(env.orders) == len(set(env.orders)) == 25
    assert (env.attempt / 'superseded-activation.json').read_bytes() == env.old_bytes
    assert load(env.attempt / 'barrier-rotation.json')['readback_absent'] is True
    proof = load(env.attempt / 'pre-send-exit-recovery.json')
    assert proof['fresh_read_sha256'] == [sha(output) for _, _, output in env.inputs]
    assert load(env.attempt / 'launch-dispatch.json')['controller_invocations'] == 1
    manifest = env.root / NEW / 'live-context.json'
    command, _ = env.children[0]
    assert command[command.index('--controlled-live-manifest') + 1] == str(manifest)
    started = load(manifest.with_name('started.json'))
    assert live.candidate_digest(started) == load(env.activation)['candidate_digest']
    assert started['candidate_identity'] == control.public_identity({}, live=True)
    assert load(env.frozen / R / 'ended.json')['audit_complete'] is False
    assert all(sha(env.frozen / path) == digest for path, digest in env.hashes.items())


def refuse(env, capsys, reason, *, reads=0, published=False, cas=0, guard_state=RUN,
           fsync_failed=False):
    status = launch.main(env.argv)
    result = json.loads(capsys.readouterr().out)
    assert status == 1 and result['reason'] == reason, (result, env.calls)
    assert result['status'] == ('STOPPED_NO_RETRY' if reason == 'LAUNCH_PREPARATION_FAILED'
                                else 'REFUSED_NO_RETRY')
    assert len(env.inputs) == reads and len(env.cas) == cas
    assert not env.children and 'dispatch' not in env.calls
    assert (env.activation.read_bytes() != env.old_bytes) == published
    expected = [f'read{i}' for i in range(1, reads + 1)]
    assert env.published_bytes == ([env.activation.read_bytes()] if published else [])
    if published:
        assert load(env.activation)['risk_window_id'] == NEW
        expected.append('publish')
    # The readback fault injects a mismatch after the real read; the fsync
    # fault stops after replace and before even attempting that read.
    assert env.activation_readbacks == ([] if fsync_failed else env.published_bytes)
    if published and not fsync_failed:
        expected.append('activation-readback')
    assert [call for call in env.calls if call != 'delete'] == expected + ['cas'] * cas
    assert (None if env.collection.record is None else env.collection.record['run_id']) == guard_state
    assert not (env.attempt / 'launch-dispatch.json').exists()
    assert not (env.root / NEW).exists()


def change(path, update):
    data = load(path)
    update(data)
    path.write_bytes(raw(data))


def event_variant(case):
    return {
        'event': {'event_kind': 'reconciliation'}, 'permit': {'event_kind': 'permit'},
        'ack': {'event_kind': 'ack'}, 'unknown': {'event_kind': 'order', 'submission': 'UNKNOWN'},
        'late_fill': {'event_kind': 'fill'},
    }[case]


@pytest.mark.parametrize('case', ['run', 'risk', 'auth', 'account', 'digest', 'missing',
    'duplicate', 'binary', 'source', 'truncated', 'extra_log', 'event', 'signal',
    'forced', 'permit', 'ack', 'unknown', 'late_fill', 'symlink', 'hardlink', 'missing-events'])
def test_refuses_changed_window_or_exit_before_reads(frozen, capsys, case):
    env, root = frozen, frozen.frozen
    reason = 'HISTORY_IDENTITY'
    if case == 'missing-events':
        archive = root / R
        reports = root / 'data/reports'
        assert list(reports.glob(f'*/evidence/{RUN}/started.json')) == [archive / 'started.json']
        assert list(reports.glob(f'*/evidence/launch-attempts/{RUN}/attempt-reserved.json')) == [
            root / A / 'attempt-reserved.json']
        events = archive / 'events.jsonl'
        assert events.read_bytes() == b''
        events.unlink()
        remaining = {path.name: sha(path) for path in archive.iterdir()}
        refuse(env, capsys, reason)
        assert not env.attempt.exists()
        # Includes unchanged old ended.json and no newly written Final artifact.
        assert {path.name: sha(path) for path in archive.iterdir()} == remaining
        return
    if case in ('run', 'risk', 'auth', 'digest'):
        flag = {'run': 'run', 'risk': 'risk-window', 'auth': 'authorization-ref', 'digest': 'digest'}[case]
        env.argv += ['--old-' + flag, '0' * 64]
        reason = 'UNEXPECTED_BARRIER'
    elif case == 'account':
        env.collection.record['scope']['chain_id'] = 1
        reason = 'LAUNCH_PREPARATION_FAILED'
    elif case in ('missing', 'duplicate'):
        path = root / R / 'started.json'
        if case == 'missing':
            path.unlink()
        else:
            duplicate = root / 'data/reports/dup/evidence' / RUN / path.name
            duplicate.parent.mkdir(parents=True)
            shutil.copy2(path, duplicate)
        reason = 'HISTORY_MISSING_OR_AMBIGUOUS'
    elif case in ('binary', 'source'):
        path = root / (F / 'closed-reread-bound-candidate/polymarket-toolkits'
                       if case == 'binary' else BOT / 'src/main.rs')
        mode = path.stat().st_mode & 0o777
        path.chmod(0o600)
        with path.open('r+b') as stream:
            original = stream.read(1)
            stream.seek(0)
            stream.write(bytes([original[0] ^ 1]))
        path.chmod(mode)
    elif case in ('truncated', 'extra_log'):
        path = root / R / 'run-log.txt'
        original = path.read_bytes()
        path.write_bytes(original[:-1] if case == 'truncated' else original + b'extra\n')
    elif case in ('signal', 'forced'):
        change(root / R / 'ended.json', lambda d: d['exit_facts'].update(
            {'child_signal': 15} if case == 'signal' else {'forced_cleanup': True}))
    elif case in ('symlink', 'hardlink'):
        path = root / R / 'run-log.txt'
        alias = path.with_name('log-copy')
        path.rename(alias)
        if case == 'symlink':
            path.symlink_to(alias)
        else:
            os.link(alias, path)
    else:
        (root / R / 'events.jsonl').write_bytes(raw(event_variant(case)))
    refuse(env, capsys, reason)
    assert not env.attempt.exists()


SEED_MUTATIONS = [
    ('rotation-old', 'barrier-rotation.json', 'previous_run_id', 'wrong'),
    ('rotation-new', 'barrier-rotation.json', 'new_run_id', 'wrong'),
    ('rotation-delete', 'barrier-rotation.json', 'deleted_count', 0),
    ('rotation-readback', 'barrier-rotation.json', 'readback_absent', False),
    ('dispatch-argv', 'launch-dispatch.json', 'controller_argv', []),
    ('dispatch-repeat', 'launch-dispatch.json', 'controller_invocations', 2),
    ('dispatch-retry', 'launch-dispatch.json', 'automatic_retry', True),
    ('seed-cash', 'attempt-reserved.json', 'committed_budget_atoms', 1),
    ('seed-sha', 'attempt-reserved.json', 'reconciliation_sha256', '0' * 64),
    ('seed-orders', 'attempt-reserved.json', 'declared_orders', []),
    ('proof-hashes', 'account-read-recovery.json', 'fresh_read_sha256', None),
    ('summary-time', 'reconciliation.json', 'finished_at', '2026-01-01T00:00:00.000Z'),
    ('old-read-time', 'reconciliation-pass-2.json', 'observation', {}),
    ('old-read-declarations', 'reconciliation-pass-1.json', 'reconciliation', {}),
    ('first-config', 'account-read-config.json', 'controlled_run', {'budget_usdt': '0'}),
    ('second-config', 'public-config.json', 'controlled_run', {'budget_usdt': '0'}),
]


@pytest.mark.parametrize('case', [row[0] for row in SEED_MUTATIONS] + ['missing-seed',
    'duplicate-seed', 'caller-order', 'caller-reordered', 'caller-duplicated'])
def test_refuses_changed_seed_and_historical_reads_before_reads(frozen, capsys, case):
    env, root = frozen, frozen.frozen
    reason = 'HISTORY_IDENTITY'
    if case.startswith('caller-'):
        orders = {'caller-order': env.orders[:-1], 'caller-reordered': env.orders[::-1],
                  'caller-duplicated': env.orders + env.orders[:1]}[case]
        env.argv += [arg for order in orders for arg in ('--declared-order', order)]
        reason = 'DECLARED_ORDERS_MISMATCH'
    elif case in ('missing-seed', 'duplicate-seed'):
        seed = root / A / 'attempt-reserved.json'
        if case == 'missing-seed':
            seed.unlink()
        else:
            duplicate = root / 'data/reports/dup/evidence/launch-attempts' / RUN / seed.name
            duplicate.parent.mkdir(parents=True)
            shutil.copy2(seed, duplicate)
        reason = 'HISTORY_MISSING_OR_AMBIGUOUS'
    else:
        _, name, key, value = next(row for row in SEED_MUTATIONS if row[0] == case)
        change(root / A / name, lambda data: data.update(
            {key: data[key][::-1] if case == 'proof-hashes' else value}))
    refuse(env, capsys, reason)
    assert not env.attempt.exists()


FRESH_REFUSALS = {
    'native1': 'RECONCILIATION_NOT_COMPLETE', 'native4': 'RECONCILIATION_NOT_COMPLETE',
    'incomplete': 'RECONCILIATION_NOT_COMPLETE', 'unexplained': 'RECONCILIATION_NOT_COMPLETE',
    'history-open': 'RECONCILIATION_NOT_COMPLETE', 'stale': 'STALE_RECONCILIATION',
    'account': 'RECONCILIATION_FACTS', 'declarations': 'RECONCILIATION_FACTS',
    'pagination': 'RECONCILIATION_FACTS', 'not-read-only': 'RECONCILIATION_FACTS',
    **{f'{key}-{variant}': 'RECONCILIATION_FACTS' for key in ('positions', 'open_orders')
       for variant in ('nonempty', 'missing', 'null')},
    'gas': 'CASH_OR_GAS_UNAVAILABLE', 'cash-plus': 'CASH_BUDGET_MISMATCH',
    'cash-minus': 'CASH_BUDGET_MISMATCH',
}


@pytest.mark.parametrize('boundary', [1, 2])
@pytest.mark.parametrize('case', FRESH_REFUSALS)
def test_each_fresh_read_fails_closed(frozen, capsys, case, boundary):
    def mutate(index, value):
        if index != boundary:
            return 0
        account, recon = value['account'], value['reconciliation']
        if case.startswith('native'):
            return int(case[-1])
        if case == 'incomplete':
            recon['complete'] = False
        elif case == 'history-open':
            recon['positions_match_history'] = False
        elif case == 'unexplained':
            account['positions_explained'] = False
        elif case == 'stale':
            value['observation'] = load(frozen.frozen / A / 'reconciliation-pass-1.json')['observation']
        elif case == 'account':
            value['account_identity']['chain_id'] = 1
        elif case == 'declarations':
            recon['declared_orders'].reverse()
        elif case == 'pagination':
            account['pagination_complete'] = False
        elif case == 'not-read-only':
            value['read_only'] = False
        elif case == 'gas':
            account['gas_atoms'] = '1999999999999999'
        elif case.startswith('cash-'):
            delta = 1 if case == 'cash-plus' else -1
            account['collateral_atoms'] = str(int(account['collateral_atoms']) + delta)
        else:
            key, kind = case.split('-')
            if kind == 'missing':
                account.pop(key)
            else:
                account[key] = None if kind == 'null' else [{}]
        return 0

    frozen.mutate = mutate
    refuse(frozen, capsys, FRESH_REFUSALS[case], reads=boundary)
    assert not (frozen.attempt / 'pre-send-exit-recovery.json').exists()


@pytest.mark.parametrize('case,boundary,reason', [
    ('gas-drift', 2, 'RECONCILIATION_DRIFT'), ('duplicate-read', 2, 'STALE_RECONCILIATION'),
    ('removed', 1, 'HISTORY_REQUIRES_TAKEOVER'), ('duplicate', 1, 'HISTORY_REQUIRES_TAKEOVER'),
    ('unseen', 2, 'HISTORY_REQUIRES_TAKEOVER'), ('changed-record', 2, 'HISTORY_REQUIRES_TAKEOVER'),
    ('equal-sum', 1, 'HISTORY_REQUIRES_TAKEOVER'), ('equal-sum', 2, 'HISTORY_REQUIRES_TAKEOVER'),
    ('missing-history', 1, 'RECONCILIATION_FACTS'), ('null-history', 2, 'RECONCILIATION_FACTS'),
    ('reordered', 1, None),
])
def test_exact_fresh_history_and_account_drift(frozen, capsys, case, boundary, reason):
    def mutate(index, value):
        if index < boundary:
            return 0
        account = value['account']
        zero, claims = account['settled_zero'], account['claimed_win']
        if case == 'gas-drift':
            account['gas_atoms'] = str(int(account['gas_atoms']) + 1)
        elif case == 'duplicate-read':
            value.clear()
            value.update(frozen.started_reads[0])
        elif case == 'removed':
            zero.pop()
        elif case == 'duplicate':
            zero.append(zero[0])
        elif case == 'unseen':
            zero.append({**zero[0], 'token': '99'})
        elif case == 'changed-record':
            claims[0]['inventory_atoms'] = '1'
        elif case == 'equal-sum':
            for claim, change_by in zip(claims[:2], (1, -1)):
                claim['claim_atoms'] = str(int(claim['claim_atoms']) + change_by)
        elif case == 'missing-history':
            account.pop('claimed_win')
        elif case == 'null-history':
            account['settled_zero'] = None
        elif case == 'reordered':
            if index == 1:
                zero.reverse()
            else:
                claims.reverse()
        return 0

    frozen.mutate = mutate
    if reason is None:
        test_frozen_window_reaches_original_main_once(frozen, capsys)
    else:
        refuse(frozen, capsys, reason, reads=boundary)


HANDOFF = {
    'lock': ('ALREADY_RUNNING', 0, False, 0, RUN),
    'guard': ('UNEXPECTED_BARRIER', 0, False, 0, None),
    'activation': ('UNEXPECTED_ACTIVATION', 0, False, 0, RUN),
    'host-drift': ('BARRIER_DRIFT', 2, False, 0, RUN),
    'armed-drift': ('BARRIER_DRIFT', 2, False, 0, RUN),
    'activation-drift': ('ACTIVATION_DRIFT', 2, False, 0, RUN),
    'pending-readback': ('ACTIVATION_WRITE', 2, False, 0, RUN),
    'replace': ('LAUNCH_PREPARATION_FAILED', 2, False, 0, RUN),
    'fsync': ('LAUNCH_PREPARATION_FAILED', 2, True, 0, RUN),
    'activation-readback': ('ACTIVATION_WRITE', 2, True, 0, RUN),
    'before-cas': ('LAUNCH_PREPARATION_FAILED', 2, True, 0, RUN),
    'cas-miss': ('BARRIER_ROTATION', 2, True, 1, RUN),
    'cas-unknown': ('LAUNCH_PREPARATION_FAILED', 2, True, 1, None),
    'cas-readback-present': ('BARRIER_ROTATION', 2, True, 1, RUN),
    'cas-readback-error': ('LAUNCH_PREPARATION_FAILED', 2, True, 1, None),
    'rotation-evidence': ('LAUNCH_PREPARATION_FAILED', 2, True, 1, None),
    'dispatch-evidence': ('LAUNCH_PREPARATION_FAILED', 2, True, 1, None),
}


@pytest.mark.parametrize('case', HANDOFF)
def test_original_handoff_failures_report_reached_side_effects(frozen, capsys, monkeypatch, case):
    env = frozen
    reason, reads, published, cas, state = HANDOFF[case]
    def fail(*args):
        raise OSError('isolated failure')

    if case == 'lock':
        with guard.AccountLock(env.account, 'signed-future-live'):
            refuse(env, capsys, reason)
        return
    if case == 'guard':
        env.collection.record = None
    elif case == 'activation':
        change(env.activation, lambda data: data.update(authorization_ref='different'))
        env.old_bytes = env.activation.read_bytes()
    elif case in ('host-drift', 'armed-drift'):
        def drift(index, value):
            if index == 2:
                if case == 'host-drift':
                    env.collection.record['scope']['host'] = 'other-host'
                else:
                    env.collection.record['armed_at'] = '2026-11-27T06:17:18.000Z'
            return 0
        env.mutate = drift
    elif case == 'pending-readback':
        create = live._create_file
        pending = env.attempt / 'next-activation.json'
        monkeypatch.setattr(live, '_create_file', lambda path, data:
                            create(path, data + b'\n' if path == pending else data))
    elif case in ('activation-drift', 'activation-readback'):
        read = live._read_file
        def readback(path, limit):
            data = read(path, limit)
            if path == env.activation and (
                    (case == 'activation-drift' and len(env.inputs) == 2)
                    or (case == 'activation-readback' and data != env.old_bytes)):
                return data + b'\n'
            return data
        monkeypatch.setattr(live, '_read_file', readback)
    elif case == 'replace':
        replace = os.replace
        monkeypatch.setattr(os, 'replace', lambda source, target: fail() if target == env.activation
                            else replace(source, target))
    elif case == 'fsync':
        sync = live._sync_directory
        def sync_after_replace(directory):
            if directory == env.activation.parent and load(env.activation)['risk_window_id'] == NEW:
                fail()
            sync(directory)
        monkeypatch.setattr(live, '_sync_directory', sync_after_replace)
    elif case in ('before-cas', 'rotation-evidence', 'dispatch-evidence'):
        create = live._create_file
        filename = {'before-cas': 'barrier-before-rotation.json', 'rotation-evidence': 'barrier-rotation.json',
                    'dispatch-evidence': 'launch-dispatch.json'}[case]
        monkeypatch.setattr(live, '_create_file', lambda path, data: fail() if path.name == filename
                            else create(path, data))
    else:
        delete, find = env.collection.delete_one, env.collection.find_one
        def broken_cas(query):
            if case == 'cas-miss':
                env.calls.append('cas')
                env.cas.append(copy.deepcopy(query))
                assert query == env.old and load(env.activation)['risk_window_id'] == NEW
                return SimpleNamespace(deleted_count=0)
            result = delete(query)
            if case == 'cas-unknown':
                fail()
            if case == 'cas-readback-present':
                env.collection.record = copy.deepcopy(env.old)
            return result
        def broken_readback(query, *args):
            if case == 'cas-readback-error' and env.cas:
                env.readbacks.append('error')
                fail()
            return find(query, *args)
        monkeypatch.setattr(env.collection, 'delete_one', broken_cas)
        monkeypatch.setattr(env.collection, 'find_one', broken_readback)
    refuse(env, capsys, reason, reads=reads, published=published, cas=cas,
           guard_state=state, fsync_failed=case == 'fsync')
    if cas:
        assert env.cas == [env.old]
    if case in ('cas-miss', 'cas-unknown'):
        assert env.readbacks == [RUN, RUN]
    elif case == 'cas-readback-present':
        assert env.readbacks == [RUN, RUN, RUN]
    elif case == 'cas-readback-error':
        assert env.readbacks == [RUN, RUN, 'error']
    elif case in ('rotation-evidence', 'dispatch-evidence'):
        assert env.readbacks == [RUN, RUN, None]


@pytest.mark.parametrize('case,reason', [('stderr', 'HISTORY_IDENTITY'), ('exit-type', 'HISTORY_IDENTITY'),
    ('dispatch-extra', 'HISTORY_IDENTITY'), ('proof-order', 'HISTORY_REQUIRES_TAKEOVER'),
    ('seed-budget', 'HISTORY_REQUIRES_TAKEOVER'), ('history-set', 'HISTORY_REQUIRES_TAKEOVER'),
    ('old-canonical-probe-reason', 'HISTORY_IDENTITY')])
def test_semantic_checks_after_frozen_digest_gate(frozen, case, reason):
    # Exercise the second (semantic) gate on isolated inputs already passed to
    # that pure layer. All CLI cases above still use the real digest gate.
    import btc5m_pre_send_exit_recovery as recovery

    hashes = {str(path): digest for path, digest in frozen.hashes.items()}
    evidence = {path: (frozen.frozen / path).read_bytes() for path in recovery.BYTE_PATHS}
    existing = frozen.old
    recovery._qualify_bound(evidence, hashes, existing, frozen.old_bytes, frozen.now, 900)
    if case == 'stderr':
        evidence[str(R / 'run-log.txt')] = b'[stderr] Error: CONTROLLED_MODE: LIVE_CONTEXT_PATH\n'
    elif case == 'old-canonical-probe-reason':
        binding = live.strict_json(evidence[str(BINDING)])
        probe = binding['native_probe']['cases']['old_canonical']
        assert probe == {'native_exit': 1, 'reason': 'LIVE_CONTEXT_PATH'}
        probe['reason'] = 'CONTROL_CHANNEL'
        evidence[str(BINDING)] = raw(binding)
    else:
        path = {'exit-type': R / 'ended.json', 'dispatch-extra': A / 'launch-dispatch.json',
                'proof-order': A / 'account-read-recovery.json', 'seed-budget': A / 'attempt-reserved.json',
                'history-set': A / 'account-read-recovery.json'}[case]
        key = str(path)
        obj = live.strict_json(evidence[key])
        if case == 'exit-type':
            obj['exit_facts']['launcher_exit'] = True
        elif case == 'dispatch-extra':
            obj['controller_argv'] += ['--mode', 'signed-future-live']
        elif case == 'proof-order':
            obj['fresh_read_sha256'].reverse()
        elif case == 'seed-budget':
            obj['committed_budget_atoms'] += 1
        else:
            obj['expected_history']['settled_zero'].pop()
        evidence[key] = raw(obj)
    with pytest.raises(recovery.Rejected) as refused:
        recovery._qualify_bound(evidence, hashes, existing, frozen.old_bytes, frozen.now, 900)
    assert refused.value.reason == reason


def test_presend_branch_does_not_claim_other_windows(frozen, capsys):
    env = frozen
    other = 'different-window'
    shutil.copytree(env.frozen / R, env.frozen / R.with_name(other))
    env.collection.record['run_id'] = other
    refuse(env, capsys, 'HISTORY_IDENTITY', guard_state=other)
    assert not env.attempt.exists()


def test_rr26_pure_live_paths_final_day_and_shape():
    import btc5m_pre_send_exit_recovery as recovery
    project = Path('/home/pascal/workspace/yquant-investment')
    before = dt.datetime.fromisoformat('2026-12-08T15:59:59.999+00:00')
    after = before + dt.timedelta(milliseconds=1)
    root = project / 'data/reports/2026-12-08-btc5m-controlled-paper/evidence'
    assert recovery.live_paths(project, before, 'round-b', root) == (
        root.parent, root, root / 'round-b/live-context.json')
    for wrong in [root.parent, root / 'evidence', project / 'scratch/evidence',
                  project / 'skills/data/reports/2026-12-08-btc5m-controlled-paper/evidence']:
        with pytest.raises(recovery.Rejected, match='LIVE_CONTEXT_PATH'):
            recovery.live_paths(project, None, 'round-b', wrong)
    with pytest.raises(recovery.Rejected, match='LIVE_CONTEXT_PATH'):
        recovery.live_paths(project, after, 'round-b', root)
    next_root = project / 'data/reports/2026-12-09-btc5m-controlled-paper/evidence'
    assert recovery.live_paths(project, after, 'round-b', None)[1] == next_root


def test_rr26_capture_counts_original_chunks_and_eof():
    import btc5m_pre_send_exit_recovery as recovery
    capture = recovery.ChildExitCapture()
    capture.feed('stdout', b'')
    capture.feed('stderr', b'Error: CONTROLLED_MODE: ')
    capture.feed('stderr', b'CONTROL_CHANNEL\n')
    assert capture.snapshot()['stderr']['eof'] is False
    capture.feed('stderr', b'')
    assert capture.snapshot() == {
        'stdout': {'bytes': 0, 'sha256': hashlib.sha256(b'').hexdigest(), 'eof': True, 'overflow': False},
        'stderr': {'bytes': 40, 'sha256': 'd35cce7ddc631ae3164b823d1b59046b56ebed41650c51f9ecef06922a2619ad',
                   'eof': True, 'overflow': False}}
    capture.feed('stderr', b'x' * 65536)
    assert capture.snapshot()['stderr']['overflow'] is True


def test_rr26_ordinary_release_manifest_candidate(tmp_path):
    """Measure existing ordinary build inputs into scratch; publish nothing."""
    import os
    project = Path(os.environ['BTC5M_TEST_PROJECT_ROOT'])
    bot = project / BOT
    result = {}
    for variable, name in [('R25_LIVE_BINARY', 'polymarket-toolkits'), ('R25_RECONCILE_BINARY', 'btc5m_reconcile')]:
        binary = Path(os.environ[variable])
        readonly = Path(os.environ['TMPDIR']).parent / 'rr26-readonly-release' / name
        readonly.parent.mkdir(exist_ok=True)
        if not readonly.exists():
            with readonly.open('xb') as stream:
                stream.write(binary.read_bytes())
            readonly.chmod(0o500)
        assert readonly.read_bytes() == binary.read_bytes() and readonly.stat().st_mode & 0o777 == 0o500
        depfile = binary.with_suffix('.d').read_text()
        dependencies = depfile.split(': ', 1)[1].splitlines()[0].split()
        paths = {Path(name) for name in dependencies if Path(name).is_relative_to(bot)}
        paths.update([bot / 'Cargo.toml', bot / 'Cargo.lock'])
        assert paths and all(path.is_file() and not path.is_symlink() for path in paths)
        inputs = {str(path.relative_to(bot)): hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted(paths)}
        assert len(inputs) <= 128 and sum(path.stat().st_size for path in paths) <= 4194304
        result[name] = {'path': str(project / 'data/reports/2026-12-08-btc5m-reusable-restart/evidence/artifacts/restart-v1' / name),
                        'sha256': hashlib.sha256(binary.read_bytes()).hexdigest(), 'depfile_inputs': inputs}
    manifest = json.dumps(result, sort_keys=True, indent=2).encode() + b'\n'
    assert len(manifest) <= 131072
    destination = Path(os.environ['TMPDIR']).parent / 'rr26-ordinary-manifest.json'
    if destination.exists():
        assert destination.read_bytes() == manifest
    else:
        with destination.open('xb') as stream:
            stream.write(manifest)
    print('RR26_RELEASE_MANIFEST=' + str(destination))
    print('RR26_RELEASE_MANIFEST_SHA256=' + hashlib.sha256(manifest).hexdigest())
    print('RR26_ORDINARY_SHA256=' + json.dumps({name: value['sha256'] for name, value in result.items()}, sort_keys=True))


def test_rr27_ordinary_extra_contract(tmp_path):
    """Exercise create-new/read limits on copies of the fixed ordinary release."""
    project=Path(os.environ['BTC5M_TEST_PROJECT_ROOT'])
    from btc5m_pre_send_exit_recovery import _release_selector
    live_sha = hashlib.sha256(Path(os.environ['R25_LIVE_BINARY']).read_bytes()).hexdigest()
    manifest_path, manifest_sha = _release_selector(live_sha)
    manifest_path = project / manifest_path
    raw_manifest=manifest_path.read_bytes()
    assert hashlib.sha256(raw_manifest).hexdigest() == manifest_sha
    payload=live.strict_json(raw_manifest)
    manifest=tmp_path/'manifest.json'
    live._create_file(manifest,raw_manifest)
    assert live._read_file(manifest,len(raw_manifest))==raw_manifest
    assert live.strict_json(manifest.read_bytes())==payload
    assert hashlib.sha256(manifest.read_bytes()).hexdigest()==hashlib.sha256(raw_manifest).hexdigest()
    with pytest.raises(FileExistsError):live._create_file(manifest,b'changed')
    assert manifest.read_bytes()==raw_manifest
    with pytest.raises(live.LiveInvalid):live._read_file(manifest,1)
    reader=Path(os.environ['R25_RECONCILE_BINARY'])
    source=reader.read_bytes()
    assert source[:4]==b'\x7fELF'
    assert payload['btc5m_reconcile']['sha256']==hashlib.sha256(source).hexdigest()
    copy_path=tmp_path/'reader'
    live._create_file(copy_path,source)
    copy_path.chmod(0o755)
    # The bounded audit reader permits executable ordinary files; the release
    # qualifier's separate immutable-0500 rule is covered independently.
    assert copy_path.stat().st_mode & 0o777 == 0o755
    assert live._read_file(copy_path,len(source))==source
    with pytest.raises(live.LiveInvalid):live._read_file(copy_path,1)


def rr26_causal_copy_refused(env, monkeypatch, case):
    """Damage finite copies of the actual producer E, never its saved original."""
    import btc5m_pre_send_exit_recovery as recovery
    directory = env.root / 'launch-attempts/rr26-next-b'
    predecessor = load(directory / 'barrier-before-rotation.json')
    activation = (directory / 'superseded-activation.json').read_bytes()
    original = recovery.qualify_reusable_pre_send
    captured = []
    def observe(evidence, artifacts, **kwargs):
        result = original(evidence, artifacts, **kwargs)
        captured.append(copy.deepcopy((evidence, artifacts, kwargs)))
        return result
    with monkeypatch.context() as context:
        context.setattr(recovery, 'qualify_reusable_pre_send', observe)
        qualified = launch._qualify_predecessor(predecessor, env.account, activation, dt.datetime.now(dt.timezone.utc))
    assert qualified['qualification']['kind'] == 'PRE_NATIVE_CONTROL_CHANNEL_EXIT' and len(captured) == 1
    evidence, artifacts, kwargs = captured[0]
    originals = dict(evidence)
    assert original(evidence, artifacts, **kwargs)['kind'] == 'PRE_NATIVE_CONTROL_CHANNEL_EXIT'
    run = kwargs['predecessor']['old_run_id']
    prefix = str(env.root.relative_to(launch.ROOT) / run)
    receipt_path = prefix + '/child-exit-evidence.json'
    receipt = live.strict_json(evidence[receipt_path])
    if case == 'missing-receipt':
        del evidence[receipt_path]
    elif case in ('stdout', 'stderr', 'truncated', 'overflow', 'no-eof', 'extra-byte'):
        stream = receipt['stdout' if case == 'stdout' else 'stderr']
        key, value = {'stdout':('bytes', 1), 'stderr':('sha256', '0' * 64),
            'truncated':('bytes', 39), 'overflow':('overflow', True),
            'no-eof':('eof', False), 'extra-byte':('bytes', 41)}[case]
        stream[key] = value
    elif case in ('signal', 'cleanup', 'unknown-exit'):
        key, value = {'signal':('child_signal', 15), 'cleanup':('forced_cleanup', True),
                      'unknown-exit':('stop_reason', 'UNKNOWN_SEND')}[case]
        receipt['exit_facts'][key] = value
    elif case in ('argv', 'printer'):
        receipt['child_argv'][0 if case == 'printer' else -1] = '/usr/bin/printf'
    elif case == 'receipt-identity':
        receipt['candidate_identity']['bot_head'] = '0' * 40
    elif case == 'elf':
        artifacts['binary'] = (artifacts['binary'][0], '0' * 64, 0o500)
    elif case == 'mode':
        artifacts['binary'] = (*artifacts['binary'][:2], 0o755)
    elif case == 'source':
        artifacts['sources']['src/main.rs'] = '0' * 64
    elif case == 'producer':
        artifacts['producer_sources']['tools/predictfun/btc5m_control.py'] = '0' * 64
    elif case == 'release':
        evidence[recovery.REUSABLE_RELEASE] += b' '
    elif case in ('event', 'unknown-send', 'risk'):
        evidence[prefix + '/events.jsonl'] = raw({'kind':case})
    elif case in ('old-causal-family', 'extra-log'):
        evidence[prefix + '/run-log.txt'] = (b'[stderr] Error: CONTROLLED_MODE: LIVE_CONTEXT_PATH\n\n'
            if case == 'old-causal-family' else evidence[prefix + '/run-log.txt'] + b'x')
    else:
        raise AssertionError(case)
    if receipt_path in evidence:
        evidence[receipt_path] = raw(receipt)
    with pytest.raises(recovery.Rejected):
        original(evidence, artifacts, **kwargs)
    assert all((launch.ROOT / name).read_bytes() == value for name, value in originals.items())


@pytest.mark.parametrize('case', ['old', 'current', 'source', 'missing', 'single-target',
                                  'depfile-extra', 'manifest-sha', 'multiple', 'third'])
def test_rr27_v6_pair_unique_manifest(monkeypatch, case):
    """Use original raw inputs/depfiles; inject only the named read-boundary fault."""
    import btc5m_pre_send_exit_recovery as recovery
    original = live._read_file
    controlled = Path(recovery.PROD / recovery.BOT / 'src/service/predict_fun/controlled.rs')
    old_source = Path(recovery.PROD / 'data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/expiry-v6-checkpoint-final/before/src/service/predict_fun/controlled.rs')
    old_raw = original(old_source, 1048576)
    assert hashlib.sha256(old_raw).hexdigest() == '33cec117af64be0e8677ee7e3ffdec63e532edd88e93bf612e03604bca1f197a'
    witness = Path(recovery.PROD / recovery.BOT / recovery._V6_WITNESS)
    before = original(Path(recovery.PROD / 'data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/expiry-v6c-checkpoint-g5100/before' / recovery._V6_WITNESS), 1048576)
    assert hashlib.sha256(before).hexdigest() == recovery._V6_GROUPS['old'][0]
    seen = []
    def read(path, limit):
        path = Path(path)
        seen.append(str(path))
        if path == witness:
            return before
        if path == controlled:
            if case == 'old':
                return old_raw
            if case == 'source':
                return original(path, limit) + b'\n'
            if case == 'missing':
                raise FileNotFoundError(str(path))
        value = original(path, limit)
        if case in ('single-target', 'depfile-extra') and path.name == 'btc5m_reconcile.d':
            # A real depfile parse must reject an extra/missing recorded input.
            token = str(Path(recovery.PROD / recovery.BOT / 'Cargo.toml')).encode()
            if case == 'single-target':
                return value.replace(str(controlled).encode(), token)
            return value.replace(b': ', b': ' + str(old_source).encode() + b' ', 1)
        if case == 'manifest-sha' and path.name == 'artifacts-recovery-expiry-v6b.json':
            return value + b' '
        return value
    monkeypatch.setattr(live, '_read_file', read)
    if case == 'third':
        monkeypatch.setattr(recovery, '_V6_MANIFESTS', recovery._V6_MANIFESTS + (recovery._V6_MANIFESTS[0],))
    elif case == 'multiple':
        # Two distinct fixed candidates with equal input maps must not pick first.
        current_path, current_sha = recovery._V6_MANIFESTS[1]
        old_path, _ = recovery._V6_MANIFESTS[0]
        current_raw = original(Path(recovery.PROD / current_path), 131072)
        prior_read = read
        monkeypatch.setattr(live, '_read_file', lambda path, limit:
            current_raw if str(path) == str(recovery.PROD / old_path) else prior_read(path, limit))
        monkeypatch.setattr(recovery, '_V6_MANIFESTS', ((old_path, current_sha), (current_path, current_sha)))
    if case in ('old', 'current'):
        selected = recovery._release_selector(recovery._V6_PAIR)
        assert selected == recovery._V6_MANIFESTS[case == 'current']
        assert any(path.endswith('btc5m_reconcile.d') for path in seen)
        assert any(path.endswith('polymarket-toolkits.d') for path in seen)
    else:
        with pytest.raises(recovery.Rejected, match='HISTORY_(IDENTITY|REQUIRES_TAKEOVER)'):
            recovery._release_selector(recovery._V6_PAIR)


@pytest.mark.parametrize('case', ['current', 'source', 'missing', 'oversize', 'manifest-sha',
                                  'old-path', 'single-target', 'reader-depfile',
                                  'unknown-key', 'zero', 'overlap'])
def test_rr27_v6c_pair_unique_manifest(monkeypatch, case):
    """Measure the real v6c group; do not substitute old input bytes for its positive."""
    import btc5m_pre_send_exit_recovery as recovery
    original = live._read_file
    directory = Path(recovery.PROD / 'data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts/recovery-expiry-v6c')
    seen = []
    def read(path, limit):
        path = Path(path)
        seen.append(str(path))
        if case == 'missing' and path == directory / 'btc5m_reconcile':
            raise FileNotFoundError(str(path))
        if case == 'oversize' and path == directory / 'btc5m_reconcile.d':
            raise live.LiveInvalid('oversize')
        value = original(path, limit)
        if case == 'source' and path == Path(recovery.PROD / recovery.BOT / recovery._V6_WITNESS):
            return value + b'\n'
        if case == 'reader-depfile' and path == directory / 'btc5m_reconcile.d':
            return value.replace(b'/layout1/', b'/old-layout/', 1)
        if case in ('manifest-sha', 'old-path', 'single-target', 'zero') and str(path) == str(recovery.PROD / recovery._V6C_MANIFEST[0]):
            if case == 'manifest-sha':
                return value + b' '
            changed = live.strict_json(value)
            if case == 'old-path':
                changed['btc5m_reconcile']['path'] = str(directory.parent / 'recovery-expiry-v6/btc5m_reconcile')
            elif case == 'single-target':
                del changed['btc5m_reconcile']
            else:
                changed['btc5m_reconcile']['depfile_inputs']['Cargo.toml'] = '0' * 64
            return raw(changed)
        return value
    monkeypatch.setattr(live, '_read_file', read)
    if case == 'overlap':
        monkeypatch.setattr(recovery, '_V6C_MANIFEST', recovery._V6_MANIFESTS[0])
    key = '0' * 64 if case == 'unknown-key' else recovery._V6_PAIR
    if case == 'current':
        assert recovery._release_selector(key) == recovery._V6C_MANIFEST
        assert str(directory / 'btc5m_reconcile.d') in seen
        assert str(directory / 'polymarket-toolkits.d') in seen
        assert not any('artifacts-recovery-expiry-v6b.json' in name for name in seen)
    else:
        with pytest.raises(recovery.Rejected, match='HISTORY_(IDENTITY|REQUIRES_TAKEOVER)'):
            recovery._release_selector(key)


def rr27_g6_current_consumer(monkeypatch, capsys, case):
    """Exercise the real stream collector or fixed qualifier; save no raw stream."""
    import os
    import threading
    import test_btc5m_reusable_restart as restart
    import btc5m_pre_send_exit_recovery as recovery
    threads, streams = [], []
    if case == 'stderr':
        popen = restart.subprocess.Popen
        def damaged_child(command, **options):
            process = popen(command, **options)
            if command[0] == '/usr/bin/bwrap' and str(restart.control.LIVE_BINARY) in command:
                source = process.stderr
                assert source is not None
                reader, writer = os.pipe()
                process.stderr = os.fdopen(reader, 'rb', buffering=0)
                def relay():
                    digest, count, pending = hashlib.sha256(), 0, b''
                    try:
                        while chunk := source.read(4096):
                            digest.update(chunk)
                            count += len(chunk)
                            data = pending + chunk
                            if len(data) > 1:
                                os.write(writer, data[:-1])
                            pending = data[-1:]
                        streams.append(dict(original_bytes=count, original_sha256=digest.hexdigest(),
                                            removed_bytes=len(pending), eof=True))
                    finally:
                        source.close()
                        os.close(writer)
                thread = threading.Thread(target=relay)
                thread.start()
                threads.append(thread)
            return process
        monkeypatch.setattr(restart.subprocess, 'Popen', damaged_child)
        anchor, timeline = restart.rr27_test_timeline(monkeypatch)
        env = restart.bootstrap_public_history(monkeypatch)
        timeline[:] = [anchor + restart.dt.timedelta(hours=6, seconds=1),
                       anchor + restart.dt.timedelta(hours=12, seconds=1)]
        produced = restart.rr27_public_next(env, monkeypatch, capsys, 'rr27-public-e', ordinary=True)
        for thread in threads:
            thread.join(timeout=5)
            assert not thread.is_alive()
        assert produced['public_exit'] == 1 and produced['controller_calls'] == 1
        assert len(streams) == 1 and streams[0]['original_bytes'] == 40 and streams[0]['removed_bytes'] == 1
        receipt = restart.live.strict_json((env.root / 'rr27-public-e/child-exit-evidence.json').read_bytes())
        assert receipt['stderr']['bytes'] == 39 and receipt['stderr']['eof'] and not receipt['stderr']['overflow']
        assert receipt['stderr']['sha256'] != streams[0]['original_sha256']
        assert receipt['stdout']['bytes'] == 0 and receipt['exit_facts']['child_returncode'] == 1
        with pytest.raises(restart.launch.Refused, match='HISTORY_REQUIRES_TAKEOVER'):
            restart.launch._qualify_predecessor(env.collection.record, env.account,
                restart.guard.ACTIVATION_PATH.read_bytes(), restart.dt.datetime.now(restart.dt.timezone.utc))
        restart.put(env.root / 'rr27-damaged-stream-summary.json', dict(streams=streams, receipt=receipt))
        return
    env, _, timeline = restart.rr27_public_ordinary_e(monkeypatch, capsys)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    captured = []
    qualifier = recovery.qualify_reusable_pre_send
    def capture(evidence, artifacts, **kwargs):
        result = qualifier(evidence, artifacts, **kwargs)
        captured.append(copy.deepcopy((evidence, artifacts, kwargs)))
        return result
    with monkeypatch.context() as probe:
        probe.setattr(recovery, 'qualify_reusable_pre_send', capture)
        restart.launch._qualify_predecessor(env.collection.record, env.account, activation, restart.dt.datetime.now(restart.dt.timezone.utc))
    assert len(captured) == 1
    evidence, artifacts, kwargs = captured[0]
    originals = dict(evidence)
    if case == 'producer':
        artifacts['producer_sources']['tools/predictfun/btc5m_pre_send_exit_recovery.py'] = '0' * 64
        with pytest.raises(recovery.Rejected, match='HISTORY_REQUIRES_TAKEOVER'):
            qualifier(evidence, artifacts, **kwargs)
    else:
        assert case == 'second-selection'
        selector, calls = recovery._release_selector, []
        def drift(key):
            calls.append(key)
            selected = selector(key)
            return (selected[0], '0' * 64) if len(calls) == 2 else selected
        monkeypatch.setattr(recovery, '_release_selector', drift)
        with pytest.raises(restart.launch.Refused, match='HISTORY_IDENTITY'):
            restart.launch._qualify_predecessor(env.collection.record, env.account, activation, restart.dt.datetime.now(restart.dt.timezone.utc))
        assert len(calls) == 2
    assert all((restart.ROOT / name).read_bytes() == value for name, value in originals.items())
    restart.put(env.root / ('rr27-g6-' + case + '.json'), dict(case=case, original_members_unchanged=True,
        layer='qualifier producer' if case == 'producer' else 'launcher second selection',
        raw_stream_saved=False))


@pytest.mark.parametrize('case', ['stderr', 'producer', 'second-selection',
                                  'dispatch-extra', 'dispatch-duplicate', 'exit-type',
                                  'proof-raw-only', 'proof-raw-and-projection'])
def test_rr27_g6_current_consumer(monkeypatch, capsys, case):
    """Keep the original assemblers and their consumer-level assertions."""
    import test_btc5m_rr27_restart_refusals as sibling
    import inspect
    inspect.unwrap(sibling.measured_origin_rotation)(monkeypatch)
    binder = sibling.restart.bind_current_ordinary_candidate
    def bind(patch):
        binder(patch)
        directory = sibling.restart.ROOT / 'data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts/recovery-expiry-v6c'
        patch.setattr(sibling.restart.control, 'LIVE_BINARY', directory / 'polymarket-toolkits')
        patch.setattr(sibling.restart.control.local_signer, 'RECONCILE_BINARY', directory / 'btc5m_reconcile')
    monkeypatch.setattr(sibling.restart, 'bind_current_ordinary_candidate', bind)
    if case.startswith('dispatch-'):
        sibling.restart.test_rr27_public_nine_early_refusals(monkeypatch, capsys, case)
    elif case == 'exit-type':
        sibling.test_rr27_public_predecessor_input_refusals(monkeypatch, capsys, case)
    elif case.startswith('proof-'):
        sibling.test_rr27_current_read_slot_replay(monkeypatch, capsys, case.removeprefix('proof-'))
    else:
        rr27_g6_current_consumer(monkeypatch, capsys, case)


def test_rr27_public_source_identity(monkeypatch):
    """Compare public consumers to a static ledger, not their own generated pins."""
    import test_btc5m_reusable_restart as restart
    restart.bind_current_ordinary_candidate(monkeypatch)
    ledger = restart.live.strict_json((Path(restart.os.environ['TMPDIR']).parent /
                                     'rr27-identity-ledger.json').read_bytes())
    assert restart.control.public_identity({}, live=True) == ledger['identity']
    for name, digest in ledger['candidate_identity']['files'].items():
        assert hashlib.sha256((restart.control.BOT / name).read_bytes()).hexdigest() == digest
    assert ledger['live_binary'] == str(restart.control.LIVE_BINARY)
    assert ledger['reconcile_binary'] == str(restart.control.local_signer.RECONCILE_BINARY)
    import test_btc5m_control as control_tests
    import test_btc5m_startup_equity as equity_tests
    equity_tests.test_r25_actual_public_identity_and_ordinary_binaries()
    consumer = control_tests.ControlledLiveSupervisorTests()
    try:
        assert consumer._rr27_expected_identity() == ledger['identity']
    finally:
        consumer.doCleanups()
    for relative, expected in ledger['ordinary_inputs'].items():
        assert hashlib.sha256((restart.control.BOT / relative).read_bytes()).hexdigest() == expected
