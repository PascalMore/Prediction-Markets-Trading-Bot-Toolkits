"""R27 public restart refusals, using the existing isolated normal-origin fixture."""
import copy
import hashlib
import json
import shutil
from pathlib import Path

import pytest

import test_btc5m_reusable_restart as restart


@pytest.mark.parametrize('fault', (
    'earlyancestor earlys3 earlysecond earlymissing earlyduplicate earlyreplay '
    'earlyactivation earlypresign earlyfiles earlylatch earlyconcurrent earlydigest '
    'earlykey0 earlykey1 earlykey2 earlykey3 earlytoken earlyorder earlya earlyroute earlysource '
    'latesubject latebatch latefirst latemissing latescope laterisk latepresign latewindow lateimage '
    'early0942 earlyframe earlyexit earlyother earlyunresolved earlyadded earlyfifth earlyguard '
    'earlyapproval earlyresign earlyreader earlycandidate earlyaccount earlysplice earlyotherroot '
    'earlyusedwindow earlyusedauth earlyoldfinal earlybytes earlybusy earlyintent '
    'latepolicy lateoperations lateobligations latefacts lateexpired latepermission lateparallel '
    'latereplace lateinput latesafety lateconfig latecopy lateverify latereturn latefinal '
    'earlyraw earlysourcepath earlyextra earlywithdraw earlywrongbps earlyotherbatch '
    'latenoconfirm lateold latepermissionwindow latepermissiontime latepermissionowner '
    'latewithdraw lateauth latefirstbytes latetty latepre latepending latepublish latehandoff '
    'lateattempt lateotherroot latepostbatch latenopermission').split())
def test_r28_refusal(monkeypatch, fault):
    """Exercise one refusal per fresh overlay with the original launcher."""
    restart._archived_main(monkeypatch,'r28-'+fault)


@pytest.fixture(autouse=True)
def measured_origin_rotation(monkeypatch):
    """Independently verify the synthetic origin's measured CAS receipt."""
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
                path = Path(args.evidence_root) / 'launch-attempts' / args.run_id
                receipt = restart.live.strict_json((path / 'barrier-rotation.json').read_bytes())
                assert type(results[0]) is int and type(receipt) is dict
                assert type(receipt['previous_run_id']) is type(receipt['new_run_id']) is str
                assert type(receipt['deleted_count']) is int
                assert type(receipt['readback_absent']) is bool
                assert receipt == {
                    'previous_run_id': record['run_id'], 'new_run_id': args.run_id,
                    'deleted_count': results[0], 'readback_absent': absent}

            kwargs['rotate_barrier'] = rotate
        return original_launch(args, **kwargs)

    monkeypatch.setattr(restart.launch, 'launch', launch)


def test_rr27_rotation_legal_public_chain(monkeypatch, capsys):
    """Run the original full E/N2/N3 assertions with the measured origin callback."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    original_next = restart.rr27_public_next
    windows = []

    def measured_next(env, step, capture, run, **kwargs):
        if kwargs.get('ordinary'):
            release = restart.ROOT / 'data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts/recovery-expiry-v6c'
            step.setattr(restart.control, 'LIVE_BINARY', release / 'polymarket-toolkits')
            step.setattr(restart.control.local_signer, 'RECONCILE_BINARY', release / 'btc5m_reconcile')
            return original_next(env, step, capture, run, **kwargs)
        # Only the direct predecessor's actual qualification/protection union;
        # no historical directory walk or raw child stream is saved here.
        old = copy.deepcopy(env.collection.record)
        qualified = restart.launch._qualify_predecessor(
            old, env.account, restart.guard.ACTIVATION_PATH.read_bytes(),
            restart.dt.datetime.now(restart.dt.timezone.utc))
        names = set(qualified['qualification']['source_sha256'])
        started = next(restart.ROOT / name for name in names
                       if Path(name).name == 'started.json')
        names.update(str((started.parent / name).relative_to(restart.ROOT))
                     for name in ('started.json', 'public-config.json', 'live-context.json',
                                  'ended.json', 'events.jsonl'))

        def snapshot():
            rows = {}
            for name in sorted(names):
                path = restart.ROOT / name
                raw = path.read_bytes()
                info = path.stat()
                rows[name] = dict(sha256=hashlib.sha256(raw).hexdigest(),
                                  size=len(raw), inode=info.st_ino, nlink=info.st_nlink,
                                  mode=oct(info.st_mode & 0o777))
            return rows

        before = snapshot()
        with (env.root / (run + '-predecessor-before.json')).open('x') as stream:
            json.dump(dict(run_id=run, predecessor=old['run_id'], members=before),
                      stream, indent=2)
        consumed = []
        protection = restart.launch._read_predecessor_protection

        def observed_protection(*args, **options):
            result = protection(*args, **options)
            rows = result[0] if options.get('recovery') is not None else result
            consumed.append({str(Path(name).relative_to(restart.ROOT)): digest
                             for name, raw, digest, identity in rows})
            return result

        with step.context() as measurement:
            measurement.setattr(restart.launch, '_read_predecessor_protection',
                                observed_protection)
            child_environments = []
            popen = restart.subprocess.Popen
            def observed_popen(command, **options):
                if (len(command) > 1 and command[1] == restart.RR27_PUBLIC_PREFIX +
                        'rr27_public_cash_pending_history_probe'):
                    child_environments.append(dict(options['env']))
                return popen(command, **options)
            measurement.setattr(restart.subprocess, 'Popen', observed_popen)
            record = original_next(env, measurement, capture, run, **kwargs)
        assert len(child_environments) == 1
        directory = env.root / 'launch-attempts' / run
        final_bytes = (directory / 'public-config.json').read_bytes()
        child_config = env.root / run / 'public-config.json'
        assert child_config.read_bytes() == final_bytes
        config = restart.live.strict_json(final_bytes)
        approved = config[restart.equity.APPROVAL]
        seed = restart.live.strict_json((child_config.parent / 'rr27-seed-consumption.json').read_bytes())
        assert seed['run_id'] == approved['run_id'] == run
        assert seed['authorization_ref'] == approved['authorization_ref'] == run + '-auth'
        assert seed['risk_window_id'] == approved['risk_window_id'] == run + '-window'
        reads = record['native_receipts'][0]
        assert [row['reusable_slot']['operation'] for row in reads] == ['observe', 'verify']
        witness = seed['witness']
        preparation = witness['seed_preparation']
        facts = preparation['current_takeover_facts']
        assert hashlib.sha256(restart.live.canonical(facts) + b'\n').hexdigest() == (
            preparation['current_takeover_facts_sha256'])
        assert all(row['restart_preparation']['current_takeover_facts'] == facts for row in reads)
        assert preparation['current_takeover_facts_sha256'] == approved['current_takeover_facts_sha256']
        assert witness['qualify_calls'] == witness['success_calls'] == 1
        assert witness['phase'] == 'SEED' and witness['same_instance'] and witness['success_same_instance']
        assert not any(witness[key] for key in ('receipt_scope', 'recovery', 'success_recovery'))
        assert seed['context_before'] == seed['context_after'] == witness['context_before'] == witness['context_success']
        declared = approved['declared_orders']
        assert seed['context_before']['reconciled_orders'] == declared
        assert all(row['reusable_slot']['cache_before'] == seed['cache_before'] == {
            'bound_orders': [], 'history_proven': []} for row in reads)
        for slot in [row['reusable_slot'] for row in reads] + [seed]:
            counts = slot['transport']
            assert all(counts['rest_success:GET:/orders/' + order] == 3 for order in declared)
            assert all(counts['rest_success:GET:matches:' + order] == 1 for order in declared)
            match_keys = {key.removeprefix('rest_success:GET:matches:') for key in counts
                          if key.startswith('rest_success:GET:matches:') and key != 'rest_success:GET:matches:global'}
            assert match_keys == set(declared)
            detail_keys = {key.removeprefix('rest_success:GET:/orders/') for key in counts
                           if key.startswith('rest_success:GET:/orders/')}
            assert detail_keys == set(declared)
            assert counts['rest_success:GET:matches:global'] > 0
            assert counts['rpc_success:eth_getBlockByNumber'] > 0
            assert not any(value for key, value in counts.items() if key.startswith('rest_request:POST:'))
        account = facts['account_facts']
        baseline = seed['seed_snapshot']
        # The venue opens at K0; the no-trade ledger opens and closes at B.
        settings = config['controlled_run']
        assert settings == env.template['controlled_run']
        assert settings['budget_usdt'] == 98 and settings['max_loss_bps'] == approved['max_loss_bps'] == 2000
        budget = settings['budget_usdt'] * 10**18
        assert approved['budget_atoms'] == seed['context_before']['budget_atoms'] == str(budget)
        assert seed['accounting_cash_atoms'] == str(budget)
        cash = reads[0]['account']['collateral_atoms']
        assert all(row['account']['collateral_atoms'] == row['reusable_slot']['cash_atoms'] == cash
                   and row['account']['gas_atoms'] == account['gas_atoms'] for row in reads)
        assert cash == approved['cash_atoms'] == account['collateral_atoms']
        assert cash == seed['baseline_collateral_atoms'] == baseline['collateral_atoms']
        micros = int(cash) // (5 * 10**12)  # floor 20% directly in micro-USDT
        assert approved['remaining_loss_atoms'] == str(micros * 10**12)
        expected_loss = f'{micros // 10**6}.{micros % 10**6:06d}'.rstrip('0').rstrip('.')
        assert str(config['strategies']['limits']['max_loss_usd']) == expected_loss
        start = restart.equity._time(approved['started_at'])
        deadline = restart.equity._time(approved['deadline_at'])
        child = child_environments[0]
        assert child['BTC5M_RR27_FIXTURE_CASE'] == 'normal-origin'
        assert start == restart.equity._time(record['actual_now']) == restart.equity._time(child['BTC5M_RR27_TEST_UTC'])
        assert all(restart.equity._time(req['test_utc']) == start for req in record['native_requests'][0])
        assert restart.equity._time(approved['not_before']) <= start < restart.equity._time(approved['expires_at'])
        assert deadline == restart.equity._time(child['BTC5M_RR27_TEST_FINISH_UTC'])
        assert deadline - start == restart.dt.timedelta(hours=6)
        assert approved['duration_seconds'] == settings['duration_seconds'] == 21600
        if run == 'rr27-public-n2':
            assert int(cash) == budget and micros == 19_600_000
        else:
            assert run == 'rr27-public-n3' and approved['old_run_id'] == 'rr27-public-n2'
            assert int(cash) == 99_123_459 * 10**12 > budget and micros == 19_824_691
            assert start == windows[0][2] + restart.dt.timedelta(seconds=1)
            assert cash != windows[0][0] and micros != windows[0][1]
        windows.append((cash, micros, deadline))
        ledger = restart.live.strict_json((child_config.parent / 'rr27-independent-ledger.json').read_bytes())
        assert ledger['run_id'] == run and sorted(ledger['seed_orders']) == sorted(declared)
        assert ledger['live_hashes'] == ledger['signed'] == ledger['posted'] == []
        closing = restart.live.strict_json((child_config.parent / 'ended.json').read_bytes())['final_accounting']
        assert closing['cash'] == closing['available'] == closing['nav'] == str(budget)
        assert all(closing[key] == '0' for key in ('cost', 'reserved', 'net_pnl', 'realized', 'unrealized'))
        assert baseline['gas_atoms'] == account['gas_atoms']
        fields = ('token', 'market_id', 'oracle_status', 'trading_status', 'outcome_status', 'payout_millionths')
        project = lambda rows: sorted(tuple(row[key] for key in fields) for row in rows)
        assert project(baseline['settled_zero']) == project(account['settled_zero'])
        assert len({row['token'] for row in account['settled_zero']}) == len(account['settled_zero'])
        assert all(int(row['chain_inventory_atoms']) in (0, int(row['inventory_atoms']))
                   for row in account['settled_zero'])
        assert baseline['complete'] and baseline['positions_explained']
        assert baseline['positions'] == baseline['claimed_win'] == seed['baseline_open_orders'] == []
        assert all(seed[key] == 0 for key in ('attempts', 'claims', 'signatures', 'posts', 'local_holdings', 'local_resting'))
        assert seed['opening_claim_cash'] == '0' and all(int(value) == 0 for value in seed['reservations'])
        reserved = (directory / 'attempt-reserved.json').read_bytes()
        first = (directory / 'reconciliation-pass-1.json').read_bytes()
        assert approved['verified_evidence_sha256'] == hashlib.sha256(reserved).hexdigest()
        assert restart.live.strict_json(reserved)['restart_preparation']['first_read_sha256'] == hashlib.sha256(first).hexdigest()
        if run == 'rr27-public-n2':
            results = []
            for name in ('rr27_seed_budget_plus', 'rr27_seed_budget_minus', 'rr27_history_missing_leg',
                         'rr27_history_extra_hash', 'rr27_history_duplicate_event', 'rr27_final_history_facts'):
                command = [restart.os.environ['R25_NATIVE_TEST_BINARY'], restart.RR27_PUBLIC_PREFIX + name,
                           '--exact', '--ignored', '--nocapture']
                result = restart.subprocess.run(command, env=child_environments[0], capture_output=True)
                results.append(dict(selector=command[1], native_exit=result.returncode,
                    stdout_sha256=hashlib.sha256(result.stdout).hexdigest(),
                    stderr_sha256=hashlib.sha256(result.stderr).hexdigest()))
                restart.put(env.root / (name + '-result.json'), results[-1])
                assert result.returncode == 0 and b'1 passed; 0 failed' in result.stdout, results[-1]
        after = snapshot()
        proof = dict(run_id=run, predecessor=old['run_id'], before=before, after=after,
                     qualification_sources=qualified['qualification']['source_sha256'],
                     actual_protection_reads=consumed,
                     unchanged=before == after)
        path = env.root / (run + '-predecessor-preservation.json')
        with path.open('x') as stream:
            json.dump(proof, stream, indent=2)
        assert before == after
        assert consumed and all(set(row) <= names for row in consumed)
        assert all(before[name]['sha256'] == digest for row in consumed
                   for name, digest in row.items())
        assert record['qualification']['qualification']['source_sha256'] == (
            qualified['qualification']['source_sha256'])
        return record

    monkeypatch.setattr(restart, 'rr27_public_next', measured_next)
    restart.test_rr27_public_e_n2_n3(monkeypatch, capsys)
    assert len(windows) == 2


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


@pytest.mark.parametrize('stage', ['observe', 'verify', 'activate', 'rotate', 'dispatch'])
def test_rr27_rotation_frozen_bytes_rechecked(monkeypatch, capsys, stage):
    """Reject changed, still-valid rotation bytes at the original read/write boundaries."""
    import inspect

    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env, anchor, timeline = restart.rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[:] = [anchor + restart.dt.timedelta(hours=6, seconds=2),
                   anchor + restart.dt.timedelta(hours=12, seconds=2)]
    old_guard = copy.deepcopy(env.collection.record)
    old_activation = restart.guard.ACTIVATION_PATH.read_bytes()
    path = env.root / 'launch-attempts' / old_guard['run_id'] / 'barrier-rotation.json'
    original = path.read_bytes()
    injected, checks = [], []
    original_read = restart.NativeBridge.read
    original_check = restart.launch._recheck_manual_inputs

    def change():
        assert not injected
        path.write_bytes(original + b' ')
        assert restart.live.strict_json(path.read_bytes()) == restart.live.strict_json(original)
        injected.append(stage)

    def read(self, operation, config, output, frame=None):
        result = original_read(self, operation, config, output, frame)
        if operation == stage:
            assert len(self.receipts) == (1 if stage == 'observe' else 2)
            change()
        return result

    def recheck(args, frozen, read_guard, expected_guard, activation):
        stack = inspect.stack()
        caller = stack[1].function
        boundary = ('activate' if caller == '<lambda>' and stack[2].function == 'activate'
                    else 'dispatch' if caller == 'recheck_written' and expected_guard is None
                    else 'rotate' if caller == 'recheck_written' else caller)
        matches = [raw for name, raw, _ in frozen['direct_sources']
                   if restart.ROOT / name == path]
        assert matches == [original]
        checks.append(boundary)
        if boundary == stage and not injected:
            change()
        return original_check(args, frozen, read_guard, expected_guard, activation)

    run = 'rr27-rotation-frozen-' + stage
    with monkeypatch.context() as step:
        step.setattr(restart.NativeBridge, 'read', read)
        step.setattr(restart.launch, '_recheck_manual_inputs', recheck)
        record = restart.rr27_public_next(env, step, capsys, run)
    proof = dict(stage=stage, injected=injected, checks=checks, public=record,
                 original_sha256=hashlib.sha256(original).hexdigest(),
                 changed_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                 guard_readback=copy.deepcopy(env.collection.record),
                 activation_changed=restart.guard.ACTIVATION_PATH.read_bytes() != old_activation)
    restart.put(env.root / (run + '-proof.json'), proof)
    assert injected == [stage] and checks, proof
    assert record['public_exit'] == 1 and json.loads(record['stdout']) == {
        'status': 'REFUSED_NO_RETRY', 'reason': 'RESTART_APPROVAL_DRIFT'}, proof
    assert '_recheck_manual_inputs' in '\n'.join(record['main_errors']), proof
    assert record['cold_reads'] == (1 if stage == 'observe' else 2), proof
    assert record['controller_calls'] == 0 and not (env.root / run).exists(), proof
    assert len(record['cas_attempts']) == int(stage == 'dispatch'), proof
    assert env.collection.record == (None if stage == 'dispatch' else old_guard), proof
    assert proof['activation_changed'] == (stage in ('rotate', 'dispatch')), proof
    assert record['effects'] == ({'activate': ['write_activation'],
                                'rotate': ['write_activation', 'rotate_barrier'],
                                'dispatch': ['write_activation', 'rotate_barrier']}.get(stage, [])), proof
    assert (env.root / 'launch-attempts' / run / 'launch-dispatch.json').exists() == (
        stage == 'dispatch'), proof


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


@pytest.mark.parametrize('stage', ['observe', 'verify', 'seed'])
@pytest.mark.parametrize('fault', [
    'machine_unknown', 'pagination', 'terminal_owner', 'inflight', 'redeemable',
] + ['bool/' + key + '/' + variant
     for key in ('known_entrances_not_concurrent', 'occupancy_known_clear',
                 'funds_ownership_confirmed', 'old_loss_latched', 'other_hard_stop')
     for variant in ('null', 'unknown', 'conflict')])
def test_rr27_current_raw_account_refusals(monkeypatch, capsys, stage, fault):
    """Retain raw-account refusal obligations at each original Current consumer."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env = restart.rr27_ordinary_e_environment(monkeypatch, capsys)
    old_guard = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    env.fault = (stage, fault)
    if fault.startswith('bool/'):
        _, key, variant = fault.split('/')
        short_key = {'known_entrances_not_concurrent': 'entrances',
                     'occupancy_known_clear': 'occupancy', 'funds_ownership_confirmed': 'funds',
                     'old_loss_latched': 'loss', 'other_hard_stop': 'stop'}[key]
        run = 'rr27-raw-' + short_key + '-' + variant + '-' + stage
    else:
        run = 'rr27-raw-' + fault.replace('_', '-') + '-' + stage
    # Fixed original consumer oracles, not values generated from this run.
    reasons = {
        'machine_unknown': ('ReadUnavailable at eth_getBlockByNumber: UNKNOWN_BLOCK',) * 3,
        'pagination': ('READ_UNAVAILABLE:PAGINATION_LOOP',
                       'READ_UNAVAILABLE:PAGINATION_LOOP', 'PAGINATION_LOOP'),
        'terminal_owner': (
            'AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH: '
            'AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH',
            'AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH: '
            'AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH',
            'AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH'),
        'inflight': (
            'RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED: '
            'RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED',
            'RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED: '
            'RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED', 'HISTORY_NOT_CLOSED'),
        'redeemable': ('RESTART_OCCUPANCY_UNKNOWN',) * 3,
    }
    completed = ['observe', 'verify', 'seed'].index(stage)
    if fault.startswith('bool/'):
        _, key, variant = fault.split('/')
        reason = ('RESTART_APPROVAL_DRIFT'
                  if stage != 'observe' and key != 'funds_ownership_confirmed'
                  and variant != 'conflict' else 'RESTART_OCCUPANCY_UNKNOWN')
    else:
        reason = reasons[fault][completed]
    expected = 'NATIVE_REFUSED:' + reason
    try:
        with pytest.raises(ValueError) as refused:
            restart.run_successor(env, monkeypatch, run, 0)
        bridge = env.bridges[-1]
        bridge.finish_refusal()
        responses = [json.loads(line.removeprefix('R25_RESPONSE='))
                     for line in bridge.lines if line.startswith('R25_RESPONSE=')]
        measured = [response for response in responses if 'refused' in response]
        restart.put(env.root / (run + '-proof.json'), {
            'stage': stage, 'fault': fault, 'error': str(refused.value),
            'native_requests': bridge.requests, 'native_receipts': bridge.receipts,
            'native_output': bridge.lines, 'native_exit': bridge.process.returncode,
            'calls': env.calls, 'refusals': measured,
            'guard_readback': copy.deepcopy(env.collection.record),
            'activation_changed': restart.guard.ACTIVATION_PATH.read_bytes() != activation})
        assert str(refused.value) == expected
        assert len(measured) == 1
        assert [request['operation'] for request in bridge.requests] == [
            'observe', 'verify', 'seed'][:completed + 1]
        assert bridge.requests[-1]['fault'] == fault
        assert len(bridge.receipts) == completed
        assert [row['reusable_slot']['operation'] for row in bridge.receipts] == [
            'observe', 'verify'][:completed]
        assert measured[0]['measurement']['signatures'] == 0
        assert measured[0]['measurement']['posts'] == 0
        states = measured[0]['measurement']['runtime_states']
        # for_live validates every mutated safety boolean before r25_seed_broker (Rust:195–207).
        expected_states = int(stage == 'seed' and not fault.startswith('bool/'))
        assert len(states) == expected_states
        assert all(state['attempts'] == state['nonzero_reserves'] == 0
                   and all(int(value) == 0 for value in state['reservations']) for state in states)
        assert env.calls == (['rotate', 'arm', 'seed'] if stage == 'seed' else [])
        assert (env.collection.record == old_guard) == (stage != 'seed')
        assert (restart.guard.ACTIVATION_PATH.read_bytes() == activation) == (stage != 'seed')
        assert not (env.root / (run + '-seed.json')).exists()
        assert not (env.root / (run + '-native-events.txt')).exists()
    finally:
        for bridge in env.bridges:
            bridge.close()


@pytest.mark.parametrize('fault,stage', [
    (fault, stage)
    for fault in ('cash_plus', 'cash_minus', 'gas_q1', 'K0', 'B', 'R',
                  'mode', 'deadline', 'mirror', 'expired', 'replay')
    for stage in ('verify', 'seed')
    if (fault, stage) not in (('cash_plus', 'seed'), ('cash_minus', 'seed'))
])
def test_rr27_current_equity_seed_refusals(monkeypatch, capsys, fault, stage):
    """Exercise remaining historical equity obligations from a legal Current origin."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env = restart.rr27_ordinary_e_environment(monkeypatch, capsys)
    old_guard = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    env.fault = (stage, fault)
    run = 'rr27-equity-' + fault.lower().replace('_', '-') + '-' + stage
    # Original native rejection contract; cash seed already has full-child evidence.
    reason = ('CASH_BUDGET_MISMATCH' if fault in ('cash_plus', 'cash_minus', 'K0') else
              'RESTART_APPROVAL_EXPIRED' if fault == 'expired' else
              'RESTART_APPROVAL_REPLAYED' if fault == 'replay' else 'RESTART_APPROVAL_DRIFT')
    completed = 1 if stage == 'verify' else 2
    try:
        with pytest.raises(ValueError) as refused:
            restart.run_successor(env, monkeypatch, run, 0)
        bridge = env.bridges[-1]
        bridge.finish_refusal()
        responses = [json.loads(line.removeprefix('R25_RESPONSE='))
                     for line in bridge.lines if line.startswith('R25_RESPONSE=')]
        measured = [response for response in responses if 'refused' in response]
        restart.put(env.root / (run + '-proof.json'), {
            'stage': stage, 'fault': fault, 'error': str(refused.value),
            'native_requests': bridge.requests, 'native_receipts': bridge.receipts,
            'native_output': bridge.lines, 'native_exit': bridge.process.returncode,
            'calls': env.calls, 'refusals': measured,
            'guard_readback': copy.deepcopy(env.collection.record),
            'activation_changed': restart.guard.ACTIVATION_PATH.read_bytes() != activation})
        assert str(refused.value) == 'NATIVE_REFUSED:' + reason
        assert len(measured) == 1 and bridge.process.returncode == 0
        assert [request['operation'] for request in bridge.requests] == [
            'observe', 'verify', 'seed'][:completed + 1]
        assert bridge.requests[-1]['fault'] == fault
        assert [row['reusable_slot']['operation'] for row in bridge.receipts] == [
            'observe', 'verify'][:completed]
        measurement = measured[0]['measurement']
        assert measurement['signatures'] == measurement['posts'] == 0
        states = measurement['runtime_states']
        assert len(states) == int(stage == 'seed' and fault in (
            'gas_q1', 'K0', 'identity', 'deployment', 'old-activation', 'old-candidate', 'signer'))
        assert all(state['attempts'] == state['nonzero_reserves'] == 0
                   and all(int(value) == 0 for value in state['reservations']) for state in states)
        assert env.calls == (['rotate', 'arm', 'seed'] if stage == 'seed' else [])
        assert (env.collection.record == old_guard) == (stage != 'seed')
        assert (restart.guard.ACTIVATION_PATH.read_bytes() == activation) == (stage != 'seed')
        assert not (env.root / (run + '-seed.json')).exists()
        assert not (env.root / (run + '-native-events.txt')).exists()
    finally:
        for bridge in env.bridges:
            bridge.close()


@pytest.mark.parametrize('delivery', ['raw-only', 'raw-and-projection'])
def test_rr27_current_read_slot_replay(monkeypatch, capsys, delivery):
    """Deliver the actual first read again at slot two; original validators must refuse."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env, anchor, timeline = restart.rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[:] = [anchor + restart.dt.timedelta(hours=6, seconds=2),
                   anchor + restart.dt.timedelta(hours=12, seconds=2)]
    old_guard = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    original_read = restart.NativeBridge.read
    originals = {}
    injected = []

    def replay(bridge, operation, config, output, frame=None):
        value = original_read(bridge, operation, config, output, frame)
        originals[operation] = {'raw': output.read_bytes(), 'projection': copy.deepcopy(value)}
        if operation == 'verify':
            assert originals['observe']['raw'] != originals['verify']['raw']
            output.write_bytes(originals['observe']['raw'])
            injected.append(operation)
            if delivery == 'raw-and-projection':
                return copy.deepcopy(originals['observe']['projection'])
        return value

    monkeypatch.setattr(restart.NativeBridge, 'read', replay)
    run = 'rr27-read-replay-' + delivery
    record = restart.rr27_public_next(env, monkeypatch, capsys, run)
    restart.put(env.root / (run + '-proof.json'), {
        'public': record, 'delivery': delivery, 'injected': injected,
        'original_reads': {key: {'raw_sha256': hashlib.sha256(value['raw']).hexdigest(),
                                'projection': value['projection']}
                           for key, value in originals.items()},
        'delivered_raw_sha256': hashlib.sha256(originals['observe']['raw']).hexdigest()})
    result = json.loads(record['stdout'])
    reason = 'RECONCILIATION_DRIFT' if delivery == 'raw-only' else 'LAUNCH_PREPARATION_FAILED'
    status = 'REFUSED_NO_RETRY' if delivery == 'raw-only' else 'STOPPED_NO_RETRY'
    assert record['public_exit'] == 1 and result == {'status': status, 'reason': reason}, record
    stack = '\n'.join(record['main_errors'])
    assert ('_restart_fresh' if delivery == 'raw-only' else 'verify_preparation') in stack
    assert ('RECONCILIATION_DRIFT' if delivery == 'raw-only' else
            'ValueError: RESTART_APPROVAL_DRIFT') in stack
    assert injected == ['verify'] and record['cold_reads'] == 2
    assert record['controller_calls'] == 0 and record['effects'] == record['cas_attempts'] == []
    assert env.collection.record == old_guard
    assert restart.guard.ACTIVATION_PATH.read_bytes() == activation
    assert not (env.root / run).exists()


@pytest.mark.parametrize('fault', [
    'source-union17', 'source-samepath-conflict', 'source-missing', 'source-ancestor-link'])
def test_current_source_closure(monkeypatch, capsys, fault):
    """Rebind the four archived input faults to the legal Current public origin."""
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env, anchor, timeline = restart.rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[:] = [anchor + restart.dt.timedelta(hours=6, seconds=2),
                   anchor + restart.dt.timedelta(hours=12, seconds=2)]
    old_guard = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    run = 'rr27-' + fault
    injected = []

    def mutate():
        source = env.root / (run + '-safety')
        path = source / 'attempt-reserved.json'
        safety = restart.live.strict_json(path.read_bytes())
        if fault == 'source-union17':
            for index in range(17 - len(safety['source_evidence_sha256'])):
                extra = source / ('public-' + str(index) + '.json')
                restart.put(extra, {'fixture': index})
                safety['source_evidence_sha256'].append({
                    'path': extra.name, 'sha256': hashlib.sha256(extra.read_bytes()).hexdigest()})
            path.write_bytes(restart.live.canonical(safety) + b'\n')
        elif fault == 'source-samepath-conflict':
            safety['source_evidence_sha256'].append({'path': 'operator.json', 'sha256': 'f' * 64})
            path.write_bytes(restart.live.canonical(safety) + b'\n')
        elif fault == 'source-missing':
            (source / 'operator.json').unlink()
        else:
            moved = source.with_name(source.name + '-moved')
            source.rename(moved)
            source.symlink_to(moved, target_is_directory=True)
        injected.append(fault)

    record = restart.rr27_public_next(env, monkeypatch, capsys, run, before_main=mutate)
    restart.put(env.root / (run + '-proof.json'), {
        'public': record, 'fault': fault, 'injected': injected,
        'guard_readback': copy.deepcopy(env.collection.record),
        'activation_unchanged': restart.guard.ACTIVATION_PATH.read_bytes() == activation})
    assert injected == [fault]
    assert record['public_exit'] == 1 and record['cold_reads'] == record['controller_calls'] == 0
    status = 'STOPPED_NO_RETRY' if fault == 'source-missing' else 'REFUSED_NO_RETRY'
    reason = ('LAUNCH_PREPARATION_FAILED' if fault == 'source-missing' else
              'RESTART_OCCUPANCY_UNKNOWN' if fault == 'source-ancestor-link' else
              'RESTART_APPROVAL_DRIFT')
    assert json.loads(record['stdout']) == {'status': status, 'reason': reason}, record
    assert '_read_startup_safety' in '\n'.join(record['main_errors'])
    assert record['native_requests'] == record['native_receipts'] == []
    assert record['effects'] == record['cas_attempts'] == []
    assert env.collection.record == old_guard
    assert restart.guard.ACTIVATION_PATH.read_bytes() == activation
    assert not (env.root / run).exists()


@pytest.mark.parametrize('fault,stage', [
    (fault, stage) for fault in (
        'identity', 'chain', 'account-mode', 'signer', 'deployment',
        'old-candidate', 'old-activation', 'declaration')
    for stage in ('observe', 'verify', 'seed')
    if not (fault == 'declaration' and stage in ('verify', 'seed'))])
def test_rr27_current_identity_field_refusals(monkeypatch, capsys, stage, fault):
    """Keep original per-field faults, without replaying aggregate identity/declaration tests."""
    if stage != 'observe':
        test_rr27_current_equity_seed_refusals(monkeypatch, capsys, fault=fault, stage=stage)
        return
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env = restart.rr27_ordinary_e_environment(monkeypatch, capsys)
    old_guard = copy.deepcopy(env.collection.record)
    activation = restart.guard.ACTIVATION_PATH.read_bytes()
    env.fault = (stage, fault)
    run = 'rr27-identity-' + fault
    python_binding = fault in ('deployment', 'old-candidate', 'old-activation')
    try:
        reason = ('RESTART_APPROVAL_DRIFT' if python_binding else
                  'NATIVE_REFUSED:InvalidInput at run_context: RESTART_APPROVAL_DRIFT'
                  if fault in ('identity', 'signer') else 'NATIVE_REFUSED:RESTART_APPROVAL_DRIFT')
        with pytest.raises(ValueError) as refused:
            restart.run_successor(env, monkeypatch, run, 0)
        assert str(refused.value) == reason
        bridge = env.bridges[-1]
        bridge.finish_refusal()
        restart.put(env.root / (run + '-proof.json'), {
            'stage': stage, 'fault': fault, 'error': str(refused.value),
            'python_binding_after_native_observe': python_binding,
            'native_requests': bridge.requests, 'native_receipts': bridge.receipts,
            'native_lines': bridge.lines, 'native_exit': bridge.process.returncode})
        assert [row['operation'] for row in bridge.requests] == ['observe']
        assert [row['reusable_slot']['operation'] for row in bridge.receipts] == (
            ['observe'] if python_binding else [])
        assert env.calls == [] and env.collection.record == old_guard
        assert restart.guard.ACTIVATION_PATH.read_bytes() == activation
        assert not (env.root / (run + '-seed.json')).exists()
        assert not (env.root / (run + '-native-events.txt')).exists()
    finally:
        for bridge in env.bridges:
            bridge.close()


@pytest.mark.parametrize('stage', [
    pytest.param('verify', id='declaration-verify'),
    pytest.param('seed', id='declaration-seed'),
])
def test_rr27_declaration_early_refusal(monkeypatch, capsys, stage):
    """Retain the original declaration entry and measure its first binding refusal."""
    import test_btc5m_startup_equity as inputs

    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    environment = restart.rr27_ordinary_e_environment
    mutate = inputs.n25_mutate_native_input
    close = restart.NativeBridge.close
    observed = {}
    mutations = []

    def measured_environment(patch, capture):
        env = environment(patch, capture)
        old = copy.deepcopy(env.collection.record)
        activation = restart.guard.ACTIVATION_PATH.read_bytes()
        observed.update(env=env, old=old, activation=activation)

        def before_main(args):
            observed['trace'] = restart.rr27_handoff_injection(
                patch, 'positive', args, env.collection, old, activation,
                env.bridges[-1], env.calls, env.guard_reads)[1]

        env.before_main = before_main
        return env

    def measured_mutation(config, frame, fault):
        before = json.loads(config.read_bytes())
        changed, changed_frame = mutate(config, frame, fault)
        after = json.loads(changed.read_bytes())
        mutations.append(dict(fault=fault, before=before, after=after))
        assert fault == 'declaration' and frame is changed_frame is None
        expected = copy.deepcopy(before)
        approval = expected[restart.equity.APPROVAL]
        approval['current_takeover_evidence']['declared_orders'] = ['0x' + '9' * 64]
        approval['declared_orders'] = ['0x' + '9' * 64]
        assert after == expected
        return changed, changed_frame

    def measured_close(bridge):
        try:
            if getattr(bridge, 'refusal', None) is not None and bridge.process.poll() is None:
                bridge.finish_refusal()
        finally:
            close(bridge)

    monkeypatch.setattr(restart, 'rr27_ordinary_e_environment', measured_environment)
    monkeypatch.setattr(inputs, 'n25_mutate_native_input', measured_mutation)
    monkeypatch.setattr(restart.NativeBridge, 'close', measured_close)
    restart.test_rr27_current_native_cold_safety(
        monkeypatch, capsys, stage=stage, fault='declaration')

    env, trace = observed['env'], observed['trace']
    bridge = env.bridges[-1]
    responses = [json.loads(line.removeprefix('R25_RESPONSE='))
                 for line in bridge.lines if line.startswith('R25_RESPONSE=')]
    refused = [row for row in responses if 'refused' in row]
    completed = 1 if stage == 'verify' else 2
    proof = dict(stage=stage, fault='declaration', mutations=mutations,
                 native_requests=bridge.requests, native_receipts=bridge.receipts,
                 native_output=bridge.lines, native_exit=bridge.process.returncode,
                 refusals=refused, calls=env.calls, effects=trace['effects'],
                 cas_queries=trace['queries'], guard_before=observed['old'],
                 guard_after=copy.deepcopy(env.collection.record),
                 published_sha256=[hashlib.sha256(raw).hexdigest()
                                   for raw in trace['published']],
                 activation_changed=restart.guard.ACTIVATION_PATH.read_bytes()
                                    != observed['activation'])
    with (env.root / ('rr27-declaration-' + stage + '-proof.json')).open('x') as stream:
        json.dump(proof, stream, indent=2)
    assert len(mutations) == len(refused) == 1 and bridge.process.returncode == 0
    assert refused[0]['refused'] == 'RESTART_APPROVAL_DRIFT'
    measurement = refused[0]['measurement']
    assert measurement['signatures'] == measurement['posts'] == 0
    assert measurement['runtime_states'] == []
    assert 'RR27_VERIFY_FOR_LIVE=Err(ApprovalDrift)' in ''.join(bridge.lines)
    assert [row['operation'] for row in bridge.requests] == ['observe', 'verify', 'seed'][:completed + 1]
    assert [row['fault'] for row in bridge.requests] == [''] * completed + ['declaration']
    assert trace['queries'] == ([observed['old']] if stage == 'seed' else [])
    assert len(trace['published']) == int(stage == 'seed')
    assert not Path(bridge.requests[-1]['output']).exists()
    assert not (env.root / 'rr27-current-cold-refuse-native-events.txt').exists()


@pytest.mark.parametrize('stage,name', [
    pytest.param(1, 'attempt-reserved.json', id='1-attempt-reserved.json'),
    pytest.param(2, 'attempt-reserved.json', id='2-attempt-reserved.json'),
    pytest.param(3, 'attempt-reserved.json', id='3-attempt-reserved.json'),
    pytest.param(4, 'attempt-reserved.json', id='4-attempt-reserved.json'),
    pytest.param(5, 'attempt-reserved.json', id='5-attempt-reserved.json'),
    pytest.param(1, 'reconciliation-pass-1.json', id='1-reconciliation-pass-1.json'),
    pytest.param(2, 'reconciliation-pass-1.json', id='2-reconciliation-pass-1.json'),
    pytest.param(3, 'reconciliation-pass-1.json', id='3-reconciliation-pass-1.json'),
    pytest.param(4, 'reconciliation-pass-1.json', id='4-reconciliation-pass-1.json'),
    pytest.param(5, 'reconciliation-pass-1.json', id='5-reconciliation-pass-1.json'),
])
def test_rr27_current_write_before_seed(monkeypatch, capsys, stage, name):
    """Change one actual source byte sequence at a measured production recheck."""
    import inspect

    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    env, anchor, timeline = restart.rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[:] = [anchor + restart.dt.timedelta(hours=6, seconds=2),
                   anchor + restart.dt.timedelta(hours=12, seconds=2)]
    old_guard = copy.deepcopy(env.collection.record)
    old_activation = restart.guard.ACTIVATION_PATH.read_bytes()
    run = 'rr27-write-before-' + str(stage) + '-' + name.removesuffix('.json')
    fresh_reads, checks, mutations = [], [], []
    original_fresh = restart.launch._restart_fresh
    original_check = restart.launch._recheck_manual_inputs

    def fresh(value, output, *args, **kwargs):
        result = original_fresh(value, output, *args, **kwargs)
        raw = Path(output).read_bytes()
        fresh_reads.append(dict(path=str(output), sha256=hashlib.sha256(raw).hexdigest()))
        return result

    def check(args, frozen, read_guard, expected_guard, activation):
        stack = inspect.stack()
        caller = stack[1].function
        owner = stack[2].function
        if caller == '<lambda>' and owner == '_prepare_startup_equity':
            boundary = len(fresh_reads)
            assert boundary in (1, 2)
        elif caller == '<lambda>' and owner == 'activate':
            boundary = 3
        else:
            assert caller == 'recheck_written' and owner in ('rotate', 'dispatch')
            boundary = 4 if owner == 'rotate' else 5
        assert boundary == len(checks) + 1
        source = Path(args.startup_source_root) / args.takeover_ref
        first_path = source / 'reconciliation-pass-1.json'
        # The successful first _restart_fresh consumed precisely this source,
        # not the later same-named copy in the new launch-attempt directory.
        assert Path(fresh_reads[0]['path']) == first_path
        assert getattr(args, 'startup_recovery_input', None) is None
        row = dict(boundary=boundary, caller=caller, owner=owner,
                   caller_line=stack[1].lineno, owner_line=stack[2].lineno,
                   successful_reads=len(fresh_reads),
                   startup_verified_files=[str(path) for path, _, _ in
                                           getattr(args, 'startup_verified_files', ())],
                   guard=copy.deepcopy(env.collection.record),
                   activation_changed=restart.guard.ACTIVATION_PATH.read_bytes() != old_activation)
        checks.append(row)
        if boundary == stage:
            assert not mutations
            path = source / name
            raw = path.read_bytes()
            if name == 'reconciliation-pass-1.json':
                assert hashlib.sha256(raw).hexdigest() == fresh_reads[0]['sha256']
            else:
                assert restart.live.strict_json(raw) == frozen['safety']
            info = path.stat()
            assert path.is_file() and not path.is_symlink() and info.st_nlink == 1
            with (env.root / (run + '-before.json')).open('xb') as stream:
                stream.write(raw)
            with path.open('ab') as stream:
                stream.write(b'\n')
            changed = path.read_bytes()
            assert changed == raw + b'\n'
            with (env.root / (run + '-after.json')).open('xb') as stream:
                stream.write(changed)
            assert restart.live.strict_json(changed) == restart.live.strict_json(raw)
            mutation = dict(path=str(path), first_slot_path=str(first_path),
                            source_root=str(args.startup_source_root), takeover_ref=args.takeover_ref,
                            boundary=boundary, before_sha256=hashlib.sha256(raw).hexdigest(),
                            after_sha256=hashlib.sha256(changed).hexdigest(),
                            inode_before=info.st_ino, inode_after=path.stat().st_ino,
                            semantic_unchanged=True, appended_lf=1)
            mutations.append(mutation)
            with (env.root / (run + '-mutation.json')).open('x') as stream:
                json.dump(mutation, stream, indent=2)
        try:
            result = original_check(args, frozen, read_guard, expected_guard, activation)
        except Exception as error:
            row.update(outcome='raised', error_type=type(error).__name__, reason=str(error))
            raise
        row['outcome'] = 'returned'
        return result

    with monkeypatch.context() as step:
        step.setattr(restart.launch, '_restart_fresh', fresh)
        step.setattr(restart.launch, '_recheck_manual_inputs', check)
        record = restart.rr27_public_next(env, step, capsys, run)
    proof = dict(stage=stage, name=name, mutations=mutations, checks=checks,
                 successful_fresh_reads=fresh_reads, public=record,
                 guard_before=old_guard, guard_after=copy.deepcopy(env.collection.record),
                 activation_changed=restart.guard.ACTIVATION_PATH.read_bytes() != old_activation,
                 new_run_exists=(env.root / run).exists(),
                 started_exists=(env.root / run / 'started.json').exists(),
                 dispatch_exists=(env.root / 'launch-attempts' / run / 'launch-dispatch.json').exists())
    with (env.root / (run + '-proof.json')).open('x') as stream:
        json.dump(proof, stream, indent=2)
    assert len(mutations) == 1 and mutations[0]['boundary'] == stage
    assert record['public_exit'] == 1 and json.loads(record['stdout']) == {
        'status': 'REFUSED_NO_RETRY', 'reason': 'RESTART_APPROVAL_DRIFT'}
    assert len(checks) == stage
    errors = '\n'.join(record['main_errors'])
    if stage == 1 and name == 'reconciliation-pass-1.json':
        assert checks[-1]['outcome'] == 'returned' and '_prepare_startup_equity' in errors
    else:
        assert checks[-1]['outcome'] == 'raised' and '_recheck_manual_inputs' in errors
        assert checks[-1]['reason'] == 'RESTART_APPROVAL_DRIFT'
    assert record['cold_reads'] == len(fresh_reads) == (1 if stage == 1 else 2), proof
    assert [row['operation'] for row in record['native_requests'][0]] == (
        ['observe'] if stage == 1 else ['observe', 'verify']), proof
    assert len(record['native_receipts'][0]) == len(fresh_reads), proof
    assert all(receipt['reusable_slot'][key] == 0
               for receipt in record['native_receipts'][0]
               for key in ('reserves', 'signatures', 'posts')), proof
    assert record['controller_calls'] == 0 and not proof['new_run_exists'], proof
    assert not proof['started_exists'], proof
    assert len(record['cas_attempts']) == int(stage == 5), proof
    assert env.collection.record == (None if stage == 5 else old_guard), proof
    assert proof['activation_changed'] == (stage >= 4), proof
    assert record['effects'] == ([] if stage <= 2 else ['write_activation']
                                 if stage == 3 else ['write_activation', 'rotate_barrier']), proof
    # write_activation is entered before its own publication check at stage 3.
    assert proof['dispatch_exists'] == (stage == 5), proof


@pytest.mark.parametrize('case', [
    pytest.param('expiry-unknown', id='verified'),
    pytest.param('expiry-unknown-unproven', id='unproven'),
])
def test_rr27_supervised_unknown_planned_expiry(monkeypatch, capsys, case):
    """Only verified execution can release the reserve; neither window can restart."""
    verified = case == 'expiry-unknown'
    relative = 'tools/predictfun/tests/' + Path(__file__).name
    monkeypatch.setattr(restart.control, 'LIVE_PATHS',
                        tuple(sorted(set(restart.control.LIVE_PATHS) | {relative})))
    anchor, timeline = restart.rr27_test_timeline(monkeypatch)
    monkeypatch.setenv('RR27_EXPIRY_TEST_CASE', case)
    env = restart.bootstrap_public_history(monkeypatch)
    capsys.readouterr()
    run = env.collection.record['run_id']
    directory = env.root / run
    record = restart.live.read_live_run(directory)
    assert record['status'] == 'INCOMPLETE' and record['reasons'] == ['FACT_INCOMPLETE']
    assert record['run_id'] == run and record['events'][-1]['event_kind'] == 'final'
    ended, final = record['ended'], record['events'][-1]
    assert ended == restart.live.strict_json((directory / 'ended.json').read_bytes())
    assert ended['exit_facts'] == dict(launcher_exit=0, child_returncode=0,
        child_signal=None, forced_cleanup=False, stop_reason='FACT_INCOMPLETE')
    assert ended['incomplete_reason'] == 'FACT_INCOMPLETE'
    assert ended['incomplete_detail'] is final['payload']['stop_detail'] is None
    assert final['payload']['run_status'] == ('STOPPED' if verified else 'INCOMPLETE')
    for key, expected in (('execution_complete', verified), ('cash_complete', False),
                          ('audit_complete', True), ('takeover_required', True)):
        assert ended[key] is expected and final['payload'][key] is expected
    accounting = ended['final_accounting']
    assert accounting == final['accounting']
    assert accounting['status'] == 'INCOMPLETE' and accounting['reason'] == 'FACT_INCOMPLETE'
    assert accounting['loss_latched'] is False
    ledger = json.loads((directory / 'rr27-independent-ledger.json').read_bytes())
    assert ledger['run_id'] == run
    assert len(ledger['signed']) == len(ledger['posted']) == len(ledger['live_hashes']) == 1
    signed_hash = ledger['live_hashes'][0]
    unresolved = final['payload']['unresolved']
    assert ledger['signed'][0]['hash'] == ledger['posted'][0]['data']['order']['hash'] == signed_hash
    assert signed_hash not in ledger['seed_orders']
    if verified:
        assert unresolved == [] and accounting['reserved'] == '0'
    else:
        assert int(accounting['reserved']) > 0
        assert len(unresolved) == 1 and unresolved[0]['signed_hash'] == signed_hash
        assert unresolved[0]['closure'] == 'UNPROVEN' and unresolved[0]['reason'] == 'FACT_INCOMPLETE'
        assert unresolved[0]['reserved_atoms'] == accounting['reserved']
    orders = [event for event in record['events'] if event['event_kind'] == 'order']
    assert orders[-1]['payload']['submission'] == 'UNKNOWN'
    assert {event['payload']['signed_hash'] for event in orders} == {signed_hash}
    log = (directory / 'run-log.txt').read_text()
    assert log.count('RR27_SYNTHETIC_POST_RESPONSE_LOST delegated_success=true ') == 1
    measurements = {}
    for name in ('RETAINED', 'AT_DEADLINE', 'FINISH', 'FINISH_ACCOUNT_READ'):
        prefix = 'RR27_UNKNOWN_' + name + '='
        rows = [json.loads(line.split(prefix, 1)[1]) for line in log.splitlines() if prefix in line]
        assert len(rows) == 1
        measurements[name] = rows[0]
    retained, deadline, finished, read = (measurements[name] for name in
                                        ('RETAINED', 'AT_DEADLINE', 'FINISH', 'FINISH_ACCOUNT_READ'))
    for measurement in (retained, deadline, finished):
        assert measurement['signed'] == measurement['posted'] == 1
    assert len(retained['reserved']) == 1 and int(retained['reserved'][0]) > 0
    assert deadline['reserved'] == retained['reserved']
    assert finished['reserved'] == [accounting['reserved']]
    if not verified:
        assert finished['reserved'] == deadline['reserved']
    ack = [event for event in orders if event['event_seq'] == retained['ack_seq']]
    assert len(ack) == 1 and ack[0]['payload']['signed_hash'] == retained['ack_hash'] == signed_hash
    assert ack[0]['payload']['attempt_phase'] == 'PREPARED'
    assert ack[0]['payload']['submission'] == 'NOT_SUBMITTED'
    assert retained['submission'] == 'UNKNOWN' and finished['emitter_finished'] is True
    assert deadline['first_reason'] == 'FACT_INCOMPLETE'
    assert restart.dt.datetime.fromisoformat(deadline['utc'].replace('Z', '+00:00')) == timeline[1]
    assert deadline['elapsed_ms'] >= 21600000
    assert read['signed_hash'] == signed_hash and read['order_reads'] > 0
    assert (read['account_requests'] > 0) is verified
    assert ('eth_getBalance' in read['rpc_calls']) is verified
    unknown = [event for event in orders if event['payload']['submission'] == 'UNKNOWN']
    assert [event['payload']['diagnostic']['stage'] for event in unknown] == ['SEND_PERMIT', 'POST']
    assert unknown[-1]['payload']['diagnostic']['detail'] == 'SUBMISSION_UNKNOWN'
    assert ack[0]['event_seq'] < unknown[0]['event_seq']
    assert all(event['accounting']['reserved'] == deadline['reserved'][0] for event in unknown)
    attempt = ack[0]['payload']['attempt_id']
    gross = ack[0]['payload']['request_gross_atoms']
    events = record['events']
    executions = [event for event in events if event['event_kind'] == 'execution']
    releases = [event for event in events if event['event_kind'] == 'reservation'
                and event['payload']['action'] == 'RELEASE']
    stops = [event for event in events if event['event_kind'] == 'stop']
    assert executions and len(stops) == 1 and stops[0]['payload']['reason'] == 'FACT_INCOMPLETE'
    assert stops[0]['accounting']['reserved'] == deadline['reserved'][0]
    assert unknown[-1]['event_seq'] < stops[0]['event_seq'] < executions[0]['event_seq']
    reconciled = [event for event in events if event['event_kind'] == 'reconciliation'
                  and event['event_seq'] > stops[0]['event_seq']]
    assert int(gross) > 0 and finished['takeover_required'] is True
    for event in executions:
        execution = event['payload']
        assert execution['signed_hash'] == signed_hash and execution['attempt_id'] == attempt
        assert execution['quantity_class'] == 'FULL' and execution['gross_q_atoms'] == gross
        assert event['accounting']['reserved'] == accounting['reserved']
    if verified:
        assert read['before'] != read['after'] and read['missing_pages'] == 0
        assert read['checked_at'] == deadline['utc'] and read['checked_elapsed_ms'] == deadline['elapsed_ms']
        assert 'eth_getBlockByNumber' in read['rpc_calls']
        assert len(executions) >= 2 and len(releases) == 1
        first = executions[0]['payload']
        release = releases[0]['payload']
        assert release['attempt_id'] == attempt and release['remaining_atoms'] == '0'
        assert release['worst_cash_atoms'] == deadline['reserved'][0]
        assert executions[0]['event_seq'] < releases[0]['event_seq'] < executions[1]['event_seq']
        assert reconciled[-1]['event_seq'] > executions[-1]['event_seq']
        assert all(event['payload']['scope'] == 'RUNTIME' and event['payload']['complete']
                   and restart.live.timestamp(event['payload']['checked_at']) == timeline[1]
                   for event in reconciled)
        generation = 0
        for index, event in enumerate(executions):
            execution = event['payload']
            assert execution['generation'] > generation
            generation = execution['generation']
            assert execution['pages_complete'] and execution['closure'] == 'FINAL'
            assert execution['final_gross_q_atoms'] == execution['accounting_gross_q_atoms'] == gross
            assert execution['settlement_status'] == 'MATCHED' and execution['reason'] == 'NONE'
            assert execution['tx_hash'] == first['tx_hash'] is not None
            assert execution['facts'] == first['facts']
            assert all(field['status'] == 'KNOWN' and field['coverage_gross_atoms'] == gross
                       for field in execution['facts'].values())
            expected = {'gross_q_atoms': gross, **{name + '_atoms': field['atoms']
                        for name, field in first['facts'].items() if name != 'vwap'}}
            assert execution['delta'] == (expected if not index else dict.fromkeys(expected, '0'))
        assert read['after']['generations'][attempt] == generation
    else:
        assert read['missing_pages'] > 0 and read['finish_ms'] < 1000
        assert read['before'] == read['after']
        assert read['checked_at'] != deadline['utc'] and read['checked_elapsed_ms'] != deadline['elapsed_ms']
        assert not reconciled and not releases and unresolved[0]['attempt_id'] == attempt
        for event in executions:
            execution = event['payload']
            assert not execution['pages_complete'] and execution['closure'] == 'UNPROVEN'
            assert execution['final_gross_q_atoms'] is execution['accounting_gross_q_atoms'] is None
            assert execution['reason'] == 'FACT_INCOMPLETE' and execution['settlement_status'] == 'UNVERIFIED'
            assert all(field['status'] == 'UNKNOWN' for field in execution['facts'].values())
            assert all(value is None for value in execution['delta'].values())
    handoff = events[-2]
    assert handoff['event_kind'] == 'recovery' and handoff['payload']['state'] == 'HANDOFF'
    assert handoff['payload']['reason'] == 'FACT_INCOMPLETE'
    assert handoff['event_seq'] > executions[-1]['event_seq']
    assert len(env.children) == 1 and env.children[0].returncode == 0
    assert [row['reusable_slot']['operation'] for row in env.readers[0].receipts] == ['observe', 'verify']
    seed = json.loads((directory / 'rr27-seed-consumption.json').read_bytes())
    assert seed['run_id'] == run and seed['witness']['phase'] == 'SEED'
    old_guard, activation = copy.deepcopy(env.collection.record), restart.guard.ACTIVATION_PATH.read_bytes()
    before = {name: (directory / name).read_bytes() for name in
              ('started.json', 'public-config.json', 'live-context.json', 'events.jsonl', 'ended.json')}
    calls = []

    def observe(owner, name):
        original = getattr(owner, name)
        def measured(*args, **kwargs):
            calls.append(name)
            return original(*args, **kwargs)
        monkeypatch.setattr(owner, name, measured)

    for owner, name in ((restart.launch, 'main'), (restart.control, 'run'),
                        (restart.control.local_signer, 'reconcile_account'),
                        (env.collection, 'delete_one'), (env.collection, 'insert_one')):
        observe(owner, name)
    timeline[0] = timeline[1]
    successor = 'rr27-unknown-refused-next'
    # rr27_public_next must fail its real launcher predecessor precheck, before public main.
    with pytest.raises(restart.launch.Refused) as refused:
        restart.rr27_public_next(env, monkeypatch, capsys, successor)
    assert str(refused.value) == 'HISTORY_REQUIRES_TAKEOVER'
    assert type(refused.value) is restart.launch.Refused and calls == []
    # Pin the original call sites and innermost raise, not another same-code refusal.
    site = refused.value.__traceback__
    for function, line in ((restart.rr27_public_next, 2506),
                           (restart.launch._qualify_predecessor, 1448),
                           (restart.launch._stopped_window, 1389 if verified else 1396)):
        assert site is not None
        site = site.tb_next
        assert site is not None and site.tb_frame.f_code is function.__code__
        assert site.tb_lineno == line
    assert site is not None and site.tb_next is None
    fact = site.tb_frame.f_locals.__getitem__
    assert fact('run') == run and fact('ended') == ended and fact('relations').final == final
    assert fact('final') == final['payload'] and fact('accounting') == accounting
    assert fact('latest') == {signed_hash: 'UNKNOWN'}
    schema = fact('public')[restart.launch.RESTART_KEY]['schema_version']
    assert fact('current') is True and schema == 'btc5m-manual-restart/3'
    assert fact('budget') == fact('anchor') > 0 and fact('seed_budget') is None
    if verified:
        assert fact('kind') == 'REFUSE' and 'execution' in fact('event_kinds')
        gate = 'kind == REFUSE'
    else:
        assert fact('kind') == 'UNFILLED_ORDER' and fact('unresolved') == unresolved
        gate = 'seed_budget is None'  # First true operand at 1384, before the order check.
    reached = dict(run_id=run, kind=fact('kind'), signed_hash=signed_hash,
                   submission=fact('latest')[signed_hash], reserved_atoms=accounting['reserved'],
                   schema=schema, gate=gate, raise_line=site.tb_lineno)
    assert env.collection.record == old_guard
    assert restart.guard.ACTIVATION_PATH.read_bytes() == activation
    assert all((directory / name).read_bytes() == raw for name, raw in before.items())
    assert len(env.children) == len(env.readers) == 1
    assert not (env.root / successor).exists()
    assert not (env.root / 'launch-attempts' / successor).exists()
    restart.put(env.root / 'rr27-supervised-unknown-proof.json', dict(
        independent_anchor=anchor.isoformat(), scheduled_finish=timeline[1].isoformat(),
        measurements=measurements, ended=ended, final=final, reached=reached,
        qualification_error=str(refused.value), stage='launcher-predecessor-precheck-before-main',
        downstream_calls=calls, native_child_exit=env.children[0].returncode))
