"""RR26 original consumers, isolated public storage and native synthetic transport only."""
import copy
import contextlib
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import btc5m_control as control
import btc5m_launch as launch
import btc5m_live_events as live
import btc5m_live_guard as guard
import btc5m_pre_send_exit_recovery as recovery
import btc5m_startup_equity as equity
from test_btc5m_startup_equity import intent, n25_safety

SELECTOR = 'bot::runtime::live_control::startup_history::startup_equity::current_takeover::n25_entry_native_probe'
# Derive from this source, not a control.BOT temporarily patched by another fixture.
ROOT = Path(__file__).resolve().parents[3].parents[4]


def put(path, value):
    """Create a public fixture once, retaining its canonical original bytes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    live._create_file(path, value if isinstance(value, bytes) else live.canonical(value) + b'\n')


@pytest.mark.parametrize('fault', [None, 'missing-incident', 'extra-declaration', 'ancestor-activation',
    'activate-first-read', 'rotate-first-read', 'dispatch-first-read', 'verify-invalid-bound', 'seed-invalid-bound',
    'source-byte', 'source-stat', 'producer-index', 'first-read-before-record'])
def test_rr27_archived_complete_main(monkeypatch, fault):
    """L1: readonly archived bytes; finite TEST_FIXTURE guard/operator and raw machine inputs.

    Run each parameter in a fresh canonical bwrap overlay, never the host ROOT.
    """
    _archived_main(monkeypatch, fault)


@pytest.mark.parametrize('stage', ['verify-invalid-bound', 'seed-invalid-bound'])
def test_r28_archived_late_refusal(monkeypatch, stage):
    """Exercise a real cold-slot fault separately from the retired entry."""
    _archived_main(monkeypatch, 'r28-empty', broker_probe=stage)


@pytest.mark.parametrize('case', ['r28-empty','r28-transfer','r28-open'])
def test_r28_native_first(monkeypatch, case):
    """Exercise both native cold slots up to the controller boundary, never start a child."""
    _archived_main(monkeypatch, case)


@pytest.mark.parametrize('case', ['r28-empty','r28-transfer'])
def test_r28_broker_handoff(monkeypatch, case):
    """One launcher/guard/store chain; only the isolated libtest consumes the pipe."""
    _archived_main(monkeypatch, case, broker_probe=True)


@pytest.mark.parametrize('stage', ['allow', 'withdraw', 'expire', 'disconnect', 'lostlock',
    'caszero', 'castwo', 'casunknown', 'casbool', 'casread', 'armread', 'context',
    'verify', 'publish', 'rotate', 'dispatch', 'handoff', 'store', 'popen'])
def test_r28_control_boundary(monkeypatch, stage):
    """One fresh overlay and one real launch attempt per independent control fault."""
    _archived_main(monkeypatch, 'r28-empty', broker_probe=stage)


def _other_process_lock(busy=True):
    """A new open description in another process, never a duplicate of ours."""
    path = guard.LOCK_DIRECTORY / f'predict_fun-56-{live.TRADING_ADDRESS}-predict-account.lock'
    assert path.is_file() and os.environ['RR27_FRESH_OVERLAY'] == '1'
    probe = subprocess.run(['/usr/bin/flock', '--nonblock', '--conflict-exit-code', '75',
                            str(path), '/usr/bin/true'], close_fds=True, timeout=5)
    assert probe.returncode == (75 if busy else 0)


def _incident_review(archive, started, public, events, safety) -> dict:
    """Synthetic reviewed inputs matching I2's transport, never a native result."""
    base = archive.parent.relative_to(ROOT/'data/reports')
    def original(role, path):
        raw = path.read_bytes()
        return dict(role=role, path=str(path.relative_to(ROOT/'data/reports')),
                    bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    rows = [original(role, archive/name) for role, name in zip(
        ('started','public_config','live_context','ended','events','stop_output'),
        ('started.json','public-config.json','live-context.json','ended.json','events.jsonl','stop-output.json'))]
    rows.append(original('source_pins', archive.parent/'232827-root-cause-reviewed-source-pins.json'))
    for name, size in zip(('account-read-config.json','reconciliation-pass-1.json','attempt-reserved.json',
            'reconciliation-pass-2.json','reconciliation.json','monitor','artifacts','launch-dispatch.json',
            'barrier-before-rotation.json','superseded-activation.json','barrier-rotation.json'),
            (2415,49501,1155,49416,38107,4253,18720,5835,628,1068,130)):
        path = base/'launch-attempts'/archive.name/name
        digest = hashlib.sha256(name.encode()).hexdigest()
        if name == 'monitor':
            path = base/(archive.name+'-takeover')/'monitor-153204624408.json'
            digest = '586d46d31b8a1eb20940d6cbb2f528a403c9ba0cd667a2281e1a12736fedbe9d'
        if name == 'artifacts':
            path = Path('2026-12-08-btc5m-reusable-restart/evidence/artifacts.json')
            digest = 'd37bcc7890cf362becd47b45bf11685ce802a3afce96e77a9515b6d0e963ef5d'
        rows.append(dict(role=name,path=str(path),sha256=digest,bytes=size))
    groups = dict(settled_zero=[], retired_history_claims=[])
    for index in range(1,41):
        row = dict(market_id=2000+index,token=str(index),yes_token=str(index),no_token=str(index+100),
            condition_id=f'0x{index:064x}',inventory_atoms='101',chain_inventory_atoms='101' if index==1 else '0',
            oracle_status='RESOLVED',trading_status='CLOSED',outcome_status='LOST',payout_millionths=0)
        if index <= 27:
            groups['settled_zero'].append(row)
        else:
            groups['retired_history_claims'].append(dict(row,outcome_status='WON',payout_millionths=500000,claim_atoms='50'))
    reads = [dict(started_at='2026-12-08T'+start+'Z',finished_at='2026-12-08T'+end+'Z',
                  raw_sha256=rows[i]['sha256'],business_facts_sha256='d'*64,contributions_sha256=equity._sha(groups))
             for i,start,end in ((8,'15:28:29.295','15:30:02.080'),(10,'15:30:02.747','15:31:21.810'))]
    ended = live.strict_json((archive/'ended.json').read_bytes())
    ended.setdefault('incomplete_detail',None)
    stop = live.strict_json((archive/'stop-output.json').read_bytes())
    incident, = live.archived_unknown_constraints(events,stop,ended,started['public_config_identity'])
    return dict(old_target={k:safety[k] for k in equity.OLD_KEYS-{'old_activation_sha256'}},
        producer=dict(candidate_identity=started['candidate_identity'],reader_sha256='b'*64,artifacts_sha256=rows[13]['sha256']),
        account_identity=safety['account_identity'],deployment_id=safety['deployment_id'],asset=safety['asset'],
        route=launch._incident_route(),sources=rows,reads=reads,contributions=groups,
        cut=dict(accepted_seq=82,event_time=events[81]['event_time'],accounting=events[81]['accounting'],
                 read_finished_at=reads[1]['finished_at']),D=safety['declared_orders'],
        H=public[equity.APPROVAL]['declared_orders'],A=incident)


def _incident_bad_archive(monkeypatch, archive, fault):
    """Substitute one external read in memory only; keep the seven originals read-only."""
    target = archive / {'earlyframe':'events.jsonl', 'earlyexit':'ended.json',
                        'earlyother':'stop-output.json'}[fault]
    original = target.read_bytes()
    if fault == 'earlyframe':
        changed = b''.join(original.splitlines(keepends=True)[:-1])
    else:
        value = live.strict_json(original)
        if fault == 'earlyexit':
            value['exit_facts']['child_returncode'] = None
        else:
            value['stream'] = 'stderr'
        changed = live.canonical(value) + b'\n'
    assert original != changed
    fdopen = os.fdopen
    def open_stream(fd, mode, *args, **kwargs):
        stream = fdopen(fd, mode, *args, **kwargs)
        if mode == 'rb' and os.path.samestat(os.fstat(fd), target.stat()):
            stream.read = lambda limit: changed[:limit]
        return stream
    monkeypatch.setattr(os, 'fdopen', open_stream)


def _incident_first(monkeypatch, case, args, data, source, archive, started, public,
                    events, safety, record, collection, calls, old_bytes, broker_probe=False):
    reader = Path(os.environ['R25_NATIVE_TEST_BINARY'])
    digest = hashlib.sha256(reader.read_bytes()).hexdigest()
    identity: dict = dict(main_head='1'*40,bot_head='2'*40,binary_sha256=digest,
                    files={'btc5m_launch.py':hashlib.sha256(Path(launch.__file__).read_bytes()).hexdigest()})
    monkeypatch.setattr(control,'public_identity',lambda *a,**kw:copy.deepcopy(identity))
    monkeypatch.setattr(control.local_signer,'RECONCILE_BINARY',reader)
    monkeypatch.setattr(control.local_signer,'RECONCILE_SHA256',digest)
    batch = _incident_review(archive, started, public, events, safety)
    safety.pop('operator_confirmation')
    safety['schema_version'] = equity.INCIDENT_SAFETY
    params = equity.parse_intent(data)
    read: dict = dict(subject='fixture-operator',authority_ref='fixture-read',scope='INCIDENT_ONCE_READ_ONLY_EVIDENCE',
        binding=dict(run_id=args.run_id,attempt_id=args.run_id,risk_window_id=args.risk_window_id,
                     authorization_ref=args.authorization_ref,candidate_identity=dict(binary_sha256=digest)),
        old_target={k:safety[k] for k in equity.OLD_KEYS},old_guard_sha256=hashlib.sha256(live.canonical(record)).hexdigest(),
        source_root=str(source.relative_to(ROOT/'data/reports')),intent_sha256=hashlib.sha256(Path(args.config).read_bytes()).hexdigest(),
        pre_read_identity_sha256=hashlib.sha256(equity.canonical(identity)).hexdigest(),reader_sha256=digest,
        batch_sha256=equity._sha(batch),budget_atoms=str(params['budget']),duration_seconds=params['duration'],operations_mode='supervised',
        **{k:safety[k] for k in ('asset','account_identity','deployment_id','not_before','expires_at')})
    safety['read_approval']=read
    operator=dict(read_approval=read,batch=batch)
    approved_batch = equity._sha(batch)
    approved_operator = equity._sha(operator)
    original_args = copy.deepcopy(args)
    attempt = source.parent/'launch-attempts'/args.run_id
    fault = case.removeprefix('r28-')
    early, late = fault.startswith('early'), fault.startswith('late')
    if early:
        if fault in ('earlyframe','earlyexit','earlyother'):
            _incident_bad_archive(monkeypatch, archive, fault)
        elif fault == 'early0942':
            record['run_id'] = collection.record['run_id'] = 'btc5m-live-20261208-0942'
        elif fault == 'earlyoldfinal':
            args.config = str(archive/'public-config.json')
            args.operations_mode = public['controlled_run']['operations_mode']
        elif fault == 'earlybytes':
            (source/'old-activation.json').write_bytes(old_bytes+b'\n')
        elif fault == 'earlybusy':
            pass  # Hold the independent lock below.
        elif fault == 'earlyadded':
            batch['D'] = batch['D']+['0x'+'f'*64]
        elif fault == 'earlyfifth':
            batch['old_target']['old_activation_sha256'] = safety['old_activation_sha256']
        elif fault == 'earlyguard':
            read['old_guard_sha256'] = 'a'*64
        elif fault == 'earlyapproval':
            read['authority_ref'] = 'different-approval'
        elif fault == 'earlyresign':
            batch['contributions']['settled_zero'][0]['inventory_atoms'] = '202'
            for row in batch['reads']:
                row['contributions_sha256'] = equity._sha(batch['contributions'])
        elif fault == 'earlyreader':
            read['reader_sha256'] = 'a'*64
        elif fault == 'earlyintent':
            read['intent_sha256'] = 'a'*64
        elif fault == 'earlyraw':
            batch['reads'][1]['raw_sha256'] = batch['reads'][0]['raw_sha256']
        elif fault == 'earlysourcepath':
            batch['sources'][9]['path'] = batch['sources'][8]['path']
        elif fault == 'earlyextra':
            batch['sources'].append(dict(batch['sources'][0],path='other.json'))
        elif fault == 'earlyotherbatch':
            batch['sources'][16]['sha256'] = 'e'*64
        elif fault == 'earlywrongbps':
            data['controlled_run']['max_loss_bps'] = 1999
            Path(args.config).write_bytes(equity.canonical(data)+b'\n')
            read['intent_sha256'] = equity._sha(data)
        elif fault == 'earlywithdraw':
            put(source/'launch-permission.json',{})
        elif fault == 'earlycandidate':
            batch['producer']['reader_sha256'] = 'a'*64
        elif fault == 'earlyaccount':
            batch['account_identity'] = dict(batch['account_identity'],trading_address='0x'+'1'*40)
        elif fault == 'earlysplice':
            read['binding']['risk_window_id'] = 'other-window'
        elif fault == 'earlyunresolved':
            batch['A'] = [batch['A'],dict(batch['A'],signed_hash='0x'+'f'*64)]
        elif fault == 'earlyactivation':
            (source/'old-activation.json').unlink()
        elif fault == 'earlyancestor':
            ancestor = live.strict_json(old_bytes)
            ancestor['authorization_ref'] = 'btc5m-live-20261208-0942-auth'
            (source/'old-activation.json').write_bytes(live.canonical(ancestor)+b'\n')
        elif fault == 'earlys3':
            safety.pop('read_approval')
            safety.update(schema_version='btc5m-restart-safety-facts/3', operator_confirmation=dict(
                subject='fixture-operator', scope=equity.CONFIRMATION_SCOPE,
                confirmed_at=dt.datetime.now(dt.timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')))
        elif fault == 'earlysecond':
            safety['declared_orders'].append('0x'+'f'*64)
        elif fault == 'earlymissing':
            batch['D'] = batch['D'][:-1]
        elif fault == 'earlyduplicate':
            batch['D'] = batch['D'][:-1]+batch['D'][:1]
        elif fault == 'earlyreplay':
            put(source/'account-read-config.json', data)
        elif fault == 'earlypresign':
            put(source/'confirmation.json', {})
        elif fault == 'earlyfiles':
            identity['files']['btc5m_launch.py'] = 'd'*64
        elif fault == 'earlylatch':
            safety['old_loss_latched'] = True
        elif fault == 'earlyconcurrent':
            safety['known_entrances_not_concurrent'] = False
        elif fault == 'earlydigest':
            read['pre_read_identity_sha256'] = live.candidate_digest(started)
        elif fault.startswith('earlykey'):
            key = sorted(batch['old_target'])[int(fault[-1])]
            batch['old_target'][key] = 'a'*64
        elif fault == 'earlytoken':
            batch['contributions']['settled_zero'][0]['inventory_atoms'] = '202'
        elif fault == 'earlyorder':
            batch['D'] = list(reversed(batch['D']))
        elif fault == 'earlya':
            batch['A']['send_permit_seq'] = 86
        elif fault == 'earlyroute':
            batch['route']['routes'].reverse()
        elif fault == 'earlysource':
            batch['sources'][0]['sha256'] = 'e'*64
        elif fault not in ('earlyotherroot','earlyusedwindow','earlyusedauth'):
            pytest.fail('unknown early mutation')
        read['batch_sha256'] = equity._sha(batch)
    put(source/'operator.json',operator)
    safety['source_evidence_sha256']=[dict(path='operator.json',sha256=equity._sha(operator)),
                                     dict(path='old-activation.json',sha256=hashlib.sha256(old_bytes).hexdigest())]
    put(source/'attempt-reserved.json',safety)
    pins=(equity._sha(safety),equity._sha(operator),equity._sha(batch))
    if fault == 'earlyapproval':
        pins = pins[0],approved_operator,pins[2]
    if fault in ('earlyresign','earlycandidate','earlyotherbatch'):
        pins = pins[0],pins[1],approved_batch
    if fault in ('earlyotherroot','earlyusedwindow','earlyusedauth'):
        prior = ROOT/'data/reports/rr27-fixture/evidence/other'
        if fault == 'earlyotherroot':
            previous = copy.deepcopy(safety)
            previous['takeover_ref'] = prior.name
            previous['read_approval'].update(source_root=str(prior.relative_to(ROOT/'data/reports')),
                binding=dict(read['binding'],run_id='prior',attempt_id='prior',
                             authorization_ref='prior-auth',risk_window_id='prior-window'))
            put(prior/'attempt-reserved.json',previous)
            put(prior/'account-read-config.json',data)
        else:
            context = live.strict_json((archive/'live-context.json').read_bytes())
            key = 'risk_window_id' if fault == 'earlyusedwindow' else 'authorization_ref'
            put(prior/'live-context.json',dict(context,run_id=prior.name,**{key:getattr(args,key)}))
    with pytest.raises(launch.Refused) as redirected:
        launch._incident_terminal()
    assert redirected.value.reason == 'RESTART_APPROVAL_REQUIRED'
    monkeypatch.setattr(launch, '_incident_terminal', lambda: (1, 2))
    def deliver(stage,count,presentation=None):
        calls.append(stage)
        if count==3:
            return pins
        assert not attempt.exists()
        if fault == 'lateparallel' and stage == 'confirmation.json':
            with pytest.raises(guard.GuardRefused) as busy:
                launch._main(copy.deepcopy(original_args))
            assert busy.value.reason == 'ALREADY_RUNNING'
        now=dt.datetime.now(dt.timezone.utc).isoformat(timespec='milliseconds')
        first=(source/'reconciliation-pass-1.json').read_bytes()
        prep=live.strict_json(first)['restart_preparation']
        common=dict(subject='fixture-operator',authority_ref='fixture-'+stage.split('.')[0],binding=read['binding'],
            input_sha256=prep['recovery_result']['input_sha256'],first_read_sha256=hashlib.sha256(first).hexdigest(),expires_at=read['expires_at'])
        if stage=='confirmation.json':
            assert presentation is not None
            assert presentation['facts']==prep['business_facts']
            if fault == 'latenoconfirm':
                return ('b'*64,)
            item: dict = dict(common,confirmed_at=now,facts_sha256=equity._sha(prep['business_facts']),
                cash_atoms=presentation['account']['collateral_atoms'],budget_atoms=read['budget_atoms'],loss_policy=equity.POLICY,
                known_operations=prep['business_facts']['changes'],no_known_obligations=True,
                accepted_risks=dict(account_identity=safety['account_identity'],batch_sha256=pins[2],risk_window_id=args.risk_window_id,
                    window_only=True,not_exhaustive=True,nonzero_loss_possible=True,reserve_and_stop_not_loss_caps=True,
                    stop_and_escalate=True,available_discrepancy='REDUCED_SPENDABLE',hidden_freeze_or_settlement='FUNDS_UNAVAILABLE',
                    late_h_a_fill_fee_or_settlement='CASH_OR_INVENTORY_CHANGE'))
        else:
            assert stage=='launch-permission.json'
            if fault == 'latenopermission':
                return ('b'*64,)
            item=dict(common,not_before=now,scope='ONE_FINAL_VERIFY_AND_SINGLE_DISPATCH',
                      confirmation_sha256=hashlib.sha256((source/'confirmation.json').read_bytes()).hexdigest())
            if fault == 'latepermission':
                item['confirmation_sha256'] = 'e'*64
            elif fault == 'latepermissionwindow':
                item['binding'] = dict(item['binding'],risk_window_id='different')
            elif fault == 'latepermissiontime':
                item['not_before'] = read['not_before']
            elif fault == 'latefirstbytes':
                (source/'reconciliation-pass-1.json').write_bytes(first+b'\n')
            elif fault == 'latetty':
                monkeypatch.setattr(launch,'_incident_terminal',lambda:(1,3))
            elif fault == 'lateauth':
                replacement = dict(operator,read_approval=dict(read,subject='substituted'))
                (source/'operator.json').write_bytes(equity.canonical(replacement)+b'\n')
            elif fault == 'lateattempt':
                attempt.mkdir(parents=True)
            elif fault == 'lateotherroot':
                put(ROOT/'data/reports/rr27-fixture/evidence/duplicate/attempt-reserved.json',safety)
            elif fault == 'latepostbatch':
                replacement = copy.deepcopy(operator)
                replacement['batch']['A']['send_permit_seq'] = 86
                replacement['read_approval']['batch_sha256'] = equity._sha(replacement['batch'])
                altered = copy.deepcopy(safety)
                altered['read_approval'] = replacement['read_approval']
                altered['source_evidence_sha256'][0]['sha256'] = equity._sha(replacement)
                (source/'operator.json').write_bytes(equity.canonical(replacement)+b'\n')
                (source/'attempt-reserved.json').write_bytes(equity.canonical(altered)+b'\n')
            elif fault == 'latewithdraw':
                (source/'confirmation.json').unlink()
            elif fault == 'latereplace':
                path = source/'confirmation.json'
                put(source/'replacement',path.read_bytes())
                os.replace(source/'replacement',path)
            elif fault == 'lateinput':
                args.startup_recovery_input['binding']['risk_window_id'] = 'different'
            elif fault == 'latesafety':
                args.startup_safety['read_approval']['binding']['risk_window_id'] = 'different'
            elif fault == 'lateconfig':
                (source/'account-read-config.json').write_bytes(equity.canonical(data)+b'\n\n')
        if stage == 'confirmation.json' and late:
            risks = item['accepted_risks']
            if fault == 'latebatch':
                risks['batch_sha256'] = 'b'*64
            elif fault == 'latefirst':
                item['first_read_sha256'] = 'b'*64
            elif fault == 'lateold':
                item['first_read_sha256'] = batch['reads'][0]['raw_sha256']
            elif fault == 'latemissing':
                del item['known_operations']
            elif fault == 'latescope':
                del risks['window_only']
            elif fault == 'laterisk':
                risks['nonzero_loss_possible'] = False
            elif fault == 'latepresign':
                item['confirmed_at'] = read['not_before']
            elif fault == 'latewindow':
                item['binding'] = dict(item['binding'], risk_window_id='different')
            elif fault == 'lateimage':
                item = {'image':True}
            elif fault == 'latepolicy':
                item = {'loss_policy':equity.POLICY}
            elif fault == 'lateoperations':
                assert item['known_operations']
                item['known_operations'] = []
            elif fault == 'lateobligations':
                item['no_known_obligations'] = False
            elif fault == 'latefacts':
                item['facts_sha256'] = 'e'*64
            elif fault == 'lateexpired':
                item['expires_at'] = now
        pin=equity._sha(item)
        # The independent authority approves the original subject, not the substituted file.
        if stage == 'confirmation.json' and fault == 'latesubject':
            item['subject'] = 'wrong-subject'
        if stage == 'launch-permission.json' and fault == 'latepermissionowner':
            item['subject'] = 'wrong-subject'
        put(source/stage,item)
        if fault == 'lateparallel' and stage == 'confirmation.json':
            put(source/'launch-permission.json',{})
        return pin,
    monkeypatch.setattr(launch,'_incident_delivery',deliver)
    selector='service::predict_fun::account::runtime_claims::current_takeover::tests::r28_entry_native_probe'
    class EndOfRead(Exception):
        pass
    verify_fault = broker_probe == 'verify-invalid-bound'
    seed_fault = broker_probe == 'seed-invalid-bound'
    receipts = []
    if verify_fault or seed_fault:
        broker_probe = seed_fault
    def reconcile(config,rpc_url,orders,output,*,environment,observation_intent=None):
        if observation_intent is None:
            final=control.read_public_config(config)
            params=equity.validate_final(final)
            approval=final[equity.APPROVAL]
            assert approval['schema_version']=='btc5m-manual-restart/5'
            first=live.strict_json((source/'reconciliation-pass-1.json').read_bytes())
            cash=int(first['account']['collateral_atoms'])
            assert int(approval['cash_atoms'])==cash and params['loss']==cash//5//10**12*10**12
            assert 0 < params['budget'] < cash and params['bps'] == 2000
            assert (cash != int(public[equity.APPROVAL]['cash_atoms'])) == (case=='r28-transfer')
            assert approval['verified_evidence_sha256']==hashlib.sha256((config.parent/'attempt-reserved.json').read_bytes()).hexdigest()
            calls.append('verify')
        else:
            assert equity.APPROVAL not in data and 'max_loss_usd' not in data['strategies']['limits']
            assert not attempt.exists() and not (source/'confirmation.json').exists()
            assert not (source/'launch-permission.json').exists()
            calls.append('observe')
        assert not early
        native_case = 'r28-transfer' if fault == 'lateoperations' else 'r28-empty' if late else case
        if verify_fault and observation_intent is None:
            native_case = 'r28-open'
        bridge=NativeBridge(case=native_case,selector=selector)
        try:
            assert orders==bridge.metadata['orders']==batch['D']
            if verify_fault and observation_intent is None:
                assert receipts == ['OBSERVATION'] and not output.exists()
                try:
                    bridge.read('verify', config, output, orders=orders)
                except ValueError:
                    assert bridge.refusal == 'R28_OPEN_ORDER' and not bridge.receipts
                    assert not output.exists()
                    bridge.finish_refusal()
                    raise
                pytest.fail('verify accepted an open order')
            if case=='r28-open':
                assert observation_intent is not None
                with pytest.raises(ValueError,match='^NATIVE_REFUSED:R28_OPEN_ORDER$'):
                    bridge.read('observe',config,output,observation_intent.frame,orders=orders)
                assert not output.exists()
            else:
                projection=bridge.read(calls[-1],config,output,
                    observation_intent.frame if observation_intent else None,orders=orders)
                prep=projection['restart_preparation']
                assert prep['phase']==('OBSERVATION' if observation_intent else 'FINAL')
                receipts.append(prep['phase'])
                assert prep['schema_version']=='btc5m-unknown-recovery-preparation/2'
                assert bool(prep['business_facts']['changes'])==(native_case=='r28-transfer')
                if not observation_intent and fault == 'latereturn':
                    (source/'confirmation.json').unlink()
            bridge.finish_refusal()
            if case=='r28-open':
                raise EndOfRead
            return dict(exit_code=bridge.process.returncode,projection=bridge.receipts[0])
        finally:
            bridge.close()
    monkeypatch.setattr(control.local_signer,'reconcile_account',reconcile)
    deliveries = ['READ: container operator batch','observe','confirmation.json','launch-permission.json']
    created = []
    real_create = live._create_file
    boundary = broker_probe if isinstance(broker_probe, str) else None
    supervised = boundary in ('allow', 'withdraw', 'expire', 'disconnect')
    injected = []
    def interrupt(stage):
        if boundary != stage:
            return
        assert not injected
        injected.append(stage)
        current = source/'confirmation.json'
        replacement = source/'replacement.json'
        replacement.write_bytes(current.read_bytes())
        os.replace(replacement, current)
    def create(path, raw):
        real_create(path, raw)
        if path == source.parent/args.run_id/'events.jsonl':
            interrupt('popen')
        if path.parent != attempt:
            return
        created.append(path.name)
        if broker_probe:
            if path.name == 'launch-dispatch.json':
                _other_process_lock()
                if boundary == 'lostlock':
                    import fcntl
                    fcntl.flock(args.incident_control.fd, fcntl.LOCK_UN)
                    _other_process_lock(False)
                    injected.append(boundary)
            for name, stage in [('public-config.json', 'verify'), ('next-activation.json', 'publish'),
                                ('barrier-before-rotation.json', 'rotate'), ('barrier-rotation.json', 'dispatch'),
                                ('launch-dispatch.json', 'handoff')]:
                if path.name == name:
                    interrupt(stage)
        if fault == 'latecopy' and path.name == 'reconciliation-pass-1.json':
            path.write_bytes(raw+b'\n')
        if fault == 'lateverify' and path.name == 'public-config.json':
            (source/'confirmation.json').unlink()
        if fault == 'latepending' and path.name == 'superseded-activation.json':
            (source/'launch-permission.json').unlink()
        if fault == 'latepublish' and path.name == 'next-activation.json':
            path.write_bytes(raw+b'\n')
        if fault == 'latehandoff' and path.name == 'launch-dispatch.json':
            (source/'confirmation.json').unlink()
    monkeypatch.setattr(live,'_create_file',create)
    real_materialize = equity.materialize_final
    def materialize(*values, **kwargs):
        assert calls == deliveries and not attempt.exists()
        calls.append('materialize')
        if case == 'r28-empty':
            _incident_loss_boundaries(real_materialize, values, kwargs)
        final = real_materialize(*values, **kwargs)
        calls.append('final')
        return final
    monkeypatch.setattr(equity,'materialize_final',materialize)
    validate = guard.validate_activation
    def validate_activation(value, context, now):
        validated = validate(value, context, now)
        if broker_probe:
            return validated
        if value['risk_window_id'] != args.risk_window_id:
            return
        calls.append('activation-check')
        if fault == 'latepre':
            value['candidate_digest'] = read['pre_read_identity_sha256']
        if fault == 'latefinal':
            config = Path(args.config)
            altered = control.read_public_config(config)
            altered[equity.APPROVAL]['confirmation_sha256'] = 'b'*64
            equity.validate_final(altered)
            config.write_bytes(equity.canonical(altered)+b'\n')
    monkeypatch.setattr(guard,'validate_activation',validate_activation)
    def controller(command, **kwargs):
        calls.append('handoff')
        handoff = control._incident_handoff.get()
        assert handoff is not None
        lock, digest, check = handoff
        assert lock.descriptor is not None and collection.record is None
        check()
        final = control.read_public_config(Path(args.config))
        activation = live.strict_json(guard.ACTIVATION_PATH.read_bytes())
        assert digest == activation['candidate_digest'] == launch._candidate_digest(
            identity,launch.public_config_identity(final,equity.validate_final(final)))
        assert digest != read['pre_read_identity_sha256']
        assert (attempt/'launch-dispatch.json').is_file()
        assert Path(command[command.index('--config')+1]) == Path(args.config)
        raise EndOfRead
    if broker_probe:
        import fcntl
        import re
        import signal
        real_run = control.run
        original_delete = collection.delete_one
        def delete(value):
            result = original_delete(value)
            if boundary and boundary.startswith('cas'):
                injected.append(boundary)
                if boundary == 'casread':
                    collection.record = copy.deepcopy(record)
                else:
                    result.deleted_count = dict(caszero=0, castwo=2, casunknown=None, casbool=True)[boundary]
            return result
        monkeypatch.setattr(collection, 'delete_one', delete)
        arm = guard.arm_live_guard
        def checked_arm(lock, context):
            assert lock is args.incident_control.lock
            _other_process_lock()
            result = arm(lock, context)
            interrupt('store')
            if boundary == 'armread':
                injected.append(boundary)
                collection.record['candidate_digest'] = 'e'*64
            return result
        monkeypatch.setattr(guard, 'arm_live_guard', checked_arm)
        markers, stops, frames = [], [], []
        if supervised:
            log = control.append_run_log
            def inspect_log(directory, stream, raw, budget):
                if b'R28_ACK_COMPLETE' in raw:
                    markers.append(stream)
                if b'panicked at' in raw:
                    sites = re.findall(rb'\.rs:(\d+)', raw)
                    markers.append(sites[-1].decode() if sites else 'panic')
                log(directory, stream, raw, budget)
            monkeypatch.setattr(control, 'append_run_log', inspect_log)
            append = live.LiveEventStore.append
            def persist(store, raw, ack):
                def before_ack(frame):
                    assert store.relations.seq == int(frame.split()[1])
                    session = control._incident_supervision.get()
                    assert session is args.incident_control
                    frames.append(store.relations.seq)
                    if boundary == 'withdraw':
                        session.request(signal.SIGTERM, None)
                    elif boundary == 'expire':
                        session.expiry = dt.datetime.now(dt.timezone.utc)
                    elif boundary == 'disconnect':
                        monkeypatch.setattr(launch, '_incident_terminal', lambda: (0, 0))
                    ack(frame)
                return append(store, raw, before_ack)
            monkeypatch.setattr(live.LiveEventStore, 'append', persist)
        monkeypatch.setenv(guard.CREDENTIAL_ENV,'mongodb://172.25.240.1:27017/tradingagents?tls=false')
        monkeypatch.setattr(control.local_signer,'build_child_env',lambda *a, **kw: {})
        def child(command, **kwargs):
            assert supervised or boundary is None
            _other_process_lock()
            assert calls[-1] == 'arm' and collection.record['state'] == 'ARMED'
            assert kwargs['pass_fds'] == () and kwargs['close_fds'] and not kwargs['shell']
            received = Path(command[command.index('--config')+1])
            assert received == source.parent/args.run_id/'public-config.json'
            assert received.read_bytes() == Path(args.config).read_bytes()
            with (source/'confirmation.json').open('rb') as pin, pytest.raises(BlockingIOError):
                fcntl.flock(pin,fcntl.LOCK_SH | fcntl.LOCK_NB)
            # Mirror the published immutable bytes into the child's fixed tmpfs path.
            put(control.BOT/'tools/predictfun/btc5m-live-activation.json',guard.ACTIVATION_PATH.read_bytes())
            calls.append('test-child')
            kwargs['env'] = dict(os.environ,R28_TEST_CONFIG=str(received),R28_TEST_CASE=case,
                                 PM_PREDICT_ACCOUNT=safety['account_identity']['trading_address'])
            if seed_fault:
                assert receipts == ['OBSERVATION', 'FINAL'] and case == 'r28-empty'
                kwargs['env']['R28_TEST_CASE'] = 'r28-transfer'
            # The first-poll trace observes the original synchronous synthetic transport,
            # not the optional benchmark sleep before it. Cold readers keep their RTT.
            kwargs['env'].pop('YQUANT_SYNTH_RTT_MS', None)
            probe = 'bot::runtime::live_control::startup_history::startup_equity::current_takeover::r28_broker_probe'
            if supervised:
                kwargs['env']['R28_TEST_ACK'] = boundary
            process = subprocess.Popen([reader,probe,'--exact','--ignored','--nocapture'],**kwargs)
            if supervised:
                # Observe the real EOF instead of killing libtest via SIGINT.
                def signal_child(sig):
                    stops.append((sig, process.stdin.closed))
                process.send_signal = signal_child
            return process
        def collect(process, store, *times, **kwargs):
            _other_process_lock()
            assert not process.stdin.closed
            with pytest.raises(guard.GuardRefused):
                guard.AccountLock(safety['account_identity'],control.MODE_SIGNED_FUTURE_LIVE).acquire()
            # Keep the control pipe live but drain both output pipes concurrently.
            from concurrent.futures import ThreadPoolExecutor
            with process.stdin, ThreadPoolExecutor(max_workers=2) as drains:
                stdout = drains.submit(process.stdout.read)
                stderr = drains.submit(process.stderr.read)
                code = process.wait(timeout=150)
                output, errors = stdout.result(), stderr.result()
            if seed_fault:
                assert not re.search(rb'Permission denied|Operation not permitted|Read-only file system', errors + output, re.I), 'PermissionError'
                assert code == 101 and b'R28_BROKER_COMPLETE' not in output
                assert errors.count(b'panicked at') == 1 and b'current_takeover.rs:372:' in errors
                assert re.findall(rb'R28_[A-Z_]+', errors) == [b'R28_CASH_DRIFT']
                print('T7_CHECK:R28_CASH_DRIFT')
                calls.append('seed-refused')
                raise EndOfRead
            if code or b'R28_BROKER_COMPLETE' not in output:
                sites = re.findall(rb'panicked at (?:src/)?[a-zA-Z0-9_./-]+\.rs:(\d+)', errors)
                reasons = ('STARTUP_SCOPE','CONTROL_CHANNEL','INPUT_CHANGED','RUN_STOPPED','BUDGET_UNCONFIRMED',
                           'CASH_CONFLICT','OpeningCash','ApprovalDrift','ApprovalExpired','HISTORY_CONFLICT',
                           'ACCOUNT_MISMATCH','OUTPUT_INVALID','RECONCILIATION_REQUIRED','FACT_INCOMPLETE')
                category = next((v.upper() for v in reasons if v.encode() in errors),'UNKNOWN')
                raise AssertionError('R28_NATIVE_%d_%s_%s' % (code,sites[-1].decode() if sites else 'NO_HIT',category))
            calls.append('seed-runtime')
            raise EndOfRead
        if not supervised:
            monkeypatch.setattr(control,'supervise',collect)
        def receive(argv, **kw):
            _other_process_lock()
            if boundary == 'context':
                injected.append(boundary)
                held, _, session = control._incident_handoff.get()
                control._incident_handoff.set((held, read['pre_read_identity_sha256'], session))
            return real_run(argv, popen=child, **kw)
        monkeypatch.setattr(control, 'run', receive)
        if supervised:
            facts = launch._main(args)['facts']
            assert markers == ['stdout'] and facts['child_returncode'] == 0, 'R28_NATIVE_1_'+''.join(markers).upper()
            assert len(frames) == 1 and created.count('launch-dispatch.json') == 1
            assert not facts.get('output_invalid_origin')
            if boundary != 'allow':
                assert facts['stop_reason'] == ('SIGNAL' if boundary == 'withdraw' else 'CONTROL_CHANNEL')
                assert stops and all(item == (signal.SIGINT, True) for item in stops)
            else:
                assert facts['stop_reason'] is None and not stops
            _other_process_lock(False)
            return
        if boundary:
            with pytest.raises((launch.Refused, control.Refused)) as exc:
                launch._main(args)
            assert injected == [boundary] and 'test-child' not in calls
            if boundary.startswith('cas'):
                assert exc.value.reason == 'BARRIER_ROTATION'
            assert calls.count('verify') == int(boundary != 'verify')
            assert calls.count('rotate') == int(boundary not in ('verify', 'publish', 'rotate'))
            assert calls.count('arm') == int(boundary in ('armread', 'store', 'popen'))
            assert created.count('launch-dispatch.json') == int(boundary in (
                'lostlock', 'context', 'handoff', 'armread', 'store', 'popen'))
            assert (source.parent/args.run_id).exists() == (boundary == 'popen')
            assert (guard.ACTIVATION_PATH.read_bytes() == old_bytes) == (boundary in ('verify', 'publish'))
            _other_process_lock(False)
            return
        with pytest.raises(EndOfRead):
            launch._main(args)
        if seed_fault:
            assert calls == deliveries+['materialize','final','verify','rotate','arm','test-child','seed-refused']
            assert collection.record['run_id'] == args.run_id and collection.record['state'] == 'ARMED'
            assert guard.ACTIVATION_PATH.read_bytes() != old_bytes
            assert created.count('launch-dispatch.json') == 1
            assert (source.parent/args.run_id/'events.jsonl').read_bytes() == b''
            assert control._incident_handoff.get() is None
            _other_process_lock(False)
            print('T7_CHECK:SEED_REFUSED_ARMED')
            return
        assert calls == deliveries+['materialize','final','verify','rotate','arm','test-child','seed-runtime']
        assert created.count('launch-dispatch.json') == 1
        assert control._incident_handoff.get() is None
        _other_process_lock(False)
        with guard.AccountLock(safety['account_identity'],control.MODE_SIGNED_FUTURE_LIVE):
            assert collection.record['run_id'] == args.run_id
        return
    monkeypatch.setattr(control,'run',controller)
    if verify_fault:
        with pytest.raises(ValueError, match='^NATIVE_REFUSED:R28_OPEN_ORDER$'):
            launch._main(args)
        assert calls == deliveries+['materialize','final','verify'] and receipts == ['OBSERVATION']
        assert collection.record == record and guard.ACTIVATION_PATH.read_bytes() == old_bytes
        assert 'launch-dispatch.json' not in created and not (source.parent/args.run_id).exists()
        print('T7_CHECK:VERIFY_OPEN_UNROTATED')
        return
    if early or late:
        hold = (guard.AccountLock(safety['account_identity'], control.MODE_SIGNED_FUTURE_LIVE)
                if fault == 'earlybusy' else contextlib.nullcontext())
        with hold, pytest.raises(guard.GuardRefused if fault == 'earlybusy' else launch.Refused) as exc:
            launch._main(args)
        _incident_refusal(fault,exc.value,calls,created,deliveries)
        assert not (source.parent/args.run_id).exists()
        if fault == 'latehandoff':
            assert collection.record is None and guard.ACTIVATION_PATH.read_bytes()!=old_bytes
        else:
            assert collection.record==record and guard.ACTIVATION_PATH.read_bytes()==old_bytes
        if fault == 'lateattempt':
            assert not list(attempt.iterdir())
        else:
            assert attempt.exists() == bool(created)
        if early:
            assert not (source/'reconciliation-pass-1.json').exists()
            if fault == 'earlyreplay':
                assert live.strict_json((source/'account-read-config.json').read_bytes()) == data
            else:
                assert not (source/'account-read-config.json').exists()
        return
    with pytest.raises(EndOfRead):
        launch._main(args)
    if case=='r28-open':
        assert calls == deliveries[:2] and not attempt.exists()
        assert collection.record==record and guard.ACTIVATION_PATH.read_bytes()==old_bytes
    else:
        assert calls == deliveries+['materialize','final','verify','activation-check','rotate','handoff']
        assert created.count('public-config.json') == created.count('launch-dispatch.json') == 1
        assert not (source.parent/args.run_id).exists()
        assert control._incident_handoff.get() is None
        replay = copy.deepcopy(original_args)
        replay.config = args.config
        replay.risk_window_id = 'another-window'
        with pytest.raises(launch.Refused) as refused:
            launch._main(replay)
        assert refused.value.reason == 'RESTART_APPROVAL_REPLAYED'
        assert calls.count('handoff') == 1


def _incident_loss_boundaries(materialize, values, kwargs):
    """Follow the real first read into the percentage and representation checks."""
    quantum = 10**12
    cash = values[3]
    assert cash > equity.parse_intent(values[0])['budget'] > 0
    assert equity.derive_loss_atoms(5*quantum,2000) == quantum
    assert equity.derive_loss_atoms(10*quantum-1,2000) == quantum
    for amount in (5*quantum-1, equity.U256_MAX//2000+1, 5*(10**27+quantum)):
        with pytest.raises(ValueError,match='^RESTART_RISK_NOT_EXPRESSIBLE$'):
            equity.derive_loss_atoms(amount,2000)
    for amount,reason in ((0,'CASH_BUDGET_MISMATCH'),(cash+1,'RESTART_APPROVAL_DRIFT'),
                          (equity.U256_MAX//2000+1,'RESTART_RISK_NOT_EXPRESSIBLE'),
                          (5*(10**27+quantum),'RESTART_RISK_NOT_EXPRESSIBLE')):
        with pytest.raises(ValueError,match=f'^{reason}$'):
            materialize(*values[:3],amount,*values[4:],**kwargs)
    request = copy.deepcopy(kwargs['recovery_input'])
    request['unresolved'].append(dict(request['unresolved'][0],signed_hash='0x'+'f'*64))
    with pytest.raises(ValueError,match='^RESTART_APPROVAL_DRIFT$'):
        equity.validate_recovery_input(request,values[1],values[2])


def _incident_refusal(fault, error, calls, created, deliveries):
    """An unrelated exception, even a refusal at a different gate, is a test failure."""
    import traceback
    def frames(exc):
        return [frame.name for frame in traceback.extract_tb(exc.__traceback__)]
    drift = 'RESTART_APPROVAL_DRIFT'
    replay = 'RESTART_APPROVAL_REPLAYED'
    unknown = 'RESTART_OCCUPANCY_UNKNOWN'
    expected = []
    writes = []
    if fault.startswith('early'):
        before = dict(earlybusy='ALREADY_RUNNING',earlyoldfinal=replay,early0942=drift,
            earlyancestor=drift,earlyactivation=drift,earlybytes=drift,earlys3='RESTART_APPROVAL_REQUIRED',
            earlysecond=drift,earlylatch=unknown,earlyconcurrent=unknown,earlyreplay=replay,
            earlypresign=replay,earlywithdraw=replay,earlyotherroot=replay,earlyusedwindow=replay,earlyusedauth=replay)
        if fault in before:
            reason = before[fault]
        else:
            expected = deliveries[:1]
            reason = drift if fault in ('earlyreader','earlyintent','earlyapproval','earlyresign',
                                        'earlycandidate','earlyotherbatch','earlywrongbps') else unknown
            if reason == unknown:
                assert type(error.__context__) in (ValueError, live.LiveInvalid)
                trace = frames(error.__context__)
                if fault in ('earlyframe','earlyother','earlyexit'):
                    assert 'archived_unknown_constraints' in trace
                elif fault in ('earlyfiles','earlydigest','earlyguard','earlysplice'):
                    assert 'validate_recovery_input' in trace
                else:
                    assert '_check_incident_batch' in trace
    else:
        reason = replay if fault in ('lateparallel','lateotherroot') else drift
        if fault == 'lateattempt':
            reason = 'DUPLICATE_RUN'
        expected = deliveries[:3]
        if fault in ('latenopermission','latepermission','latereplace','lateinput','latesafety','lateconfig',
                     'latepermissionowner','latepermissiontime','latepermissionwindow','latefirstbytes',
                     'lateauth','latewithdraw','latetty','lateattempt','lateotherroot','latepostbatch'):
            expected = deliveries
        if fault in ('latecopy','lateverify','latereturn','latefinal','latepre','latepending','latepublish','latehandoff'):
            expected = deliveries+['materialize','final']
            writes = ['attempt-reserved.json','account-read-config.json','reconciliation-pass-1.json']
            if fault != 'latecopy':
                writes.append('public-config.json')
            if fault not in ('latecopy','lateverify'):
                expected.append('verify')
            if fault not in ('latecopy','lateverify','latereturn'):
                expected.append('activation-check')
                writes.append('reconciliation.json')
            if fault in ('latepending','latepublish','latehandoff'):
                writes.append('superseded-activation.json')
            if fault in ('latepublish','latehandoff'):
                writes.append('next-activation.json')
            if fault == 'latepublish':
                reason = 'ACTIVATION_WRITE'
            if fault == 'latehandoff':
                expected.append('rotate')
                writes += ['barrier-before-rotation.json','barrier-rotation.json','launch-dispatch.json']
        if fault in ('latebatch','latefirst','latemissing','latescope','laterisk','latepresign',
                     'latewindow','lateimage','latepolicy','lateoperations','lateobligations',
                     'latefacts','lateexpired','latepermission','latepermissiontime',
                     'latepermissionwindow','lateold'):
            assert type(error.__context__) is ValueError
            assert str(error.__context__) == drift
            assert '_incident_permissions' in frames(error.__context__)
        if fault in ('latesubject','latepermissionowner','lateparallel'):
            assert frames(error)[-1] == 'receive'
        if fault in ('latenopermission','latenoconfirm','latewithdraw','lateverify','latereturn',
                     'latepending','latehandoff'):
            assert isinstance(error.__context__,FileNotFoundError)
            assert frames(error)[-1] == '_incident_snapshot'
    assert error.reason == reason
    assert calls == expected
    assert created == writes


def _archived_main(monkeypatch, fault, broker_probe=False):
    import pymongo
    from pymongo.write_concern import WriteConcern
    from test_btc5m_startup_equity import r27_archived_source
    assert os.environ.get('RR27_FRESH_OVERLAY') == '1'
    incident = (fault or '').startswith('r28-')
    if not incident:
        bind_current_ordinary_candidate(monkeypatch)
    paths, _, started, public, events, _ = r27_archived_source()
    archive = paths[0].parent
    originals = {path:path.read_bytes() for path in archive.iterdir() if path.is_file()}
    context = live.strict_json((archive / 'live-context.json').read_bytes())
    now = dt.datetime.now(dt.timezone.utc)
    root = ROOT / ('data/reports/' + now.astimezone(dt.timezone(dt.timedelta(hours=8))).date().isoformat() + '-btc5m-controlled-paper/evidence')
    account = context['account_identity']
    old_activation = dict(schema_version='btc5m-live-activation/1', takeover_ref='rr27-l1-predecessor',
        not_before=context['started_at'], storage_binding={'deployment_id':'r27-fixture-dep',
        'database':'tradingagents','collection':'07_trading_btc5m_live_guard','credential_env':guard.CREDENTIAL_ENV,
        'endpoint_id':{'scheme':'mongodb','hosts':['172.25.240.1:27017'],'replica_set':None,'tls':False}},
        **{key:context[key] for key in ('authorization_ref','risk_window_id','operations_mode','account_identity','deadline_at','candidate_digest','gas_policy')})
    guard.validate_activation(old_activation,context,live.timestamp(context['started_at']))
    old_bytes = live.canonical(old_activation)+b'\n'
    if incident:
        # Separate tmpfs mounts for tools and evidence cannot support atomic rename.
        # Keep the synthetic guard on the attempt filesystem; use real os.replace.
        monkeypatch.setattr(guard,'ACTIVATION_PATH',root/'btc5m-live-activation.json')
    put(guard.ACTIVATION_PATH,old_bytes)
    safety = n25_safety(now)
    safety.update(takeover_ref='rr27-l1-next-safety',account_identity=account,deployment_id='r27-fixture-dep',
        declared_orders=equity.recovery_declaration(public,events),old_activation_sha256=hashlib.sha256(old_bytes).hexdigest(),
        operator_confirmation={'subject':'rr27-fixture-operator','confirmed_at':now.isoformat(timespec='milliseconds').replace('+00:00','Z'),'scope':equity.CONFIRMATION_SCOPE})
    safety.update({'old_'+key:context[key] for key in ('run_id','risk_window_id','authorization_ref','candidate_digest')})
    source = root/safety['takeover_ref']
    if not incident:
        put(source/'operator.json',{'TEST_FIXTURE':'finite operator responsibility only'})
    put(source/'old-activation.json',old_bytes)
    safety['source_evidence_sha256'] = [{'path':name,'sha256':hashlib.sha256((source/name).read_bytes()).hexdigest()}
        for name in ('operator.json','old-activation.json') if not incident]
    if fault == 'missing-incident': safety['declared_orders'].pop()
    if fault == 'extra-declaration': safety['declared_orders'].append('0x'+'f'*64)
    if fault == 'ancestor-activation':
        old_activation['authorization_ref'] = 'btc5m-live-20261208-0942-auth'
        guard.ACTIVATION_PATH.write_bytes(live.canonical(old_activation)+b'\n')
    if not incident:
        put(source/'attempt-reserved.json',safety)
    producer_calls = []
    real_producer = equity.recognize_old_producer
    def producer(*values):
        producer_calls.append(True)
        return real_producer(*values)
    monkeypatch.setattr(equity, 'recognize_old_producer', producer)
    if fault == 'source-byte':
        (source/'operator.json').write_bytes((source/'operator.json').read_bytes()+b'\n')
    if fault == 'source-stat':
        os.link(source/'operator.json', source/'operator-stat-witness.json')
        assert (source/'operator.json').stat().st_nlink == 2

    record = dict(_id=guard.scope_id(account),schema_version=guard.GUARD_SCHEMA,
        scope={**account,'host':'rr27-fixture'},state='ARMED',armed_at=started['started_at'],
        **{key:context[key] for key in ('run_id','risk_window_id','authorization_ref','candidate_digest')})
    calls, reads = [], []
    class Collection:
        def __init__(self): self.record=copy.deepcopy(record)
        def with_options(self, **kwargs):
            assert kwargs['write_concern'].document == {'w':'majority','j':True}
            return self
        def find_one(self, query, *args):
            assert query == {'_id':record['_id']}
            reads.append(copy.deepcopy(self.record))
            return copy.deepcopy(self.record)
        def delete_one(self, query):
            assert query == self.record
            self.record=None
            calls.append('rotate')
            return SimpleNamespace(deleted_count=1)
        def insert_one(self,value):
            assert self.record is None
            self.record=copy.deepcopy(value)
            calls.append('arm')
            return SimpleNamespace(acknowledged=True)
    collection=Collection()
    class Database:
        def __getitem__(self,name):
            assert name=='07_trading_btc5m_live_guard'
            return collection
        def get_collection(self,name,**kwargs): return self[name]
        def list_collection_names(self,**kwargs): return ['07_trading_btc5m_live_guard']
    class Client:
        def get_database(self,*args,**kwargs): return Database()
        def close(self): pass
    monkeypatch.setattr(launch,'_barrier_collection',lambda:(Client(),'mongodb://172.25.240.1:27017/tradingagents?tls=false',Database(),guard,pymongo,WriteConcern))
    monkeypatch.setattr(pymongo,'MongoClient',lambda *args,**kwargs:Client())
    monkeypatch.setattr(control,'check_environment',lambda env:'synthetic-offline')
    monkeypatch.setattr(control.local_signer,'_read_owned',lambda:b'0'*63+b'1')
    monkeypatch.setenv('YQUANT_PREDICT_FUN_TOKEN','synthetic-offline')
    data=control.read_public_config(control.BOT/'tools/predictfun/btc5m-controlled-paper.json')
    if incident:
        data=copy.deepcopy(public)
        del data[equity.APPROVAL]
    data['bot'].update(enable_trading=True,mock_trading=False)
    data.pop('controlled_paper',None)
    data['controlled_run']=intent()['controlled_run']
    if incident:
        data['strategies']['limits']=intent()['strategies']['limits']
    data['strategies']['limits'].pop('max_loss_usd',None)
    config=root/'rr27-l1-next-intent.json'
    put(config,data)
    args=launch.build_parser().parse_args(['--config',str(config),'--auto-prepare','--run-id','rr27-l1-next',
        '--authorization-ref','rr27-l1-next-auth','--risk-window-id','rr27-l1-next-window',
        '--takeover-ref',safety['takeover_ref'],'--operations-mode','supervised','--evidence-root',str(root)])
    if incident:
        return _incident_first(monkeypatch, fault, args, data, source, archive, started, public,
                               events, safety, record, collection, calls, old_bytes, broker_probe)
    # A /3 safety envelope cannot authorize this incident. Never start a reader here.
    before = guard.ACTIVATION_PATH.read_bytes()
    frozen = {p:p.read_bytes() for p in source.iterdir()}
    def unexpected(*args, **kwargs):
        pytest.fail('retired incident reached reader or controller')
    with monkeypatch.context() as stop:
        stop.setattr(control.local_signer, 'reconcile_account', unexpected)
        stop.setattr(control, 'run', unexpected)
        with pytest.raises(launch.Refused) as refused:
            launch._main(args)
    expected = {'ancestor-activation':'UNEXPECTED_ACTIVATION', 'source-byte':'RESTART_APPROVAL_DRIFT'}
    assert refused.value.reason == expected.get(fault, 'RESTART_APPROVAL_REQUIRED')
    assert not calls and not producer_calls and collection.record == record
    assert guard.ACTIVATION_PATH.read_bytes() == before
    assert {p:p.read_bytes() for p in source.iterdir()} == frozen
    assert not (root/'launch-attempts'/args.run_id).exists() and not (root/args.run_id).exists()
    assert {p:p.read_bytes() for p in originals} == originals
    if fault == 'producer-index':
        pins = live.strict_json(paths[-1].read_bytes())
        equity.recognize_old_producer(started, pins)
        changed = copy.deepcopy(pins)
        changed['files'][0]['path'] = 'src/not-a-recognized-producer.rs'
        with pytest.raises(ValueError, match='^UNRECOGNIZED_OLD_PRODUCER$'):
            equity.recognize_old_producer(started, changed)
        assert len(producer_calls) == 2 and live.strict_json(paths[-1].read_bytes()) == pins
    if fault is None:
        _strict_bound_pair(args, source, record, old_bytes, safety, data, now)
        assert not calls and collection.record == record and guard.ACTIVATION_PATH.read_bytes() == before


def _strict_bound_pair(args, source, record, old_bytes, safety, data, now):
    """Exercise only the legacy native /3 reader, never an incident authorization."""
    identity = args.startup_candidate_identity
    binding = dict(run_id=args.run_id, attempt_id=args.run_id, risk_window_id=args.risk_window_id,
                   authorization_ref=args.authorization_ref,
                   candidate_identity={'binary_sha256':identity['binary_sha256']})
    request = dict(binding=binding, candidate_identity=identity, source_root=source)
    _, recovery = launch._read_predecessor_protection(record, old_bytes, safety, now, recovery=request)
    raw = equity.canonical(data) + b'\n'
    frame = equity.bind_observation(data, safety, binding, raw, now, recovery_input=recovery).frame
    bridge = NativeBridge(case='current-recovery')
    try:
        assert bridge.metadata['orders'] == safety['declared_orders']
        for name in ('equal', 'plus-one'):
            folder = source.parent/name
            folder.mkdir()
            config = folder/'account-read-config.json'
            output = folder/'reconciliation-pass-1.json'
            put(config, raw)
            if name == 'equal':
                value = bridge.read('observe', config, output, frame)
                assert value['restart_preparation']['recovery_result']['input_sha256'] == equity._sha(recovery)
                slot = value['reusable_slot']
                assert slot['signatures'] == slot['posts'] == slot['reserves'] == 0
                assert slot['stats']['history_orders'] == len(safety['declared_orders'])
                assert slot['stats']['cache_hits'] == 0 and output.is_file()
                print('T7_CHECK:STRICT_EQUAL')
            else:
                bridge.fault = ('observe','r27-bound-atom')
                with pytest.raises(ValueError) as rejected:
                    bridge.read('observe', config, output, frame)
                # HistoryFailureContext retains the original display above the cause.
                assert str(rejected.value) == (
                    'NATIVE_REFUSED:RESTART_APPROVAL_DRIFT: RESTART_APPROVAL_DRIFT')
                assert not output.exists() and len(bridge.receipts) == 1
                bridge.finish_refusal()
                print('T7_CHECK:STRICT_PLUS_ONE')
    finally:
        bridge.close()


RR27_HANDOFF_CASES = {
    # actual cold reads, publication, CAS attempts, actual deletion
    'lock': (0, False, 0, False),
    'guard': (0, False, 0, False),
    'activation': (0, False, 0, False),
    'host-drift': (2, False, 0, False),
    'armed-drift': (2, False, 0, False),
    'activation-drift': (2, False, 0, False),
    'pending-readback': (2, False, 0, False),
    'replace': (2, False, 0, False),
    'fsync': (2, True, 0, False),
    'activation-readback': (2, True, 0, False),
    'before-cas': (2, True, 0, False),
    'cas-miss': (2, True, 1, False),
    'cas-unknown': (2, True, 1, True),
    'cas-readback-present': (2, True, 1, True),
    'cas-readback-error': (2, True, 1, True),
    'rotation-evidence': (2, True, 1, True),
    'dispatch-evidence': (2, True, 1, True),
}


def rr27_handoff_injection(monkeypatch, case, args, collection, record, old_bytes,
                          bridge, calls, reads):
    """Fault only original storage/I/O boundaries after real Current cold reads."""
    effects, queries, published, readback = [], [], [], []
    controller_calls = []
    actual_controller = control.run
    actual_fresh, actual_create = launch._restart_fresh, live._create_file
    actual_replace, actual_sync, actual_read = os.replace, live._sync_directory, live._read_file
    actual_delete, actual_find = collection.delete_one, collection.find_one
    if case == 'guard':
        collection.record = None
    if case == 'activation':
        changed = live.strict_json(old_bytes)
        changed['authorization_ref'] = 'different'
        guard.ACTIVATION_PATH.write_bytes(live.canonical(changed)+b'\n')
    initial_activation = guard.ACTIVATION_PATH.read_bytes()

    def fresh(*arguments, **keywords):
        value = actual_fresh(*arguments, **keywords)
        effects.append('read'+str(len(bridge.receipts)))
        if len(bridge.receipts) == 2:
            if case == 'host-drift': collection.record['scope']['host'] = 'other-host'
            if case == 'armed-drift': collection.record['armed_at'] = '2026-01-01T00:00:00.000Z'
        return value

    def create(path, raw):
        failures = {'before-cas':'barrier-before-rotation.json',
                    'rotation-evidence':'barrier-rotation.json',
                    'dispatch-evidence':'launch-dispatch.json'}
        if Path(path).name == failures.get(case):
            effects.append('write-error/'+Path(path).name)
            raise OSError('RR27_INJECTED_WRITE')
        actual_create(path, raw)
        if case == 'pending-readback' and Path(path).name == 'next-activation.json':
            Path(path).write_bytes(raw+b'\n')

    def replace(source, target):
        if Path(target) == guard.ACTIVATION_PATH:
            if case == 'replace': raise OSError('RR27_INJECTED_REPLACE')
            actual_replace(source, target)
            published.append(Path(target).read_bytes())
            effects.append('publish')
        else: actual_replace(source, target)

    def sync(path):
        if case == 'fsync' and published and Path(path) == guard.ACTIVATION_PATH.parent:
            raise OSError('RR27_INJECTED_FSYNC')
        return actual_sync(path)

    def read(path, *arguments, **keywords):
        raw = actual_read(path, *arguments, **keywords)
        if case == 'activation-drift' and len(bridge.receipts) == 2 and Path(path) == guard.ACTIVATION_PATH:
            return raw+b'\n'
        if published and Path(path) == guard.ACTIVATION_PATH:
            readback.append(raw)
            effects.append('activation-readback')
            if case == 'activation-readback': return raw+b'\n'
        return raw

    def delete(query):
        queries.append(copy.deepcopy(query))
        effects.append('cas')
        if case == 'cas-miss': return SimpleNamespace(deleted_count=0)
        value = actual_delete(query)
        effects.append('delete')
        if case == 'cas-unknown': raise OSError('RR27_INJECTED_CAS_UNKNOWN')
        if case == 'cas-readback-present': collection.record = copy.deepcopy(record)
        return value

    def find(*arguments, **keywords):
        if queries and case == 'cas-readback-error':
            effects.append('guard-read-error')
            reads.append('error')
            raise OSError('RR27_INJECTED_READBACK')
        value = actual_find(*arguments, **keywords)
        if queries: effects.append('guard-absent' if value is None else 'guard-present')
        return value

    def controller(*arguments, **keywords):
        controller_calls.append(arguments)
        effects.append('dispatch')
        return actual_controller(*arguments, **keywords)

    for target, name, function in ((launch,'_restart_fresh',fresh),(live,'_create_file',create),
            (os,'replace',replace),(live,'_sync_directory',sync),(live,'_read_file',read),
            (collection,'delete_one',delete),(collection,'find_one',find),(control,'run',controller)):
        monkeypatch.setattr(target,name,function)

    def check(error):
        tokens = {'lock':'ALREADY_RUNNING','guard':'UNEXPECTED_BARRIER','activation':'UNEXPECTED_ACTIVATION',
            'host-drift':'BARRIER_DRIFT','armed-drift':'BARRIER_DRIFT',
            'activation-drift':'ACTIVATION_DRIFT',
            'pending-readback':'ACTIVATION_WRITE','replace':'RR27_INJECTED_REPLACE',
            'fsync':'RR27_INJECTED_FSYNC','activation-readback':'ACTIVATION_WRITE',
            'before-cas':'RR27_INJECTED_WRITE','cas-miss':'BARRIER_ROTATION',
            'cas-unknown':'RR27_INJECTED_CAS_UNKNOWN','cas-readback-present':'BARRIER_ROTATION',
            'cas-readback-error':'RR27_INJECTED_READBACK',
            'rotation-evidence':'RR27_INJECTED_WRITE','dispatch-evidence':'RR27_INJECTED_WRITE'}
        assert str(error) == tokens[case]
        assert controller_calls == []
        count, did_publish, cas, deleted = RR27_HANDOFF_CASES[case]
        assert len(bridge.receipts) == count
        assert [row['reusable_slot']['operation'] for row in bridge.receipts] == ['observe','verify'][:count]
        assert all(row['reusable_slot'][key] == 0 for row in bridge.receipts
                   for key in ('signatures','posts','reserves'))
        assert queries == [record]*cas
        assert calls == (['rotate'] if deleted else [])
        assert len(published) == int(did_publish)
        assert (guard.ACTIVATION_PATH.read_bytes() != initial_activation) == did_publish
        readback_count = (0 if case == 'fsync' or not did_publish else
                          1 if case == 'activation-readback' else 2)
        assert readback == published*readback_count
        expected = ['read1','read2'] if count else []
        if did_publish:
            expected += ['publish'] + ['activation-readback']*readback_count
        if case == 'before-cas': expected += ['write-error/barrier-before-rotation.json']
        if cas:
            expected += ['cas'] + (['delete'] if deleted else [])
            if case == 'cas-readback-present': expected += ['guard-present']
            if case == 'cas-readback-error': expected += ['guard-read-error']
            if case in ('rotation-evidence','dispatch-evidence'):
                expected += ['guard-absent']
                expected += ['write-error/'+('barrier-rotation.json' if case=='rotation-evidence' else 'launch-dispatch.json')]
        assert effects == expected
        final_guard = copy.deepcopy(record)
        if case == 'host-drift': final_guard['scope']['host'] = 'other-host'
        if case == 'armed-drift': final_guard['armed_at'] = '2026-01-01T00:00:00.000Z'
        if case == 'guard' or (deleted and case != 'cas-readback-present'): final_guard = None
        assert collection.record == final_guard
        if cas:
            after = ([] if case in ('cas-miss','cas-unknown') else
                     ['error'] if case == 'cas-readback-error' else
                     [record] if case == 'cas-readback-present' else [None])
            # Current rechecks add four reads to the initial/launch barrier pair.
            assert reads == [record]*6+after
        assert not (Path(args.evidence_root)/args.run_id).exists()
        attempt = Path(args.evidence_root)/'launch-attempts'/args.run_id
        assert not (attempt/'launch-dispatch.json').exists()
        assert (attempt/'attempt-reserved.json').exists() == bool(count)
        put(Path(args.evidence_root)/(args.run_id+'-stage-evidence.json'),
            dict(case=case,error=str(error),effects=effects,guard_reads=reads,
                 guard_after=collection.record,published_sha256=[hashlib.sha256(raw).hexdigest() for raw in published],
                 activation_readback_sha256=[hashlib.sha256(raw).hexdigest() for raw in readback],
                 cas_queries=queries,native_receipts=bridge.receipts,controller_calls=len(controller_calls)))

    return check, dict(effects=effects,queries=queries,published=published,
                       activation_readbacks=readback,controller_calls=controller_calls)


def rr27_ordinary_e_environment(monkeypatch, capsys):
    """Public normal origin -> ordinary no-proc E, retaining original I/O traces."""
    env, anchor, timeline = rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + dt.timedelta(hours=12, seconds=2)
    env.calls, env.guard_reads, env.bridges = [], [], []
    env.native_case = 'rr27-public'
    env.native_selector = RR27_PUBLIC_PREFIX + 'rr27_public_account_pair_probe'
    original_find = env.collection.find_one
    original_delete = env.collection.delete_one
    original_insert = env.collection.insert_one
    def find(*args, **kwargs):
        value = original_find(*args, **kwargs)
        env.guard_reads.append(copy.deepcopy(value))
        return value
    def delete(*args, **kwargs):
        result = original_delete(*args, **kwargs)
        env.calls.append('rotate')
        return result
    def insert(*args, **kwargs):
        result = original_insert(*args, **kwargs)
        env.calls.append('arm')
        return result
    monkeypatch.setattr(env.collection, 'find_one', find)
    monkeypatch.setattr(env.collection, 'delete_one', delete)
    monkeypatch.setattr(env.collection, 'insert_one', insert)
    monkeypatch.setattr(launch, 'account_identity', lambda: env.account)
    activation = guard.ACTIVATION_PATH.read_bytes()
    safety_factory = n25_safety
    def safety(now):
        value = safety_factory(now)
        value['deployment_id'] = live.strict_json(activation)['storage_binding']['deployment_id']
        return value
    monkeypatch.setattr(sys.modules[__name__], 'n25_safety', safety)
    return env


@pytest.mark.parametrize('case', list(RR27_HANDOFF_CASES))
def test_rr27_current_handoff_stage_effects(monkeypatch, capsys, case):
    """Actual ordinary A4 E -> original Current, preserving every failing write stage."""
    env = rr27_ordinary_e_environment(monkeypatch, capsys)
    activation = guard.ACTIVATION_PATH.read_bytes()
    old = copy.deepcopy(env.collection.record)
    checks = []
    def before_main(args):
        checks.append(rr27_handoff_injection(monkeypatch,case,args,env.collection,old,
            activation,env.bridges[-1],env.calls,env.guard_reads)[0])
    env.before_main = before_main
    held = guard.AccountLock(env.account,control.MODE_SIGNED_FUTURE_LIVE).acquire() if case == 'lock' else None
    try:
        with pytest.raises((launch.Refused,guard.GuardRefused,OSError)) as refused:
            run_successor(env,monkeypatch,'rr27-handoff-next',0)
        assert len(checks) == len(env.bridges) == 1
        checks[0](refused.value)
    finally:
        if held is not None: held.close()
        for bridge in env.bridges: bridge.close()


def test_rr27_a4_e_normal_direct_successor(monkeypatch, capsys):
    """Real E -> N2 -> direct N3 with new measured K0 and original writer/seed each time."""
    env = rr27_ordinary_e_environment(monkeypatch, capsys)
    predecessor = env.collection.record['run_id']
    ledger = []
    for run in ['rr27-current-n2','rr27-current-n3']:
        old = copy.deepcopy(env.collection.record)
        activation = guard.ACTIVATION_PATH.read_bytes()
        env.calls.clear()
        env.guard_reads.clear()
        traces = []
        with monkeypatch.context() as step, contextlib.ExitStack() as cleanup:
            def before_main(args):
                cleanup.callback(env.bridges[-1].close)
                traces.append(rr27_handoff_injection(step,'positive',args,env.collection,
                    old,activation,env.bridges[-1],env.calls,env.guard_reads)[1])
            env.before_main = before_main
            result,bridge,args = run_successor(env,step,run,0)
            assert result['facts']['launcher_exit'] == result['facts']['child_returncode'] == 0
            assert env.calls == ['rotate','arm','seed']
            assert len(traces) == 1
            trace = traces[0]
            assert trace['queries'] == [old]
            assert trace['effects'] == ['read1','read2','publish','activation-readback',
                'activation-readback','cas','delete','guard-absent','guard-absent',
                'activation-readback','dispatch','activation-readback','activation-readback','guard-present']
            assert env.guard_reads == [old]*6+[None,None,env.collection.record]
            assert len(trace['controller_calls']) == 1
            current_activation = guard.ACTIVATION_PATH.read_bytes()
            assert trace['published'] == [current_activation]
            assert all(raw == current_activation for raw in trace['activation_readbacks'])
            assert [value['reusable_slot']['operation'] for value in bridge.receipts] == ['observe','verify','seed']
            assert all(value['reusable_slot'][field] == 0 for value in bridge.receipts
                       for field in ('signatures','posts','reserves'))
            approved = live.strict_json(Path(args.config).read_bytes())[equity.APPROVAL]
            assert 'recovery_input' not in approved
            for receipt in bridge.receipts:
                proof = (receipt['reusable_slot']['seed_preparation'] if receipt['reusable_slot']['operation']=='seed'
                         else receipt['restart_preparation'])
                assert isinstance(proof['current_takeover_facts_sha256'],str)
                assert 'recovery_result' not in proof
            assert approved['old_run_id'] == predecessor
            assert approved['cash_atoms'] == bridge.receipts[-1]['reusable_slot']['cash_atoms']
            attempt = Path(args.config).parent
            assert (attempt/'superseded-activation.json').read_bytes() == activation
            assert live.strict_json((attempt/'barrier-rotation.json').read_bytes())['readback_absent'] is True
            assert live.strict_json((attempt/'launch-dispatch.json').read_bytes())['controller_invocations'] == 1
            started = live.strict_json((env.root/run/'started.json').read_bytes())
            assert started['candidate_identity'] == control.public_identity({},live=True)
            assert live.candidate_digest(started) == live.strict_json(current_activation)['candidate_digest']
            ledger.append(dict(run=run,predecessor=predecessor,cash_atoms=approved['cash_atoms'],
                effects=trace['effects'],guard_reads=copy.deepcopy(env.guard_reads),
                native_receipts=bridge.receipts,controller_calls=len(trace['controller_calls'])))
            predecessor = run
    assert ledger[0]['native_receipts'][0]['observation'] != ledger[1]['native_receipts'][0]['observation']
    put(env.root/'rr27-current-success-effects.json',ledger)


@pytest.mark.parametrize('stage', ['observe','verify','seed'])
@pytest.mark.parametrize('fault', ['source_shape','identity','declaration','expired','replay','latch'])
def test_rr27_current_native_cold_safety(monkeypatch, capsys, stage, fault):
    """Changed machine inputs reach the actual Current parser/reader/seed after E."""
    env = rr27_ordinary_e_environment(monkeypatch, capsys)
    old = copy.deepcopy(env.collection.record)
    activation = guard.ACTIVATION_PATH.read_bytes()
    env.fault = (stage,fault)
    components = []
    if fault == 'identity':
        actual_read = NativeBridge.read
        def checked_read(reader, operation, config, output, frame=None):
            if operation == stage:
                for field in ('source_shape', 'declaration'):
                    component = NativeBridge(case='rr27-public', selector=env.native_selector)
                    component.fault = (stage, field)
                    destination = output.with_name('rr27-component-'+stage+'-'+field+'.json')
                    try:
                        with pytest.raises(ValueError) as rejected:
                            actual_read(component, operation, config, destination, frame)
                        assert str(rejected.value) == 'NATIVE_REFUSED:RESTART_APPROVAL_DRIFT'
                        assert not destination.exists() and component.receipts == []
                        component.finish_refusal()
                        components.append(dict(stage=stage, field=field, error=str(rejected.value),
                            requests=component.requests, native_output=component.lines))
                    finally:
                        component.close()
            return actual_read(reader, operation, config, output, frame)
        monkeypatch.setattr(NativeBridge, 'read', checked_read)
    try:
        with pytest.raises(ValueError,match='NATIVE_REFUSED:') as refused:
            run_successor(env,monkeypatch,'rr27-current-cold-refuse',0)
        reasons = {'source_shape':'RESTART_APPROVAL_DRIFT','identity':'RESTART_APPROVAL_DRIFT',
            'declaration':'RESTART_APPROVAL_DRIFT','expired':'RESTART_APPROVAL_EXPIRED',
            'replay':'RESTART_APPROVAL_REPLAYED','latch':'RESTART_OCCUPANCY_UNKNOWN'}
        reason = reasons[fault]
        if fault == 'identity' and stage == 'observe': reason = 'InvalidInput at run_context: '+reason
        assert str(refused.value) == 'NATIVE_REFUSED:'+reason
        bridge = env.bridges[-1]
        completed = ['observe','verify','seed'].index(stage)
        assert len(bridge.receipts) == completed
        assert [row['reusable_slot']['operation'] for row in bridge.receipts] == ['observe','verify'][:completed]
        assert env.calls == (['rotate','arm','seed'] if stage == 'seed' else [])
        assert (guard.ACTIVATION_PATH.read_bytes() == activation) == (stage != 'seed')
        assert (env.collection.record == old) == (stage != 'seed')
        if stage != 'seed':
            assert not (env.root/'launch-attempts/rr27-current-cold-refuse'/
                        ('reconciliation-pass-'+str(completed+1)+'.json')).exists()
        assert not (env.root/'rr27-current-cold-refuse-seed.json').exists()
        assert all(row['reusable_slot'][key] == 0 for row in bridge.receipts
                   for key in ('signatures','posts','reserves'))
        if fault == 'identity':
            assert [(row['stage'],row['field']) for row in components] == [
                (stage,'source_shape'),(stage,'declaration')]
        put(env.root/'rr27-current-cold-refusal.json',dict(stage=stage,fault=fault,reason=str(refused.value),
            calls=env.calls,native_receipts=bridge.receipts,native_output=bridge.lines,
            paired_components=components))
    finally:
        for bridge in env.bridges: bridge.close()


RR27_PUBLIC_PREFIX = 'bot::runtime::live_control::startup_history::startup_equity::rr27_cash_pending::'
RR27_TEST_TIMELINE = None


def rr27_test_timeline(monkeypatch):
    """Sample once before inputs exist; advance only by the explicit test schedule."""
    real_datetime = dt.datetime
    anchor = real_datetime.now(dt.timezone.utc)
    anchor = anchor.replace(microsecond=(anchor.microsecond // 1000) * 1000)
    timeline = [anchor, anchor + dt.timedelta(hours=6)]
    class TestDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return timeline[0].astimezone(tz) if tz else timeline[0].replace(tzinfo=None)
    monkeypatch.setattr(dt, 'datetime', TestDateTime)
    monkeypatch.setattr(sys.modules[__name__], 'RR27_TEST_TIMELINE', timeline)
    return anchor, timeline


def bind_current_ordinary_candidate(monkeypatch):
    """Bind the explicit immutable candidate; still use the original identity algorithm."""
    for variable, owner, path_key, sha_key in (
            ('R25_LIVE_BINARY', control, 'LIVE_BINARY', 'LIVE_BINARY_SHA256'),
            ('R25_RECONCILE_BINARY', control.local_signer, 'RECONCILE_BINARY', 'RECONCILE_SHA256')):
        binary = Path(os.environ[variable])
        assert binary.is_file() and not binary.is_symlink()
        monkeypatch.setattr(owner, path_key, binary)
        monkeypatch.setattr(owner, sha_key, hashlib.sha256(binary.read_bytes()).hexdigest())
    import btc5m_pre_send_exit_recovery as releases
    manifest_path, manifest_sha = releases._release_selector(control.LIVE_BINARY_SHA256)
    raw = (ROOT / manifest_path).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == manifest_sha
    inputs = {name for artifact in json.loads(raw).values() for name in artifact['depfile_inputs']}
    inputs.update((
        'tools/predictfun/btc5m_pre_send_exit_recovery.py', 'tools/predictfun/btc5m_launch.py',
        'tools/predictfun/tests/test_btc5m_pre_send_exit_recovery.py',
        'tools/predictfun/tests/test_btc5m_launch.py', 'tools/predictfun/tests/test_btc5m_control.py',
        'tools/predictfun/tests/test_btc5m_reusable_restart.py',
        'src/service/predict_fun/account/manual_restart_1d6a/current_takeover/capacity_tests.rs',
        'src/bot/runtime/live_control/tests/startup_history/startup_equity.rs',
        'src/service/predict_fun/account/manual_restart_1d6a/current_takeover/capacity_tests/rr27_cash_pending.rs',
        'src/bot/runtime/live_control/tests/startup_history/startup_equity/rr27_cash_pending.rs',
        'src/bot/runtime/live_control/tests/startup_history/startup_equity/current_takeover.rs',
        'src/bot/runtime/live_events.rs'))
    monkeypatch.setattr(control, 'LIVE_PATHS', tuple(sorted(set(control.LIVE_PATHS) | inputs)))


def test_rr27_actual_public_identity_and_ordinary_binaries(monkeypatch):
    """Run the original identity consumer against the fixed v6b ordinary pair."""
    manifest = ROOT / ('data/reports/2026-12-09-btc5m-r27-offline-candidate/'
                       'evidence/artifacts-recovery-expiry-v6b.json')
    raw = manifest.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == (
        '5583827ac33a490837f4bd4f2f14bceceb2227f1ff703df2c5a608f1b8cdf33f')
    artifacts = json.loads(raw)
    for variable, target in (('R25_LIVE_BINARY', 'polymarket-toolkits'),
                             ('R25_RECONCILE_BINARY', 'btc5m_reconcile')):
        artifact = artifacts[target]
        binary = Path(os.environ[variable])
        assert str(binary) == artifact['path']
        assert hashlib.sha256(binary.read_bytes()).hexdigest() == artifact['sha256']
    bind_current_ordinary_candidate(monkeypatch)
    from test_btc5m_startup_equity import test_r25_actual_public_identity_and_ordinary_binaries
    test_r25_actual_public_identity_and_ordinary_binaries()


def bootstrap_public_history(monkeypatch, *, advance_clock=True):
    """Produce the finite public origin with original writers and real supervised seed/exit."""
    schedule = None
    if advance_clock and RR27_TEST_TIMELINE is None and 'RR27_EXPIRY_TEST_CASE' not in os.environ:
        anchor, timeline = rr27_test_timeline(monkeypatch)
        # End the origin before the real UTC sample used by the order TTL.
        anchor -= dt.timedelta(hours=6, seconds=1)
        timeline[:] = [anchor, anchor + dt.timedelta(hours=6)]
        schedule = anchor, timeline
    bind_current_ordinary_candidate(monkeypatch)
    import pymongo
    from pymongo.write_concern import WriteConcern
    assert os.environ.get('RR26_CANONICAL_OVERLAY') == '1'
    root = ROOT / ('data/reports/' + dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date().isoformat() + '-btc5m-controlled-paper/evidence')
    root.mkdir(parents=True, exist_ok=True)
    bridge = NativeBridge(case='rr27-public', selector=RR27_PUBLIC_PREFIX+'rr27_public_account_pair_probe')
    account = dict(venue='PREDICT_FUN',chain_id=56,account_mode='predict-account',
        trading_address=bridge.metadata['trading_address'].lower(),signer_address=bridge.metadata['signer_address'].lower())
    for module,field,value in ((live,'TRADING_ADDRESS',account['trading_address']), (live,'SIGNER_ADDRESS',account['signer_address']),
            (control.local_signer,'TRADING_ADDRESS',account['trading_address']), (control.local_signer,'SIGNER',account['signer_address'])):
        monkeypatch.setattr(module,field,value)
    now = dt.datetime.now(dt.timezone.utc)
    safety = n25_safety(now)
    old = dict(_id=guard.scope_id(account),schema_version=guard.GUARD_SCHEMA,scope={**account,'host':'rr27-public-fixture'},state='ARMED',
        **{key:safety['old_'+key] for key in ('run_id','risk_window_id','authorization_ref','candidate_digest')},armed_at=now.isoformat())
    old_raw = live.canonical({'TEST_FIXTURE':'finite initial activation only'})+b'\n'
    put(guard.ACTIVATION_PATH,old_raw)
    orders = bridge.metadata['orders']
    safety.update(account_identity=account,declared_orders=orders,old_activation_sha256=hashlib.sha256(old_raw).hexdigest(),takeover_ref='rr27-public-origin-safety')
    source = root/safety['takeover_ref']
    put(source/'operator.json',{'TEST_FIXTURE':'finite initial operator responsibility only'})
    safety['source_evidence_sha256']=[{'path':'operator.json','sha256':hashlib.sha256((source/'operator.json').read_bytes()).hexdigest()}]
    put(source/'attempt-reserved.json',safety)
    data = control.read_public_config(control.BOT/'tools/predictfun/btc5m-controlled-paper.json')
    data['controlled_run']=intent()['controlled_run']
    data['controlled_run']['budget_usdt']=98
    data['strategies']['limits'].pop('max_loss_usd',None)
    data['bot'].update(enable_trading=True,mock_trading=False)
    data.pop('controlled_paper',None)
    config=root/'rr27-public-origin-intent.json'
    put(config,data)
    args=launch.build_parser().parse_args(['--config',str(config),'--run-id','rr27-public-origin','--risk-window-id','rr27-public-origin-window',
        '--authorization-ref','rr27-public-origin-auth','--operations-mode','supervised','--takeover-ref',safety['takeover_ref'],'--evidence-root',str(root)])
    args.deployment_id=safety['deployment_id']
    args.old_run,args.old_risk_window,args.old_authorization_ref,args.old_digest=(old[k] for k in ('run_id','risk_window_id','authorization_ref','candidate_digest'))
    args.declared_order=orders
    args.startup_safety=launch._read_startup_safety(root,args,old,old_raw,account,dt.datetime.now(dt.timezone.utc))
    class Collection:
        record=old
        def with_options(self,**kwargs):return self
        def find_one(self,*args,**kwargs):return copy.deepcopy(self.record)
        def delete_one(self,query):
            assert self.record==query
            self.record=None
            return SimpleNamespace(deleted_count=1)
        def insert_one(self,value):
            assert self.record is None
            self.record=copy.deepcopy(value)
            return SimpleNamespace(acknowledged=True)
    collection=Collection()
    class Database:
        def __getitem__(self,name):
            assert name=='07_trading_btc5m_live_guard'
            return collection
        def get_collection(self,name,**kwargs):return self[name]
        def list_collection_names(self,**kwargs):return ['07_trading_btc5m_live_guard']
    class Client:
        def get_database(self,*args,**kwargs):return Database()
        def close(self):pass
    uri='mongodb://synthetic:synthetic@172.25.240.1:27017/tradingagents?authSource=admin&tls=false'
    monkeypatch.setattr(launch,'_barrier_collection',lambda:(Client(),uri,Database(),guard,pymongo,WriteConcern))
    monkeypatch.setattr(pymongo,'MongoClient',lambda *a,**k:Client())
    monkeypatch.setattr(control,'check_environment',lambda env:'synthetic-api')
    monkeypatch.setattr(control.local_signer,'_read_owned',lambda:b'0'*63+b'1')
    monkeypatch.setenv(guard.CREDENTIAL_ENV,uri)
    monkeypatch.setenv('YQUANT_PREDICT_FUN_TOKEN','synthetic-offline')
    readers=[bridge]
    fixture_case=[os.environ.get('RR27_EXPIRY_TEST_CASE','normal-origin')]
    def reconcile(config,rpc_url,declared,output,*,environment,observation_intent=None):
        assert declared==orders
        value=readers[0].read('observe' if observation_intent else 'verify',config,output,observation_intent.frame if observation_intent else None)
        return {'exit_code':0,'projection':value}
    monkeypatch.setattr(control.local_signer,'reconcile_account',reconcile)
    native=os.environ['R25_NATIVE_TEST_BINARY']
    children=[]
    def child(command,**kwargs):
        child_env=dict(kwargs.pop('env'))
        child_env.update(BTC5M_RR27_PUBLIC_CHILD_ARGV_JSON=json.dumps(command),BTC5M_RR27_FIXTURE_CASE=fixture_case[0])
        if RR27_TEST_TIMELINE is not None:
            child_env['BTC5M_RR27_TEST_UTC'] = dt.datetime.now(dt.timezone.utc).isoformat()
            finish = RR27_TEST_TIMELINE[1]
            if schedule is not None and fixture_case[0] == 'cash-target':
                # Two feed samples and one settlement tick, each one millisecond.
                finish = RR27_TEST_TIMELINE[0] + dt.timedelta(milliseconds=3)
            child_env['BTC5M_RR27_TEST_FINISH_UTC'] = finish.isoformat()
        process=subprocess.Popen([native,RR27_PUBLIC_PREFIX+'rr27_public_cash_pending_history_probe','--exact','--ignored','--nocapture'],env=child_env,**kwargs)
        children.append(process)
        return process
    real_run=control.run
    monkeypatch.setattr(control,'run',lambda argv,**kwargs:real_run(argv,popen=child,**kwargs))
    directory=root/'launch-attempts'/args.run_id
    launch._prepare_startup_equity(args,directory,{},copy.deepcopy(data))
    def evidence(name,value):put(directory/name,value)
    def activate(value):
        evidence('superseded-activation.json',old_raw)
        pending=directory/'next-activation.json'
        put(pending,value)
        os.replace(pending,guard.ACTIVATION_PATH)
        live._sync_directory(guard.ACTIVATION_PATH.parent)
        assert guard.ACTIVATION_PATH.read_bytes()==live.canonical(value)+b'\n'
    def rotate(value):
        evidence('barrier-before-rotation.json',value)
        deleted = collection.delete_one(value).deleted_count
        absent = collection.find_one({}) is None
        assert type(deleted) is int and deleted == 1 and absent
        evidence('barrier-rotation.json', {
            'previous_run_id': value['run_id'], 'new_run_id': args.run_id,
            'deleted_count': deleted, 'readback_absent': absent})
    approval=live.strict_json(Path(args.config).read_bytes())[equity.APPROVAL]
    result=launch.launch(args,now=dt.datetime.now(dt.timezone.utc),fetch_account=lambda:account,
        read_barrier=lambda _:collection.find_one({}),rotate_barrier=rotate,write_activation=activate,write_evidence=evidence,
        controller=lambda argv,**kwargs:control.run(argv,evidence_root=root,**kwargs),read_secret=lambda:{'YQUANT_PREDICT_FUN_TOKEN':'synthetic-offline'},
        candidate_identity=lambda:control.public_identity({},live=True),validate=guard.validate_activation)
    assert result['facts']['launcher_exit']==0,result
    assert len(children)==1 and children[0].returncode==0
    bridge.finish()
    bridge.close()
    if schedule is not None:
        anchor, timeline = schedule
        timeline[0] = anchor + dt.timedelta(hours=6, seconds=1)
        timeline[1] = anchor + dt.timedelta(hours=12, seconds=1)
        original_run = control.run
        def after_child(*args, **kwargs):
            result = original_run(*args, **kwargs)
            if fixture_case[0] == 'cash-target':
                timeline[0] += dt.timedelta(milliseconds=3)
            return result
        monkeypatch.setattr(control, 'run', after_child)
        import btc5m_pre_send_exit_recovery as releases
        _, root, _ = releases.live_paths(ROOT, timeline[0], 'rr27-public-cash', None)
        root.mkdir(parents=True, exist_ok=True)
    return SimpleNamespace(root=root,account=account,template=data,collection=collection,children=children,args=args,readers=readers,fixture_case=fixture_case,original_controller=real_run)


class NativeBridge:
    """One cold original test consumer per attempt, with measured cash transport."""
    def __init__(self, delta=0, case='current-reusable', *, selector=SELECTOR):
        self.case = case
        self.delta, self.lines, self.receipts, self.requests = delta, [], [], []
        self.fault: tuple[str, str] | None = None
        self.process = subprocess.Popen([os.environ['R25_NATIVE_TEST_BINARY'], selector, '--exact', '--ignored', '--nocapture'],
            env={**os.environ, 'N25_RUNTIME_CASE':case}, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.metadata = self.response()

    def response(self):
        while True:
            line = self.process.stdout.readline()
            self.lines.append(line)
            assert line, ''.join(self.lines)
            if line.startswith('R25_RESPONSE='):
                return json.loads(line.removeprefix('R25_RESPONSE='))

    def read(self, operation, config, output, frame=None, *, orders=None):
        from test_btc5m_startup_equity import n25_mutate_native_input
        fault = self.fault[1] if getattr(self, 'fault', None) and self.fault[0] == operation else ''
        frame = frame.decode() if isinstance(frame, bytes) else frame
        if fault and not fault.startswith('r27-'):
            config, frame = n25_mutate_native_input(config, frame, fault)
        request = {'operation':operation, 'config':str(config), 'output':str(output),
            'frame':frame, 'cash_delta_atoms':self.delta, 'fault':fault}
        if self.case.startswith('r28-'):
            assert operation in ('observe','verify') and orders is not None
            request['orders'] = orders
        if self.case == 'rr27-public' and RR27_TEST_TIMELINE is not None:
            request['test_utc'] = dt.datetime.now(dt.timezone.utc).isoformat()
        self.requests.append(copy.deepcopy(request))
        assert self.process.stdin is not None
        self.process.stdin.write(json.dumps(request) + '\n')
        self.process.stdin.flush()
        answer = self.response()
        if 'refused' in answer:
            self.refusal = answer['refused']
            raise ValueError('NATIVE_REFUSED:' + self.refusal)
        assert answer == {'complete':True}, ''.join(self.lines)
        value = live.strict_json(output.read_bytes())
        if self.case.startswith('current-reusable'):
            assert value['reusable_slot']['operation'] == operation
            assert all(value['reusable_slot'][name] == 0 for name in ('signatures', 'posts', 'reserves'))
        self.receipts.append(value)
        return value

    def finish_refusal(self):
        """Verify a real refused response completes the original native test cleanly."""
        self.process.stdin.close()
        assert self.process.wait(timeout=60) == 0
        self.lines.append(self.process.stdout.read())
        assert '1 passed; 0 failed' in ''.join(self.lines)

    def finish(self):
        self.process.stdin.close()
        assert self.process.wait(timeout=60) == 0
        self.lines.append(self.process.stdout.read())
        assert '1 passed; 0 failed' in ''.join(self.lines)
        if self.case == 'rr27-public':
            assert [value['restart_preparation']['phase'] for value in self.receipts] == ['OBSERVATION', 'FINAL']
        else:
            assert len(self.receipts) == 3
        if self.case.startswith('current-reusable'):
            assert [value['reusable_slot']['operation'] for value in self.receipts] == ['observe', 'verify', 'seed']

    def close(self):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=10)


def bootstrap_normal(root, activation_path, bridge, identity, run='rr26-normal-origin'):
    """Produce a finite initial N fixture with real Current reads, seed and events.

    This fixture is not the original-launcher acceptance: all successors below are.
    """
    now = dt.datetime.now(dt.timezone.utc)
    safety = n25_safety(now)
    if safety['old_run_id'] == run:
        safety['old_run_id'] = 'rr26-earlier-fixture-origin'
    account = {**safety['account_identity'], 'trading_address':bridge.metadata['trading_address'].lower(),
               'signer_address':bridge.metadata['signer_address'].lower()}
    safety.update(account_identity=account, declared_orders=bridge.metadata['orders'])
    old_guard = {key:safety['old_' + key] for key in ('run_id', 'risk_window_id', 'authorization_ref', 'candidate_digest')}
    barriers = [copy.deepcopy(old_guard)]
    old_raw = live.canonical({'fixture':'prior activation'}) + b'\n'
    safety['old_activation_sha256'] = hashlib.sha256(old_raw).hexdigest()
    data = control.read_public_config(control.BOT / 'tools/predictfun/btc5m-controlled-paper.json')
    data['bot'].update(enable_trading=True, mock_trading=False)
    data.pop('controlled_paper', None)
    data['controlled_run'] = intent()['controlled_run']
    data['strategies']['limits'].pop('max_loss_usd', None)
    binding = dict(run_id=run, risk_window_id='rr26-origin-window', authorization_ref='rr26-origin-auth',
                   attempt_id=run, candidate_identity={'binary_sha256':identity['binary_sha256']})
    directory = root / 'launch-attempts' / run
    config = directory / 'account-read-config.json'
    raw = live.canonical(data) + b'\n'
    request = equity.bind_observation(data, safety, binding, raw, now)
    put(config, raw)
    first = bridge.read('observe', config, directory / 'reconciliation-pass-1.json', request.frame)
    prepared = first['restart_preparation']
    record = {'reserved_utc':now.isoformat(), 'run_id':run, 'maximum_controller_invocations':1, 'automatic_retry':False,
        'restart_preparation':{key:prepared[key] for key in
            ('intent_sha256', 'context_sha256', 'safety_facts_sha256', 'current_takeover_facts_sha256')}}
    record['restart_preparation'].update(source_evidence_sha256=safety['source_evidence_sha256'],
        first_read_sha256=hashlib.sha256((directory / 'reconciliation-pass-1.json').read_bytes()).hexdigest(),
        candidate_identity=binding['candidate_identity'], old_activation_sha256=safety['old_activation_sha256'],
        old_guard_sha256=hashlib.sha256(live.canonical(old_guard)).hexdigest())
    reserved = live.canonical(record) + b'\n'
    final = equity.materialize_final(data, safety, binding, int(first['account']['collateral_atoms']), prepared,
                                     hashlib.sha256(reserved).hexdigest(), dt.datetime.now(dt.timezone.utc))
    approval = final[equity.APPROVAL]
    put(directory / 'attempt-reserved.json', reserved)
    put(directory / 'public-config.json', final)
    put(directory / 'superseded-activation.json', old_raw)
    put(directory / 'barrier-before-rotation.json', old_guard)
    before = len(barriers)
    barriers.remove(old_guard)
    deleted = before - len(barriers)
    absent = not barriers
    assert deleted == 1 and absent
    put(directory / 'barrier-rotation.json', {
        'previous_run_id': old_guard['run_id'], 'new_run_id': run,
        'deleted_count': deleted, 'readback_absent': absent})
    bridge.read('verify', directory / 'public-config.json', directory / 'reconciliation-pass-2.json')
    bridge.read('seed', directory / 'public-config.json', directory / 'seed-receipt.json')
    bridge.finish()
    windows = {key:approval[key] for key in ('run_id', 'risk_window_id', 'authorization_ref', 'operations_mode', 'started_at', 'deadline_at')}
    started = dict(schema_version=live.SCHEMA_VERSION, strategy_contract='phase1_net_shares', **windows,
        account_identity=account, recovery_policy='COLD_START_REFUSE', cash_recovery_policy='MANUAL_PAUSE',
        asset_units={'collateral_symbol':'USDT','collateral_decimals':18,'share_decimals':18,'gas_symbol':'BNB','gas_decimals':18},
        candidate_identity=identity, public_config_identity=launch.public_config_identity(final, control.parameters(final)))
    context = {key:started[key] for key in set(live.CONTEXT_KEYS.split()) & set(started)}
    gas = {'payer_address':account['signer_address'],'minimum_balance_atoms':str(launch.MIN_GAS_ATOMS),
           'maximum_consumption_atoms':str(launch.MIN_GAS_ATOMS)}
    context.update(schema_version='btc5m-live-context/1', candidate_digest=live.candidate_digest(started), gas_policy=gas)
    activation = dict(schema_version='btc5m-live-activation/1', authorization_ref=windows['authorization_ref'],
        risk_window_id=windows['risk_window_id'], operations_mode=windows['operations_mode'], account_identity=account,
        not_before=windows['started_at'], deadline_at=windows['deadline_at'], candidate_digest=context['candidate_digest'],
        storage_binding={'deployment_id':'dep-1','database':'tradingagents','collection':'07_trading_btc5m_live_guard',
            'credential_env':guard.CREDENTIAL_ENV,'endpoint_id':{'scheme':'mongodb','hosts':['172.25.240.1:27017'],'replica_set':None,'tls':False}},
        gas_policy=gas, takeover_ref='rr26-origin')
    args = SimpleNamespace(rpc_url='[REDACTED]', declared_order=safety['declared_orders'])
    put(directory / 'launch-dispatch.json', {'controller_argv':launch.controller_arguments(args, directory / 'public-config.json', windows, account),
        'run_id':run,'binary_sha256':identity['binary_sha256'],'controller_invocations':1,'automatic_retry':False})
    store = live.LiveEventStore(root / run, started, final, context)
    try:
        for line in bridge.lines:
            if line.startswith('BTC5M_EVENT ') and json.loads(line.removeprefix('BTC5M_EVENT '))['run_id'] == run:
                store.append(line.encode(), ack=lambda _: None)
        control.finish_live_evidence(store, dict(launcher_exit=0,child_returncode=0,child_signal=None,
            forced_cleanup=False,stop_reason='DEADLINE'), store.relations.final)
    finally:
        store.close()
    put(activation_path, activation)
    return dict(_id=guard.scope_id(account),schema_version=guard.GUARD_SCHEMA,scope={**account,'host':'rr26-offline'},
        state='ARMED',run_id=run,risk_window_id=windows['risk_window_id'],authorization_ref=windows['authorization_ref'],
        candidate_digest=context['candidate_digest'],armed_at=now.isoformat(timespec='milliseconds').replace('+00:00','Z')), account, data


@pytest.fixture
def rr26_environment(monkeypatch, manual_token=None):
    """Only storage/secrets/transport are synthetic; original qualification stays real."""
    bind_current_ordinary_candidate(monkeypatch)
    import pymongo
    from pymongo.write_concern import WriteConcern
    assert os.environ.get('RR26_CANONICAL_OVERLAY') == '1', 'requires D8 public overlay; never host data'
    day = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date().isoformat()
    root = ROOT / f'data/reports/{day}-btc5m-controlled-paper/evidence'
    root.mkdir(parents=True, exist_ok=True)
    saved = root / ('rr26-fixture.json' if manual_token is None else manual_token + '-fixture.json')
    if manual_token is not None:
        # Only the private synthetic overlay is writable; each manual fixture is independent.
        assert os.environ.get('RR26_CANONICAL_OVERLAY') == '1'
        if guard.ACTIVATION_PATH.exists():
            guard.ACTIVATION_PATH.rename(root / (manual_token + '-previous-activation.json'))
        monkeypatch.setenv('RR26_SYNTHETIC_HISTORY', str(root / (manual_token + '-history.json')))
    bridges, calls = [], []
    if not saved.exists():
        bridge = NativeBridge()
        bridges.append(bridge)
        metadata = bridge.metadata
        monkeypatch.setattr(live, 'TRADING_ADDRESS', metadata['trading_address'].lower())
        monkeypatch.setattr(live, 'SIGNER_ADDRESS', metadata['signer_address'].lower())
        record, account, template = bootstrap_normal(root, guard.ACTIVATION_PATH, bridge,
            control.public_identity({}, live=True), run=manual_token or 'rr26-normal-origin')
        put(saved, {'record':record,'account':account,'template':template})
    fixture = live.strict_json(saved.read_bytes())
    account, template = fixture['account'], fixture['template']
    monkeypatch.setattr(live, 'TRADING_ADDRESS', account['trading_address'])
    monkeypatch.setattr(live, 'SIGNER_ADDRESS', account['signer_address'])
    monkeypatch.setattr(control.local_signer, 'TRADING_ADDRESS', account['trading_address'])
    monkeypatch.setattr(control.local_signer, 'SIGNER', account['signer_address'])
    state_file = root / ('rr26-storage.json' if manual_token is None else manual_token + '-storage.json')
    class Collection:
        def __init__(self):
            self.record = live.strict_json(state_file.read_bytes()) if state_file.exists() else fixture['record']
        def with_options(self, **kwargs): return self
        def find_one(self, query, *args): return copy.deepcopy(self.record)
        def delete_one(self, query):
            assert self.record == query
            self.record = None
            calls.append('rotate')
            return SimpleNamespace(deleted_count=1)
        def insert_one(self, value):
            assert self.record is None
            self.record = copy.deepcopy(value)
            state_file.write_bytes(live.canonical(value) + b'\n')
            calls.append('arm')
            return SimpleNamespace(acknowledged=True)
    collection = Collection()
    class Database:
        def __getitem__(self, name):
            assert name == '07_trading_btc5m_live_guard'
            return collection
        def get_collection(self, name, **kwargs): return self[name]
        def list_collection_names(self, **kwargs): return ['07_trading_btc5m_live_guard']
    class Client:
        def get_database(self, *args, **kwargs): return Database()
        def close(self): pass
    uri = 'mongodb://synthetic:synthetic@172.25.240.1:27017/tradingagents?authSource=admin&tls=false'
    monkeypatch.setattr(launch, '_barrier_collection', lambda:(Client(),uri,Database(),guard,pymongo,WriteConcern))
    monkeypatch.setattr(pymongo, 'MongoClient', lambda *args, **kwargs:Client())
    monkeypatch.setattr(control, 'check_environment', lambda env:'synthetic-api')
    monkeypatch.setattr(control.local_signer, '_read_owned', lambda:b'0' * 63 + b'1')
    monkeypatch.setenv('YQUANT_PREDICT_FUN_TOKEN', 'synthetic-offline')
    yield SimpleNamespace(root=root,account=account,template=template,collection=collection,calls=calls,bridges=bridges)
    for bridge in bridges: bridge.close()


def run_successor(env, monkeypatch, name, delta, *, ordinary=False):
    """Original launcher/dispatch/controller; only normal native transport is bridged."""
    bridge = NativeBridge(delta, case=getattr(env, 'native_case', 'current-reusable'),
                          selector=getattr(env, 'native_selector', SELECTOR))
    bridge.fault = getattr(env, 'fault', None)
    env.bridges.append(bridge)
    old_raw = guard.ACTIVATION_PATH.read_bytes()
    old = env.collection.record
    now = dt.datetime.now(dt.timezone.utc)
    safety = n25_safety(now)
    safety.update({ 'old_' + key:old[key] for key in ('run_id','risk_window_id','authorization_ref','candidate_digest')})
    safety.update(old_activation_sha256=hashlib.sha256(old_raw).hexdigest(), account_identity=env.account,
        takeover_ref=name+'-safety',declared_orders=bridge.metadata['orders'])
    source = env.root / safety['takeover_ref']
    put(source / 'operator.json', {'subject':'synthetic-operator','purpose':'offline ownership only'})
    safety['source_evidence_sha256'] = [{'path':'operator.json','sha256':hashlib.sha256((source / 'operator.json').read_bytes()).hexdigest()}]
    put(source / 'attempt-reserved.json', safety)
    config = env.root / (name+'-intent.json')
    put(config, env.template)
    real_run = getattr(env, 'original_controller', control.run)
    real_reconcile = control.local_signer.reconcile_account
    def reconcile(config, rpc_url, orders, output, *, environment, observation_intent=None):
        value = bridge.read('observe' if observation_intent else 'verify', config, output,
                            observation_intent.frame if observation_intent else None)
        return {'exit_code':0,'projection':value}
    monkeypatch.setattr(control.local_signer, 'reconcile_account', reconcile)
    if not ordinary:
        def child(command, **kwargs):
            env.calls.append('seed')
            config = Path(command[command.index('--config')+1])
            bridge.read('seed', config, env.root / (name+'-seed.json'))
            bridge.finish()
            # Original supervisor consumes the actual native seed's emitted events.
            wire = env.root / (name+'-native-events.txt')
            put(wire, ''.join(line for line in bridge.lines if line.startswith('BTC5M_EVENT ') and
                json.loads(line.removeprefix('BTC5M_EVENT '))['run_id'] == name).encode())
            return subprocess.Popen([sys.executable,'-B','-c','import pathlib,sys;sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes())',str(wire)],
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        monkeypatch.setattr(control, 'run', lambda argv, **kwargs:real_run(argv,popen=child,**kwargs))
    args = launch.build_parser().parse_args(['--config',str(config),'--auto-prepare','--run-id',name,
        '--risk-window-id',name+'-window','--authorization-ref',name+'-auth','--takeover-ref',safety['takeover_ref'],
        '--operations-mode','supervised','--evidence-root',str(env.root)])
    if hasattr(env, 'before_main'):
        env.before_main(args)
    result = launch._main(args)
    monkeypatch.setattr(control, 'run', real_run)
    monkeypatch.setattr(control.local_signer, 'reconcile_account', real_reconcile)
    return result, bridge, args


def test_rr26_early_exit_and_0942(rr26_environment, monkeypatch):
    env = rr26_environment
    incident = ROOT / 'data/reports/2026-12-08-btc5m-approved-supervised-start-0942/evidence'
    directory = incident / 'btc5m-live-20261208-0942'
    archived = {name:(directory / name).read_bytes() for name in
                ('started.json', 'ended.json', 'public-config.json', 'live-context.json', 'events.jsonl', 'run-log.txt')}
    ended, started = (live.strict_json(archived[name]) for name in ('ended.json', 'started.json'))
    assert all(ended[name] is False for name in ('audit_complete', 'cash_complete', 'execution_complete'))
    assert ended['final_accounting'] is None and not (directory / 'child-exit-evidence.json').exists()
    historical_guard = live.strict_json((incident / 'post-failure-readback.json').read_bytes())['current_guard']
    with monkeypatch.context() as context:
        context.setattr(live, 'TRADING_ADDRESS', started['account_identity']['trading_address'])
        context.setattr(live, 'SIGNER_ADDRESS', started['account_identity']['signer_address'])
        with pytest.raises(launch.Refused, match='HISTORY_REQUIRES_TAKEOVER'):
            launch._stopped_window(historical_guard, started['account_identity'])
    assert all((directory / name).read_bytes() == value for name, value in archived.items())
    if os.environ.get('RR26_NO_PROCFS') == '1':
        assert not Path('/proc/self/fd/0').exists()
        result, bridge, _ = run_successor(env, monkeypatch, 'rr26-early-a', 0, ordinary=True)
        assert result['facts']['child_returncode'] == 1 and result['facts']['launcher_exit'] == 1
        receipt = live.strict_json((env.root / 'rr26-early-a/child-exit-evidence.json').read_bytes())
        assert receipt['stdout'] == {'bytes':0,'sha256':hashlib.sha256(b'').hexdigest(),'eof':True,'overflow':False}
        assert receipt['stderr'] == {'bytes':40,'sha256':'d35cce7ddc631ae3164b823d1b59046b56ebed41650c51f9ecef06922a2619ad','eof':True,'overflow':False}
        assert (env.root / 'rr26-early-a/events.jsonl').read_bytes() == b''
        assert [row['reusable_slot']['operation'] for row in bridge.receipts] == ['observe','verify']
        print('RR26_REAL_ORDINARY_E=' + json.dumps(receipt, sort_keys=True))
    else:
        assert Path('/proc/self/fd/0').exists()
        qualified = launch._qualify_predecessor(env.collection.record, env.account, guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
        assert qualified['qualification']['kind'] == 'PRE_NATIVE_CONTROL_CHANNEL_EXIT'
        result, bridge, args = run_successor(env, monkeypatch, 'rr26-next-b', 1)
        assert result['facts']['launcher_exit'] == 0
        assert len(bridge.receipts) == 3
        approval = live.strict_json(Path(args.config).read_bytes())[equity.APPROVAL]
        assert approval['old_run_id'] == 'rr26-early-a'
        assert bridge.receipts[-1]['reusable_slot']['cash_atoms'] == approval['cash_atoms']
        print('RR26_E_TO_NATIVE_SEED=' + json.dumps(bridge.receipts[-1]['reusable_slot'], sort_keys=True))


def test_rr26_normal_original_consumers(rr26_environment, monkeypatch):
    env = rr26_environment
    assert env.collection.record['run_id'] == 'rr26-next-b'
    old = {name:(env.root / 'rr26-next-b' / name).read_bytes() for name in ('ended.json','events.jsonl')}
    qualified = launch._qualify_predecessor(env.collection.record, env.account,
        guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
    assert qualified['qualification']['kind'] == 'NORMAL_COMPLETE'
    result, bridge, args = run_successor(env, monkeypatch, 'rr26-next-c', -1)
    assert result['facts']['launcher_exit'] == 0 and len(bridge.receipts) == 3
    approval = live.strict_json(Path(args.config).read_bytes())[equity.APPROVAL]
    assert approval['old_run_id'] == 'rr26-next-b'
    assert approval['cash_atoms'] == bridge.receipts[-1]['reusable_slot']['cash_atoms']
    assert all((env.root / 'rr26-next-b' / name).read_bytes() == raw for name,raw in old.items())
    print('RR26_N_TO_NATIVE_SEED=' + json.dumps(bridge.receipts[-1]['reusable_slot'], sort_keys=True))


def test_rr26_two_successors_same_code(rr26_environment, monkeypatch):
    env = rr26_environment
    approvals = []
    for run, predecessor in [('rr26-next-b','rr26-early-a'), ('rr26-next-c','rr26-next-b')]:
        directory = env.root / 'launch-attempts' / run
        final = live.strict_json((directory / 'public-config.json').read_bytes())
        approval = final[equity.APPROVAL]
        assert approval['old_run_id'] == predecessor
        first = live.strict_json((directory / 'reconciliation-pass-1.json').read_bytes())
        second = live.strict_json((directory / 'reconciliation-pass-2.json').read_bytes())
        seed = live.strict_json((env.root / (run+'-seed.json')).read_bytes())
        slots = [first['reusable_slot'],second['reusable_slot'],seed['reusable_slot']]
        assert [slot['operation'] for slot in slots] == ['observe','verify','seed']
        assert all(slot['cash_atoms'] == approval['cash_atoms'] for slot in slots)
        assert all(slot[name] == 0 for slot in slots for name in ('signatures','posts','reserves'))
        approvals.append(approval)
    assert approvals[0]['cash_atoms'] != approvals[1]['cash_atoms']
    assert approvals[0]['candidate_identity'] == approvals[1]['candidate_identity']
    assert approvals[0]['authorization_ref'] != approvals[1]['authorization_ref']
    assert approvals[0]['risk_window_id'] != approvals[1]['risk_window_id']
    assert env.collection.record['run_id'] == 'rr26-next-c'
    ancestor = live.strict_json((env.root / 'launch-attempts/rr26-next-b/barrier-before-rotation.json').read_bytes())
    with pytest.raises(launch.Refused, match='UNEXPECTED_ACTIVATION'):
        launch._old_activation(guard.ACTIVATION_PATH, ancestor, env.account)
    preserved = guard.ACTIVATION_PATH.read_bytes(), copy.deepcopy(env.collection.record)
    for run in ('rr26-next-b', 'rr26-next-c'):
        for new_run in (run, run + '-replay'):
            args = launch.build_parser().parse_args(['--config', str(env.root / 'launch-attempts' / run / 'public-config.json'),
                '--auto-prepare', '--run-id', new_run, '--authorization-ref', new_run + '-auth', '--operations-mode', 'supervised'])
            with pytest.raises(launch.Refused, match='RESTART_APPROVAL_REPLAYED'):
                launch._main(args)
            assert (guard.ACTIVATION_PATH.read_bytes(), env.collection.record) == preserved
            assert not env.calls and not env.bridges


from test_btc5m_launch import native_main
import test_btc5m_launch as launch_tests
import test_btc5m_startup_equity as equity_tests
from test_btc5m_pre_send_exit_recovery import rr26_causal_copy_refused


@pytest.mark.parametrize('shape', ['missing-evidence', 'double-evidence', 'custom', 'bot-root', 'relative', 'symlink', 'argv'])
def test_rr26_paths_original_entry(native_main, monkeypatch, shape):
    if shape == 'argv':
        launch_tests.test_st25_exact_controller_argv_prewrite(native_main, monkeypatch)
    else:
        launch_tests.test_rr26_path_shape_precedes_secret(native_main, monkeypatch, shape)


@pytest.mark.parametrize('stage', ['observe', 'verify', 'seed'])
@pytest.mark.parametrize('fault', ['identity', 'chain', 'account-mode', 'signer', 'deployment',
                                  'old-candidate', 'old-activation', 'declaration'])
def test_rr26_identity_drift(rr26_environment, stage, fault):
    equity_tests.rr26_native_fault(rr26_environment, stage, fault)


@pytest.mark.parametrize('edge', ['T', 'N', 'before-E', 'E', 'before-D', 'D', 'future-T', 'future-confirmed', 'attempt'])
def test_rr26_replay_and_expiry(native_main, monkeypatch, edge):
    if edge == 'attempt':
        launch_tests.test_main_new_run_never_replays(native_main)
    else:
        equity_tests.test_st25_current_time_edges(edge)


@pytest.mark.parametrize('case', ['missing-receipt', 'stdout', 'stderr', 'truncated', 'overflow',
    'no-eof', 'extra-byte', 'signal', 'cleanup', 'unknown-exit', 'argv', 'printer', 'receipt-identity',
    'elf', 'mode', 'source', 'producer', 'release', 'event', 'unknown-send', 'risk', 'old-causal-family', 'extra-log'])
def test_rr26_causal_evidence_required(rr26_environment, monkeypatch, case):
    if case != 'release':
        rr26_causal_copy_refused(rr26_environment, monkeypatch, case)
        return
    # The old helper targets the old alias; damage the actually selected release,
    # retaining its original capture, positive qualification and rejection assertions.
    env = rr26_environment
    directory = env.root / 'launch-attempts/rr26-next-b'
    predecessor = live.strict_json((directory / 'barrier-before-rotation.json').read_bytes())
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
    digest = artifacts['binary'][1]
    selected, _ = recovery._release_selector(digest)
    assert selected != recovery.REUSABLE_RELEASE
    evidence[selected] += b' '
    with pytest.raises(recovery.Rejected, match='HISTORY_REQUIRES_TAKEOVER'):
        original(evidence, artifacts, **kwargs)
    assert all((ROOT / path).read_bytes() == raw for path, raw in originals.items())


@pytest.mark.parametrize('stage', ['observe', 'verify', 'seed'])
@pytest.mark.parametrize('fault', ['machine_unknown', 'pagination', 'terminal_owner', 'inflight', 'redeemable'])
def test_rr26_unknown_send_and_obligations(rr26_environment, stage, fault):
    equity_tests.rr26_native_fault(rr26_environment, stage, fault)


@pytest.mark.parametrize('stage', ['observe', 'verify', 'seed'])
@pytest.mark.parametrize('key', ['old_loss_latched', 'other_hard_stop', 'occupancy_known_clear'])
def test_rr26_protective_stop_not_restarted(rr26_environment, stage, key):
    equity_tests.rr26_native_fault(rr26_environment, stage, 'bool/' + key + '/conflict')


@pytest.mark.parametrize('case', ['lock', 'cas', 'write', 'ambiguous', 'reread-schema', 'reread-scope', 'reread-armed'])
def test_rr26_cas_and_write_unknown(native_main, monkeypatch, case):
    if case.startswith('reread-'):
        field = {'schema':'schema_version', 'scope':'scope', 'armed':'armed_at'}[case.removeprefix('reread-')]
        launch_tests.test_m123_barrier_reread_drift_never_publishes_activation(native_main, monkeypatch, field)
    else:
        consumer = {'lock':launch_tests.test_main_respects_an_already_held_real_account_lock,
            'cas':launch_tests.test_main_compare_and_delete_failure_never_starts_child,
            'write':launch_tests.test_main_activation_write_failure_preserves_old_bytes,
            'ambiguous':launch_tests.test_m123_ambiguous_delete_is_not_reissued_or_dispatched}[case]
        consumer(native_main, monkeypatch)


@pytest.mark.parametrize('stage', ['verify', 'seed'])
@pytest.mark.parametrize('fault', ['cash_plus', 'cash_minus', 'gas_q1', 'K0', 'B', 'R', 'mode', 'deadline', 'mirror', 'expired', 'replay'])
def test_rr26_equity_and_seed(rr26_environment, stage, fault):
    equity_tests.rr26_native_fault(rr26_environment, stage, fault)


@pytest.mark.parametrize('rpc_url,exit_code', [
    ('https://rpc.synthetic.invalid/v2/whole-test-key', 0),
    ('https://user:pass@rpc.synthetic.invalid/key?token=entire', 1)])
def test_rr26_audit_and_effect_stages(native_main, monkeypatch, capsys, rpc_url, exit_code):
    launch_tests.test_main_rpc_audit_redacted_only_at_persistence(native_main, monkeypatch, capsys, rpc_url, exit_code)


@pytest.mark.parametrize('variant', ['entry-cross', 'explicit-wrong-day', 'handoff-cross-expired'])
def test_rr26_calendar_current_original_entry(rr26_environment, monkeypatch, variant):
    equity_tests.rr26_calendar_auto(rr26_environment, monkeypatch, variant)


def manual_environment(monkeypatch, token, *, normal=False):
    """Independent SYNTHETIC A, retaining the public 0942 shape, not its bytes."""
    generator = rr26_environment.__wrapped__(monkeypatch, token)
    env = next(generator)
    try:
        original = env.root / token
        if normal:
            env.machine, env.token = original, token
            env.normal_ended = live.strict_json((original / 'ended.json').read_bytes())
            env.normal_events = [live.strict_json(line) for line in
                                 (original / 'events.jsonl').read_bytes().splitlines()]
            qualified = launch._qualify_predecessor(env.collection.record, env.account,
                guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
            assert qualified['qualification']['kind'] == 'NORMAL_COMPLETE'
            yield env
            return
        directory = ROOT / 'data/reports' / (token + '-noncanonical') / 'evidence' / token
        directory.parent.mkdir(parents=True)
        original.rename(directory)
        ended = live.strict_json((directory / 'ended.json').read_bytes())
        env.normal_ended = copy.deepcopy(ended)
        ended.update(final_event_seq=None, final_accounting=None, incomplete_reason='AUDIT_UNAVAILABLE',
            incomplete_detail=None, audit_complete=False, cash_complete=False, execution_complete=False,
            takeover_required=True, exit_facts=dict(launcher_exit=1, child_returncode=1,
                child_signal=None, forced_cleanup=False, stop_reason='PROCESS_FAILED'))
        (directory / 'ended.json').write_bytes(live.canonical(ended) + b'\n')
        normal_events = [live.strict_json(line) for line in (directory / 'events.jsonl').read_bytes().splitlines()]
        (directory / 'events.jsonl').write_bytes(b'')
        env.machine = directory
        env.token = token
        env.normal_events = normal_events
        assert not (directory / 'child-exit-evidence.json').exists()
        live.check_metadata(*(live.strict_json((directory / name).read_bytes()) for name in
            ('started.json', 'public-config.json', 'live-context.json')))
        yield env
    finally:
        generator.close()


@pytest.fixture
def rr26_manual_environment(monkeypatch, request):
    token = 'rr26-manual-' + hashlib.sha256(request.node.nodeid.encode()).hexdigest()[:14]
    yield from manual_environment(monkeypatch, token)


@pytest.fixture
def rr26_normal_environment(monkeypatch, request):
    """Use a separately qualified N for controls that must reach later gates."""
    token = 'rr26-normal-' + hashlib.sha256(request.node.nodeid.encode()).hexdigest()[:14]
    yield from manual_environment(monkeypatch, token, normal=True)


@pytest.mark.parametrize('ended', [[], None, 'not-an-object', 42, True],
    ids=['array', 'null', 'string', 'number', 'bool'])
def test_rr26_manual_ended_nonobject_fixed_unknown(rr26_manual_environment, monkeypatch, ended):
    """Legal JSON non-objects refuse before account reads or any launch effects."""
    env = rr26_manual_environment
    target = env.machine / 'ended.json'
    def before_main(args):
        target.write_bytes(live.canonical(ended) + b'\n')
    env.before_main = before_main
    _assert_first_jump_refused(env, monkeypatch, 'RESTART_OCCUPANCY_UNKNOWN', 0)


def _assert_first_jump_refused(env, monkeypatch, reason, delta):
    activation = guard.ACTIVATION_PATH.read_bytes()
    record = copy.deepcopy(env.collection.record)
    before = len(env.bridges)
    with pytest.raises(launch.Refused) as refused:
        run_successor(env, monkeypatch, env.token + '-b', delta)
    assert refused.value.reason == reason
    assert len(env.bridges) == before + 1
    assert env.bridges[-1].requests == env.bridges[-1].receipts == []
    assert env.calls == []
    assert guard.ACTIVATION_PATH.read_bytes() == activation
    assert env.collection.record == record
    for suffix in ('-b', '-c'):
        assert not (env.root / (env.token + suffix)).exists()
        assert not (env.root / 'launch-attempts' / (env.token + suffix)).exists()


def assert_manual_success(env, bridge, args, predecessor):
    """Original reserved bytes, FINAL and all three real native receipts agree."""
    final = live.strict_json(Path(args.config).read_bytes())
    approval = final[equity.APPROVAL]
    reserved = (Path(args.config).parent / 'attempt-reserved.json').read_bytes()
    qualification = live.strict_json(reserved)['predecessor_qualification']
    assert qualification == args.predecessor_qualification
    assert qualification['kind'] == 'NORMAL_COMPLETE' and qualification['source_sha256']
    assert qualification['predecessor']['old_run_id'] == predecessor
    assert approval['verified_evidence_sha256'] == hashlib.sha256(reserved).hexdigest()
    assert approval['old_run_id'] == predecessor
    assert [row['reusable_slot']['operation'] for row in bridge.receipts] == ['observe', 'verify', 'seed']
    assert all(row['reusable_slot']['cash_atoms'] == approval['cash_atoms'] for row in bridge.receipts)
    assert all(row['reusable_slot'][key] == 0 for row in bridge.receipts
        for key in ('signatures', 'posts', 'reserves'))
    return approval


@pytest.mark.parametrize('label', ['ARMED', 'diagnostic-HOLD', 'takeover-required'])
def test_rr26_manual_0942_shape_original_consumers(rr26_manual_environment, monkeypatch, label):
    env = rr26_manual_environment
    def labelled_source(args):
        source = env.root / args.takeover_ref
        (source / 'operator.json').write_bytes(live.canonical({'diagnostic_label':label}) + b'\n')
        safety = live.strict_json((source / 'attempt-reserved.json').read_bytes())
        safety['source_evidence_sha256'][0]['sha256'] = hashlib.sha256((source / 'operator.json').read_bytes()).hexdigest()
        (source / 'attempt-reserved.json').write_bytes(live.canonical(safety) + b'\n')
    env.before_main = labelled_source
    archived = {path.name:path.read_bytes() for path in env.machine.iterdir() if path.is_file()}
    with pytest.raises(launch.Refused):
        launch._qualify_predecessor(env.collection.record, env.account,
            guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
    _assert_first_jump_refused(env, monkeypatch, 'HISTORY_MISSING_OR_AMBIGUOUS', 1)
    assert all((env.machine / name).read_bytes() == raw for name, raw in archived.items())
    ended = live.strict_json((env.machine / 'ended.json').read_bytes())
    assert ended['final_accounting'] is None
    assert all(ended[key] is False for key in ('audit_complete', 'cash_complete', 'execution_complete'))


def test_rr26_manual_two_successors_same_code(rr26_manual_environment, monkeypatch):
    _assert_first_jump_refused(rr26_manual_environment, monkeypatch, 'HISTORY_MISSING_OR_AMBIGUOUS', 1)


def test_rr26_normal_two_successors_same_code(rr26_normal_environment, monkeypatch):
    """Keep the two-hop controls separate from the retired, incomplete ancestor."""
    env = rr26_normal_environment
    before = control.public_identity({}, live=True)
    ancestor = copy.deepcopy(env.collection.record)
    approvals, receipts = [], []
    predecessor = env.token
    for suffix, delta in (('-b', 1), ('-c', -1)):
        result, bridge, args = run_successor(env, monkeypatch, env.token + suffix, delta)
        assert result['facts']['launcher_exit'] == 0
        approvals.append(assert_manual_success(env, bridge, args, predecessor))
        receipts.extend(bridge.receipts)
        predecessor = env.token + suffix
        qualified = launch._qualify_predecessor(env.collection.record, env.account,
            guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
        assert qualified['qualification']['kind'] == 'NORMAL_COMPLETE'
    assert len(receipts) == 6 and approvals[0]['cash_atoms'] != approvals[1]['cash_atoms']
    assert control.public_identity({}, live=True) == before
    assert approvals[1]['old_run_id'] == env.token + '-b'
    assert approvals[0]['candidate_identity'] == approvals[1]['candidate_identity']
    with pytest.raises(launch.Refused, match='UNEXPECTED_ACTIVATION'):
        launch._old_activation(guard.ACTIVATION_PATH, ancestor, env.account)
    preserved = guard.ACTIVATION_PATH.read_bytes(), copy.deepcopy(env.collection.record)
    for suffix in ('-b', '-c'):
        final = env.root / 'launch-attempts' / (env.token + suffix) / 'public-config.json'
        args = launch.build_parser().parse_args(['--config', str(final), '--auto-prepare',
            '--run-id', env.token + suffix + '-replay', '--authorization-ref', env.token + '-new-auth'])
        with pytest.raises(launch.Refused, match='RESTART_APPROVAL_REPLAYED'):
            launch._main(args)
        assert (guard.ACTIVATION_PATH.read_bytes(), env.collection.record) == preserved


@pytest.mark.parametrize('stage', ['first', 'read1', 'read2', 'activate', 'rotate', 'dispatch',
    'unreadable', 'owner', 'symlink', 'hardlink', 'oversize', 'bad-json', 'identity',
    'duplicate-run', 'event-sequence', 'event-final-conflict', 'event-unknown-reason', 'unstable-fd',
    'read2-missing', 'activate-duplicate', 'rotate-missing', 'dispatch-missing', 'read2-inode'])
@pytest.mark.parametrize('name', ['started.json', 'public-config.json', 'live-context.json', 'ended.json', 'events.jsonl'])
def test_rr26_manual_pre_activation_drift(rr26_normal_environment, monkeypatch, stage, name):
    env = rr26_normal_environment
    target = env.machine / name
    original = target.read_bytes()
    old_activation = guard.ACTIVATION_PATH.read_bytes()
    phase = stage.partition('-')[0]
    late = phase in ('read1', 'read2', 'activate', 'rotate', 'dispatch')
    def before_main(args):
        if late or stage == 'first':
            return
        if stage in ('unreadable', 'owner', 'unstable-fd'):
            actual_open, actual_stat = os.open, os.fstat
            descriptors, reads = set(), []
            def opening(path, *arguments, **keywords):
                if Path(path) == target and stage == 'unreadable':
                    raise PermissionError('synthetic unreadable')
                fd = actual_open(path, *arguments, **keywords)
                if Path(path) == target:
                    descriptors.add(fd)
                return fd
            def metadata(fd):
                value = actual_stat(fd)
                if fd not in descriptors:
                    return value
                reads.append(True)
                fields = {key:getattr(value, key) for key in dir(value) if key.startswith('st_')}
                if stage == 'owner':
                    fields['st_uid'] += 1
                elif stage == 'unstable-fd' and len(reads) > 1:
                    fields['st_mtime_ns'] += 1
                return SimpleNamespace(**fields)
            monkeypatch.setattr(os, 'open', opening)
            monkeypatch.setattr(os, 'fstat', metadata)
        elif stage == 'symlink':
            target.rename(target.with_suffix('.original'))
            target.symlink_to(target.with_suffix('.original').name)
        elif stage == 'hardlink':
            os.link(target, target.with_suffix('.linked'))
        elif stage == 'oversize':
            target.write_bytes(b' ' * (65537 if name in ('ended.json','live-context.json') else 1048577))
        elif stage == 'bad-json':
            target.write_bytes(b'{"duplicate":1,"duplicate":2}\n')
        elif stage == 'identity':
            value = copy.deepcopy(env.normal_events[0]) if name == 'events.jsonl' else live.strict_json(original)
            if name == 'public-config.json':
                value['bot']['enable_trading'] = False
            else:
                value['run_id'] = 'wrong-direct-predecessor'
            target.write_bytes(live.canonical(value) + b'\n')
        elif stage == 'duplicate-run':
            duplicate = ROOT / 'data/reports' / (env.token + '-duplicate') / 'evidence' / env.token
            duplicate.mkdir(parents=True)
            for path in env.machine.iterdir():
                if path.is_file():
                    (duplicate / path.name).write_bytes(path.read_bytes())
        else:
            events = copy.deepcopy(env.normal_events)
            if stage == 'event-sequence':
                events[0]['event_seq'] += 1
            elif stage == 'event-unknown-reason':
                events[-1]['payload']['stop_reason'] = 'UNSUPPORTED_REASON'
            else:
                ended = copy.deepcopy(env.normal_ended)
                ended['final_event_seq'] += 1
                (env.machine / 'ended.json').write_bytes(live.canonical(ended) + b'\n')
            (env.machine / 'events.jsonl').write_bytes(b''.join(live.canonical(event) + b'\n' for event in events))
    # Qualify the intact N first. Mutate only as the first protection scan starts.
    protection = launch._read_predecessor_protection
    scans = []
    def first_scan(*args, **kwargs):
        if not scans:
            if stage == 'first':
                target.unlink()
            else:
                before_main(None)
        scans.append(True)
        return protection(*args, **kwargs)
    monkeypatch.setattr(launch, '_read_predecessor_protection', first_scan)
    fired = []
    def mutate():
        if not fired:
            if stage.endswith('-missing'):
                target.unlink()
            elif stage.endswith('-duplicate'):
                duplicate = ROOT / 'data/reports' / (env.token + '-late-copy') / 'evidence' / env.token
                duplicate.mkdir(parents=True)
                (duplicate / 'started.json').write_bytes((env.machine / 'started.json').read_bytes())
            elif stage.endswith('-inode'):
                target.rename(target.with_suffix('.previous'))
                target.write_bytes(original)
            else:
                target.write_bytes(original if name == 'events.jsonl' else original + b'\n')
            fired.append(True)
    count = []
    real_safety = launch._read_startup_safety
    def read_safety(*args, **kwargs):
        count.append(True)
        return real_safety(*args, **kwargs)
    monkeypatch.setattr(launch, '_read_startup_safety', read_safety)
    real_fresh = launch._restart_fresh
    def fresh(*args, **kwargs):
        value = real_fresh(*args, **kwargs)
        slot = value.get('reusable_slot', {}).get('operation')
        if phase == {'observe':'read1', 'verify':'read2'}.get(slot):
            mutate()
        return value
    monkeypatch.setattr(launch, '_restart_fresh', fresh)
    actual_launch = launch.launch
    def enter(*args, **kwargs):
        key = {'activate':'write_activation', 'rotate':'rotate_barrier', 'dispatch':'controller'}.get(phase)
        if key:
            callback = kwargs[key]
            def writing(*arguments, **keywords):
                mutate()
                return callback(*arguments, **keywords)
            kwargs[key] = writing
        return actual_launch(*args, **kwargs)
    monkeypatch.setattr(launch, 'launch', enter)
    reason = 'RESTART_APPROVAL_DRIFT' if late and not stage.endswith(('-missing','-duplicate')) else 'RESTART_OCCUPANCY_UNKNOWN'
    with pytest.raises(launch.Refused, match=reason):
        run_successor(env, monkeypatch, env.token + '-b', 0)
    assert count and scans and len(fired) == int(late)
    assert env.calls.count('rotate') == (1 if phase == 'dispatch' else 0)
    assert 'seed' not in env.calls
    assert len(env.bridges[-1].receipts) == (1 if phase == 'read1' else 2 if late else 0)
    assert (guard.ACTIVATION_PATH.read_bytes() != old_activation) == (phase in ('rotate', 'dispatch'))


@pytest.mark.parametrize('reason', ['LOSS_LATCH', 'SOURCE_NOT_ALLOWED', 'INPUT_CHANGED',
    'RECONCILIATION_REQUIRED', 'FACT_INCOMPLETE', 'FACT_CONFLICT', 'READ_UNAVAILABLE',
    'DATA_UNAVAILABLE', 'AUDIT_UNAVAILABLE', 'PARENT_LOST', 'CONTROL_CHANNEL', 'TOTAL_CAP',
    'event-accounting', 'loss-event', 'stop-event', 'final-accounting', 'conflict-accounting', 'exit-loss']
    + ['stop/' + item for item in ('SOURCE_NOT_ALLOWED','INPUT_CHANGED','RECONCILIATION_REQUIRED',
        'FACT_INCOMPLETE','FACT_CONFLICT','READ_UNAVAILABLE','DATA_UNAVAILABLE','AUDIT_UNAVAILABLE',
        'PARENT_LOST','CONTROL_CHANNEL','TOTAL_CAP')])
@pytest.mark.parametrize('stage', ['first', 'read2', 'activate', 'rotate', 'dispatch'])
def test_rr26_manual_machine_protection(rr26_normal_environment, monkeypatch, reason, stage):
    env = rr26_normal_environment
    original_activation = guard.ACTIVATION_PATH.read_bytes()
    safety_bytes, scans, fired = [], [], []
    actual_reader = launch._read_predecessor_protection
    def scanning(*args, **kwargs):
        if stage == 'first' and not scans:
            mutate()
        scans.append(True)
        return actual_reader(*args, **kwargs)
    monkeypatch.setattr(launch, '_read_predecessor_protection', scanning)
    def mutate():
        if fired:
            return
        fired.append(True)
        if reason == 'exit-loss':
            ended = live.strict_json((env.machine / 'ended.json').read_bytes())
            ended.update(final_event_seq=None, final_accounting=None, audit_complete=False,
                         execution_complete=False, cash_complete=False, takeover_required=True,
                         incomplete_reason='AUDIT_UNAVAILABLE', incomplete_detail=None)
            (env.machine / 'events.jsonl').write_bytes(b'')
            ended['exit_facts']['stop_reason'] = 'LOSS_LATCH'
            started = live.strict_json((env.machine / 'started.json').read_bytes())
            live.check_ended(ended, started, live.LiveRelations(env.token, started['risk_window_id']))
            (env.machine / 'ended.json').write_bytes(live.canonical(ended) + b'\n')
            return
        events, ended = copy.deepcopy(env.normal_events), copy.deepcopy(env.normal_ended)
        final = events[-1]
        assert final['event_kind'] == 'final'
        if reason in ('event-accounting', 'final-accounting', 'loss-event', 'stop-event', 'conflict-accounting') or reason.startswith('stop/'):
            event = copy.deepcopy(events[0])
            event.update(event_seq=1, event_kind='recovery', market_id=None, token=None,
                payload={'policy':'COLD_START_REFUSE','state':'ARMED','reason':'NONE'})
            if reason in ('event-accounting','final-accounting','loss-event','stop-event'):
                event['accounting']['loss_latched'] = True
            elif reason == 'conflict-accounting':
                event['accounting'].update(status='CONFLICT', reason='FACT_CONFLICT')
            if reason == 'loss-event':
                event.update(event_kind='loss_latch', payload={'latched':True,
                    'trigger_net_pnl_atoms':None, 'reason':'LOSS_LATCH'})
            if reason == 'stop-event' or reason.startswith('stop/'):
                stopped_reason = 'LOSS_LATCH' if reason == 'stop-event' else reason.removeprefix('stop/')
                event.update(event_kind='stop', payload={'stop_new_risk':True,
                    'reason':'MANUAL_STOP' if stopped_reason == 'TOTAL_CAP' else stopped_reason,
                    'takeover_required':True, 'alert_status':'LOCAL_RECORDED',
                    'stop_detail':'TOTAL_CAP' if stopped_reason == 'TOTAL_CAP' else None})
            if reason == 'final-accounting':
                final['accounting']['loss_latched'] = True
                events = [final]
            else:
                # Later false must not erase the earlier sticky evidence.
                events = [event, final]
        else:
            final['payload'].update(stop_reason='MANUAL_STOP' if reason == 'TOTAL_CAP' else reason,
                stop_detail='TOTAL_CAP' if reason == 'TOTAL_CAP' else None)
        for index, event in enumerate(events, 1):
            event['event_seq'] = index
        ended.update(final_event_seq=final['event_seq'], final_accounting=final['accounting'],
            incomplete_detail=final['payload']['stop_detail'], incomplete_reason='AUDIT_UNAVAILABLE')
        ended['exit_facts']['stop_reason'] = final['payload']['stop_reason']
        for event in events:
            live.validate_live_event(event, live.strict_json((env.machine / 'started.json').read_bytes())['public_config_identity'])
        started = live.strict_json((env.machine / 'started.json').read_bytes())
        relations = live.LiveRelations(env.token, started['risk_window_id'], started['public_config_identity'])
        relations.final = final
        live.check_ended(ended, started, relations)
        (env.machine / 'events.jsonl').write_bytes(b''.join(live.canonical(event) + b'\n' for event in events))
        (env.machine / 'ended.json').write_bytes(live.canonical(ended) + b'\n')
    def before_main(args):
        path = env.root / args.takeover_ref / 'attempt-reserved.json'
        safety_bytes.append((path, path.read_bytes()))
    env.before_main = before_main
    actual_fresh = launch._restart_fresh
    def fresh(*args, **kwargs):
        value = actual_fresh(*args, **kwargs)
        if stage == 'read2' and value.get('reusable_slot', {}).get('operation') == 'verify':
            mutate()
        return value
    monkeypatch.setattr(launch, '_restart_fresh', fresh)
    actual_launch = launch.launch
    def enter(*args, **kwargs):
        key = {'activate':'write_activation', 'rotate':'rotate_barrier', 'dispatch':'controller'}.get(stage)
        if key:
            callback = kwargs[key]
            def writing(*arguments, **keywords):
                mutate()
                return callback(*arguments, **keywords)
            kwargs[key] = writing
        return actual_launch(*args, **kwargs)
    monkeypatch.setattr(launch, 'launch', enter)
    expected = 'LOSS_LATCH' if reason in ('LOSS_LATCH','event-accounting','loss-event','stop-event','final-accounting','exit-loss') else 'RESTART_OCCUPANCY_UNKNOWN'
    with pytest.raises(launch.Refused, match=expected):
        run_successor(env, monkeypatch, env.token + '-b', 0)
    assert fired and scans and safety_bytes and all(path.read_bytes() == raw for path, raw in safety_bytes)
    assert 'seed' not in env.calls
    assert len(env.bridges[-1].receipts) == (0 if stage == 'first' else 2)
    assert env.calls.count('rotate') == (1 if stage == 'dispatch' else 0)
    assert (guard.ACTIVATION_PATH.read_bytes() != original_activation) == (stage in ('rotate', 'dispatch'))


def test_rr27_direct_origin_readiness(monkeypatch):
    """Require the actual public normal-origin to qualify before attempting any successor."""
    env = bootstrap_public_history(monkeypatch)
    origin = live.read_live_run(Path(env.args.evidence_root)/'rr27-public-origin')
    put(env.root/'rr27-direct-origin-readiness.json', {
        'account': env.account, 'guard': env.collection.record,
        'ended': origin['ended'], 'final': origin['events'][-1],
        'activation_sha256': hashlib.sha256(guard.ACTIVATION_PATH.read_bytes()).hexdigest()})
    qualified = launch._qualify_predecessor(env.collection.record, env.account,
        guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
    assert qualified['qualification']['kind']=='NORMAL_COMPLETE'


def rr27_public_next(env, monkeypatch, capsys, run, *, ordinary=False, before_main=None):
    """One original public main, with independent native reader and audited child transport."""
    now = dt.datetime.now(dt.timezone.utc)
    old, old_raw = copy.deepcopy(env.collection.record), guard.ACTIVATION_PATH.read_bytes()
    qualified = launch._qualify_predecessor(old, env.account, old_raw, now)
    previous_root = Path(env.args.evidence_root) if old['run_id'] == 'rr27-public-origin' else env.root
    old_events = (previous_root/old['run_id']/'events.jsonl').read_bytes().splitlines()
    old_event_time = live.strict_json(old_events[-1])['event_time'] if old_events else None
    assert qualified['qualification']['kind'] in ('NORMAL_COMPLETE','PRE_NATIVE_CONTROL_CHANNEL_EXIT')
    import btc5m_pre_send_exit_recovery as releases
    _, env.root, _ = releases.live_paths(ROOT, now, run, None)
    env.root.mkdir(parents=True, exist_ok=True)
    safety = n25_safety(now)
    safety.update({'old_' + key:old[key] for key in
        ('run_id','risk_window_id','authorization_ref','candidate_digest')})
    safety.update(old_activation_sha256=hashlib.sha256(old_raw).hexdigest(),
        account_identity=env.account,
        deployment_id=live.strict_json(old_raw)['storage_binding']['deployment_id'],
        takeover_ref=run+'-safety', declared_orders=qualified['orders'])
    source = env.root / safety['takeover_ref']
    put(source/'operator.json', {'purpose':'offline public Current successor only'})
    safety['source_evidence_sha256'] = [{'path':'operator.json',
        'sha256':hashlib.sha256((source/'operator.json').read_bytes()).hexdigest()}]
    put(source/'attempt-reserved.json', safety)
    config = env.root/(run+'-intent.json')
    put(config, env.template)
    cold_reads, controller_calls, successor_readers, effects, cas_attempts = [], [], [], [], []
    original_delete = env.collection.delete_one
    def counted_delete(query):
        cas_attempts.append(copy.deepcopy(query))
        return original_delete(query)
    monkeypatch.setattr(env.collection, 'delete_one', counted_delete)
    real_reconcile, real_controller = control.local_signer.reconcile_account, control.run
    def ordinary_child(command, **kwargs):
        # Only this real ordinary subprocess has no procfs; parent/native reads
        # retain their existing namespace. No host Git/source tree is mounted.
        argv = ['/usr/bin/bwrap','--unshare-net','--unshare-pid','--die-with-parent',
            '--clearenv','--ro-bind','/usr','/usr','--symlink','usr/bin','/bin',
            '--symlink','usr/lib','/lib','--symlink','usr/lib64','/lib64','--dev','/dev',
            '--dir','/tmp','--dir',str(control.BOT),'--dir',str(ROOT/'home'),'--dir',str(ROOT/'tmp')]
        paths = [Path(command[0])]
        for flag in ('--config','--controlled-live-manifest'):
            paths.append(Path(command[command.index(flag)+1]))
        for path in paths:
            assert path.is_file() and not path.is_symlink()
            argv += ['--ro-bind',str(path),str(path)]
        child_env = kwargs.pop('env')
        for key, value in child_env.items():
            argv += ['--setenv',key,value]
        argv += ['--chdir',str(control.BOT),'--',*command]
        put(env.root/(run+'-ordinary-sandbox.json'), {'argv':argv,'cwd':str(control.BOT),
            'no_procfs':True,'exact_files':list(map(str,paths)),'git_mounts':[]})
        return subprocess.Popen(argv,env={},**kwargs)
    actual_launch = launch.launch
    def observed_launch(*args, **kwargs):
        for name in ('write_activation','rotate_barrier'):
            callback = kwargs[name]
            def observed(*values, _callback=callback, _name=name, **options):
                effects.append(_name)
                return _callback(*values, **options)
            kwargs[name] = observed
        return actual_launch(*args, **kwargs)
    predicates = []
    original_qualify = launch._qualify_predecessor
    def traced_qualification(*args, **kwargs):
        try:
            return original_qualify(*args, **kwargs)
        except Exception:
            import traceback
            predicates.append(traceback.format_exc())
            raise
    monkeypatch.setattr(launch, '_qualify_predecessor', traced_qualification)
    original_require = releases._require
    def traced_requirement(*args, **kwargs):
        try:
            return original_require(*args, **kwargs)
        except Exception:
            import traceback
            predicates.append(''.join(traceback.format_stack()) + traceback.format_exc())
            raise
    monkeypatch.setattr(releases, '_require', traced_requirement)
    monkeypatch.setattr(launch, 'launch', observed_launch)
    def reconcile(*args, **kwargs):
        # Origin's two-slot reader has completed; every successor owns a fresh
        # original reader/cache, allocated only if the first read is reached.
        if not successor_readers:
            reader = NativeBridge(case='rr27-public',
                selector=RR27_PUBLIC_PREFIX+'rr27_public_account_pair_probe')
            successor_readers.append(reader)
            env.readers[0] = reader
        cold_reads.append(True)
        return real_reconcile(*args, **kwargs)
    def controller(*args, **kwargs):
        controller_calls.append(True)
        if ordinary:
            return env.original_controller(*args, popen=ordinary_child, **kwargs)
        return real_controller(*args, **kwargs)
    monkeypatch.setattr(control.local_signer, 'reconcile_account', reconcile)
    monkeypatch.setattr(control, 'run', controller)
    monkeypatch.setattr(launch, 'account_identity', lambda:env.account)
    main_errors, actual_main = [], launch._main
    def observed_main(args):
        try:
            return actual_main(args)
        except Exception:
            import traceback
            main_errors.append(traceback.format_exc())
            raise
    monkeypatch.setattr(launch, '_main', observed_main)
    if before_main is not None:
        before_main()
    try:
        result = launch.main(['--config',str(config),'--auto-prepare','--run-id',run,
            '--risk-window-id',run+'-window','--authorization-ref',run+'-auth',
            '--takeover-ref',safety['takeover_ref'],'--operations-mode','supervised',
            '--evidence-root',str(env.root)])
        for reader in successor_readers:
            if hasattr(reader, 'refusal'):
                reader.finish_refusal()
            elif len(reader.receipts) == 2:
                reader.finish()
            elif (run == 'rr27-public-late-rejected' and result == 1 and predicates
                    and 'line 696, in _reusable_bound' in predicates[0] and '_recheck_manual_inputs' in predicates[0]
                    and [r['operation'] for r in reader.requests] == ['observe']
                    and [r['restart_preparation']['phase'] for r in reader.receipts] == ['OBSERVATION']):
                reader.process.stdin.close()
                assert reader.process.wait(timeout=60) == 0
                reader.lines.append(reader.process.stdout.read())
                assert '1 passed; 0 failed' in ''.join(reader.lines)
    finally:
        for reader in successor_readers:
            reader.close()
    output = capsys.readouterr().out
    record = {'public_exit':result,
        'stdout':output, 'main_errors':main_errors,
        'cold_reads':len(cold_reads),'controller_calls':len(controller_calls),
        'native_reader_exits':[reader.process.returncode for reader in successor_readers],
        'native_reader_output':[reader.lines for reader in successor_readers],
        'native_receipts':[reader.receipts for reader in successor_readers],
        'native_requests':[reader.requests for reader in successor_readers],
        'effects':effects, 'cas_attempts':cas_attempts, 'predicate_failures':predicates,
        'predecessor':old, 'qualification':qualified,
        'origin_last_event_time':old_event_time, 'actual_now':now.isoformat()}
    put(env.root/(run+'-result.json'), record)
    return record


def test_rr27_direct_origin_public_next(monkeypatch, capsys):
    """Consume the real planned-expiry origin through the original public main."""
    env = bootstrap_public_history(monkeypatch)
    record = rr27_public_next(env, monkeypatch, capsys, 'rr27-direct-public-next')
    assert record['qualification']['qualification']['kind'] == 'NORMAL_COMPLETE'
    assert record['public_exit'] == 0, record['stdout']
    assert record['cold_reads'] == 2 and record['controller_calls'] == 1


def test_rr27_future_python_clock_is_not_native_clock(monkeypatch, capsys):
    """A Python-only forward clock cannot qualify a future native approval."""
    original_bootstrap = bootstrap_public_history
    real_datetime = dt.datetime
    observed = {}
    def after_origin(patch):
        env = original_bootstrap(patch, advance_clock=False)
        terminal = live.read_live_run(env.root/env.collection.record['run_id'])['events'][-1]
        offset = live.timestamp(terminal['event_time']) - real_datetime.now(dt.timezone.utc) + dt.timedelta(seconds=1)
        assert offset > dt.timedelta(hours=5)
        class AfterOrigin(real_datetime):
            @classmethod
            def now(cls, tz=None):
                return real_datetime.now(tz) + offset
        # Only Python's test clock changes. Native production Utc stays intact;
        # no original event, confirmation, deadline or receipt is rewritten.
        patch.setattr(dt, 'datetime', AfterOrigin)
        observed.update(env=env, terminal=terminal['event_time'],
            real_now=real_datetime.now(dt.timezone.utc).isoformat(),
            python_now=AfterOrigin.now(dt.timezone.utc).isoformat())
        return env
    monkeypatch.setattr(sys.modules[__name__], 'bootstrap_public_history', after_origin)
    with pytest.raises(AssertionError, match='LAUNCH_PREPARATION_FAILED'):
        test_rr27_direct_origin_public_next(monkeypatch, capsys)
    root = observed.pop('env').root
    result = json.loads((root/'rr27-direct-public-next-result.json').read_bytes())
    assert result['public_exit'] == 1
    assert result['cold_reads'] == 1 and result['controller_calls'] == 0
    assert result['native_reader_exits'] == [0]
    assert 'ValueError: NATIVE_REFUSED:RESTART_APPROVAL_EXPIRED' in '\n'.join(result['main_errors']).splitlines()
    put(root/'rr27-python-only-clock-refusal.json',
        {**observed, 'native_error':result['main_errors'], 'main_success':False})


@pytest.mark.parametrize('case', ['expiry-early','expiry-utc-only','expiry-elapsed-only',
    'expiry-fault-before','expiry-fault-after','expiry-cleanup-timeout',
    'expiry-early-then-deadline','expiry-manual','expiry-parent-before',
    'expiry-parent-after','expiry-loss','expiry-halted','expiry-read-error'])
def test_rr27_planned_expiry_native_veto(monkeypatch, case):
    """Real stop/clock/failure/timeout controls must never become normal history."""
    monkeypatch.setenv('RR27_EXPIRY_TEST_CASE', case)
    env = bootstrap_public_history(monkeypatch)
    run = env.collection.record['run_id']
    record = live.read_live_run(env.root/run)
    assert record['ended']['takeover_required'] is True
    final = record['events'][-1]['payload']
    assert final['takeover_required'] is True
    expected_stop = {'expiry-manual':'MANUAL_STOP','expiry-parent-before':'PARENT_LOST',
        'expiry-fault-before':'CONTROL_CHANNEL'}.get(case, 'DEADLINE')
    assert final['stop_reason'] == expected_stop
    if case == 'expiry-read-error':
        assert final['execution_complete'] is False
        assert 'RR27_FINISH_ACCOUNT_READ_DRIFT=' in (env.root/run/'run-log.txt').read_text()
        initial = record['events'][0]['payload']
        reads = [event['payload'] for event in record['events']
            if event['payload'].get('scope') == 'RUNTIME']
        assert len(reads) == 1 and reads[0]['complete'] is False
        assert reads[0]['reason'] == 'RECONCILIATION_REQUIRED'
        assert int(reads[0]['collateral_atoms']) == int(initial['collateral_atoms']) + 1
    if case == 'expiry-cleanup-timeout':
        assert record['events'][-1]['payload']['execution_complete'] is False
        assert 'RR27_CLEANUP_PENDING_TIMEOUT=' in (env.root/run/'run-log.txt').read_text()
    with launch_tests._rr27_refusal():
        launch._qualify_predecessor(env.collection.record, env.account,
            guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))


@pytest.mark.parametrize('offset', [-61, 0, 300, 301])
def test_rr27_scoped_clock_approval_endpoints(monkeypatch, offset):
    """Only time changes: the same original observation consumer enforces both endpoints."""
    anchor, timeline = rr27_test_timeline(monkeypatch)
    env = bootstrap_public_history(monkeypatch)
    original = env.readers[0].requests[0]
    config = env.root / ('clock-endpoint-' + str(offset)) / 'account-read-config.json'
    put(config, Path(original['config']).read_bytes())
    frame = original['frame']
    before = hashlib.sha256(config.read_bytes()).hexdigest()
    timeline[0] = anchor + dt.timedelta(seconds=offset)
    bridge = NativeBridge(case='rr27-public', selector=RR27_PUBLIC_PREFIX+'rr27_public_account_pair_probe')
    output = config.parent / 'reconciliation-pass-1.json'
    passed = False
    try:
        if offset == 0:
            bridge.read('observe', config, output, frame)
            assert bridge.process.stdin is not None and bridge.process.stdout is not None
            bridge.process.stdin.close()
            assert bridge.process.wait(timeout=30) == 0
            bridge.lines.append(bridge.process.stdout.read())
            passed = True
        else:
            with pytest.raises(ValueError, match='^NATIVE_REFUSED:RESTART_APPROVAL_EXPIRED$'):
                bridge.read('observe', config, output, frame)
            bridge.finish_refusal()
            assert bridge.process.returncode == 0
            assert not output.exists() and not bridge.receipts
    finally:
        bridge.close()
    assert hashlib.sha256(config.read_bytes()).hexdigest() == before
    put(env.root/('rr27-clock-endpoint-' + str(offset) + '.json'), {
        'anchor_sampled_before_inputs':anchor.isoformat(), 'offset_seconds':offset,
        'test_utc':timeline[0].isoformat(), 'same_config_sha256':before,
        'same_frame_sha256':hashlib.sha256(frame.encode()).hexdigest(),
        'passed_original_observation':passed, 'native_exit':bridge.process.returncode,
        'native_output':bridge.lines, 'receipts':bridge.receipts,
        'output_exists':output.exists()})


def test_rr27_scoped_clock_public_next(monkeypatch, capsys):
    """Advance the shared schedule, not any approval or event, after a full six-hour origin."""
    anchor, timeline = rr27_test_timeline(monkeypatch)
    original_bootstrap = bootstrap_public_history
    def after_origin(patch):
        env = original_bootstrap(patch)
        timeline[0] = anchor + dt.timedelta(hours=6, seconds=1)
        timeline[1] = anchor + dt.timedelta(hours=12, seconds=1)
        put(env.root/'rr27-test-timeline.json', {'sampled_before_inputs':anchor.isoformat(),
            'next_window_sample':timeline[0].isoformat(), 'advance_seconds':21601})
        return env
    monkeypatch.setattr(sys.modules[__name__], 'bootstrap_public_history', after_origin)
    test_rr27_direct_origin_public_next(monkeypatch, capsys)


@pytest.mark.parametrize('second_offset', [1, 300])
def test_rr27_public_second_read_time_gate(monkeypatch, capsys, second_offset):
    """Advance between real cold consumers independently of approval fields."""
    anchor, timeline = rr27_test_timeline(monkeypatch)
    original_bootstrap, original_read = bootstrap_public_history, NativeBridge.read
    state: dict = {'reads': []}
    def after_origin(patch):
        env = original_bootstrap(patch)
        timeline[0] = anchor + dt.timedelta(hours=6, seconds=1)
        timeline[1] = anchor + dt.timedelta(hours=12, seconds=1)
        state.update(env=env, next_sample=timeline[0], armed=True)
        return env
    def timed_read(self, operation, config, output, frame=None):
        if not state.get('armed'):
            return original_read(self, operation, config, output, frame)
        # Choose the schedule before reading approval fields, not from them.
        timeline[0] = state['next_sample'] + dt.timedelta(
            seconds=second_offset if operation == 'verify' else 0)
        raw = Path(config).read_bytes()
        sample = {'operation':operation, 'test_utc':timeline[0].isoformat(),
            'config_sha256':hashlib.sha256(raw).hexdigest(),
            'approval':live.strict_json(raw).get(equity.APPROVAL),
            'receipt_before':len(self.receipts)}
        state['reads'].append(sample)
        try:
            result = original_read(self, operation, config, output, frame)
            sample.update(success=True, receipt_after=len(self.receipts))
            return result
        except Exception as error:
            sample.update(success=False, error=str(error), receipt_after=len(self.receipts))
            raise
    monkeypatch.setattr(sys.modules[__name__], 'bootstrap_public_history', after_origin)
    monkeypatch.setattr(NativeBridge, 'read', timed_read)
    failure = None
    try:
        test_rr27_direct_origin_public_next(monkeypatch, capsys)
    except AssertionError as error:
        failure = str(error)
    env = state['env']
    result = json.loads((env.root/'rr27-direct-public-next-result.json').read_bytes())
    put(env.root/('rr27-second-read-' + str(second_offset) + '.json'), {
        'anchor_before_inputs':anchor.isoformat(), 'second_offset_seconds':second_offset,
        'reads':state['reads'], 'public_result':result, 'original_positive_assertion':failure})
    assert len(state['reads']) == 2, result
    first, second = state['reads']
    assert first['operation'] == 'observe' and first['success']
    assert second['operation'] == 'verify'
    parse_sample = dt.datetime.fromisoformat
    assert parse_sample(first['test_utc']) < parse_sample(second['test_utc'])
    assert parse_sample(first['test_utc']) < parse_sample(second['approval']['expires_at'])
    native = ''.join(result['native_reader_output'][0])
    if second_offset == 300:
        assert parse_sample(second['test_utc']) == parse_sample(second['approval']['expires_at'])
        assert 'RR27_VERIFY_FOR_LIVE=Err(ApprovalExpired)' in native
        assert not second['success'] and second['receipt_after'] == 1
        assert result['public_exit'] == 1 and result['controller_calls'] == 0
        assert second['error'] == 'NATIVE_REFUSED:RESTART_APPROVAL_EXPIRED'
        assert not result['effects'] and not result['cas_attempts']
        assert result['native_reader_exits'] == [0]
    else:
        assert parse_sample(second['test_utc']) < parse_sample(second['approval']['expires_at'])
        assert 'RR27_VERIFY_FOR_LIVE=Ok(true)' in native
        assert second['success'] and second['receipt_after'] == 2, result
        assert failure is None, result


def rr27_public_ordinary_e(monkeypatch, capsys):
    """Produce a new E from a new native normal origin, never from an archive."""
    anchor, timeline = rr27_test_timeline(monkeypatch)
    # The ordinary child checks confirmation against real UTC, outside the test clock.
    anchor -= dt.timedelta(hours=6, seconds=1)
    timeline[:] = [anchor, anchor + dt.timedelta(hours=6)]
    env = bootstrap_public_history(monkeypatch)
    timeline[0] = anchor + dt.timedelta(hours=6, seconds=1)
    timeline[1] = anchor + dt.timedelta(hours=12, seconds=1)
    with monkeypatch.context() as step:
        record = rr27_public_next(env, step, capsys, 'rr27-public-e', ordinary=True)
    assert record['qualification']['qualification']['kind'] == 'NORMAL_COMPLETE'
    assert record['public_exit'] == 1 and record['cold_reads'] == 2, record
    assert record['controller_calls'] == 1
    assert record['effects'] == ['write_activation','rotate_barrier']
    qualified = launch._qualify_predecessor(env.collection.record, env.account,
        guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
    assert qualified['qualification']['kind'] == 'PRE_NATIVE_CONTROL_CHANNEL_EXIT'
    put(env.root/'rr27-public-e-qualified.json', qualified)
    return env, anchor, timeline


def test_rr27_public_e_n2_n3(monkeypatch, capsys):
    """Real public main: new normal origin -> ordinary E -> native N2 -> native N3."""
    env, anchor, timeline = rr27_public_ordinary_e(monkeypatch, capsys)
    approvals = []
    for run, seconds in [('rr27-public-n2',21602), ('rr27-public-n3',43203)]:
        timeline[0] = anchor + dt.timedelta(seconds=seconds)
        timeline[1] = anchor + dt.timedelta(seconds=seconds+21600)
        old_activation = guard.ACTIVATION_PATH.read_bytes()
        old = copy.deepcopy(env.collection.record)
        traces, guard_reads, rotations = [], [], []
        with monkeypatch.context() as step:
            original_find, original_delete = env.collection.find_one, env.collection.delete_one
            def find(*args, **kwargs):
                value = original_find(*args, **kwargs)
                guard_reads.append(copy.deepcopy(value))
                return value
            def delete(*args, **kwargs):
                value = original_delete(*args, **kwargs)
                rotations.append('rotate')
                return value
            step.setattr(env.collection, 'find_one', find)
            step.setattr(env.collection, 'delete_one', delete)
            class Reader:
                @property
                def receipts(self):
                    return env.readers[0].receipts
            def install_trace():
                original_main = launch._main
                def main(args):
                    traces.append(rr27_handoff_injection(step,'positive',args,env.collection,
                        old,old_activation,Reader(),rotations,guard_reads)[1])
                    return original_main(args)
                step.setattr(launch, '_main', main)
            record = rr27_public_next(env, step, capsys, run, before_main=install_trace)
        assert record['public_exit'] == 0, record
        assert len(traces) == 1 and rotations == ['rotate']
        trace = traces[0]
        assert trace['queries'] == [old] and len(trace['controller_calls']) == 1
        assert trace['effects'] == ['read1','read2','publish','activation-readback',
            'activation-readback','cas','delete','guard-absent','guard-absent',
            'activation-readback','dispatch','activation-readback','activation-readback','guard-present']
        assert guard_reads == [old]*6+[None,None,env.collection.record]
        current_activation = guard.ACTIVATION_PATH.read_bytes()
        assert trace['published'] == [current_activation]
        assert all(raw == current_activation for raw in trace['activation_readbacks'])
        reader = env.readers[0]
        assert [row['reusable_slot']['operation'] for row in reader.receipts] == ['observe','verify']
        assert all(row['reusable_slot'][key] == 0 for row in reader.receipts
            for key in ('signatures','posts','reserves'))
        assert all(row['restart_preparation']['current_takeover_facts_sha256']
            and 'recovery_result' not in row['restart_preparation'] for row in reader.receipts)
        put(env.root/(run+'-full-effects.json'),dict(effects=trace['effects'],guard_reads=guard_reads,
            native_receipts=reader.receipts,controller_calls=len(trace['controller_calls'])))
        assert record['cold_reads'] == 2 and record['controller_calls'] == 1
        assert record['native_reader_exits'] == [0]
        assert record['effects'] == ['write_activation','rotate_barrier']
        assert [item['operation'] for item in record['native_requests'][0]] == ['observe','verify']
        directory = env.root/'launch-attempts'/run
        approved = live.strict_json((directory/'public-config.json').read_bytes())[equity.APPROVAL]
        assert approved['old_run_id'] == old['run_id']
        assert (directory/'superseded-activation.json').read_bytes() == old_activation
        assert live.strict_json((directory/'barrier-rotation.json').read_bytes())['readback_absent']
        assert live.strict_json((directory/'launch-dispatch.json').read_bytes())['controller_invocations'] == 1
        ledger = live.strict_json((env.root/run/'rr27-independent-ledger.json').read_bytes())
        assert ledger['run_id'] == run and not ledger['signed'] and not ledger['posted']
        qualified = launch._qualify_predecessor(env.collection.record, env.account,
            guard.ACTIVATION_PATH.read_bytes(), timeline[1])
        assert qualified['qualification']['kind'] == 'NORMAL_COMPLETE'
        approvals.append(approved)
    assert approvals[0]['authorization_ref'] != approvals[1]['authorization_ref']
    assert approvals[0]['risk_window_id'] != approvals[1]['risk_window_id']
    assert approvals[0]['not_before'] != approvals[1]['not_before']
    assert env.collection.record['run_id'] == 'rr27-public-n3'
    put(env.root/'rr27-public-chain.json', {'anchor_before_inputs':anchor.isoformat(),
        'approvals':approvals, 'last_qualification':qualified})


@pytest.mark.parametrize('case', ['source','truncated','extra_log','signal','forced',
    'symlink','hardlink','dispatch-extra','dispatch-duplicate'])
def test_rr27_public_nine_early_refusals(monkeypatch, capsys, case, request):
    """Reject each independently mutated real ordinary E before first cold read."""
    if case == 'source':
        # Only the private single-case overlay supplies a writer; never open host sources.
        drift = request.getfixturevalue('r28_isolated_main_drift')
    env, anchor, timeline = rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + dt.timedelta(hours=12, seconds=2)
    e_dir = env.root/'rr27-public-e'
    old_guard = copy.deepcopy(env.collection.record)
    old_activation = guard.ACTIVATION_PATH.read_bytes()
    def mutate():
        log = e_dir/'run-log.txt'
        if case == 'source':
            drift(control.BOT/'src/main.rs')
        elif case in ('truncated','extra_log'):
            raw = log.read_bytes()
            assert raw
            log.write_bytes(raw[:-1] if case == 'truncated' else raw+b'X')
        elif case in ('signal','forced'):
            facts = live.strict_json((e_dir/'ended.json').read_bytes())
            facts['exit_facts']['child_signal' if case == 'signal' else 'forced_cleanup'] = 15 if case == 'signal' else True
            (e_dir/'ended.json').write_bytes(live.canonical(facts)+b'\n')
        elif case in ('symlink','hardlink'):
            peer = e_dir/'run-log-original.txt'
            log.rename(peer)
            if case == 'symlink':
                log.symlink_to(peer)
            else:
                os.link(peer, log)
        else:
            path = env.root/'launch-attempts/rr27-public-e/launch-dispatch.json'
            dispatch = live.strict_json(path.read_bytes())
            dispatch['controller_argv'] += (['--extra','unexpected'] if case == 'dispatch-extra'
                else ['--run-id','rr27-public-e'])
            path.write_bytes(live.canonical(dispatch)+b'\n')
    with monkeypatch.context() as step:
        record = rr27_public_next(env, step, capsys, 'rr27-public-rejected', before_main=mutate)
    result = {'case':case, 'public':record,
        'guard_unchanged':env.collection.record == old_guard,
        'activation_unchanged':guard.ACTIVATION_PATH.read_bytes() == old_activation,
        'new_run_exists':(env.root/'rr27-public-rejected').exists(),
        'new_attempt_exists':(env.root/'launch-attempts/rr27-public-rejected').exists()}
    put(env.root/('rr27-public-nine-'+case+'.json'), result)
    assert record['public_exit'] == 1, result
    response = json.loads(record['stdout'].strip().splitlines()[-1])
    assert response['status'] in ('REFUSED_NO_RETRY','STOPPED_NO_RETRY'), result
    checks = {
        'source': ('HISTORY_REQUIRES_TAKEOVER', 'line 533, in _r28_pair_inputs'),
        'truncated': ('HISTORY_REQUIRES_TAKEOVER', '_require(raw("events.jsonl") == b"" and raw("run-log.txt")'),
        'extra_log': ('HISTORY_REQUIRES_TAKEOVER', '_require(raw("events.jsonl") == b"" and raw("run-log.txt")'),
        'signal': ('HISTORY_REQUIRES_TAKEOVER', '_require(_equal(ended, dict('),
        'forced': ('HISTORY_REQUIRES_TAKEOVER', '_require(_equal(ended, dict('),
        'symlink': ('HISTORY_IDENTITY', 'line 1030, in _read_direct_source'),
        'hardlink': ('HISTORY_IDENTITY', 'line 1037, in _read_direct_source'),
        'dispatch-extra': ('HISTORY_IDENTITY', 'line 1081, in _reusable_exit_window'),
        'dispatch-duplicate': ('HISTORY_IDENTITY', 'line 1081, in _reusable_exit_window'),
    }
    expected_reason, predicate = checks[case]
    assert response['reason'] == expected_reason, result
    assert any(predicate in trace for trace in record['predicate_failures']), result
    assert not record['cold_reads'] and not record['controller_calls'], result
    assert not record['native_reader_exits'] and not record['effects'] and not record['cas_attempts'], result
    assert result['guard_unchanged'] and result['activation_unchanged'], result
    assert not result['new_run_exists'] and not result['new_attempt_exists'], result


@pytest.mark.parametrize('slot', ['observe', 'verify'])
def test_rr27_public_direct_drift_after_cold_read(monkeypatch, capsys, slot):
    """Recheck the original E after a real successful read, before any publication."""
    env, anchor, timeline = rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + dt.timedelta(hours=12, seconds=2)
    old_guard = copy.deepcopy(env.collection.record)
    old_activation = guard.ACTIVATION_PATH.read_bytes()
    original_read = NativeBridge.read
    reached = []
    def drift_after_read(self, operation, config, output, frame=None):
        result = original_read(self, operation, config, output, frame)
        if operation == slot:
            reached.append({'operation':operation, 'receipts':len(self.receipts),
                'output_sha256':hashlib.sha256(Path(output).read_bytes()).hexdigest()})
            log = env.root/'rr27-public-e/run-log.txt'
            log.write_bytes(log.read_bytes()+b'X')
        return result
    with monkeypatch.context() as step:
        step.setattr(NativeBridge, 'read', drift_after_read)
        record = rr27_public_next(env, step, capsys, 'rr27-public-late-rejected')
    put(env.root/('rr27-public-late-'+slot+'.json'), {'reached':reached,'public':record})
    count = 1 if slot == 'observe' else 2
    assert record['native_reader_exits'] == [0] and 'line 696, in _reusable_bound' in record['predicate_failures'][0]
    assert [req['operation'] for req in record['native_requests'][0]] == ['observe', 'verify'][:count]
    assert [row['reusable_slot']['operation'] for row in record['native_receipts'][0]] == ['observe', 'verify'][:count]
    assert len(reached) == 1 and reached[0]['receipts'] == count
    assert record['cold_reads'] == count and record['public_exit'] == 1, record
    assert json.loads(record['stdout'].strip().splitlines()[-1]) == {
        'status':'REFUSED_NO_RETRY', 'reason':'HISTORY_REQUIRES_TAKEOVER'}, record
    assert any('_recheck_manual_inputs' in trace for trace in record['predicate_failures']), record
    assert not record['controller_calls'] and not record['effects'] and not record['cas_attempts'], record
    assert env.collection.record == old_guard
    assert guard.ACTIVATION_PATH.read_bytes() == old_activation
    assert not (env.root/'rr27-public-late-rejected').exists()
    assert not (env.root/'launch-attempts/rr27-public-late-rejected/launch-dispatch.json').exists()


@pytest.mark.parametrize('fault', [None, 'mixed_reason', 'forced_cleanup', 'missing_accounting'])
def test_rr27_scoped_clock_m2_cash_pending(monkeypatch, fault):
    """Run the original M2 consumer on the same independent causal clock."""
    import test_btc5m_launch as original
    anchor, timeline = rr27_test_timeline(monkeypatch)
    # Choose a fixed past opening before any input exists. Its complete six
    # hours end at the independent wall sample; new signed-order TTL remains
    # the original real-UTC producer's, without changing or rebasing an order.
    anchor -= dt.timedelta(hours=6, seconds=1)
    timeline[:] = [anchor, anchor + dt.timedelta(hours=6)]
    bootstrap = bootstrap_public_history
    def after_origin(patch):
        env = bootstrap(patch)
        timeline[0] = anchor + dt.timedelta(hours=6, seconds=1)
        timeline[1] = timeline[0] + dt.timedelta(milliseconds=3)
        import btc5m_pre_send_exit_recovery as releases
        _, env.root, _ = releases.live_paths(ROOT, timeline[0], 'rr27-public-cash', None)
        env.root.mkdir(parents=True, exist_ok=True)
        run = control.run
        def after_child(*args, **kwargs):
            result = run(*args, **kwargs)
            timeline[0] = timeline[1]
            return result
        patch.setattr(control, 'run', after_child)
        return env
    monkeypatch.setattr(sys.modules[__name__], 'bootstrap_public_history', after_origin)
    original.test_rr27_public_cash_pending_current_entry(monkeypatch, fault)


@pytest.mark.parametrize('case', ['overlap', 'duplicate', 'overlap-duplicate'])
def test_rr27_m2_independent_order_union(monkeypatch, case):
    """Strict historical consumer: preserve S order and deduplicate real A inputs.

    The new legacy-shaped replay is a component fixture, not a modified Current
    approval or a new public launch. Native financial facts/FINAL are unchanged.
    """
    from test_btc5m_live_events import metadata
    import btc5m_live_events as events
    test_rr27_scoped_clock_m2_cash_pending(monkeypatch, None)
    day = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date()
    root = ROOT / f'data/reports/{day}-btc5m-controlled-paper/evidence'
    original = root / 'rr27-public-cash'
    source = events.read_live_run(original)
    ledger = events.strict_json((original/'rr27-independent-ledger.json').read_bytes())
    accepted = [row['payload']['signed_hash'] for row in source['events']
        if row['event_kind'] == 'order' and row['payload']['submission'] == 'ACCEPTED']
    assert list(dict.fromkeys(accepted)) == ledger['live_hashes']
    assert len(ledger['live_hashes']) == 2
    first, second = ledger['live_hashes']
    seeds = list(reversed(ledger['seed_orders']))
    if case != 'duplicate':
        seeds.insert(1, first)
    expected = seeds + ([first] if case == 'duplicate' else []) + [second]
    run_id = 'rr27-m2-union-' + case
    rows = []
    duplicates = []
    for original_event in source['events']:
        row = copy.deepcopy(original_event)
        row.update(run_id=run_id, risk_window_id=run_id+'-window', event_seq=len(rows)+1)
        rows.append(row)
        if (case != 'overlap' and row['event_kind'] == 'order'
                and row['payload']['submission'] == 'ACCEPTED'):
            repeated = copy.deepcopy(row)
            repeated['event_seq'] = len(rows)+1
            rows.append(repeated)
            duplicates.append(repeated['event_seq'])
    # Commit the independent input/expected ledger before invoking either reader.
    put(root/(run_id+'-input.json'), {'component_fixture':True, 'S':seeds,
        'A':accepted, 'duplicate_event_sequences':duplicates, 'expected_D':expected,
        'native_signed':ledger['signed'], 'native_posted':ledger['posted']})
    started, public, context = metadata(events.EVENT_PREFIX+events.canonical(rows[0])+b'\n')
    directory = root/run_id
    from contextlib import closing
    with closing(events.LiveEventStore(directory, started, public, context)) as store:
        for row in rows:
            store.append(events.EVENT_PREFIX+events.canonical(row)+b'\n', ack=lambda _:None)
        ended = copy.deepcopy(source['ended'])
        ended.update(run_id=run_id, final_event_seq=rows[-1]['event_seq'])
        store.finish(ended)
    put(root/'launch-attempts'/run_id/'attempt-reserved.json', {
        'run_id':run_id, 'declared_orders':seeds})
    old = {key:started[key] for key in ('run_id','risk_window_id','authorization_ref')}
    old['candidate_digest'] = events.candidate_digest(started)
    result = launch.history_for_window(old, started['account_identity'])
    put(root/(run_id+'-result.json'), {'orders':result, 'expected_D':expected,
        'reader':events.read_live_run(directory)['status'], 'duplicates':duplicates})
    assert result == expected
    assert len(result) == len(set(result))
    assert result[:len(seeds)] == seeds
    assert len(result) == 4
    assert (directory/'ended.json').is_file()


@pytest.mark.parametrize('stage', ['activate', 'rotate', 'dispatch'])
def test_rr27_public_direct_three_write_rechecks(monkeypatch, capsys, stage):
    """Mutate E only at the actual three write-boundary recheck callbacks."""
    import inspect
    env, anchor, timeline = rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + dt.timedelta(hours=12, seconds=2)
    old_guard = copy.deepcopy(env.collection.record)
    old_activation = guard.ACTIVATION_PATH.read_bytes()
    real_check = launch._recheck_manual_inputs
    calls, injected = [], []
    def changed_at_boundary(args, frozen, read_guard, expected_guard, activation):
        stack = inspect.stack()
        caller = stack[1].function
        reached = ('activate' if caller == '<lambda>' and stack[2].function == 'activate'
            else 'dispatch' if caller == 'recheck_written' and expected_guard is None
            else 'rotate' if caller == 'recheck_written' else caller)
        calls.append(reached)
        if reached == stage and not injected:
            path = env.root/'rr27-public-e/run-log.txt'
            prior = path.read_bytes()
            path.write_bytes(prior+b'X')
            injected.append({'stage':reached, 'guard_before':copy.deepcopy(env.collection.record),
                'activation_changed_before':guard.ACTIVATION_PATH.read_bytes()!=old_activation,
                'prior_log_sha256':hashlib.sha256(prior).hexdigest(),
                'mutated_log_sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
        return real_check(args, frozen, read_guard, expected_guard, activation)
    run = 'rr27-three-write-'+stage
    with monkeypatch.context() as step:
        step.setattr(launch, '_recheck_manual_inputs', changed_at_boundary)
        record = rr27_public_next(env, step, capsys, run)
    result = {'stage':stage, 'calls':calls, 'injected':injected, 'public':record,
        'guard_after':env.collection.record,
        'activation_changed':guard.ACTIVATION_PATH.read_bytes()!=old_activation,
        'dispatch_evidence_exists':(env.root/'launch-attempts'/run/'launch-dispatch.json').exists(),
        'new_run_exists':(env.root/run).exists()}
    put(env.root/(run+'-result-boundary.json'), result)
    assert len(injected)==1 and calls[-1]==stage, result
    assert record['cold_reads']==2 and record['public_exit']==1, result
    assert json.loads(record['stdout'].strip().splitlines()[-1]) == {
        'status':'REFUSED_NO_RETRY', 'reason':'HISTORY_REQUIRES_TAKEOVER'}, result
    assert any('_recheck_manual_inputs' in trace for trace in record['predicate_failures']), result
    assert record['controller_calls']==0 and not result['new_run_exists'], result
    assert len(record['cas_attempts'])==int(stage=='dispatch'), result
    assert result['activation_changed']==(stage!='activate'), result
    assert env.collection.record==(None if stage=='dispatch' else old_guard), result
    assert result['dispatch_evidence_exists']==(stage=='dispatch'), result


@pytest.mark.parametrize('case', ['expiry-cash', 'expiry-no-fresh'])
def test_rr27_deadline_unclosed_obligations(monkeypatch, case):
    """Full native deadline/finish cannot promote cached reads or unpaid cash to N."""
    anchor, timeline = rr27_test_timeline(monkeypatch)
    monkeypatch.setenv('RR27_EXPIRY_TEST_CASE', case)
    env = bootstrap_public_history(monkeypatch)
    run = env.collection.record['run_id']
    record = live.read_live_run(env.root/run)
    final = record['events'][-1]['payload']
    log = (env.root/run/'run-log.txt').read_text()
    assert final['stop_reason']=='DEADLINE' and final['takeover_required'] is True
    assert record['ended']['takeover_required'] is True
    assert record['ended']['exit_facts']['child_returncode']==0
    accounting = record['ended']['final_accounting']
    if case=='expiry-cash':
        assert 'RR27_CASH_PENDING_AT_DEADLINE=' in log
        assert final['cash_complete'] is False and final['unresolved']==[]
        assert accounting['status']=='COMPLETE' and accounting['reason']=='NONE'
        assert int(accounting['pending_claim_value'])>0
        ledger = json.loads((env.root/run/'rr27-independent-ledger.json').read_bytes())
        assert len(ledger['signed'])==len(ledger['posted'])==len(ledger['live_hashes'])==2
    else:
        assert 'RR27_FINISH_ACCOUNT_READ_UNAVAILABLE=' in log
        assert final['execution_complete'] is True and final['cash_complete'] is False
        assert accounting['status']=='INCOMPLETE' and accounting['reason']=='FACT_INCOMPLETE'
        runtime_reads = [event for event in record['events']
            if event['payload'].get('scope')=='RUNTIME']
        assert not runtime_reads
    timeline[0] = timeline[1]
    with pytest.raises(launch.Refused) as refused:
        launch._qualify_predecessor(env.collection.record, env.account,
            guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
    put(env.root/(case+'-result.json'), {'independent_anchor':anchor.isoformat(),
        'case':case, 'final':final, 'ended':record['ended'],
        'qualification_error':str(refused.value), 'native_child_exit':env.children[0].returncode})


@pytest.mark.parametrize('case', ['seed-cash-plus', 'seed-cash-minus'])
def test_rr27_public_full_seed_cash_drift(monkeypatch, capsys, case):
    """Two real cold reads pass; the dispatched full native seed sees raw cash drift."""
    env, anchor, timeline = rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + dt.timedelta(hours=12, seconds=2)
    env.fixture_case[0] = case
    run = 'rr27-full-'+case
    with monkeypatch.context() as step:
        result = rr27_public_next(env, step, capsys, run)
    log = (env.root/run/'run-log.txt').read_text()
    markers = [line.split('RR27_FULL_SEED_REFUSAL=',1)[1] for line in log.splitlines()
        if 'RR27_FULL_SEED_REFUSAL=' in line]
    assert len(markers)==1, log
    seed = json.loads(markers[0])
    put(env.root/(run+'-result-seed.json'), {'public':result, 'full_seed':seed})
    assert seed['case']==case and seed['cash_offset_atoms']==(1 if case.endswith('plus') else -1)
    assert seed['error']=='CASH_BUDGET_MISMATCH' and not seed['baseline_present']
    assert seed['signatures']==seed['posts']==0 and seed['rpc_calls']
    assert result['cold_reads']==2 and result['controller_calls']==1, result
    assert result['native_reader_exits']==[0]
    assert result['public_exit']==1 and len(result['cas_attempts'])==1, result
    assert result['effects']==['write_activation','rotate_barrier']
    ended = live.strict_json((env.root/run/'ended.json').read_bytes())
    assert ended['takeover_required'] is True and ended['audit_complete'] is False


def test_rr27_public_final_audit_not_durable(monkeypatch, capsys):
    """The original FINAL append hits an actual failing fsync syscall, never a fake FINAL."""
    import errno
    import sys
    env, anchor, timeline = rr27_public_ordinary_e(monkeypatch, capsys)
    timeline[0] = anchor + dt.timedelta(hours=6, seconds=2)
    timeline[1] = anchor + dt.timedelta(hours=12, seconds=2)
    run = 'rr27-final-audit-unavailable'
    original_fsync = os.fsync
    append_code = live.LiveEventStore.append.__code__
    failures = []
    def fail_only_final(descriptor):
        frame = sys._getframe(1)
        if frame.f_code is append_code:
            store = frame.f_locals['self']
            event = frame.f_locals['event']
            if store.started['run_id']==run and event['event_kind']=='final':
                assert descriptor==store.stream.fileno()
                os.fstat(descriptor)
                row = {'native_final':event, 'relation_final_before':store.relations.final,
                    'syscall':'fsync(closed-duplicate)', 'descriptor_was_valid':True}
                failures.append(row)
                duplicate = os.dup(descriptor)
                os.close(duplicate)
                try:
                    original_fsync(duplicate)
                except OSError as error:
                    row['errno']=error.errno
                    raise
                pytest.fail('invalid-fd fsync unexpectedly succeeded')
        return original_fsync(descriptor)
    with monkeypatch.context() as step:
        step.setattr(os, 'fsync', fail_only_final)
        result = rr27_public_next(env, step, capsys, run)
    put(env.root/(run+'-fsync-result.json'), {'public':result, 'failures':failures})
    assert len(failures)==1 and failures[0]['errno']==errno.EBADF
    assert failures[0]['relation_final_before'] is None
    native = failures[0]['native_final']['payload']
    assert native['stop_reason']=='DEADLINE' and native['takeover_required'] is False
    assert result['public_exit']==1 and result['cold_reads']==2 and result['controller_calls']==1
    assert result['native_reader_exits']==[0] and len(result['cas_attempts'])==1
    assert not (env.root/run/'ended.json').exists()
    with pytest.raises(FileNotFoundError) as missing_ended:
        launch._qualify_predecessor(env.collection.record, env.account,
            guard.ACTIVATION_PATH.read_bytes(), timeline[1])
    assert missing_ended.value.filename==str(env.root/run/'ended.json')
