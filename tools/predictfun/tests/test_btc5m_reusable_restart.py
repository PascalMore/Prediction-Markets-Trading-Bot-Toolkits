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
    'source-byte', 'source-stat', 'producer-index'])
def test_rr27_archived_complete_main(monkeypatch, fault):
    """L1: readonly archived bytes; finite TEST_FIXTURE guard/operator and raw machine inputs.

    Run each parameter in a fresh canonical bwrap overlay, never the host ROOT.
    """
    import pymongo
    from pymongo.write_concern import WriteConcern
    from test_btc5m_startup_equity import r27_archived_source
    assert os.environ.get('RR27_FRESH_OVERLAY') == '1'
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
    put(guard.ACTIVATION_PATH,old_bytes)
    safety = n25_safety(now)
    safety.update(takeover_ref='rr27-l1-next-safety',account_identity=account,deployment_id='r27-fixture-dep',
        declared_orders=equity.recovery_declaration(public,events),old_activation_sha256=hashlib.sha256(old_bytes).hexdigest(),
        operator_confirmation={'subject':'rr27-fixture-operator','confirmed_at':now.isoformat(timespec='milliseconds').replace('+00:00','Z'),'scope':equity.CONFIRMATION_SCOPE})
    safety.update({'old_'+key:context[key] for key in ('run_id','risk_window_id','authorization_ref','candidate_digest')})
    source = root/safety['takeover_ref']
    put(source/'operator.json',{'TEST_FIXTURE':'finite operator responsibility only'})
    put(source/'old-activation.json',old_bytes)
    safety['source_evidence_sha256'] = [{'path':name,'sha256':hashlib.sha256((source/name).read_bytes()).hexdigest()}
        for name in ('operator.json','old-activation.json')]
    if fault == 'missing-incident': safety['declared_orders'].pop()
    if fault == 'extra-declaration': safety['declared_orders'].append('0x'+'f'*64)
    if fault == 'ancestor-activation':
        old_activation['authorization_ref'] = 'btc5m-live-20261208-0942-auth'
        guard.ACTIVATION_PATH.write_bytes(live.canonical(old_activation)+b'\n')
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
    data['bot'].update(enable_trading=True,mock_trading=False)
    data.pop('controlled_paper',None)
    data['controlled_run']=intent()['controlled_run']
    data['strategies']['limits'].pop('max_loss_usd',None)
    config=root/'rr27-l1-next-intent.json'
    put(config,data)
    args=launch.build_parser().parse_args(['--config',str(config),'--auto-prepare','--run-id','rr27-l1-next',
        '--authorization-ref','rr27-l1-next-auth','--risk-window-id','rr27-l1-next-window',
        '--takeover-ref',safety['takeover_ref'],'--operations-mode','supervised','--evidence-root',str(root)])
    bridge=NativeBridge(case='current-recovery')
    if fault in ('verify-invalid-bound','seed-invalid-bound'):
        bridge.fault=(fault.split('-')[0],'r27-bound-atom')
    assert bridge.metadata['orders']==equity.recovery_declaration(public,events)
    real_run=control.run
    def reconcile(config,rpc_url,orders,output,*,environment,observation_intent=None):
        assert orders==bridge.metadata['orders']
        value=bridge.read('observe' if observation_intent else 'verify',config,output,
            observation_intent.frame if observation_intent else None)
        return {'exit_code':0,'projection':value}
    monkeypatch.setattr(control.local_signer,'reconcile_account',reconcile)
    def child(command,**kwargs):
        calls.append('seed')
        final=Path(command[command.index('--config')+1])
        bridge.read('seed',final,root/'rr27-l1-next-seed.json')
        bridge.finish()
        wire=root/'rr27-l1-next-native-events.txt'
        put(wire,''.join(line for line in bridge.lines if line.startswith('BTC5M_EVENT ') and
            live.strict_json(line.removeprefix('BTC5M_EVENT '))['run_id']=='rr27-l1-next').encode())
        return subprocess.Popen([sys.executable,'-B','-c','import pathlib,sys;sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes())',str(wire)],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    monkeypatch.setattr(control,'run',real_run if fault == 'ordinary-e' else
                        lambda argv,**kw:real_run(argv,popen=child,**kw))
    stages={'activate-first-read':3,'rotate-first-read':4,'dispatch-first-read':5}
    checked=[]
    original_recheck=launch._recheck_manual_inputs
    def recheck(*values,**kwargs):
        checked.append(len(checked)+1)
        if fault in stages and len(checked)==stages[fault]:
            target=next(path for path,_,_ in args.startup_verified_files
                if path.name=='reconciliation-pass-1.json')
            target.write_bytes(target.read_bytes()+b'\n')
        return original_recheck(*values,**kwargs)
    monkeypatch.setattr(launch,'_recheck_manual_inputs',recheck)
    if fault == 'producer-index':
        assert os.environ.get('RR27_PINS_FIXTURE_COPY') == '1'
        pins = live.strict_json(paths[-1].read_bytes())
        pins['files'][0]['path'] = 'src/not-a-recognized-producer.rs'
        paths[-1].write_bytes(live.canonical(pins)+b'\n')
    try:
        if fault in ('verify-invalid-bound','seed-invalid-bound'):
            with pytest.raises(ValueError,match='NATIVE_REFUSED:'): launch._main(args)
            assert len(bridge.receipts)==(1 if fault=='verify-invalid-bound' else 2)
            assert calls==([] if fault=='verify-invalid-bound' else ['rotate','arm','seed'])
            assert collection.record==record if fault=='verify-invalid-bound' else collection.record['run_id']=='rr27-l1-next'
        elif fault in stages:
            with pytest.raises(launch.Refused,match='RESTART_APPROVAL_DRIFT'): launch._main(args)
            assert len(checked)==stages[fault] and len(bridge.receipts)==2
            assert calls==(['rotate'] if fault=='dispatch-first-read' else [])
            assert collection.record==(None if fault=='dispatch-first-read' else record)
            assert (guard.ACTIVATION_PATH.read_bytes()==old_bytes)==(fault=='activate-first-read')
        elif fault == 'ordinary-e':
            assert not Path('/proc/self/fd/0').exists()
            result = launch._main(args)
            assert result['facts']['launcher_exit'] == result['facts']['child_returncode'] == 1
            assert calls == ['rotate','arm'] and len(bridge.receipts) == 2
            assert collection.record is not None
            qualified = launch._qualify_predecessor(collection.record, account,
                guard.ACTIVATION_PATH.read_bytes(), dt.datetime.now(dt.timezone.utc))
            assert qualified['qualification']['kind'] == 'PRE_NATIVE_CONTROL_CHANNEL_EXIT'
            assert (root/args.run_id/'events.jsonl').read_bytes() == b''
            assert {path:path.read_bytes() for path in originals} == originals
            return SimpleNamespace(root=root,account=account,template=live.strict_json(
                (root/'rr27-l1-next-intent.json').read_bytes()),collection=collection,
                calls=calls,guard_reads=reads,bridges=[],native_case='current-recovery')
        elif fault is not None:
            with pytest.raises(launch.Refused) as refused: launch._main(args)
            assert calls==[] and bridge.receipts==[] and collection.record==record
            if fault == 'producer-index': assert len(producer_calls) == 1
            print('RR27_MAIN_REFUSED',fault,str(refused.value),'producer_calls',len(producer_calls))
        else:
            result=launch._main(args)
            assert result['facts']['launcher_exit']==0
            assert calls==['rotate','arm','seed']
            assert len(bridge.receipts)==3
            assert collection.record is not None
            assert len(reads)>=4 and collection.record['run_id']=='rr27-l1-next'
            recovery=bridge.receipts[0]['restart_preparation']['recovery_result']
            assert recovery['input_sha256']==equity._sha(args.startup_recovery_input)
            proofs=[receipt['restart_preparation'] for receipt in bridge.receipts[:2]]+[bridge.receipts[2]['reusable_slot']['seed_preparation']]
            assert all(proof['recovery_result']['business_facts_sha256']==recovery['business_facts_sha256'] for proof in proofs)
            for receipt in bridge.receipts:
                slot=receipt['reusable_slot']
                assert slot['signatures']==slot['posts']==slot['reserves']==0
                assert slot['stats']['rpc']>0 and slot['stats']['rest']>0
                assert slot['stats']['history_orders']==len(bridge.metadata['orders']) and slot['stats']['cache_hits']==0
            final=control.read_public_config(Path(args.config))
            directory=Path(args.config).parent
            orders,_=launch._current_history_record(final,live.strict_json((root/'rr27-l1-next/started.json').read_bytes()),
                live.strict_json((directory/'attempt-reserved.json').read_bytes()),
                (directory/'attempt-reserved.json').read_bytes(),directory)
            assert orders==bridge.metadata['orders']
        assert {path:path.read_bytes() for path in originals}==originals
    finally: bridge.close()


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


def rr27_ordinary_e_environment(monkeypatch):
    """Ordinary no-proc E, same account/deployment for every original successor."""
    env = test_rr27_archived_complete_main(monkeypatch, 'ordinary-e')
    assert env is not None
    env.calls.clear()
    env.guard_reads.clear()
    activation = guard.ACTIVATION_PATH.read_bytes()
    safety_factory = n25_safety
    def safety(now):
        value = safety_factory(now)
        value['deployment_id'] = live.strict_json(activation)['storage_binding']['deployment_id']
        return value
    monkeypatch.setattr(sys.modules[__name__], 'n25_safety', safety)
    return env


@pytest.mark.parametrize('case', list(RR27_HANDOFF_CASES))
def test_rr27_current_handoff_stage_effects(monkeypatch, case):
    """Actual ordinary A4 E -> original Current, preserving every failing write stage."""
    env = rr27_ordinary_e_environment(monkeypatch)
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


def test_rr27_a4_e_normal_direct_successor(monkeypatch):
    """Real E -> N2 -> direct N3 with new measured K0 and original writer/seed each time."""
    env = rr27_ordinary_e_environment(monkeypatch)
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
def test_rr27_current_native_cold_safety(monkeypatch, stage, fault):
    """Changed machine inputs reach the actual Current parser/reader/seed after E."""
    env = rr27_ordinary_e_environment(monkeypatch)
    old = copy.deepcopy(env.collection.record)
    activation = guard.ACTIVATION_PATH.read_bytes()
    env.fault = (stage,fault)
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
        put(env.root/'rr27-current-cold-refusal.json',dict(stage=stage,fault=fault,reason=str(refused.value),
            calls=env.calls,native_receipts=bridge.receipts,native_output=bridge.lines))
    finally:
        for bridge in env.bridges: bridge.close()


RR27_PUBLIC_PREFIX = 'bot::runtime::live_control::startup_history::startup_equity::rr27_cash_pending::'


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


def bootstrap_public_history(monkeypatch):
    """Produce the finite public origin with original writers and real supervised seed/exit."""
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
    fixture_case=['normal-origin']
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
        assert collection.delete_one(value).deleted_count==1
        assert collection.find_one({}) is None
    approval=live.strict_json(Path(args.config).read_bytes())[equity.APPROVAL]
    result=launch.launch(args,now=dt.datetime.now(dt.timezone.utc),fetch_account=lambda:account,
        read_barrier=lambda _:collection.find_one({}),rotate_barrier=rotate,write_activation=activate,write_evidence=evidence,
        controller=lambda argv,**kwargs:control.run(argv,evidence_root=root,**kwargs),read_secret=lambda:{'YQUANT_PREDICT_FUN_TOKEN':'synthetic-offline'},
        candidate_identity=lambda:control.public_identity({},live=True),validate=guard.validate_activation)
    assert result['facts']['launcher_exit']==0,result
    assert len(children)==1 and children[0].returncode==0
    bridge.finish()
    bridge.close()
    return SimpleNamespace(root=root,account=account,template=data,collection=collection,children=children,args=args,readers=readers,fixture_case=fixture_case)


class NativeBridge:
    """One cold original test consumer per attempt, with measured cash transport."""
    def __init__(self, delta=0, case='current-reusable', *, selector=SELECTOR):
        self.case = case
        self.delta, self.lines, self.receipts = delta, [], []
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

    def read(self, operation, config, output, frame=None):
        from test_btc5m_startup_equity import n25_mutate_native_input
        fault = self.fault[1] if getattr(self, 'fault', None) and self.fault[0] == operation else ''
        frame = frame.decode() if isinstance(frame, bytes) else frame
        if fault and not fault.startswith('r27-'):
            config, frame = n25_mutate_native_input(config, frame, fault)
        self.process.stdin.write(json.dumps({'operation':operation, 'config':str(config), 'output':str(output),
            'frame':frame, 'cash_delta_atoms':self.delta, 'fault':fault}) + '\n')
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
    bridge = NativeBridge(delta, case=getattr(env, 'native_case', 'current-reusable'))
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
    real_run, real_reconcile = control.run, control.local_signer.reconcile_account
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


def manual_environment(monkeypatch, token):
    """Independent SYNTHETIC A, retaining the public 0942 shape, not its bytes."""
    generator = rr26_environment.__wrapped__(monkeypatch, token)
    env = next(generator)
    try:
        original = env.root / token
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


@pytest.mark.parametrize('ended', [[], None, 'not-an-object', 42, True],
    ids=['array', 'null', 'string', 'number', 'bool'])
def test_rr26_manual_ended_nonobject_fixed_unknown(rr26_manual_environment, monkeypatch, ended):
    """Legal JSON non-objects refuse before account reads or any launch effects."""
    env = rr26_manual_environment
    activation = guard.ACTIVATION_PATH.read_bytes()
    record = copy.deepcopy(env.collection.record)
    target = env.machine / 'ended.json'
    def before_main(args):
        target.write_bytes(live.canonical(ended) + b'\n')
    env.before_main = before_main
    with pytest.raises(launch.Refused) as refused:
        run_successor(env, monkeypatch, env.token + '-b', 0)
    assert refused.value.reason == 'RESTART_OCCUPANCY_UNKNOWN'
    assert env.bridges[-1].receipts == []
    assert env.calls == []
    assert guard.ACTIVATION_PATH.read_bytes() == activation
    assert env.collection.record == record
    assert not (env.root / 'launch-attempts' / (env.token + '-b') / 'launch-dispatch.json').exists()


def assert_manual_success(env, bridge, args, predecessor):
    """Original reserved bytes, FINAL and all three real native receipts agree."""
    final = live.strict_json(Path(args.config).read_bytes())
    approval = final[equity.APPROVAL]
    reserved = (Path(args.config).parent / 'attempt-reserved.json').read_bytes()
    assert 'predecessor_qualification' not in live.strict_json(reserved)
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
    result, bridge, args = run_successor(env, monkeypatch, env.token + '-b', 1)
    assert result['facts']['launcher_exit'] == 0
    assert_manual_success(env, bridge, args, env.token)
    assert all((env.machine / name).read_bytes() == raw for name, raw in archived.items())
    ended = live.strict_json((env.machine / 'ended.json').read_bytes())
    assert ended['final_accounting'] is None
    assert all(ended[key] is False for key in ('audit_complete', 'cash_complete', 'execution_complete'))


def test_rr26_manual_two_successors_same_code(rr26_manual_environment, monkeypatch):
    env = rr26_manual_environment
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
def test_rr26_manual_pre_activation_drift(rr26_manual_environment, monkeypatch, stage, name):
    env = rr26_manual_environment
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
    env.before_main = before_main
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
        if stage == 'first':
            target.unlink()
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
    assert count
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
def test_rr26_manual_machine_protection(rr26_manual_environment, monkeypatch, reason, stage):
    env = rr26_manual_environment
    original_activation = guard.ACTIVATION_PATH.read_bytes()
    safety_bytes, scans, fired = [], [], []
    actual_reader = launch._read_predecessor_protection
    def scanning(*args, **kwargs):
        scans.append(True)
        return actual_reader(*args, **kwargs)
    monkeypatch.setattr(launch, '_read_predecessor_protection', scanning)
    def mutate():
        if fired:
            return
        fired.append(True)
        if reason == 'exit-loss':
            ended = live.strict_json((env.machine / 'ended.json').read_bytes())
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
        if stage == 'first':
            mutate()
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

