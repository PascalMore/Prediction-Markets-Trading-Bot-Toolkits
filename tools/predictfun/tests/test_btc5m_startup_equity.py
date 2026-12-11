"""R25 public parsing and original-entry regressions. Offline only."""
import copy
import datetime as dt
import json
import sys
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import btc5m_startup_equity as equity
import btc5m_control as control
ORIGINAL_SUPERVISE = control.supervise
ORIGINAL_PUBLIC_IDENTITY = control.public_identity
from test_btc5m_launch import native_main  # Original fake lock/storage/secret boundary.


def test_rr27_l2_real_python_rust_consumers(tmp_path):
    """D6.3 multiple-U components; source authority/writes/full seed NOT_COVERED."""
    import hashlib
    import os
    import select
    import subprocess
    binary = os.environ['R25_NATIVE_TEST_BINARY']
    selector = 'service::predict_fun::account::runtime_claims::current_takeover::tests::rr27_l2_python_consumers_probe'
    listed = subprocess.run([binary, selector, '--exact', '--list'], capture_output=True, text=True, timeout=10)
    assert listed.returncode == 0 and listed.stdout.count(selector + ': test') == 1
    command = [binary, selector, '--exact', '--nocapture', '--test-threads=1']
    started = dt.datetime.now(dt.timezone.utc).isoformat()
    with (tmp_path / 'l2-native.stderr').open('w+') as stderr:
        child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=stderr, env={**os.environ, 'RR27_L2_DRIVER':'1'})
        assert child.stdin is not None and child.stdout is not None
        native_input, native_output = child.stdin, child.stdout
        transcript = bytearray()
        pending = bytearray()
        def receive():
            while True:
                if b'\n' not in pending:
                    assert select.select([native_output], [], [], 30)[0], 'native L2 timeout'
                    chunk = os.read(native_output.fileno(), 65536)
                    assert chunk, ('native L2 EOF', child.poll(), transcript.decode())
                    pending.extend(chunk)
                    transcript.extend(chunk)
                    continue
                line, _, remaining = pending.partition(b'\n')
                pending[:] = remaining
                if b'RR27_L2 ' in line:
                    return json.loads(line.partition(b'RR27_L2 ')[2])
        try:
            initial = receive()
            assert initial['kind'] == 'inputs'
            data = json.loads(initial['raw'])
            raw = equity.canonical(data) + b'\n'
            context = initial['frame']
            recovery_input = context['recovery_input']
            assert len(recovery_input['unresolved']) == 2
            # Strict decode/canonical only: these source slots have no authority.
            assert recovery_input['source_root'] == 'rr27-l2-test-fixture'
            rebound = equity.bind_observation(data, context['safety_facts'], context['binding'], raw,
                dt.datetime.now(dt.timezone.utc), recovery_input=recovery_input)
            frame = rebound.frame
            native_input.write(json.dumps({'raw':raw.decode(), 'frame':frame.decode()}).encode() + b'\n')
            native_input.flush()
            first = receive()
            assert first['kind'] == 'observe'
            preparation = first['preparation']
            facts = equity.verify_preparation(preparation, 'OBSERVATION', frame=frame)
            final = equity.materialize_final(data, context['safety_facts'], context['binding'],
                int(facts['account_facts']['collateral_atoms']), preparation, 'e' * 64,
                dt.datetime.now(dt.timezone.utc), recovery_input=recovery_input)
            equity.validate_final(final)
            approval = final[equity.APPROVAL]
            assert approval['schema_version'] == 'btc5m-manual-restart/4'
            assert approval['recovery_input_sha256'] == hashlib.sha256(equity.canonical(recovery_input) + b'\n').hexdigest()
            native_input.write(json.dumps({'raw':(equity.canonical(final) + b'\n').decode()}).encode() + b'\n')
            native_input.flush()
            receipts = [preparation]
            for slot in ('verify', 'seed-component'):
                message = receive()
                assert message['kind'] == slot
                receipt = message['preparation']
                assert equity.verify_preparation(receipt, 'FINAL', approval=approval) == facts
                assert receipt['recovery_result']['business_facts_sha256'] == approval['recovery_facts_sha256']
                assert receipt['recovery_result']['observation_evidence_sha256'] != preparation['recovery_result']['observation_evidence_sha256']
                receipts.append(receipt)
            drift = receive()
            assert drift['kind'] == 'same-q-drift'
            assert drift['current_takeover_facts_sha256'] == preparation['current_takeover_facts_sha256']
            assert drift['changed_business_sha256'] != approval['recovery_facts_sha256']
            assert drift['error'] == 'RESTART_APPROVAL_DRIFT'
            assert drift['receipt'] is False and drift['cache'] == drift['orders'] == 0 and drift['baseline'] is False
            done = receive()
            assert done['kind'] == 'done' and done['unresolved'] == 2 and done['slots'] == 3
            assert done['declared'] == len(context['safety_facts']['declared_orders'])
            assert done['baseline'] == done['source_authority'] == 'NOT_COVERED'
            native_input.close()
            transcript.extend(native_output.read())
            assert child.wait(timeout=10) == 0 and b'1 passed; 0 failed' in transcript
            for index, receipt in enumerate(receipts):
                phase = 'OBSERVATION' if index == 0 else 'FINAL'
                def check(receipt):
                    if index == 0:
                        return equity.verify_preparation(receipt, phase, frame=frame)
                    return equity.verify_preparation(receipt, phase, approval=approval)
                for key in ('input_sha256', 'business_facts_sha256', 'current_takeover_facts_sha256', 'observation_evidence_sha256'):
                    broken = copy.deepcopy(receipt)
                    broken['recovery_result'][key] = 'f' * 64
                    with pytest.raises(ValueError):
                        check(broken)
                broken = copy.deepcopy(receipt)
                broken['current_takeover_facts']['account_facts']['collateral_atoms'] = '1'
                with pytest.raises(ValueError):
                    check(broken)
            for key in ('recovery_input_sha256', 'recovery_facts_sha256'):
                broken = copy.deepcopy(final)
                del broken[equity.APPROVAL][key]
                with pytest.raises(ValueError):
                    equity.validate_final(broken)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)
            stderr.seek(0)
            print(json.dumps({'native_argv':command, 'cwd':str(Path.cwd()), 'started_at':started,
                'ended_at':dt.datetime.now(dt.timezone.utc).isoformat(), 'native_exit':child.returncode,
                'coverage':'L2 COMPONENT ONLY; provenance/CAS/dispatch/full seed NOT_COVERED'}))
            print(transcript.decode())
            print(stderr.read())


def test_rr27_current_candidate_public_identity(native_main):
    """Use real public source bytes and Git refs inside the canonical sandbox."""
    import os
    import subprocess
    for path in (control.BOT.parents[4], control.BOT):
        result = subprocess.run(['/usr/bin/git', '-C', str(path), 'rev-parse', 'HEAD'],
            env={'PATH':'/usr/bin:/bin'}, capture_output=True, timeout=5)
        assert result.returncode == 0, (str(path), result.stderr)
    for name in control.LIVE_PATHS:
        assert (control.BOT / name).is_file(), name
    assert control.LIVE_BINARY.is_file() and os.access(control.LIVE_BINARY, os.X_OK)
    identity = ORIGINAL_PUBLIC_IDENTITY({}, live=True)
    assert set(control.LIVE_PATHS) <= set(identity['files'])


@pytest.mark.parametrize("route", ["helper", "direct", "current", "current-runtime", "current-mixed"])
@pytest.mark.parametrize("failure", [None, "read1", "materialize", "read2", "facts2", "source",
    "safety2", "source2", "outer_source2", "identity1", "identity2"])
def test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, failure, route,
                                                   scenario=None):
    """Original Python entry -> two native cold reads -> actual original Broker seed."""
    import hashlib
    import os
    import select
    import subprocess
    from types import SimpleNamespace
    import btc5m_launch as launch
    import btc5m_control as control
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    env = native_main
    clock: dict[str, Any] = {"elapsed": 0.0}
    real_datetime, real_boot = dt.datetime, control.boottime
    if scenario in ("slow", "toctou", "prewrite"):
        class Clock(real_datetime):
            @classmethod
            def now(cls, tz=None):
                return clock.get("at") or real_datetime.now(tz) + dt.timedelta(seconds=clock["elapsed"])
        monkeypatch.setattr(dt, "datetime", Clock)
        monkeypatch.setattr(control, "boottime", lambda: real_boot() + clock["elapsed"])
    binary = Path(os.environ["R25_NATIVE_TEST_BINARY"])
    assert binary.is_file(), "required native probe missing, never skip"
    current = route.startswith("current")
    probe_name = ("current_takeover::n25_entry_native_probe" if current else
                  {"direct":"d25_entry_native_probe", "helper":"r25_entry_native_probe"}[route])
    selector = "bot::runtime::live_control::startup_history::startup_equity::" + probe_name
    def start_probe():
        child = subprocess.Popen([str(binary), "--ignored", "--exact", selector, "--nocapture"],
            env={**os.environ, "N25_RUNTIME_CASE": route},
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        assert child.stdin is not None and child.stdout is not None
        env.cleanup(lambda: child.kill() if child.poll() is None else None)
        return child
    if current:
        from test_btc5m_reusable_restart import NativeBridge, bootstrap_normal
        history = env.config.parent / 'prior-native-transport.json'
        monkeypatch.setenv('RR26_SYNTHETIC_HISTORY', str(history))
        prior = NativeBridge(case='current-reusable' if route == 'current' else 'current-reusable-runtime')
        env.cleanup(prior.close)
        metadata = prior.metadata
    else:
        process = start_probe()
    transcript, receipts, observation_frames, native_calls = [], [], [], []
    cold = failure.split(":")[1:] if failure and failure.startswith("cold:") else None
    native_refusals = []

    def response():
        while True:
            assert select.select([process.stdout], [], [], 60)[0], "native probe timeout"
            line = process.stdout.readline()
            transcript.append(line)
            assert line, "".join(transcript)
            if line.startswith("R25_RESPONSE="):
                return json.loads(line.removeprefix("R25_RESPONSE="))

    if not current:
        metadata = response()
    monkeypatch.setattr(control.local_signer, "TRADING_ADDRESS", metadata["trading_address"])
    monkeypatch.setattr(control.local_signer, "SIGNER", metadata["signer_address"])
    monkeypatch.setattr(live, "TRADING_ADDRESS", metadata["trading_address"].lower())
    monkeypatch.setattr(live, "SIGNER_ADDRESS", metadata["signer_address"].lower())
    env.account.update(trading_address=metadata["trading_address"].lower(), signer_address=metadata["signer_address"].lower())
    env.collection.record["scope"].update(env.account)
    env.collection.record["_id"] = guard.scope_id(env.account)
    env.collection.record["run_id"] = launch.RESTART_OLD_RUN
    env.old.update(env.collection.record)
    old_activation = json.loads(env.activation.read_bytes())
    old_activation["account_identity"] = env.account
    env.activation.write_bytes(live.canonical(old_activation) + b"\n")
    old_bytes = env.activation.read_bytes()
    data = control.read_public_config(env.config)
    data["controlled_run"] = intent()["controlled_run"]
    data["strategies"]["limits"].pop("max_loss_usd")
    env.config.write_bytes(live.canonical(data) + b"\n")
    identity = {"main_head":"a" * 40,"bot_head":"b" * 40,"binary_sha256":"b" * 64,
                "files":{"src/main.rs":hashlib.sha256((control.BOT / "src/main.rs").read_bytes()).hexdigest()}}
    identity_root = env.config.parent / "identity-root"
    identity_bot = identity_root / control.BOT.relative_to(control.BOT.parents[4])
    if failure in ("identity1", "identity2"):
        # Real public_identity on an isolated finite source/Git copy, never mutate
        # the candidate under test or replace the computed identity with a stub.
        import shutil
        monkeypatch.setattr(control, "LIVE_BINARY", binary)
        monkeypatch.setattr(control, "LIVE_BINARY_SHA256", hashlib.sha256(binary.read_bytes()).hexdigest())
        real_identity = ORIGINAL_PUBLIC_IDENTITY({}, live=True)
        for name in real_identity["files"]:
            target = identity_bot / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(control.BOT / name, target)
        for original, target in [(control.BOT.parents[4], identity_root), (control.BOT, identity_bot)]:
            if (original / ".git").is_file():
                shutil.copy2(original / ".git", target / ".git")
            else:
                shutil.copytree(original / ".git", target / ".git")
        def candidate_identity(*args, **kwargs):
            with monkeypatch.context() as context:
                context.setattr(control, "BOT", identity_bot)
                return ORIGINAL_PUBLIC_IDENTITY(*args, **kwargs)
        identity = candidate_identity({}, live=True)
        monkeypatch.setattr(control, "public_identity", candidate_identity)
    else:
        monkeypatch.setattr(control, "public_identity", lambda *args, **kwargs: copy.deepcopy(identity))
    if current:
        # Current /3 now requires a real N/E predecessor even for the old fixed run.
        # Produce N through the existing native reads/seed; do not stub qualification.
        env.activation.unlink()
        record, prior_account, _ = bootstrap_normal(env.root, env.activation, prior, identity,
                                                    run=launch.RESTART_OLD_RUN)
        monkeypatch.setenv('RR26_REPLAY_TEST_HISTORY', '1')
        process = start_probe()
        assert response()['orders'] == metadata['orders']
        assert prior_account == env.account
        env.collection.record = record
        env.old.clear()
        env.old.update(record)
        old_bytes = env.activation.read_bytes()
    now = dt.datetime.now(dt.timezone.utc)
    source = env.root / "r25-takeover"
    source.mkdir(parents=True)
    payload = b"synthetic public payout transaction and receipt export\n"
    (source / "payment.json").write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    safety = {"schema_version":"btc5m-restart-safety-facts/2","takeover_ref":"r25-takeover",
        "old_run_id":env.old["run_id"],"old_risk_window_id":env.old["risk_window_id"],
        "old_authorization_ref":env.old["authorization_ref"],"old_candidate_digest":env.old["candidate_digest"],
        "old_activation_sha256":hashlib.sha256(old_bytes).hexdigest(),"account_identity":env.account,"deployment_id":"dep-1",
        "asset":{"collateral_symbol":"USDT","collateral_decimals":18,"chain_id":56},"declared_orders":metadata["orders"],
        "not_before":(now - dt.timedelta(minutes=1)).isoformat(),"expires_at":(now + dt.timedelta(minutes=5)).isoformat(),
        "known_entrances_not_concurrent":True,"old_loss_latched":False,"other_hard_stop":False,"occupancy_known_clear":True,
        "funds_ownership_confirmed":True,"source_evidence_sha256":[{"path":"payment.json","sha256":digest}],
        "startup_settlement_evidence":{"schema_version":"btc5m-startup-settlements/1","chain_id":56,"account_identity":env.account,
            "deployment_id":"dep-1","collateral_contract":"0x55d398326f99059ff775485246999027b3197955",
            "ctf_contract":"0x22da1810b194ca018378464a58f6ac2b10c9d244",
            "sources":[{"producer":"OPERATOR_REDEMPTION_RECORD","path":"payment.json","sha256":digest}],"entries":[metadata["entry"]]}}
    (source / "outer.json").write_bytes(payload)
    if current:
        safety.pop("startup_settlement_evidence")
        safety["schema_version"] = "btc5m-restart-safety-facts/3"
        safety["operator_confirmation"] = {"subject":"synthetic-operator", "scope":equity.CONFIRMATION_SCOPE,
            "confirmed_at":now.isoformat(timespec="milliseconds").replace("+00:00", "Z")}
    safety["source_evidence_sha256"] = [{"path":"outer.json", "sha256":digest}]
    (source / "attempt-reserved.json").write_bytes(live.canonical(safety) + b"\n")
    preserved = {}

    def probe(operation, config, output, frame=None):
        fault = cold[1] if cold and cold[0] == operation else ""
        if fault:
            config, frame = n25_mutate_native_input(config, frame, fault)
        process.stdin.write(json.dumps({"operation":operation,"config":str(config),"output":str(output),"frame":frame,"fault":fault}) + "\n")
        process.stdin.flush()
        answer = response()
        if "refused" in answer:
            native_refusals.append(answer["refused"])
            raise ValueError("N25_NATIVE_REFUSED:" + answer["refused"])
        assert answer == {"complete":True}
        result = json.loads(output.read_bytes())
        receipts.append(result)
        return result

    real_run = subprocess.run
    monkeypatch.setattr(control.local_signer, "REPORT_ROOT", env.config.parent)
    monkeypatch.setattr(control.local_signer, "RECONCILE_BINARY", binary)
    monkeypatch.setattr(control.local_signer, "RECONCILE_SHA256", hashlib.sha256(binary.read_bytes()).hexdigest())

    def native_exec(command, **kwargs):
        if command[0] == str(binary) and "--config" in command:
            native_calls.append(command)
            if failure == "capacity_timeout":
                assert kwargs["timeout"] == 300
                raise subprocess.TimeoutExpired(command, kwargs["timeout"])
            if (failure == "read1" and len(native_calls) == 1) or (failure == "read2" and len(native_calls) == 2):
                return subprocess.CompletedProcess(command, 3)
            config = Path(command[command.index("--config") + 1])
            output = Path(command[command.index("--output") + 1])
            frame = kwargs.get("input")
            if len(receipts) == 0:
                assert "max_loss_usd" not in json.loads(config.read_bytes())["strategies"]["limits"]
                assert frame is not None
                observation_frames.append(frame)
            before_read = dt.datetime.now(dt.timezone.utc)
            probe("observe" if frame is not None else "verify", config, output, frame.decode() if frame is not None else None)
            if scenario == "budgets" and len(native_calls) == 2:
                value = json.loads(output.read_bytes())
                result = {"exit_code":0, "projection":value}
                assert launch._restart_fresh(result, output, config, safety["declared_orders"]) == value
                projected = {**value, "finished_at":value["observation"]["finished_at"]}
                projected_path = output.with_name("st25-preflight-positive.json")
                projected_path.write_bytes(live.canonical(projected) + b"\n")
                launch.preflight(config, projected_path, now=dt.datetime.now(dt.timezone.utc), declared_orders=safety["declared_orders"])
                edge_now = dt.datetime.now(dt.timezone.utc)
                for fault in ("slot300", "future", "fresh900"):
                    broken = copy.deepcopy(value)
                    if fault == "slot300":
                        broken["observation"]["started_at"] = (edge_now - dt.timedelta(seconds=300.001)).isoformat()
                        broken["observation"]["finished_at"] = edge_now.isoformat()
                    elif fault == "future":
                        broken["observation"]["started_at"] = (edge_now + dt.timedelta(seconds=1)).isoformat()
                        broken["observation"]["finished_at"] = (edge_now + dt.timedelta(seconds=2)).isoformat()
                    else:
                        broken["finished_at"] = (edge_now - dt.timedelta(seconds=900.001)).isoformat()
                    negative = output.with_name("st25-" + fault + ".json")
                    negative.write_bytes(live.canonical(broken) + b"\n")
                    with pytest.raises(launch.Refused, match="STALE_RECONCILIATION"):
                        if fault == "fresh900":
                            launch.preflight(config, negative, now=edge_now, declared_orders=safety["declared_orders"])
                        else:
                            launch._restart_fresh({"exit_code":0, "projection":broken}, negative, config, safety["declared_orders"])
                print("ST25_ORIGINAL_BUDGETS positive=accepted slot300.001/future/fresh900.001=STALE_RECONCILIATION native_frames_unchanged=true")
            if scenario == "slow" and len(native_calls) == 2:
                clock["elapsed"] += 150
                elapsed = (dt.datetime.now(dt.timezone.utc) - before_read).total_seconds()
                assert 150 <= elapsed < 300
                print(f"ST25_SECOND_CALL synthetic_advance=150 call_elapsed={elapsed} native_bytes_unchanged=true")
            if failure == "facts2" and len(native_calls) == 2:
                corrupt = json.loads(output.read_bytes())
                corrupt["restart_preparation"]["current_takeover_facts_sha256" if current else "settlement_facts_sha256"] = "0" * 64
                output.write_bytes(live.canonical(corrupt) + b"\n")
            if failure == "source" and len(native_calls) == 1:
                (source / ("outer.json" if current else "payment.json")).write_bytes(b"changed source\n")
            if failure == f"identity{len(native_calls)}":
                leaf = {"tamper-control":"tools/predictfun/btc5m_control.py",
                        "tamper-launch":"tools/predictfun/btc5m_launch.py",
                        "tamper-live-path":"tools/predictfun/btc5m_control.py",
                        "tamper-live-sha":"tools/predictfun/btc5m_control.py",
                        "tamper-reader-path":"tools/predictfun/local_signer.py",
                        "tamper-reader-sha":"tools/predictfun/local_signer.py"}.get(scenario or "", "src/main.rs")
                changed = identity_bot / leaf
                raw = changed.read_text()
                selector = {"tamper-live-path":"LIVE_BINARY =", "tamper-live-sha":"LIVE_BINARY_SHA256 =",
                            "tamper-reader-path":"RECONCILE_BINARY =", "tamper-reader-sha":"RECONCILE_SHA256 ="}.get(scenario or "")
                if selector:
                    assert sum(line.startswith(selector) for line in raw.splitlines()) == 1
                    replacement = ('"' + '0' * 64 + '"' if (scenario or "").endswith('sha')
                                   else 'Path("/synthetic/not-the-approved-ordinary-ELF")')
                    raw = "\n".join(line.split("=", 1)[0] + "= " + replacement
                                    if line.startswith(selector) else line for line in raw.splitlines()) + "\n"
                else:
                    raw += "\n# isolated candidate byte drift\n"
                changed.write_text(raw)
            if len(native_calls) == 2:
                preserved.update({path:path.read_bytes() for path in [config, config.parent / "attempt-reserved.json"]})
                if failure in ("source2", "outer_source2"):
                    name = "payment.json" if failure == "source2" and not current else "outer.json"
                    (source / name).write_bytes(b"changed after successful second cold read\n")
                if failure == "safety2":
                    changed = copy.deepcopy(safety)
                    changed["expires_at"] = (now + dt.timedelta(minutes=4)).isoformat()
                    equity.validate_safety(changed, now)  # Valid schema; only frozen bytes drift.
                    (source / "attempt-reserved.json").write_bytes(live.canonical(changed) + b"\n")
            return subprocess.CompletedProcess(command, 0)
        return real_run(command, **kwargs)
    monkeypatch.setattr(subprocess, "run", native_exec)

    validate_calls, validate_samples, supervised = [], [], []
    real_validate = control.validate_live_start
    if scenario in ("slow", "toctou", "legacy-boundaries"):
        def validate(args, data, **kwargs):
            validate_samples.append(kwargs["entry_utc"])
            if scenario == "legacy-boundaries":
                assert data[equity.APPROVAL]["schema_version"] == "btc5m-manual-restart/2"
                start = equity._time(data[equity.APPROVAL]["started_at"])
                edge = {**kwargs, "entry_utc":start + dt.timedelta(seconds=120), "entry_boot":1000.0}
                assert real_validate(args, data, **edge)[3] == 880.0
                edge["entry_utc"] += dt.timedelta(milliseconds=1)
                with pytest.raises(control.Refused) as refused:
                    real_validate(args, data, **edge)
                assert refused.value.result == {"code":"CONTROLLED_MODE", "step":"args", "reason":"DEADLINE"}
            result = real_validate(args, data, **kwargs)
            validate_calls.append((copy.deepcopy(vars(args)), kwargs, result))
            return result
        monkeypatch.setattr(control, "validate_live_start", validate)
    if scenario == "prewrite":
        real_activation = guard.validate_activation
        def validate_activation(*args, **kwargs):
            result = real_activation(*args, **kwargs)
            final_path = env.root / "launch-attempts/btc5m-unattended-live-012/public-config.json"
            if final_path.exists():
                final_data = json.loads(final_path.read_bytes())
                clock["at"] = equity._time(final_data[equity.APPROVAL]["expires_at"])
            return result
        monkeypatch.setattr(guard, "validate_activation", validate_activation)
    if scenario == "toctou":
        real_delete = env.collection.delete_one
        def delete(query):
            result = real_delete(query)
            clock["at"] = equity._time(safety["expires_at"])
            return result
        monkeypatch.setattr(env.collection, "delete_one", delete)
    def child(command, **kwargs):
        env.calls.append("child")
        env.children.append((command, kwargs))
        config = Path(command[command.index("--config") + 1])
        probe("seed", config, env.config.parent / "native-r25-seed.json")
        if scenario == "slow":
            wire = env.config.parent / "st25-child-native-events.txt"
            child_run = json.loads(config.read_bytes())[equity.APPROVAL]["run_id"]
            wire.write_text("".join(line for line in transcript if line.startswith("BTC5M_EVENT ")
                and json.loads(line.removeprefix("BTC5M_EVENT "))["run_id"] == child_run))
            return subprocess.Popen([sys.executable, "-B", "-c",
                "import pathlib,sys;sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes())", str(wire)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        return SimpleNamespace(poll=lambda:0)
    if scenario == "slow":
        def supervise(child, store, started_at, started_boot, **kwargs):
            supervised.append((started_at, started_boot, kwargs))
            return ORIGINAL_SUPERVISE(child, store, started_at, started_boot, **kwargs)
        monkeypatch.setattr(control, "supervise", supervise)
    monkeypatch.setattr(control, "run", lambda argv, **kwargs: env.real_run(argv, popen=child, **kwargs))
    if failure == "materialize":
        def refuse_materialization(*args, **kwargs):
            raise ValueError("synthetic materialization refusal")
        monkeypatch.setattr(equity, "materialize_final", refuse_materialization)
    argv = ["--config", str(env.config), "--auto-prepare", "--run-id", "btc5m-unattended-live-012",
        "--risk-window-id", "r25-window", "--authorization-ref", "r25-auth", "--takeover-ref", "r25-takeover",
        "--operations-mode", "supervised", "--evidence-root", str(env.root)]
    if failure is not None:
        if cold:
            with pytest.raises((ValueError, launch.Refused, control.Refused, control.local_signer.Failure)):
                launch._main(launch.build_parser().parse_args(argv))
            slot = {"observe":1, "verify":2, "seed":3}[cold[0]]
            assert len(native_refusals) == 1, "must be native consumer refusal, not a Python precheck"
            # Each registered fault has an explicit observe/verify/seed outcome.
            # Indexing is intentional: a new fault/stage without an oracle fails.
            expected_codes = {
                "machine_unknown": ("ReadUnavailable at eth_getBlockByNumber: UNKNOWN_BLOCK",) * 3,
                "pagination": ("READ_UNAVAILABLE:PAGINATION_LOOP", "READ_UNAVAILABLE:PAGINATION_LOOP", "PAGINATION_LOOP"),
                "latch": ("RESTART_OCCUPANCY_UNKNOWN",) * 3,
                # Observation/verification retain the native anyhow context;
                # the Broker seed projects the underlying refusal only.
                "terminal_owner": (
                    "AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH: AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH",
                    "AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH: AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH",
                    "AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH"),
                "inflight": (
                    "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED: RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED",
                    "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED: RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED",
                    "HISTORY_NOT_CLOSED"),
                "redeemable": ("RESTART_OCCUPANCY_UNKNOWN",) * 3,
                "source_shape": ("RESTART_APPROVAL_DRIFT",) * 3,
                "subject": ("RESTART_APPROVAL_DRIFT",) * 3,
                "scope": ("RESTART_APPROVAL_DRIFT",) * 3,
                "time": ("RESTART_APPROVAL_EXPIRED",) * 3,
                "unknown_key": ("RESTART_APPROVAL_DRIFT",) * 3,
                "duplicate": ("RESTART_APPROVAL_DRIFT", "PUBLIC_CONFIG", "PUBLIC_CONFIG"),
                "mixed": ("RESTART_APPROVAL_DRIFT",) * 3,
                "identity": ("InvalidInput at run_context: RESTART_APPROVAL_DRIFT", "RESTART_APPROVAL_DRIFT", "RESTART_APPROVAL_DRIFT"),
                "declaration": ("RESTART_APPROVAL_DRIFT",) * 3,
                "expired": ("RESTART_APPROVAL_EXPIRED",) * 3,
                "replay": ("RESTART_APPROVAL_REPLAYED",) * 3,
                "cash_plus": (None, "CASH_BUDGET_MISMATCH", "CASH_BUDGET_MISMATCH"),
                "cash_minus": (None, "CASH_BUDGET_MISMATCH", "CASH_BUDGET_MISMATCH"),
                "gas_q1": (None, "RESTART_APPROVAL_DRIFT", "RESTART_APPROVAL_DRIFT"),
                "K0": (None, "CASH_BUDGET_MISMATCH", "CASH_BUDGET_MISMATCH"),
                "B": (None, "RESTART_APPROVAL_DRIFT", "RESTART_APPROVAL_DRIFT"),
                "R": (None, "RESTART_APPROVAL_DRIFT", "RESTART_APPROVAL_DRIFT"),
                "mode": (None, "RESTART_APPROVAL_DRIFT", "RESTART_APPROVAL_DRIFT"),
                "deadline": (None, "RESTART_APPROVAL_DRIFT", "RESTART_APPROVAL_DRIFT"),
                "mirror": (None, "RESTART_APPROVAL_DRIFT", "RESTART_APPROVAL_DRIFT"),
            }
            if cold[1].startswith("bool/"):
                expected_code = "RESTART_OCCUPANCY_UNKNOWN"
                _, key, variant = cold[1].split("/")
                assert key in {"known_entrances_not_concurrent", "occupancy_known_clear", "funds_ownership_confirmed", "old_loss_latched", "other_hard_stop"}
                assert variant in {"null", "unknown", "conflict"}
                # Original ApprovalWire has typed bools before Current::bind.
                if cold[0] != "observe" and key != "funds_ownership_confirmed" and variant != "conflict":
                    expected_code = "RESTART_APPROVAL_DRIFT"
            else:
                expected_code = expected_codes[cold[1]][slot - 1]
            assert expected_code is not None, f"unregistered fault/stage: {cold}"
            refusal = native_refusals[0]
            # Preserve the real PUBLIC_CONFIG wrapper and run_context prefix.
            if expected_code == "PUBLIC_CONFIG":
                assert refusal.startswith("PUBLIC_CONFIG at line "), refusal
            else:
                assert refusal == expected_code
            assert len(native_calls) == min(slot, 2)
            assert len(receipts) == slot - 1
            assert len(env.children) == int(slot == 3)
            assert env.calls == (["delete", "arm", "child"] if slot == 3 else [])
            prepared = env.root / "launch-attempts/btc5m-unattended-live-012"
            assert (prepared / "public-config.json").exists() == (slot > 1)
            process.stdin.close()
            assert process.wait(timeout=60) == 0
            transcript.append(process.stdout.read())
            assert "1 passed; 0 failed" in "".join(transcript)
            print(f"N25_COLD stage={cold[0]} fault={cold[1]} controller={len(env.children)} POST=0 refusal={native_refusals[0]}")
            return
        drift = failure in ("source", "safety2", "source2", "outer_source2", "identity1", "identity2")
        expected = launch.Refused if drift else (launch.Refused, control.Refused, ValueError, control.local_signer.Failure)
        with pytest.raises(expected, match="RESTART_APPROVAL_DRIFT" if drift else None) as refused:
            launch._main(launch.build_parser().parse_args(argv))
        if failure == "capacity_timeout":
            assert refused.value.result == {"code":"LAUNCH_FAILED", "step":"reconcile", "reason":"READ_FAILED"}
            assert receipts == []
        assert len(native_calls) == (2 if failure in ("read2", "facts2", "safety2", "source2", "outer_source2", "identity2") else 1)
        assert env.calls == [] and env.children == []
        assert all(path.read_bytes() == raw for path, raw in preserved.items())
        assert env.activation.read_bytes() == old_bytes
        assert env.collection.record == env.old
        process.kill()
        process.wait(timeout=10)
        return
    if scenario == "prewrite":
        with pytest.raises(control.Refused) as refused:
            launch._main(launch.build_parser().parse_args(argv))
        assert refused.value.result == {"code":"RESTART_APPROVAL_DRIFT", "step":"config", "reason":"LIVE_CONTEXT"}
        assert not env.calls and not env.children
        assert env.activation.read_bytes() == old_bytes and env.collection.record == env.old
        attempt = env.root / "launch-attempts/btc5m-unattended-live-012"
        assert not (attempt / "launch-dispatch.json").exists()
        assert [item["test_receipt"]["operation"] for item in receipts] == ["observe", "verify"]
        print("ST25_PREWRITE now=E dispatch=0 activation=0 guard=0 child=0")
        process.kill()
        process.wait(timeout=10)
        return
    if scenario == "toctou":
        with pytest.raises(control.Refused) as refused:
            launch._main(launch.build_parser().parse_args(argv))
        assert refused.value.result == {"code":"RESTART_APPROVAL_DRIFT", "step":"config", "reason":"LIVE_CONTEXT"}
        assert len(validate_calls) == 1 and env.calls == ["delete"] and not env.children
        assert len(validate_samples) == 2 and validate_samples[0] < validate_samples[1] == equity._time(safety["expires_at"])
        assert env.activation.read_bytes() != old_bytes and env.collection.record is None
        dispatch = env.root / "launch-attempts/btc5m-unattended-live-012/launch-dispatch.json"
        assert json.loads(dispatch.read_bytes())["controller_invocations"] == 1
        assert [item["test_receipt"]["operation"] for item in receipts] == ["observe", "verify"]
        print("ST25_TOCTOU L=accepted C=RESTART_APPROVAL_DRIFT dispatch=1 child=0 activation=1 guard=1 new_RESERVE=0 signature=0 POST=0")
        process.kill()
        process.wait(timeout=10)
        return
    result = launch._main(launch.build_parser().parse_args(argv))
    assert result["facts"]["launcher_exit"] == 0
    assert env.calls == ["delete", "arm", "child"] and len(env.children) == 1
    assert [receipt["test_receipt"]["operation"] for receipt in receipts] == ["observe", "verify", "seed"]
    prepared = env.root / "launch-attempts/btc5m-unattended-live-012"
    final = json.loads((prepared / "public-config.json").read_bytes())
    params = equity.validate_final(final)
    assert params["budget"] == 66872000000000000002
    assert params["loss"] == equity.derive_loss_atoms(int(final[equity.APPROVAL]["cash_atoms"]), 2000)
    approved = final[equity.APPROVAL]
    frozen_start = equity._time(approved["started_at"], millis=True)
    if scenario == "slow":
        assert len(validate_calls) == 2 and len(supervised) == 1
        for parsed, sample, accepted in validate_calls:
            assert not parsed["duration_supplied"]
            assert accepted[2] == frozen_start
            age = (sample["entry_utc"] - frozen_start).total_seconds()
            assert 150 <= age < 300
            assert accepted[3] == sample["entry_boot"] - age
        returned = validate_calls[1][2]
        assert supervised[0][:2] == (returned[2], returned[3])
        assert supervised[0][2]["run_seconds"] == 21600
        assert preserved[prepared / "public-config.json"] == (prepared / "public-config.json").read_bytes()
        assert (returned[0] - validate_calls[1][1]["entry_utc"]).total_seconds() < 21450
        print("ST25_BOOT original_supervise=true calls=L,C frozen_duration=21600 remaining<21450 final_bytes_unchanged=true")
    binding_args = dict(run=approved["run_id"], window=approved["risk_window_id"],
        authorization=approved["authorization_ref"], mode=approved["operations_mode"],
        deadline=equity._time(approved["deadline_at"], millis=True), entry_utc=frozen_start + dt.timedelta(seconds=4),
        entry_boot=100.0, identity=identity, declared=approved["declared_orders"])
    assert equity.bind_controller(final, **binding_args) == 96.0
    for key, value in [("mode", "unattended"), ("entry_utc", binding_args["deadline"]),
                       ("deadline", binding_args["deadline"] + dt.timedelta(seconds=1))]:
        with pytest.raises(ValueError):
            equity.bind_controller(final, **{**binding_args, key:value})
    for key, value in [("old_loss_latched", True), ("attempt_id", approved["old_run_id"]),
                       ("remaining_loss_atoms", str(params["loss"] + 1)), ("operations_mode", "unattended")]:
        broken = copy.deepcopy(final)
        broken[equity.APPROVAL][key] = value
        with pytest.raises(ValueError):
            equity.validate_final(broken)
    facts_key = "current_takeover_facts" if current else "settlement_facts"
    assert receipts[0]["restart_preparation"][facts_key] == receipts[1]["restart_preparation"][facts_key]
    assert receipts[2]["test_receipt"]["opening_claim_cash"] == "0"
    process.stdin.close()
    assert process.wait(timeout=60) == 0
    transcript.append(process.stdout.read())
    assert "1 passed; 0 failed" in "".join(transcript), "exact ignored selector must execute"
    print("R25_NATIVE_TEST_EXIT=0\n" + "".join(transcript))
    (env.config.parent / "r25-native-transcript.log").write_text("".join(transcript))
    if route.startswith("current-capacity-"):
        count = int(route.rsplit("-", 1)[1])
        assert len(approved["declared_orders"]) == 50
        for receipt, operation in zip(receipts, ["observe", "verify", "seed"]):
            slot = receipt["capacity_slot"]
            assert slot["operation"] == operation
            assert hashlib.sha256(live.canonical(slot["current_takeover_facts"]) + b"\n").hexdigest() == slot["q1_sha256"] == approved["current_takeover_facts_sha256"]
            assert slot["stats"]["rpc"] > 0 and slot["stats"]["rest"] > 0
            assert slot["stats"]["elapsed_ms"] < 300000 and slot["stats"]["POST"] == 0
            print(f"CAP25_SLOT_CLOSED H={count} operation={operation} stats={slot['stats']} Q1_SHA={slot['q1_sha256']}")
        for receipt in receipts[:2]:
            facts = receipt["restart_preparation"]["current_takeover_facts"]
            account = facts["account_facts"]
            assert len(account["settled_zero"]) + len(account["retired_history_claims"]) == count
            assert hashlib.sha256(live.canonical(facts) + b"\n").hexdigest() == approved["current_takeover_facts_sha256"]
        sizes = {"Q1":len(live.canonical(receipts[0]["restart_preparation"]["current_takeover_facts"]) + b"\n"),
                 "S3":len(live.canonical(approved["current_takeover_evidence"]) + b"\n"),
                 "F2":len(observation_frames[0]), "final":len((prepared / "public-config.json").read_bytes())}
        assert all(sizes[key] <= maximum for key, maximum in {"Q1":32768,"S3":49152,"F2":65536,"final":131072}.items())
        print(f"CAP25_THREE_COLD H={count} D=50 sizes={sizes} sha={approved['current_takeover_facts_sha256']} seed_checked_same_sha=true K0={approved['cash_atoms']} POST=0")
    # The native producer's bytes, not reconstructed events, enter the original
    # supervisor's first durable write and the unchanged strict disk reader.
    frames = [line.encode() + b"\n" for line in "".join(transcript).splitlines()
              if line.startswith("BTC5M_EVENT ")
              and json.loads(line.removeprefix("BTC5M_EVENT "))["run_id"] == approved["run_id"]]
    directory = env.root / "btc5m-unattended-live-012"
    started = json.loads((directory / "started.json").read_bytes())
    public_identity = started["public_config_identity"]
    assert frames and live.validate_live_event(frames[-1], public_identity)["event_kind"] == "final"
    context = json.loads((directory / "live-context.json").read_bytes())
    audit = env.config.parent / "r25-audit"
    store = live.LiveEventStore(audit, started, final, context)
    wire = env.config.parent / "r25-producer.txt"
    wire.write_bytes(b"".join(frames))
    replay = subprocess.Popen([sys.executable, "-B", "-c",
        "import pathlib,sys;sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes())", str(wire)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    facts, terminal = ORIGINAL_SUPERVISE(replay, store, dt.datetime.now(dt.timezone.utc), control.boottime(),
                                          run_seconds=21600)
    control.finish_live_evidence(store, facts, terminal)
    store.close()
    read = live.read_live_run(audit)
    assert facts["launcher_exit"] == 0, (facts, read)
    assert read["events"] == [live.validate_live_event(frame, public_identity) for frame in frames]
    assert read["ended"]["final_accounting"]["net_pnl"] == "0"
    assert started["public_config_identity"]["max_loss_usd"] == final["strategies"]["limits"]["max_loss_usd"]
    startup = next(event for event in read["events"] if event["event_kind"] == "reconciliation"
                   and event["payload"]["scope"] == "STARTUP")
    assert startup["payload"]["collateral_atoms"] == final[equity.APPROVAL]["cash_atoms"]
    for receipt, phase in zip(receipts[:2], ["OBSERVATION", "FINAL"]):
        kwargs = {"frame": observation_frames[0]} if phase == "OBSERVATION" else {"approval": final[equity.APPROVAL]}
        equity.verify_preparation(receipt["restart_preparation"], phase, **kwargs)
        broken = copy.deepcopy(receipt["restart_preparation"])
        if current:
            broken["current_takeover_facts"]["account_facts"]["collateral_atoms"] = "1"
        else:
            broken["settlement_facts"]["paid"][0]["right_anchor"]["collateral_atoms"] = "1"
        with pytest.raises(ValueError):
            equity.verify_preparation(broken, phase, **kwargs)
    proof_keys = ["current_takeover_facts_sha256", "current_takeover_evidence"] if current else ["startup_settlement_facts_sha256", "startup_settlement_evidence"]
    for key in ["cash_atoms", "remaining_loss_atoms", *proof_keys]:
        broken = copy.deepcopy(final)
        del broken[equity.APPROVAL][key]
        with pytest.raises(ValueError):
            equity.validate_final(broken)




def test_st25_slow_second_read_original_entry(native_main, monkeypatch):
    """The second real cold consumer spends 150 synthetic seconds, then seeds."""
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, None, "current", "slow")


@pytest.mark.parametrize("failure", [None, "cold:verify:cash_plus", "cold:verify:cash_minus", "cold:verify:gas_q1",
    "cold:verify:declaration", "source2", "identity2"])
def test_st25_original_preparation_refusals(native_main, monkeypatch, failure):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, failure, "current",
                                                   "budgets" if failure is None else None)


@pytest.mark.parametrize("fault", ["cash_plus", "identity"])
def test_st25_native_seed_failure_has_no_new_send(native_main, monkeypatch, fault):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, "cold:seed:" + fault, "current")


def test_st25_corrected_boot_reaches_original_supervisor(native_main, monkeypatch):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, None, "current-runtime", "slow")


@pytest.mark.parametrize("scenario", ["tamper-control", "tamper-launch", "tamper-live-path", "tamper-live-sha",
                                     "tamper-reader-path", "tamper-reader-sha"])
def test_st25_candidate_tamper_refused(native_main, monkeypatch, scenario):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, "identity2", "current", scenario)


def n25_mutate_native_input(config, frame, fault):
    """Raw adversarial input to the real native parser, never a success mock."""
    import hashlib
    data = json.loads(config.read_bytes())
    value = json.loads(frame) if frame is not None else data[equity.APPROVAL]
    safety = value["safety_facts"] if frame is not None else value["current_takeover_evidence"]
    if fault.startswith("bool/"):
        _, key, variant = fault.split("/")
        safety[key] = {"null":None, "unknown":"Unknown", "conflict":not safety[key]}[variant]
    elif fault == "latch":
        safety["old_loss_latched"] = True
    elif fault in ("subject", "scope", "time"):
        key, changed = {"subject":("subject", ""), "scope":("scope", "PAID"),
            "time":("confirmed_at", "2099-01-01T00:00:00.000Z")}[fault]
        safety["operator_confirmation"][key] = changed
    elif fault == "source_shape":
        safety["source_evidence_sha256"][0]["path"] = "../outside"
    elif fault == "unknown_key":
        safety["machine_safe"] = True
    elif fault == "mixed":
        safety["startup_settlement_evidence"] = {}
    elif fault == "identity":
        safety["account_identity"]["trading_address"] = "0x" + "9" * 40
    elif fault in ('chain', 'account-mode', 'signer', 'deployment', 'old-candidate', 'old-activation'):
        if fault in ('chain', 'account-mode', 'signer'):
            key, changed = {'chain':('chain_id', 1), 'account-mode':('account_mode', 'eoa'),
                            'signer':('signer_address', '0x' + '9' * 40)}[fault]
            safety['account_identity'][key] = changed
        else:
            key = {'deployment':'deployment_id', 'old-candidate':'old_candidate_digest',
                   'old-activation':'old_activation_sha256'}[fault]
            safety[key] = 'other-deployment' if fault == 'deployment' else '0' * 64
    elif fault == "declaration":
        safety["declared_orders"] = ["0x" + "9" * 64]
    elif fault == "expired":
        safety["expires_at"] = "2000-01-01T00:00:00Z"
    elif fault == "replay":
        target = value["binding"] if frame is not None else value
        target["risk_window_id"] = safety["old_risk_window_id"]
    if frame is not None:
        value["safety_facts_sha256"] = hashlib.sha256(equity.canonical(safety) + b"\n").hexdigest()
        raw = (equity.canonical(value) + b"\n").decode()
        if fault == "duplicate":
            raw = raw.replace('"kind":', '"kind":"btc5m-startup-observation/2","kind":', 1)
        return config, raw
    # Leave approved Q1 SHA untouched: changed machine facts must still be read.
    for key in safety:
        if key in value and key != "schema_version":
            value[key] = copy.deepcopy(safety[key])
    if fault in ("K0", "B", "R"):
        key = {"K0":"cash_atoms", "B":"budget_atoms", "R":"remaining_loss_atoms"}[fault]
        value[key] = str(int(value[key]) + 1)
    elif fault == "mode":
        value["operations_mode"] = "unattended"
    elif fault == "deadline":
        value["deadline_at"] = value["started_at"]
    elif fault == "mirror":
        data["strategies"]["limits"]["max_loss_usd"] = 1
    raw = equity.canonical(data)
    if fault == "duplicate":
        raw = raw.replace(b'"schema_version":"btc5m-manual-restart/3"',
            b'"schema_version":"btc5m-manual-restart/3","schema_version":"btc5m-manual-restart/3"', 1)
    changed = config.with_name("n25-adversarial-config.json")
    changed.write_bytes(raw + b"\n")
    return changed, None


@pytest.mark.parametrize("stage", ["observe", "verify", "seed"])
@pytest.mark.parametrize("fault", ["machine_unknown", "pagination", "latch", "terminal_owner", "inflight", "redeemable",
    "source_shape", "subject", "scope", "time", "unknown_key", "duplicate", "mixed", "identity", "declaration", "expired", "replay"])
def test_n25_current_cold_rejections(native_main, monkeypatch, stage, fault):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, f"cold:{stage}:{fault}", "current")


@pytest.mark.parametrize("stage", ["verify", "seed"])
@pytest.mark.parametrize("fault", ["cash_plus", "cash_minus", "gas_q1", "K0", "B", "R", "mode", "deadline", "mirror"])
def test_n25_current_final_rejections(native_main, monkeypatch, stage, fault):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, f"cold:{stage}:{fault}", "current")


def test_n25_nonempty_obligations(native_main, monkeypatch):
    """Original Unknown/partial-fill transitions survive account failure and entry denial."""
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, None, "current-obligations")


@pytest.mark.parametrize("route", ["current-race", "current-resource", "current-offsetting"])
def test_n25_runtime_conflicts(native_main, monkeypatch, route):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, None, route)


@pytest.mark.parametrize("route", ["current-ready-runtime", "current-ready-mixed", "current-ready-race", "current-ready-resource", "current-ready-offsetting"])
def test_n25_inflight_send_permit(native_main, monkeypatch, route):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, None, route)


@pytest.mark.parametrize("stage", ["observe", "verify", "seed"])
@pytest.mark.parametrize("key", ["known_entrances_not_concurrent", "occupancy_known_clear",
    "funds_ownership_confirmed", "old_loss_latched", "other_hard_stop"])
@pytest.mark.parametrize("variant", ["null", "unknown", "conflict"])
def test_n25_safety_types_all_cold_slots(native_main, monkeypatch, stage, key, variant):
    test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch,
        f"cold:{stage}:bool/{key}/{variant}", "current")


def intent():
    return {"controlled_run": {"budget_usdt": "66.872000000000000002", "operations_mode": "supervised",
            "duration_seconds": 21600, "loss_policy": "startup_equity_percent_v1", "max_loss_bps": 2000},
            "strategies": {"btc_arb": {"order_usd": 1}, "limits": {
                "max_order_usd": 1, "max_market_usd": 1, "max_total_usd": 10}}}


def n25_safety(now):
    """Synthetic finite operator input; never a machine qualification."""
    return {"schema_version":"btc5m-restart-safety-facts/3", "takeover_ref":"n25",
        "old_run_id":equity.OLD_RUN, "old_risk_window_id":"old-window", "old_authorization_ref":"old-auth",
        "old_candidate_digest":"a" * 64, "old_activation_sha256":"b" * 64,
        "account_identity":{"venue":"PREDICT_FUN", "chain_id":56, "account_mode":"predict-account",
            "trading_address":"0x" + "1" * 40, "signer_address":"0x" + "2" * 40},
        "deployment_id":"dep-1", "asset":{"collateral_symbol":"USDT", "collateral_decimals":18, "chain_id":56},
        "declared_orders":["0x" + "3" * 64],
        "not_before":(now - dt.timedelta(minutes=1)).isoformat(),
        "expires_at":(now + dt.timedelta(minutes=5)).isoformat(),
        "known_entrances_not_concurrent":True, "occupancy_known_clear":True,
        "funds_ownership_confirmed":True, "old_loss_latched":False, "other_hard_stop":False,
        "source_evidence_sha256":[{"path":"responsibility.json", "sha256":"c" * 64}],
        "operator_confirmation":{"subject":"operator-1", "confirmed_at":now.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "scope":"CURRENT_FUNDS_KNOWN_ENTRANCES_TERMINAL_OBLIGATIONS"}}


def n25_final(now, safety=None):
    """Materialize the existing finite Current fixture with the real producer."""
    safety = n25_safety(now) if safety is None else safety
    equity.validate_safety(safety, now)
    binding = {"run_id":"new-run", "risk_window_id":"new-window", "authorization_ref":"new-auth",
        "attempt_id":"new-run", "candidate_identity":{"binary_sha256":"d" * 64}}
    frame = equity.bind_observation(intent(), safety, binding, equity.canonical(intent()) + b"\n", now).frame
    assert json.loads(frame)["kind"] == "btc5m-startup-observation/2"
    facts = {"schema_version":"btc5m-current-takeover-facts/1", "binding":binding,
        "old_target":{key:safety[key] for key in equity.OLD_KEYS}, "safety_facts_sha256":equity._sha(safety),
        "account_facts":{"collateral_atoms":"87644512986227323800", "gas_atoms":"4984148700000000",
            "positions":[], "positions_explained":True, "settled_zero":[], "retired_history_claims":[], "open_orders":[]}}
    preparation = {"phase":"OBSERVATION", "approval_cash_checked":False,
        "intent_sha256":json.loads(frame)["intent_sha256"], "context_sha256":__import__("hashlib").sha256(frame).hexdigest(),
        "safety_facts_sha256":equity._sha(safety), "current_takeover_facts":facts, "current_takeover_facts_sha256":equity._sha(facts)}
    assert equity.verify_preparation(preparation, "OBSERVATION", frame=frame) == facts
    final = equity.materialize_final(intent(), safety, binding, int(facts["account_facts"]["collateral_atoms"]), preparation, "e" * 64, now)
    assert final[equity.APPROVAL]["schema_version"] == "btc5m-manual-restart/3"
    equity.validate_final(final, now)
    return final


def test_n25_current_takeover_schema():
    now = dt.datetime.now(dt.timezone.utc)
    final = n25_final(now)
    safety = final[equity.APPROVAL]["current_takeover_evidence"]
    for key, value in [("startup_settlement_evidence", {}), ("unknown", True)]:
        broken = copy.deepcopy(safety)
        broken[key] = value
        with pytest.raises(ValueError):
            equity.validate_safety(broken, now)
    for key, value in [("subject", ""), ("scope", "PAID"), ("confirmed_at", "2099-01-01T00:00:00.000Z")]:
        broken = copy.deepcopy(safety)
        broken["operator_confirmation"][key] = value
        with pytest.raises(ValueError):
            equity.validate_safety(broken, now)
    for key in safety:
        broken = copy.deepcopy(safety)
        del broken[key]
        with pytest.raises(ValueError):
            equity.validate_safety(broken, now)


def st25_args(data):
    """Use the original controller parser, including its duration action."""
    approval = data[equity.APPROVAL]
    argv = ["--mode", control.MODE_SIGNED_FUTURE_LIVE, "--config", "/synthetic/public.json",
            "--run-id", approval["run_id"], "--risk-window-id", approval["risk_window_id"],
            "--authorization-ref", approval["authorization_ref"], "--operations-mode",
            approval["operations_mode"], "--deadline-at", approval["deadline_at"]]
    for order in approval["declared_orders"]:
        argv += ["--predict-reconciled-order", order]
    return argv


@pytest.mark.parametrize("edge", ["T", "N", "before-E", "E", "before-D", "D", "future-T", "future-confirmed"])
def test_st25_current_time_edges(edge):
    start = dt.datetime(2026, 12, 7, tzinfo=dt.timezone.utc)
    data = n25_final(start)
    approval = data[equity.APPROVAL]
    now = start
    if edge == "N":
        approval["not_before"] = start.isoformat()
        approval["current_takeover_evidence"]["not_before"] = start.isoformat()
    if edge in ("before-E", "E"):
        now = start + dt.timedelta(seconds=300, milliseconds=-1 if edge == "before-E" else 0)
    if edge in ("before-D", "D"):
        for outer in (approval, approval["current_takeover_evidence"]):
            outer["expires_at"] = (start + dt.timedelta(days=2)).isoformat()
        now = start + dt.timedelta(seconds=21600, milliseconds=-1 if edge == "before-D" else 0)
    if edge == "future-T":
        now = start - dt.timedelta(milliseconds=1)
        approval["current_takeover_evidence"]["operator_confirmation"]["confirmed_at"] = now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    if edge == "future-confirmed":
        approval["current_takeover_evidence"]["operator_confirmation"]["confirmed_at"] = (now + dt.timedelta(milliseconds=1)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    args = control.build_parser().parse_args(st25_args(data))
    kwargs: dict[str, Any] = dict(entry_utc=now, entry_boot=100000.0, identity={"binary_sha256":"d" * 64})
    before = copy.deepcopy((args, data, kwargs))
    if edge in ("E", "D", "future-T", "future-confirmed"):
        with pytest.raises(control.Refused) as refused:
            control.validate_live_start(args, data, **kwargs)
        expected = ({"code":"PUBLIC_CONFIG", "step":"config", "reason":"CONTROLLED_RUN"}
                    if edge == "future-confirmed" else
                    {"code":"RESTART_APPROVAL_DRIFT", "step":"config", "reason":"LIVE_CONTEXT"})
        assert refused.value.result == expected
    else:
        deadline, frozen, effective, boot = control.validate_live_start(args, data, **kwargs)
        assert deadline == start + dt.timedelta(hours=6) and effective == start
        assert frozen is not None and frozen["duration"] == 21600 and boot == 100000 - (now - start).total_seconds()
    assert vars(args) == vars(before[0]) and data == before[1] and kwargs == before[2]


@pytest.mark.parametrize("fault,code,reason", [
    ("duration", "CONTROLLED_MODE", "LIVE_CONTEXT"), ("mode", "CONTROLLED_MODE", "LIVE_CONTEXT"),
    ("run", "RESTART_APPROVAL_DRIFT", "LIVE_CONTEXT"), ("window", "RESTART_APPROVAL_DRIFT", "LIVE_CONTEXT"),
    ("authorization", "RESTART_APPROVAL_DRIFT", "LIVE_CONTEXT"), ("deadline", "RESTART_APPROVAL_DRIFT", "LIVE_CONTEXT"),
    ("order", "RESTART_APPROVAL_DRIFT", "LIVE_CONTEXT"), ("order-reversed", "RESTART_APPROVAL_DRIFT", "LIVE_CONTEXT"),
    ("identity", "RESTART_APPROVAL_DRIFT", "LIVE_CONTEXT"),
    ("syntax", "CONTROLLED_MODE", "BAD_ARGUMENTS"), ("config", "PUBLIC_CONFIG", "CONTROLLED_RUN"),
    ("loss", "PUBLIC_CONFIG", "CONTROLLED_RUN"), ("d", "PUBLIC_CONFIG", "CONTROLLED_RUN")])
def test_st25_binding_and_error_precedence(fault, code, reason):
    start = dt.datetime(2026, 12, 7, tzinfo=dt.timezone.utc)
    data = n25_final(start)
    argv = st25_args(data)
    identity = {"binary_sha256":"d" * 64}
    if fault == "order-reversed":
        for outer in (data[equity.APPROVAL], data[equity.APPROVAL]["current_takeover_evidence"]):
            outer["declared_orders"] = ["0x" + "3" * 64, "0x" + "4" * 64]
        equity.validate_final(data)
        argv = st25_args(data)
        positions = [index + 1 for index, value in enumerate(argv) if value == "--predict-reconciled-order"]
        argv[positions[0]], argv[positions[1]] = argv[positions[1]], argv[positions[0]]
    elif fault == "duration":
        argv += ["--duration-hours", "6"]
    elif fault in ("mode", "run", "window", "authorization", "deadline", "order", "syntax"):
        option, value = {"mode":("--operations-mode", "unattended"), "run":("--run-id", "different"),
            "window":("--risk-window-id", "different"), "authorization":("--authorization-ref", "different"),
            "deadline":("--deadline-at", (start + dt.timedelta(hours=6, milliseconds=1)).isoformat(timespec="milliseconds").replace("+00:00", "Z")),
            "order":("--predict-reconciled-order", "0x" + "4" * 64), "syntax":("--predict-reconciled-order", "bad")}[fault]
        argv[argv.index(option) + 1] = value
    elif fault == "identity":
        identity["binary_sha256"] = "e" * 64
    elif fault == "config":
        data[equity.APPROVAL]["public_config_sha256"] = "f" * 64
    elif fault == "loss":
        data["strategies"]["limits"]["max_loss_usd"] = 1
    elif fault == "d":
        data["controlled_run"]["duration_seconds"] -= 1
    args = control.build_parser().parse_args(argv)
    assert args.duration_supplied == (fault == "duration")
    with pytest.raises(control.Refused) as refused:
        control.validate_live_start(args, data, entry_utc=start + dt.timedelta(seconds=150),
                                    entry_boot=1000.0, identity=identity)
    assert refused.value.result == {"code":code, "step":"config" if code in ("PUBLIC_CONFIG", "RESTART_APPROVAL_DRIFT") else "args", "reason":reason}


@pytest.mark.parametrize("fault", ["intent", "half", "unknown", "mixed"])
def test_st25_strict_phase_never_downgrades(fault):
    start = dt.datetime(2026, 12, 7, tzinfo=dt.timezone.utc)
    data = n25_final(start)
    args = control.build_parser().parse_args(st25_args(data))
    if fault == "intent":
        data = intent()
    elif fault == "half":
        del data[equity.APPROVAL]["cash_atoms"]
    elif fault == "unknown":
        data[equity.APPROVAL]["schema_version"] = "btc5m-manual-restart/unknown"
    else:
        data[equity.APPROVAL]["startup_settlement_evidence"] = {}
    with pytest.raises(control.Refused) as refused:
        control.validate_live_start(args, data, entry_utc=start + dt.timedelta(seconds=150),
                                    entry_boot=1000.0, identity={"binary_sha256":"d" * 64})
    assert refused.value.result["code"] == ("RESTART_APPROVAL_REQUIRED" if fault == "intent" else "PUBLIC_CONFIG")


@pytest.mark.parametrize("boot", [float("nan"), float("inf"), -float("inf"), 149.999])
def test_st25_corrected_boot_rejects_invalid_sample(boot):
    start = dt.datetime(2026, 12, 7, tzinfo=dt.timezone.utc)
    data = n25_final(start)
    args = control.build_parser().parse_args(st25_args(data))
    with pytest.raises(control.Refused) as refused:
        control.validate_live_start(args, data, entry_utc=start + dt.timedelta(seconds=150),
                                    entry_boot=boot, identity={"binary_sha256":"d" * 64})
    assert refused.value.result["code"] == "RESTART_APPROVAL_DRIFT"


def test_r25_raw_shapes_and_integer_tokens():
    data = intent()
    assert equity.classify_public_run(data) == "INTENT"
    assert equity.parse_intent(data)["budget"] == 66872000000000000002
    for rate in [0, 10001, -1, True, 2000.0, "2000", None]:
        broken = copy.deepcopy(data)
        broken["controlled_run"]["max_loss_bps"] = rate
        with pytest.raises(ValueError):
            equity.parse_intent(broken)
    for key in ["loss_policy", "max_loss_bps", "operations_mode", "duration_seconds", "budget_usdt"]:
        broken = copy.deepcopy(data)
        del broken["controlled_run"][key]
        with pytest.raises(ValueError):
            equity.parse_intent(broken)
    for token in ["2000.0", "2e3", "true", '"2000"']:
        broken = json.loads(json.dumps(data).replace('"max_loss_bps": 2000', f'"max_loss_bps": {token}'))
        with pytest.raises(ValueError):
            equity.parse_intent(broken)
    for rate in [1, 10000]:
        good = copy.deepcopy(data)
        good["controlled_run"]["max_loss_bps"] = rate
        assert equity.parse_intent(good)["bps"] == rate


def test_r25_checked_floor_and_final_mirror():
    assert equity.derive_loss_atoms(87644512986227323800, 2000) == 17528902000000000000
    assert equity.derive_loss_atoms(100 * 10**18, 10000) == 100 * 10**18
    for cash, rate in [(1, 1), (0, 2000), (2**256 - 1, 10000), (10**30, 10000)]:
        with pytest.raises(ValueError):
            equity.derive_loss_atoms(cash, rate)


def test_r25_mode_duration_and_frozen_deadline():
    for mode, maximum in [("supervised", 21600), ("unattended", 86400)]:
        data = intent()
        data["controlled_run"].update(operations_mode=mode, duration_seconds=maximum)
        assert equity.parse_intent(data)["duration"] == maximum
        for duration in [0, maximum + 1, True, 1.0, "1"]:
            data["controlled_run"]["duration_seconds"] = duration
            with pytest.raises(ValueError):
                equity.parse_intent(data)


def test_r25_legacy_original_producer_supervisor_reader():
    """Legacy producer remains readable without R25 objects or historical rewrites."""
    import os
    import subprocess
    from test_btc5m_control import ControlledLiveSupervisorTests
    import btc5m_live_events as live
    binary = os.environ["R25_NATIVE_TEST_BINARY"]
    selector = "bot::runtime::live_control::candidate_tests::live_shutdown_after_pending_post_cancellation_keeps_unknown_risk_and_one_hash"
    result = subprocess.run([binary, "--exact", selector, "--nocapture"], capture_output=True, timeout=60)
    assert result.returncode == 0 and b"1 passed; 0 failed" in result.stdout
    frames = [line + b"\n" for line in result.stdout.splitlines() if line.startswith(live.EVENT_PREFIX)]
    consumer = ControlledLiveSupervisorTests(methodName="runTest")
    consumer.setUp()
    try:
        facts, terminal, read, store = consumer.consume(frames)
        assert facts["launcher_exit"] == 0 and terminal is not None
        assert read["events"] == [live.validate_live_event(frame) for frame in frames]
        before = {path.name:path.read_bytes() for path in store.directory.iterdir() if path.is_file()}
        live.read_live_run(store.directory)
        assert before == {path.name:path.read_bytes() for path in store.directory.iterdir() if path.is_file()}
        assert equity.APPROVAL not in json.loads((store.directory / "public-config.json").read_bytes())
    finally:
        consumer.doCleanups()


def test_r25_actual_public_identity_and_ordinary_binaries():
    """Read real Git/source/ordinary release identities; no identity stub or credentials."""
    import hashlib
    import os
    import subprocess
    binary = Path(os.environ["R25_LIVE_BINARY"])
    reconcile = Path(os.environ["R25_RECONCILE_BINARY"])
    assert control.LIVE_BINARY == binary
    assert control.LIVE_BINARY_SHA256 == hashlib.sha256(binary.read_bytes()).hexdigest()
    assert control.local_signer.RECONCILE_BINARY == reconcile
    assert control.local_signer.RECONCILE_SHA256 == hashlib.sha256(reconcile.read_bytes()).hexdigest()
    identity = control.public_identity({}, live=True)
    # R27 offline candidate; historical ST25/RR26 evidence retains its old HEADs.
    assert identity["main_head"] == "15a8a52c85f51768779e6bc94e3890bd5f07a9e7"
    assert identity["bot_head"] == "22035d86e70e5c74e29509cbe34a39fc884d67f3"
    for leaf in ["tools/predictfun/btc5m_control.py", "tools/predictfun/btc5m_launch.py",
                 "tools/predictfun/tests/test_btc5m_launch.py",
                 "tools/predictfun/tests/test_btc5m_parameterization.py",
                 "tools/predictfun/btc5m_startup_equity.py", "src/config/startup_observation.rs",
                 "src/service/predict_fun/account/runtime_claims/startup_settlement.rs"]:
        assert identity["files"][leaf] == hashlib.sha256((control.BOT / leaf).read_bytes()).hexdigest()
    candidate_paths = ["tools/predictfun/btc5m_control.py", "tools/predictfun/btc5m_launch.py",
                       "tools/predictfun/tests/test_btc5m_startup_equity.py",
                       "tools/predictfun/tests/test_btc5m_launch.py", "tools/predictfun/tests/test_btc5m_parameterization.py"]
    candidate = {leaf:hashlib.sha256((control.BOT / leaf).read_bytes()).hexdigest() for leaf in candidate_paths}
    assert candidate_paths[2] not in identity["files"]
    print("ST25_PUBLIC_CANDIDATE=" + json.dumps({"identity":identity, "five_paths":candidate,
        "selectors":{"LIVE_BINARY":str(control.LIVE_BINARY), "LIVE_BINARY_SHA256":control.LIVE_BINARY_SHA256,
            "RECONCILE_BINARY":str(control.local_signer.RECONCILE_BINARY), "RECONCILE_SHA256":control.local_signer.RECONCILE_SHA256}}, sort_keys=True))
    for executable in [binary, reconcile]:
        result = subprocess.run([str(executable), "--help"], capture_output=True, timeout=15,
                                env={"PATH":"/usr/bin:/bin", "HOME":os.environ["HOME"]})
        assert result.returncode == 0, result.stderr
        assert b"Usage" in result.stdout or b"usage" in result.stdout


def test_st25_rr26_dynamic_current_predecessor_and_strict_scope():
    """Only complete Current /3 moves past the fixed legacy predecessor."""
    now = dt.datetime.now(dt.timezone.utc)
    safety = n25_safety(now)
    safety["old_run_id"] = "rr26-predecessor-b"
    final = n25_final(now, safety)
    approval = final[equity.APPROVAL]
    assert approval["old_run_id"] == safety["old_run_id"]
    for key in equity.OLD_KEYS:
        broken = copy.deepcopy(final)
        broken[equity.APPROVAL]["current_takeover_evidence"][key] = (
            "c" * 64 if key.endswith(("digest", "sha256")) else "rr26-ancestor-a")
        with pytest.raises(ValueError):
            equity.validate_final(broken, now)
    strict = copy.deepcopy(safety)
    strict["schema_version"] = "btc5m-restart-safety-facts/2"
    strict.pop("operator_confirmation")
    strict["startup_settlement_evidence"] = {}
    with pytest.raises(ValueError):
        equity.validate_safety(strict, now)


def rr26_native_fault(env, stage, fault):
    """Run a fresh Current bridge through real preparation and the rejected slot."""
    from test_btc5m_reusable_restart import NativeBridge, bootstrap_normal
    bridge = NativeBridge()
    env.bridges.append(bridge)
    bridge.fault = (stage, fault)
    run = 'rr26-fault-' + stage + '-' + __import__('uuid').uuid4().hex[:12]
    original = {name:(env.root / 'rr26-next-c' / name).read_bytes() for name in ('ended.json', 'events.jsonl')}
    python_binding = stage == 'observe' and fault in ('deployment', 'old-candidate', 'old-activation')
    reason = 'RESTART_APPROVAL_DRIFT' if python_binding else 'NATIVE_REFUSED:'
    with pytest.raises(ValueError, match=reason):
        bootstrap_normal(env.root, env.root / (run + '-activation.json'), bridge,
                         control.public_identity({}, live=True), run=run)
    expected = ['observe'] if python_binding else {'observe':[], 'verify':['observe'], 'seed':['observe', 'verify']}[stage]
    assert [row['reusable_slot']['operation'] for row in bridge.receipts] == expected
    if python_binding:
        bridge.close()
    else:
        assert bridge.refusal and bridge.process.wait(timeout=30) == 0
    assert python_binding or not (env.root / 'launch-attempts' / run /
                {'observe':'reconciliation-pass-1.json', 'verify':'reconciliation-pass-2.json',
                 'seed':'seed-receipt.json'}[stage]).exists()
    assert all((env.root / 'rr26-next-c' / name).read_bytes() == value for name, value in original.items())
    print('RR26_NATIVE_REFUSED=' + json.dumps({'stage':stage, 'fault':fault,
        'reason':reason if python_binding else bridge.refusal,
        'completed_slots':expected, 'native_exit':bridge.process.returncode}))


def rr26_calendar_auto(env, monkeypatch, variant):
    """Real Current consumers; cross-day handoff beyond E refuses without retargeting."""
    import shutil
    from types import SimpleNamespace
    import btc5m_launch as launch
    import btc5m_live_guard as guard
    from test_btc5m_reusable_restart import run_successor, recovery
    real = dt.datetime
    now = real.now(dt.timezone.utc)
    prior = real.combine(now.date() - dt.timedelta(days=1), dt.time(15, 59, 59), dt.timezone.utc)
    clock: dict[str, Any] = {'at':prior}
    old_activation = guard.ACTIVATION_PATH.read_bytes()
    class Clock(real):
        @classmethod
        def now(cls, tz=None):
            return (clock['at'] or real.now(dt.timezone.utc)).astimezone(tz)
    calendar = SimpleNamespace(datetime=Clock, timezone=dt.timezone, timedelta=dt.timedelta)
    def configure(args):
        _, input_root, _ = recovery.live_paths(launch.ROOT, prior, args.run_id, None)
        shutil.copytree(env.root / args.takeover_ref, input_root / args.takeover_ref)
        args.evidence_root = str(input_root) if variant == 'explicit-wrong-day' else None
        monkeypatch.setattr(launch, 'dt', calendar)
        original_account = launch.account_identity
        def account():
            clock['at'] = None
            return original_account()
        monkeypatch.setattr(launch, 'account_identity', account)
        if variant == 'handoff-cross-expired':
            dispatch = control.run
            def handoff(*values, **kwargs):
                clock['at'] = now.replace(hour=16, minute=0, second=1)
                monkeypatch.setattr(control, 'datetime', calendar)
                return dispatch(*values, **kwargs)
            monkeypatch.setattr(control, 'run', handoff)
    env.before_main = configure
    name = 'rr26-calendar-' + variant
    try:
        if variant != 'entry-cross':
            with pytest.raises((launch.Refused, control.Refused)) as refused:
                run_successor(env, monkeypatch, name, 0)
            assert refused.value.reason == ('LIVE_CONTEXT_PATH' if variant == 'explicit-wrong-day' else 'LIVE_CONTEXT')
            assert len(env.bridges[-1].receipts) == (1 if variant == 'explicit-wrong-day' else 2)
            if variant == 'handoff-cross-expired':
                assert refused.value.code == 'RESTART_APPROVAL_DRIFT' and not (env.root / name).exists()
                attempt = env.root / 'launch-attempts' / name
                final = json.loads((attempt / 'public-config.json').read_bytes())[equity.APPROVAL]
                argv = json.loads((attempt / 'launch-dispatch.json').read_bytes())['controller_argv']
                assert argv[argv.index('--config') + 1] == str(attempt / 'public-config.json')
                assert recovery.live_paths(launch.ROOT, equity._time(final['started_at']), name, None)[1] == env.root
        else:
            result, bridge, args = run_successor(env, monkeypatch, name, 0)
            assert result['facts']['launcher_exit'] == 0 and len(bridge.receipts) == 3
            final = json.loads(Path(args.config).read_bytes())[equity.APPROVAL]
            _, root, _ = recovery.live_paths(launch.ROOT, equity._time(final['started_at']), name, None)
            assert Path(args.config).parent == root / 'launch-attempts' / name
            assert json.loads((root / name / 'started.json').read_bytes())['started_at'] == final['started_at']
        if variant == 'explicit-wrong-day':
            assert guard.ACTIVATION_PATH.read_bytes() == old_activation and not env.calls
    finally:
        env.before_main = lambda args: None


def r27_archived_source():
    """Read public originals only; this helper establishes no Current qualification."""
    import btc5m_live_events as live
    root = Path(__file__).resolve().parents[3].parents[4]
    evidence = root / 'data/reports/2026-12-08-btc5m-controlled-paper/evidence'
    directory = evidence / 'btc5m-live-20261208-232827'
    paths = [directory / name for name in ('started.json', 'public-config.json', 'events.jsonl')]
    paths.append(evidence / '232827-root-cause-reviewed-source-pins.json')
    raw = [path.read_bytes() for path in paths]
    return paths, raw, live.strict_json(raw[0]), live.strict_json(raw[1]), [live.strict_json(line) for line in raw[2].splitlines()], live.strict_json(raw[3])


@pytest.mark.parametrize('fault', [None, 'extra-declaration', 'missing-incident', 'old-candidate-lf', 'normal-ended'])
def test_rr27_classifier_component_original_archive(tmp_path, monkeypatch, fault):
    """Component only: seven immutable archives and explicit synthetic operator inputs."""
    import hashlib
    import btc5m_launch as launch
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    paths, _, started, config, events, pins = r27_archived_source()
    archive = paths[0].parent
    reports = tmp_path / 'data/reports'
    directory = reports / '2026-12-08-btc5m-controlled-paper/evidence' / started['run_id']
    directory.mkdir(parents=True)
    for name in ('started.json', 'public-config.json', 'live-context.json', 'ended.json', 'events.jsonl', 'stop-output.json'):
        (directory / name).write_bytes((archive / name).read_bytes())
    (directory.parent / paths[-1].name).write_bytes(paths[-1].read_bytes())
    context = live.strict_json((directory / 'live-context.json').read_bytes())
    now = dt.datetime.now(dt.timezone.utc)
    safety = {
        'schema_version':'btc5m-restart-safety-facts/3', 'takeover_ref':'rr27-component-safety',
        'account_identity':context['account_identity'], 'deployment_id':'r27-fixture-dep',
        'asset':{'chain_id':56, 'collateral_symbol':'USDT', 'collateral_decimals':18},
        'declared_orders':equity.recovery_declaration(config, events),
        'not_before':(now - dt.timedelta(minutes=1)).isoformat(),
        'expires_at':(now + dt.timedelta(minutes=5)).isoformat(),
        'known_entrances_not_concurrent':True, 'occupancy_known_clear':True,
        'funds_ownership_confirmed':True, 'old_loss_latched':False, 'other_hard_stop':False,
        'operator_confirmation':{'subject':'rr27-fixture-operator', 'confirmed_at':now.isoformat(timespec='milliseconds').replace('+00:00','Z'), 'scope':equity.CONFIRMATION_SCOPE},
    }
    for key in ('run_id', 'risk_window_id', 'authorization_ref', 'candidate_digest'):
        safety['old_' + key] = context[key]
    activation = {
        'schema_version':'btc5m-live-activation/1', 'takeover_ref':'rr27-l1-predecessor',
        **{key:context[key] for key in ('authorization_ref', 'risk_window_id', 'operations_mode', 'account_identity', 'deadline_at', 'candidate_digest', 'gas_policy')},
        'not_before':context['started_at'],
        'storage_binding':{'deployment_id':'r27-fixture-dep', 'database':'tradingagents', 'collection':'07_trading_btc5m_live_guard', 'credential_env':guard.CREDENTIAL_ENV,
            'endpoint_id':{'scheme':'mongodb', 'hosts':['127.0.0.1:27017'], 'replica_set':None, 'tls':False}},
    }
    guard.validate_activation(activation, context, live.timestamp(started['started_at']))
    old_bytes = live.canonical(activation) + b'\n'
    source_root = reports / 'component/evidence/rr27-component-safety'
    source_root.mkdir(parents=True)
    (source_root / 'old-activation.json').write_bytes(old_bytes)
    safety['old_activation_sha256'] = hashlib.sha256(old_bytes).hexdigest()
    safety['source_evidence_sha256'] = [{'path':'old-activation.json', 'sha256':safety['old_activation_sha256']}]
    equity.validate_safety(safety, now)
    existing = {'_id':guard.scope_id(context['account_identity']), 'schema_version':guard.GUARD_SCHEMA,
        'scope':{**context['account_identity'], 'host':'rr27-fixture'}, 'state':'ARMED', 'armed_at':started['started_at'],
        **{key:started[key] for key in ('run_id', 'risk_window_id', 'authorization_ref')}, 'candidate_digest':context['candidate_digest']}
    candidate = {'main_head':'a'*40, 'bot_head':'b'*40, 'binary_sha256':'c'*64, 'files':{'src/main.rs':'d'*64}}
    binding = {'run_id':'rr27-component-next', 'risk_window_id':'rr27-component-window', 'authorization_ref':'rr27-component-auth', 'attempt_id':'rr27-component-next', 'candidate_identity':{'binary_sha256':candidate['binary_sha256']}}
    request = {'binding':binding, 'candidate_identity':candidate, 'source_root':source_root}
    monkeypatch.setattr(launch, 'ROOT', tmp_path)
    originals = {path:path.read_bytes() for path in directory.iterdir()}
    if fault == 'extra-declaration':
        safety['declared_orders'].append('0x' + 'f'*64)
    elif fault == 'missing-incident':
        safety['declared_orders'].pop()
    elif fault == 'old-candidate-lf':
        existing['candidate_digest'] = safety['old_candidate_digest'] = equity._sha({'candidate_identity':started['candidate_identity'], 'public_config_identity':started['public_config_identity']})
    elif fault == 'normal-ended':
        ended = live.strict_json((directory / 'ended.json').read_bytes())
        ended['exit_facts']['stop_reason'] = 'PROCESS_FAILED'
        (directory / 'ended.json').write_bytes(live.canonical(ended) + b'\n')
        snapshots, recovery_input = launch._read_predecessor_protection(existing, old_bytes, safety, now, recovery=request)
        assert recovery_input is None and len(snapshots) == 5
        return
    if fault is not None:
        with pytest.raises(launch.Refused):
            launch._read_predecessor_protection(existing, old_bytes, safety, now, recovery=request)
        return
    snapshots, recovery_input = launch._read_predecessor_protection(existing, old_bytes, safety, now, recovery=request)
    assert recovery_input['accepted_seq'] == len(events) == 87
    assert len(recovery_input['unresolved']) == 1
    assert recovery_input['unresolved'][0]['signed_hash'] == safety['declared_orders'][-1]
    assert recovery_input['candidate_identity'] == candidate != started['candidate_identity']
    assert len(recovery_input['sources']) == 8 and len(snapshots) == 8
    assert {path:path.read_bytes() for path in directory.iterdir()} == originals
    frame = equity.bind_observation(intent(), safety, binding, equity.canonical(intent()) + b'\n', now,
                                   recovery_input=recovery_input)
    decoded = live.strict_json(frame.frame)
    assert decoded['kind'] == 'btc5m-startup-observation/3' and decoded['recovery_input'] == recovery_input


def test_rr27_old_identity_and_complete_declaration_pure():
    import btc5m_live_events as live
    paths, raw, started, config, events, pins = r27_archived_source()
    assert live.candidate_digest(started) == 'c3d5f7c8263c93c96e56dba7806954280baf772dab2acebb38531de99c9f1d48'
    assert equity._sha({'candidate_identity':started['candidate_identity'], 'public_config_identity':started['public_config_identity']}) != live.candidate_digest(started)
    recorded = equity.recognize_old_producer(started, pins)
    assert set(recorded) == set(equity.OLD_PRODUCER_FILES) | set(equity.OLD_WRAPPER_FILES) | equity.OLD_TEST_INDEX
    independent = copy.deepcopy(pins)
    for row in independent['files']:
        row['run_pinned'] = row['sha_match'] = False
    independent['old_validator_run_pinned'] = False
    assert equity.recognize_old_producer(started, independent) == recorded
    declared = equity.recovery_declaration(config, events)
    history = config[equity.APPROVAL]['declared_orders']
    assert declared[:len(history)] == history
    assert len(declared) == len(set(hash_.lower() for hash_ in declared))
    assert declared[-1] == '0x45c5c72b98369eed7e392d60a99ff5685b04eab5d13c825038cb187d3bf20ddf'
    assert all(path.read_bytes() == original for path, original in zip(paths, raw))


@pytest.mark.parametrize('fault', ['main', 'bot', 'binary', 'semantic', 'wrapper', 'test-index', 'missing-pin', 'duplicate-pin', 'unknown-pin'])
def test_rr27_old_producer_pure_rejects_unrecognized(fault):
    _, _, started, _, _, pins = r27_archived_source()
    identity = started['candidate_identity']
    if fault in ('main', 'bot'):
        identity[fault + '_head'] = '0' * 40
    elif fault == 'binary':
        identity['binary_sha256'] = '0' * 64
    elif fault in ('semantic', 'wrapper', 'test-index'):
        choices = {'semantic':equity.OLD_PRODUCER_FILES, 'wrapper':equity.OLD_WRAPPER_FILES, 'test-index':dict.fromkeys(sorted(equity.OLD_TEST_INDEX))}
        identity['files'].pop(next(iter(choices[fault])))
    elif fault == 'missing-pin':
        pins['files'].pop()
    elif fault == 'duplicate-pin':
        pins['files'].append(copy.deepcopy(pins['files'][0]))
    else:
        pins['files'][0]['path'] = 'unknown/source.rs'
    with pytest.raises(ValueError, match='UNRECOGNIZED_OLD_PRODUCER'):
        equity.recognize_old_producer(started, pins)


@pytest.mark.parametrize('fault', ['duplicate-history', 'invalid-history', 'hash-two-attempts', 'hash-case-alias'])
def test_rr27_complete_declaration_pure_rejects_ambiguous_hash(fault):
    _, _, _, config, events, _ = r27_archived_source()
    history = config[equity.APPROVAL]['declared_orders']
    if fault == 'duplicate-history':
        history.append(history[0])
    elif fault == 'invalid-history':
        history[0] = 'not-a-hash'
    else:
        repeated = copy.deepcopy(next(event for event in events if event['event_kind'] == 'order' and event['payload']['signed_hash']))
        if fault == 'hash-two-attempts':
            repeated['payload']['attempt_id'] = str(int(repeated['payload']['attempt_id']) + 1)
        else:
            repeated['payload']['signed_hash'] = '0x' + repeated['payload']['signed_hash'][2:].upper()
        events.append(repeated)
    with pytest.raises(ValueError, match='DECLARED_ORDERS_MISMATCH'):
        equity.recovery_declaration(config, events)

