"""R25 public parsing and original-entry regressions. Offline only."""
import copy
import datetime as dt
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import btc5m_startup_equity as equity
import btc5m_control as control
ORIGINAL_SUPERVISE = control.supervise
ORIGINAL_PUBLIC_IDENTITY = control.public_identity
from test_btc5m_launch import native_main  # Original fake lock/storage/secret boundary.


@pytest.mark.parametrize("route", ["helper", "direct", "current", "current-runtime", "current-mixed"])
@pytest.mark.parametrize("failure", [None, "read1", "materialize", "read2", "facts2", "source",
    "safety2", "source2", "outer_source2", "identity1", "identity2"])
def test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, failure, route):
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
    binary = Path(os.environ["R25_NATIVE_TEST_BINARY"])
    assert binary.is_file(), "required native probe missing, never skip"
    current = route.startswith("current")
    probe_name = ("current_takeover::n25_entry_native_probe" if current else
                  {"direct":"d25_entry_native_probe", "helper":"r25_entry_native_probe"}[route])
    selector = "bot::runtime::live_control::startup_history::startup_equity::" + probe_name
    process = subprocess.Popen([str(binary), "--ignored", "--exact", selector, "--nocapture"],
        env={**os.environ, "N25_RUNTIME_CASE": route},
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
    assert process.stdin is not None and process.stdout is not None
    env.cleanup(lambda: process.kill() if process.poll() is None else None)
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
    if failure in ("identity1", "identity2"):
        # Real public_identity on an isolated finite source/Git copy, never mutate
        # the candidate under test or replace the computed identity with a stub.
        import shutil
        monkeypatch.setattr(control, "LIVE_BINARY", binary)
        monkeypatch.setattr(control, "LIVE_BINARY_SHA256", hashlib.sha256(binary.read_bytes()).hexdigest())
        real_identity = ORIGINAL_PUBLIC_IDENTITY({}, live=True)
        identity_root = env.config.parent / "identity-root"
        identity_bot = identity_root / control.BOT.relative_to(control.BOT.parents[4])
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
            probe("observe" if frame is not None else "verify", config, output, frame.decode() if frame is not None else None)
            if failure == "facts2" and len(native_calls) == 2:
                corrupt = json.loads(output.read_bytes())
                corrupt["restart_preparation"]["current_takeover_facts_sha256" if current else "settlement_facts_sha256"] = "0" * 64
                output.write_bytes(live.canonical(corrupt) + b"\n")
            if failure == "source" and len(native_calls) == 1:
                (source / ("outer.json" if current else "payment.json")).write_bytes(b"changed source\n")
            if failure == f"identity{len(native_calls)}":
                (identity_bot / "src/main.rs").write_bytes(b"// isolated real source drift\n")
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

    def child(command, **kwargs):
        env.calls.append("child")
        env.children.append((command, kwargs))
        config = Path(command[command.index("--config") + 1])
        probe("seed", config, env.config.parent / "native-r25-seed.json")
        return SimpleNamespace(poll=lambda:0)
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
                "terminal_owner": ("AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH",) * 3,
                "inflight": ("RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED", "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED", "HISTORY_NOT_CLOSED"),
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


def test_n25_current_takeover_schema():
    now = dt.datetime.now(dt.timezone.utc)
    safety = n25_safety(now)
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
    assert identity["main_head"] == "27efd65151d76494d92c8e97d8fe1983804f39cf"
    assert identity["bot_head"] == "77bffbd073e12c6e0e399952e1a4112f786f43b0"
    for leaf in ["tools/predictfun/btc5m_startup_equity.py", "src/config/startup_observation.rs",
                 "src/service/predict_fun/account/runtime_claims/startup_settlement.rs"]:
        assert identity["files"][leaf] == hashlib.sha256((control.BOT / leaf).read_bytes()).hexdigest()
    for executable in [binary, reconcile]:
        result = subprocess.run([str(executable), "--help"], capture_output=True, timeout=15,
                                env={"PATH":"/usr/bin:/bin", "HOME":os.environ["HOME"]})
        assert result.returncode == 0, result.stderr
        assert b"Usage" in result.stdout or b"usage" in result.stdout

