"""Real4549 immutable audit; account observations and handoff are synthetic."""
import copy
import datetime as dt
import hashlib
import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_btc5m_launch import native_main
from test_btc5m_account_recovery import (
    account_recovery,
    qualification_args,
    test_refuses_without_handoff as refuse_fresh_case,
)
import btc5m_launch as launch
import btc5m_live_events as live
import btc5m_account_recovery as recovery
import btc5m_control as control

OLD_RUN = "btc5m-live-4549aad3a86c4bdb"


@pytest.mark.parametrize("account_recovery", [OLD_RUN], indirect=True)
def test_real_settled_inventory_stop_reaches_both_reads_and_one_handoff(account_recovery):
    env = account_recovery
    stopped = launch._stopped_window(env.old, env.account)
    assert stopped["kind"] == "ACCOUNT_READ"
    assert stopped["orders"] == env.orders
    assert launch.main(env.argv) == 0
    assert env.calls == ["read-1", "read-2", "activation", "delete", "controller"]
    proof = json.loads((env.root / "launch-attempts/btc5m-unattended-live-012/account-read-recovery.json").read_text())
    assert proof["old_stop_detail"] == "INVENTORY_MISMATCH"
    assert proof["prior_budget_atoms"] == "90652900000000000000"
    assert proof["gross_spend_atoms"] == "1958800000000000000"
    assert proof["next_budget_atoms"] == "88694100000000000000"
    assert proof["checkpoint_event_seq"] == 1037
    assert len(proof["economic_orders"]) == 2
    assert len(proof["zero_fill_orders"]) == 1
    assert proof["zero_fill_orders"][0]["signed_hash"] == env.orders[-2]
    assert len(proof["fresh_read_sha256"]) == 2
    assert all(path.read_bytes() == raw for path, raw in env.audit_bytes.items())
    assert json.loads((env.previous / "ended.json").read_text())["cash_complete"] is False


@pytest.mark.parametrize("account_recovery", [OLD_RUN], indirect=True)
def test_real_controller_receives_all_three_terminal_orders_once(account_recovery, monkeypatch):
    env = account_recovery
    monkeypatch.setattr(control, "run", env.original_controller)
    assert launch.main(env.argv) == 0
    assert env.calls == ["read-1", "read-2", "activation", "delete", "arm", "child"]
    assert len(env.children) == 1
    command = env.children[0][0]
    assert [command[index + 1] for index, option in enumerate(command)
            if option == "--predict-reconciled-order"] == env.orders
    assert all(path.read_bytes() == raw for path, raw in env.audit_bytes.items())


@pytest.mark.parametrize("account_recovery", [OLD_RUN], indirect=True)
@pytest.mark.parametrize("damage", ["first_exit", "second_exit", "incomplete", "cash_atom", "second_cash_atom",
    "missing_positions", "null_positions", "positions", "second_missing_positions", "open", "identity",
    "history_missing", "history_extra", "history_duplicate", "history_field", "zero_missing", "zero_duplicate",
    "seed_hash", "seed_budget", "native_positions", "noncanonical", "truncated", "forced",
    "incomplete_audit", "loss_threshold", "gas", "pagination", "guard_drift", "cas_failure"])
def test_new_branch_refuses_incomplete_fresh_or_history(account_recovery, monkeypatch, damage):
    refuse_fresh_case(account_recovery, monkeypatch, damage)


@pytest.mark.parametrize("account_recovery", [OLD_RUN], indirect=True)
@pytest.mark.parametrize("damage", ["unknown", "unclosed", "quantity", "fee", "generation", "hash", "venue",
                                   "missing_claim", "unpaid_claim", "tail_delta", "tail_order", "candidate",
                                   "loss", "identity", "files", "other_stop", "draw", "claim_on_zero"])
def test_new_branch_refuses_unproven_owners_or_tail(account_recovery, damage):
    args = qualification_args(account_recovery)
    checkpoint = args["checkpoint"]
    zero = checkpoint.attempts["2"]
    execution = zero["execution"]
    if damage == "unknown": zero["submission"] = "UNKNOWN"
    elif damage == "unclosed": execution["closure"] = "UNPROVEN"
    elif damage == "quantity": execution["gross_q_atoms"] = "1"
    elif damage == "fee": zero["applied"]["share_fee_atoms"] = 1
    elif damage == "generation": checkpoint.reconciled_generations["2"] += 1
    elif damage == "hash": execution["signed_hash"] = "0x" + "a" * 64
    elif damage == "venue": execution["venue_order_id"] = "other-order"
    elif damage == "missing_claim": checkpoint.claims.pop("3")
    elif damage == "unpaid_claim": checkpoint.claims["1"]["confirmed"] = False
    elif damage == "tail_delta":
        next(frame for frame in args["tail"] if frame["event_kind"] == "execution")["payload"]["delta"]["gross_q_atoms"] = "1"
    elif damage == "tail_order": args["tail"][0]["event_kind"] = "order"
    elif damage == "candidate": args["tail"][0]["payload"]["decision"]["candidate_id"] = "9000"
    elif damage == "loss": checkpoint.latched = True
    elif damage == "identity": args["started"]["candidate_identity"]["binary_sha256"] = "0" * 64
    elif damage == "files": args["started"]["candidate_identity"]["files"]["src/service/predict_fun/account.rs"] = "0" * 64
    elif damage == "other_stop": args["ended"]["incomplete_detail"] = "UNKNOWN"
    elif damage == "draw":
        shares, _, payout = checkpoint.claims["1"]["value"]
        checkpoint.claims["1"]["value"] = (shares, shares // 2, payout)
    else: checkpoint.claims["2"] = copy.deepcopy(checkpoint.claims["3"])
    with pytest.raises(live.LiveInvalid):
        recovery.qualify(**args)


R3_RUN = "btc5m-live-69c0493ebcb84f87"
R3_GAS = "2026-11-29-btc5m-r3-restricted-takeover/evidence/chain-audit-projection-69c0493.json"
R3_PAYOUT = "2026-11-28-btc5m-inventory-reconciliation/evidence/r22-bsc-payout-projection.json"


@pytest.fixture
def r3_main(native_main, monkeypatch):
    env = native_main
    reports = control.BOT.parents[4] / "data/reports"
    archive = reports / "2026-11-28-btc5m-controlled-paper/evidence"
    env.previous = env.root / R3_RUN
    env.seed_dir = env.root / "launch-attempts" / R3_RUN
    for directory, target, names in (
        (archive / R3_RUN, env.previous,
         ("started.json", "ended.json", "public-config.json", "live-context.json", "events.jsonl")),
        (archive / "launch-attempts" / R3_RUN, env.seed_dir, ("attempt-reserved.json", "reconciliation.json")),
    ):
        target.mkdir(parents=True)
        for name in names:
            shutil.copyfile(directory / name, target / name)
    env.proofs = {}
    for path in (R3_GAS, R3_PAYOUT):
        target = launch.ROOT / "data/reports" / path
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(reports / path, target)
        env.proofs[path] = target
    env.audit_bytes = {path: path.read_bytes() for path in (
        *env.previous.iterdir(), *env.seed_dir.iterdir(), *env.proofs.values())}
    shutil.copyfile(env.previous / "public-config.json", env.config)
    started = live.strict_json((env.previous / "started.json").read_bytes())
    env.old.update({key: started[key] for key in ("run_id", "risk_window_id", "authorization_ref")})
    env.old["candidate_digest"] = live.candidate_digest(started)
    env.collection.record = copy.deepcopy(env.old)
    activation = json.loads(env.activation.read_bytes())
    activation.update({key: env.old[key] for key in ("risk_window_id", "authorization_ref", "candidate_digest")})
    env.activation.write_text(json.dumps(activation))
    env.old_bytes = env.activation.read_bytes()
    env.seed = seed = live.strict_json((env.seed_dir / "attempt-reserved.json").read_bytes())
    env.events = events = [json.loads(line) for line in (env.previous / "events.jsonl").read_bytes().splitlines()]
    env.orders = seed["declared_orders"] + [event["payload"]["signed_hash"] for event in events
        if event["event_kind"] == "order" and event["payload"]["submission"] == "ACCEPTED"]
    fresh = live.strict_json((env.seed_dir / "reconciliation.json").read_bytes())
    fresh["reconciliation"]["declared_orders"] = env.orders
    for event in events:
        if event["event_kind"] != "payout":
            continue
        payout = event["payload"]
        base = {"market_id": int(event["market_id"]), "token": event["token"],
                "oracle_status": "RESOLVED", "trading_status": "CLOSED"}
        if payout["status"] == "CONFIRMED":
            fresh["account"]["settled_zero"].append({**base, "outcome_status": "LOST", "payout_millionths": 0})
        if payout["status"] == "CASH_CONFIRMED":
            fresh["account"]["claimed_win"].append({**base, "outcome_status": "WON", "payout_millionths": 1000000,
                "inventory_atoms": payout["position_net_atoms"], "claim_atoms": payout["claim_value_atoms"]})
    fresh["account"]["collateral_atoms"] = "92986512986227323799"
    env.projections = [copy.deepcopy(fresh), copy.deepcopy(fresh)]
    env.native_exit = [0, 0]
    env.argv = ["--config", str(env.config), "--auto-prepare", "--run-id", "btc5m-unattended-live-012",
                "--authorization-ref", "offline-new-authorization", "--evidence-root", str(env.root)]

    def reconcile(config, rpc_url, orders, output, *, environment):
        index = env.calls.count("read-1") + env.calls.count("read-2")
        assert index < 2 and orders == env.orders
        assert control.parameters(json.loads(Path(config).read_bytes()))["budget"] == 72841400000000000001
        env.calls.append(f"read-{index + 1}")
        value = copy.deepcopy(env.projections[index])
        value["observation"]["finished_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
        Path(output).write_text(json.dumps(value))
        return {"exit_code": env.native_exit[index], "projection": value}

    replace = launch.os.replace

    def activation_replace(source, target):
        assert Path(target) == env.activation
        env.calls.append("activation")
        return replace(source, target)

    monkeypatch.setattr(control.local_signer, "reconcile_account", reconcile)
    monkeypatch.setattr(launch.os, "replace", activation_replace)
    # The candidate mirror intentionally contains no executables or Rust inputs.
    # Keep approval identity/guard processing, inject the head+binary identity at its I/O boundary.
    monkeypatch.setattr(control, "public_identity", lambda *a, **k: started["candidate_identity"])
    return env


def test_r3_exact_settled_window_reaches_two_reads_and_one_child(r3_main, capsys):
    env = r3_main
    read = live.read_live_run(env.previous)
    assert read["status"] == "COMPLETE" and not read["reasons"]
    assert launch.main(env.argv) == 0, capsys.readouterr().out
    assert env.calls == ["read-1", "read-2", "activation", "delete", "arm", "child"]
    assert len(env.children) == 1
    command = env.children[0][0]
    assert [command[index + 1] for index, option in enumerate(command)
            if option == "--predict-reconciled-order"] == env.orders
    proof = json.loads((env.root / "launch-attempts/btc5m-unattended-live-012/account-read-recovery.json").read_bytes())
    assert proof["prior_budget_atoms"] == "74839800000000000001"
    assert proof["next_budget_atoms"] == "72841400000000000001"
    assert proof["gross_spend_atoms"] == "1998400000000000000"
    assert proof["confirmed_window_claim_atoms"] == "2332400000000000000"
    assert proof["historical_gas"] == {"original_status": "NOT_MEASURED", "original_paid_atoms": None,
                                      "direct_fee_atoms": "0"}
    assert len(proof["fresh_read_sha256"]) == 2
    assert all(path.read_bytes() == raw for path, raw in env.audit_bytes.items())


@pytest.mark.parametrize("fault,index,reason", [
    ("exit", 0, "RECONCILIATION_NOT_COMPLETE"), ("exit", 1, "RECONCILIATION_NOT_COMPLETE"),
    ("missing", 0, "HISTORY_REQUIRES_TAKEOVER"), ("missing", 1, "RECONCILIATION_DRIFT"),
    ("wrong_owner", 0, "HISTORY_REQUIRES_TAKEOVER"), ("wrong_owner", 1, "RECONCILIATION_DRIFT"),
    ("identity", 0, "RECONCILIATION_FACTS"), ("identity", 1, "RECONCILIATION_FACTS"),
    ("atom", 0, "CASH_BUDGET_MISMATCH"), ("atom", 1, "RECONCILIATION_DRIFT"),
    ("gas", 0, "CASH_OR_GAS_UNAVAILABLE"), ("guard", 1, "BARRIER_DRIFT"), ("cas", 1, "BARRIER_ROTATION"),
])
def test_r3_refuses_at_fresh_or_handoff_gate(r3_main, monkeypatch, capsys, fault, index, reason):
    env = r3_main
    read = env.projections[index]
    if fault == "exit":
        env.native_exit[index] = 4
    elif fault == "missing":
        read["account"].pop("positions")
    elif fault == "wrong_owner":
        read["account"]["claimed_win"][-1]["market_id"] = 42
    elif fault == "identity":
        read["account_identity"]["trading_address"] = "0x" + "1" * 40
    elif fault == "atom":
        read["account"]["collateral_atoms"] = str(int(read["account"]["collateral_atoms"]) + 1)
    elif fault == "gas":
        read["account"]["gas_atoms"] = "0"
    elif fault == "guard":
        original = env.collection.find_one
        def drift(*args):
            value = original(*args)
            if "read-2" in env.calls:
                value["scope"]["host"] = "concurrent-host"
            return value
        monkeypatch.setattr(env.collection, "find_one", drift)
    else:
        monkeypatch.setattr(env.collection, "delete_one", lambda query: SimpleNamespace(deleted_count=0))
    assert launch.main(env.argv) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == reason
    assert env.calls == ["read-1", "read-2"][:index + 1] + (["activation"] if fault == "cas" else [])
    assert (env.activation.read_bytes() != env.old_bytes) == (fault == "cas")
    assert env.collection.record == env.old and not env.children
    assert all(path.read_bytes() == raw for path, raw in env.audit_bytes.items())


@pytest.mark.parametrize("fault", ["missing_gas", "wrong_payout", "changed_seed"])
def test_r3_refuses_missing_or_replaced_historical_evidence(r3_main, capsys, fault):
    env = r3_main
    if fault == "missing_gas":
        env.proofs[R3_GAS].unlink()
    elif fault == "wrong_payout":
        target = env.proofs[R3_PAYOUT]
        payout = json.loads(target.read_bytes())
        payout["receipt_validation"]["transaction_hash"] = "0x" + "0" * 64
        target.write_text(json.dumps(payout))
    else:
        target = env.seed_dir / "attempt-reserved.json"
        target.write_bytes(target.read_bytes() + b" ")
    assert launch.main(env.argv) == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "HISTORY_REQUIRES_TAKEOVER"
    assert env.calls == [] and not env.children
    assert env.activation.read_bytes() == env.old_bytes and env.collection.record == env.old


@pytest.mark.parametrize("fault", ["run", "stop", "unknown", "loss"])
def test_r3_qualifier_refuses_wrong_envelope_or_open_risk(r3_main, fault):
    env = r3_main
    args = qualification_args(env)
    args.pop("checkpoint")
    args.pop("tail")
    args.update(root=launch.ROOT, sources={path.name: hashlib.sha256(raw).hexdigest()
                for path, raw in env.audit_bytes.items() if path not in env.proofs.values()})
    assert len(recovery.qualify_r3(**args)["economic_orders"]) == 2
    if fault == "run":
        args["started"]["run_id"] = OLD_RUN
    elif fault == "stop":
        args["ended"]["incomplete_detail"] = "UNKNOWN"
    elif fault == "unknown":
        next(iter(args["relations"].attempts.values()))["submission"] = "UNKNOWN"
    else:
        args["relations"].latched = True
    with pytest.raises(live.LiveInvalid):
        recovery.qualify_r3(**args)
