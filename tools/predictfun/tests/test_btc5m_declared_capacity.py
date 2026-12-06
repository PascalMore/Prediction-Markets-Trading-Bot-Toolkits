"""CAP25: narrow untrusted facts seam plus original native three-cold-slot consumer."""
import copy
import sys
from pathlib import Path
from typing import Any

import pytest
from test_btc5m_launch import native_main
import test_btc5m_startup_equity as original


@pytest.mark.parametrize("count", [32, 40, 41, 50])
def test_cap25_three_cold_original_consumers(native_main, monkeypatch, count):
    original.test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, None, f"current-capacity-{count}")


@pytest.mark.parametrize("slot", ["observe", "verify", "seed"])
@pytest.mark.parametrize("mutation", ["missing", "reverse", "replacement"])
def test_cap25_three_cold_declaration_drift(native_main, monkeypatch, slot, mutation):
    import json
    def changed(config, frame, fault):
        value = json.loads(frame) if frame is not None else json.loads(config.read_bytes())
        safety = value["safety_facts"] if frame is not None else value[equity.APPROVAL]["current_takeover_evidence"]
        orders = safety["declared_orders"]
        safety["declared_orders"] = {"missing":orders[:-1], "reverse":orders[::-1],
            "replacement":[f"0x{index + 90000:064x}" for index in range(len(orders))]}[mutation]
        if frame is not None:
            value["safety_facts_sha256"] = equity._sha(safety)
            return config, (equity.canonical(value) + b"\n").decode()
        value[equity.APPROVAL]["declared_orders"] = safety["declared_orders"]
        config.write_bytes(equity.canonical(value) + b"\n")
        return config, None
    monkeypatch.setattr(original, "n25_mutate_native_input", changed)
    original.test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, f"cold:{slot}:declaration", "current-capacity-50")


def test_cap25_materialization_declaration_drift(native_main, monkeypatch):
    real = equity.materialize_final
    def changed(data, safety, *args, **kwargs):
        safety = copy.deepcopy(safety)
        safety["declared_orders"].reverse()
        return real(data, safety, *args, **kwargs)
    monkeypatch.setattr(equity, "materialize_final", changed)
    original.test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, "capacity_materialize_drift", "current-capacity-50")


def test_cap25_reader_timeout_is_300_and_stops_before_final(native_main, monkeypatch):
    original.test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, "capacity_timeout", "current-capacity-50")


def test_cap25_final_raw_limit(native_main, monkeypatch):
    """The CLI owns raw final length; the test bridge intentionally bypasses CLI run()."""
    import json
    import os
    import subprocess
    original.test_r25_original_launcher_native_read_read_seed(native_main, monkeypatch, None, "current-capacity-50")
    config = native_main.root / "launch-attempts/btc5m-unattended-live-012/public-config.json"
    raw = config.read_bytes()
    final = json.loads(raw)
    binary = Path(os.environ["R25_CAPACITY_CLI_BINARY"])
    assert binary.is_file(), "required real reader CLI missing"
    command = [str(binary), "--config", str(config), "--rpc-url", "https://synthetic.invalid", "--output", str(config.parent / "resource-output.json")]
    for order in final[equity.APPROVAL]["declared_orders"]:
        command += ["--predict-reconciled-order", order]
    small = subprocess.run(command, input=b"", capture_output=True, env={}, timeout=30)
    assert small.returncode != 0 and b'"reason":"PUBLIC_CONFIG"' not in small.stderr
    padded = raw + b" " * (131073 - len(raw))
    assert len(padded) == 131073 and json.loads(padded) == final
    config.write_bytes(padded)
    large = subprocess.run(command, input=b"", capture_output=True, env={}, timeout=30)
    assert large.returncode == 2
    refusal = json.loads(large.stderr)
    assert refusal == {"code":"INVALID_INPUT", "step":"input", "reason":"PUBLIC_CONFIG"}
    assert not (config.parent / "resource-output.json").exists()
    print(f"CAP25_BYTES final={len(raw)}/131073 original CLI refused={refusal} before credentials/network")

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import btc5m_startup_equity as equity


def test_cap25_selectors_real_identity_and_help():
    original.test_r25_actual_public_identity_and_ordinary_binaries()


@pytest.mark.parametrize("selector", ["RECONCILE_BINARY", "RECONCILE_SHA256", "LIVE_BINARY", "LIVE_BINARY_SHA256"])
def test_cap25_selectors_tamper_before_owned_secret(tmp_path, monkeypatch, selector):
    import btc5m_control as control
    import test_reconcile_failure as failure_tests
    calls = []
    monkeypatch.setattr(control.local_signer, "_read_owned", lambda *args: calls.append(args))
    owner = control.local_signer if selector.startswith("RECONCILE") else control
    monkeypatch.setattr(owner, selector, tmp_path / "missing" if selector.endswith("BINARY") else "0" * 64)
    if selector.startswith("RECONCILE"):
        import json
        config = tmp_path / "public-config.json"
        config.write_text(json.dumps(failure_tests.public_config()))
        monkeypatch.setattr(control.local_signer, "REPORT_ROOT", tmp_path)
        with pytest.raises(control.local_signer.Failure) as refused:
            failure_tests.call(config, tmp_path / "reconciliation-pass-1.json", None)
        assert refused.value.result["reason"] == "RECONCILIATION_INPUT"
    else:
        with pytest.raises(control.Refused) as refused:
            control.public_identity({}, live=True)
        assert refused.value.result["reason"] == "CANDIDATE_IDENTITY"
    assert calls == []


def test_cap25_current_reader_empty_environment_before_credentials(tmp_path, monkeypatch):
    """Original pinned-reader wrapper refuses before any credential/child call."""
    import hashlib
    import local_signer as signer
    assert hashlib.sha256(signer.RECONCILE_BINARY.read_bytes()).hexdigest() == signer.RECONCILE_SHA256
    calls = []
    def forbidden(*args, **kwargs):
        calls.append("credential_or_child")
        pytest.fail("empty environment must refuse before credential loader or child execution")
    monkeypatch.setattr(signer, "_read_owned", forbidden)
    monkeypatch.setattr(signer.subprocess, "run", forbidden)
    with pytest.raises(signer.Failure) as refused:
        signer.reconcile_account(tmp_path / "public-config.json", "https://synthetic.invalid", [],
                                 tmp_path / "reconciliation-pass-1.json", environment={})
    assert refused.value.result == {"code":"ENV_CONFLICT", "step":"env", "reason":"API_SOURCE"}
    assert calls == []
    assert not (tmp_path / "reconciliation-pass-1.json").exists()
    print("CAP25_EMPTY_ENV ENV_CONFLICT/env/API_SOURCE owned_loader=0 child=0 current_pinned_reader=true")


def facts_fixture(count: int = 40, declared: int = 50) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Synthetic strict-schema rows, not evidence of native member qualification."""
    safety = {key: "synthetic" for key in equity.OLD_KEYS}
    safety["declared_orders"] = [f"0x{index:064x}" for index in range(declared)]
    binding = {"synthetic": True}
    rows = [dict(token=str(1000 + index * 2), market_id=2000 + index,
                 condition_id="0x" + "c" * 64, yes_token=str(1000 + index * 2),
                 no_token=str(1001 + index * 2), inventory_atoms="1", chain_inventory_atoms="0",
                 oracle_status="RESOLVED", trading_status="CLOSED", outcome_status="LOST",
                 payout_millionths=0) for index in range(count)]
    facts = dict(schema_version="btc5m-current-takeover-facts/1", binding=binding,
                 old_target={key: safety[key] for key in equity.OLD_KEYS},
                 safety_facts_sha256=equity._sha(safety),
                 account_facts=dict(collateral_atoms="1", gas_atoms="1", positions=[],
                                    positions_explained=True, settled_zero=rows,
                                    retired_history_claims=[], open_orders=[]))
    return facts, safety, binding


@pytest.mark.parametrize("count", [32, 40, 41, 50])
def test_cap25_facts_capacity(count):
    facts, safety, binding = facts_fixture(count)
    equity._validate_current_facts(facts, safety, binding)


def test_cap25_q1_exact_byte_boundary():
    """Legal numeric/shape facts seam; not a native member-proven producer."""
    facts, safety, binding = facts_fixture(50)
    rows = facts["account_facts"]["settled_zero"]
    facts["account_facts"]["settled_zero"] = []
    facts["account_facts"]["retired_history_claims"] = rows
    for index, row in enumerate(rows):
        row.update(token=str(10**76 + index * 2), yes_token=str(10**76 + index * 2),
                   no_token=str(10**76 + index * 2 + 1), market_id=2**64 - 1,
                   payout_millionths=1000000, outcome_status="WON", claim_atoms="1")
    def size():
        return len(equity.canonical(facts) + b"\n")
    assert size() < 32768
    for row in rows:
        growth = min(77, (32768 - size()) // 2)
        row["inventory_atoms"] = row["claim_atoms"] = "1" + "0" * growth
        if 32768 - size() <= 1:
            break
    facts["account_facts"]["collateral_atoms"] = "1" + "0" * (32768 - size())
    assert size() == 32768
    equity._validate_current_facts(facts, safety, binding)
    facts["account_facts"]["gas_atoms"] = "10"
    assert size() == 32769
    with pytest.raises(ValueError, match="RESTART_APPROVAL_DRIFT"):
        equity._validate_current_facts(facts, safety, binding)
    print("CAP25_BYTES Q1=32768/32769 same legal numeric shape D50/H50")


@pytest.mark.parametrize("fault", ["capacity", "overlap", "cross_overlap", "zero", "order", "unknown", "binding"])
def test_cap25_facts_fail_closed(fault):
    facts, safety, binding = facts_fixture(40 if fault == "cross_overlap" else 50)
    rows = facts["account_facts"]["settled_zero"]
    if fault == "capacity":
        row = copy.deepcopy(rows[-1])
        row.update(token="1100", yes_token="1100", no_token="1101", outcome_status="WON",
                   payout_millionths=1000000, claim_atoms="1")
        facts["account_facts"]["retired_history_claims"] = [row]
    elif fault == "overlap":
        rows.append(copy.deepcopy(rows[-1]))
    elif fault == "cross_overlap":
        equity._validate_current_facts(facts, safety, binding)
        row = copy.deepcopy(rows[-1])
        row.update(outcome_status="WON", payout_millionths=1000000, claim_atoms="1")
        facts["account_facts"]["retired_history_claims"] = [row]
        isolated = copy.deepcopy(facts)
        isolated["account_facts"]["settled_zero"] = []
        equity._validate_current_facts(isolated, safety, binding)
    elif fault == "zero":
        rows[0]["inventory_atoms"] = "0"
    elif fault == "order":
        rows[0], rows[1] = rows[1], rows[0]
    elif fault == "unknown":
        rows[0]["unknown"] = True
    else:
        safety["declared_orders"] = safety["declared_orders"][::-1]
    with pytest.raises(ValueError, match="RESTART_APPROVAL_DRIFT"):
        equity._validate_current_facts(facts, safety, binding)
