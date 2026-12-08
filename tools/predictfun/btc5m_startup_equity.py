"""Pure R25 parsing, exact arithmetic and one-time materialization.

No credentials, clock reads, filesystem, subprocesses or business-entry imports.
All real account facts must come from the original native cold reader.
"""
from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
import math
import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

POLICY = "startup_equity_percent_v1"
APPROVAL = "manual_restart_1d6a"
OLD_RUN = "btc5m-live-1d6a37813fbe4b7e"
SCALE = 10**18
QUANTUM = 10**12
U256_MAX = 2**256 - 1
SET_KEYS = set("schema_version chain_id account_identity deployment_id collateral_contract ctf_contract sources entries".split())
BIND_KEYS = set("run_id risk_window_id authorization_ref attempt_id candidate_identity".split())
OLD_KEYS = set("old_run_id old_risk_window_id old_authorization_ref old_candidate_digest old_activation_sha256".split())
BASE_KEYS = OLD_KEYS | set("account_identity deployment_id asset candidate_identity public_config_sha256 declared_orders run_id risk_window_id authorization_ref attempt_id not_before expires_at known_entrances_not_concurrent old_loss_latched other_hard_stop occupancy_known_clear verified_evidence_sha256 cash_atoms remaining_loss_atoms".split())
NEW_KEYS = set("schema_version loss_policy max_loss_bps budget_atoms operations_mode duration_seconds started_at deadline_at startup_settlement_evidence startup_settlement_facts_sha256".split())
SAFETY_KEYS = OLD_KEYS | set("schema_version takeover_ref account_identity deployment_id asset declared_orders not_before expires_at known_entrances_not_concurrent old_loss_latched other_hard_stop occupancy_known_clear funds_ownership_confirmed source_evidence_sha256 startup_settlement_evidence".split())
CURRENT_SAFETY_KEYS = (SAFETY_KEYS - {"startup_settlement_evidence"}) | {"operator_confirmation"}
CURRENT_NEW_KEYS = (NEW_KEYS - {"startup_settlement_evidence", "startup_settlement_facts_sha256"}) | {"current_takeover_evidence", "current_takeover_facts_sha256"}
FINAL_SCHEMAS = ("btc5m-manual-restart/2", "btc5m-manual-restart/3")
CONFIRMATION_SCOPE = "CURRENT_FUNDS_KNOWN_ENTRANCES_TERMINAL_OBLIGATIONS"


def _require(condition: bool, code: str = "RESTART_APPROVAL_DRIFT") -> None:
    if not condition:
        raise ValueError(code)


def canonical(value: Any) -> bytes:
    """Original canonical JSON identity (no LF)."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()


def _sha(value: Any) -> str:
    return hashlib.sha256(canonical(value) + b"\n").hexdigest()


def _keys(value: Any, keys: set[str]) -> None:
    _require(type(value) is dict and set(value) == keys)


def _integer(value: Any, minimum: int = 0, maximum: int = 2**64 - 1) -> int:
    _require(type(value) is int and minimum <= value <= maximum)
    return value


def _decimal(value: Any) -> int:
    _require(type(value) is str and re.fullmatch(r"0|[1-9][0-9]*", value) is not None)
    result = int(value)
    _require(result <= U256_MAX)
    return result


def _digest(value: Any) -> str:
    _require(type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None)
    return value


def _hash(value: Any) -> str:
    _require(type(value) is str and value.startswith("0x"))
    _digest(value[2:])
    _require(int(value[2:], 16) != 0)
    return value


def _id(value: Any) -> str:
    _require(type(value) is str and re.fullmatch(r"[a-z0-9_][a-z0-9_-]{0,63}", value) is not None)
    return value


def _time(value: Any, *, millis: bool = False) -> dt.datetime:
    _require(type(value) is str)
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("RESTART_APPROVAL_DRIFT") from None
    _require(parsed.tzinfo is not None and parsed.utcoffset() == dt.timedelta(0))
    if millis:
        _require(parsed.isoformat(timespec="milliseconds").replace("+00:00", "Z") == value)
    return parsed


def _money(value: Any, *, budget: bool = False) -> int:
    if type(value) is str:
        _require(budget and re.fullmatch(r"[0-9]+(?:\.[0-9]{1,18})?", value) is not None)
    else:
        _require(type(value) in (int, float) and math.isfinite(value))
    amount = Decimal(str(value))
    _require(amount > 0 and amount <= 10**9 and amount.as_tuple().exponent >= (-18 if type(value) is str else -6),
             "RESTART_RISK_NOT_EXPRESSIBLE")
    numerator, denominator = amount.as_integer_ratio()
    atoms, remainder = divmod(numerator * SCALE, denominator)
    _require(remainder == 0, "RESTART_RISK_NOT_EXPRESSIBLE")
    return atoms


def classify_public_run(data: dict[str, Any]) -> str:
    """Return LEGACY, INTENT or FINAL; incomplete new policy never falls back."""
    settings = data.get("controlled_run")
    approval = data.get(APPROVAL)
    marked = type(settings) is dict and bool({"loss_policy", "max_loss_bps"} & set(settings))
    if not marked:
        _require(not (type(approval) is dict and "schema_version" in approval))
        return "LEGACY"
    _keys(settings, {"budget_usdt", "duration_seconds", "operations_mode", "loss_policy", "max_loss_bps"})
    _require(settings["loss_policy"] == POLICY)
    _integer(settings["max_loss_bps"], 1, 10000)
    mode = settings["operations_mode"]
    _require(mode in ("supervised", "unattended"))
    _integer(settings["duration_seconds"], 1, 21600 if mode == "supervised" else 86400)
    has_loss = "max_loss_usd" in data.get("strategies", {}).get("limits", {})
    if not has_loss and APPROVAL not in data:
        return "INTENT"
    _require(has_loss and type(approval) is dict and approval.get("schema_version") in FINAL_SCHEMAS)
    return "FINAL"


def _nonloss(data: dict[str, Any]) -> dict[str, Any]:
    settings = data["controlled_run"]
    try:
        limits = data["strategies"]["limits"]
        result = {"budget": _money(settings["budget_usdt"], budget=True),
                  "target": _money(data["strategies"]["btc_arb"]["order_usd"]),
                  **{name: _money(limits[key]) for name, key in [("order", "max_order_usd"),
                     ("market", "max_market_usd"), ("total", "max_total_usd")]},
                  "duration": settings["duration_seconds"], "operations_mode": settings["operations_mode"],
                  "bps": settings["max_loss_bps"]}
    except (KeyError, TypeError):
        raise ValueError("RESTART_APPROVAL_DRIFT") from None
    _require(result["target"] <= result["order"] <= result["market"] <= result["total"] <= result["budget"],
             "RESTART_RISK_NOT_EXPRESSIBLE")
    return result


def parse_intent(data: dict[str, Any]) -> dict[str, Any]:
    """Validate only the five non-loss amounts; no synthetic K or R is returned."""
    _require(classify_public_run(data) == "INTENT", "RESTART_APPROVAL_REQUIRED")
    return _nonloss(data)


def derive_loss_atoms(cash: int, bps: int) -> int:
    """Checked U256 percentage, floored exactly to micro-USDT."""
    _integer(cash, 1, U256_MAX)
    _integer(bps, 1, 10000)
    _require(cash * bps <= U256_MAX, "RESTART_RISK_NOT_EXPRESSIBLE")
    result = (cash * bps // (10000 * QUANTUM)) * QUANTUM
    _require(0 < result <= min(cash, 10**27), "RESTART_RISK_NOT_EXPRESSIBLE")
    return result


def _account(value: Any) -> None:
    _keys(value, set("venue chain_id account_mode trading_address signer_address".split()))
    _require(value["venue"] == "PREDICT_FUN" and _integer(value["chain_id"]) == 56 and value["account_mode"] == "predict-account")
    for key in ("trading_address", "signer_address"):
        _require(type(value[key]) is str and re.fullmatch(r"0x[0-9a-fA-F]{40}", value[key]) is not None)


def _source(value: Any) -> None:
    path = value["path"]
    _require(type(path) is str and 0 < len(path.encode()) <= 240 and not path.startswith("/")
             and "\\" not in path and "\x00" not in path and all(part not in ("", ".", "..") for part in path.split("/")))
    _digest(value["sha256"])


def validate_settlement_set(value: Any, outer: dict[str, Any]) -> None:
    """Validate locators and scope; deliberately makes no payment claim."""
    _keys(value, SET_KEYS)
    _require(len(canonical(value) + b"\n") <= 32768 and value["schema_version"] == "btc5m-startup-settlements/1")
    _require(_integer(value["chain_id"]) == 56 and value["account_identity"] == outer["account_identity"]
             and value["deployment_id"] == outer["deployment_id"])
    _account(value["account_identity"])
    _id(value["deployment_id"])
    for key, address in [("collateral_contract", "0x55d398326f99059ff775485246999027b3197955"),
                         ("ctf_contract", "0x22da1810b194ca018378464a58f6ac2b10c9d244")]:
        _require(type(value[key]) is str and value[key].lower() == address)
    sources, entries = value["sources"], value["entries"]
    _require(type(sources) is list and type(entries) is list and len(sources) <= 16 and len(entries) <= 16
             and bool(sources) == bool(entries))
    paths = set()
    for source in sources:
        _keys(source, {"producer", "path", "sha256"})
        _source(source)
        _require(source["producer"] == "OPERATOR_REDEMPTION_RECORD" and source["path"] not in paths)
        paths.add(source["path"])
    conditions, legs, used_sources = set(), set(), set()
    previous = -1
    for entry in entries:
        _keys(entry, set("market_id condition_id yes_token no_token token inventory_atoms payout_millionths payout_atoms payment".split()))
        _integer(entry["market_id"], 1)
        condition = _hash(entry["condition_id"])
        token, yes, no = (_decimal(entry[key]) for key in ("token", "yes_token", "no_token"))
        _require(token > previous and token in (yes, no) and yes != no and condition not in conditions)
        previous = token
        conditions.add(condition)
        _require(_decimal(entry["inventory_atoms"]) > 0 and _decimal(entry["payout_atoms"]) > 0)
        _require(_integer(entry["payout_millionths"]) in (500000, 1000000))
        payment = entry["payment"]
        _keys(payment, set("source_index tx_hash block_number block_hash transaction_index cash_log_index".split()))
        source = _integer(payment["source_index"])
        _require(source < len(sources))
        used_sources.add(source)
        tx = _hash(payment["tx_hash"])
        _hash(payment["block_hash"])
        _integer(payment["block_number"], 1)
        _integer(payment["transaction_index"])
        leg = (tx, _integer(payment["cash_log_index"]))
        _require(leg not in legs)
        legs.add(leg)
    _require(len(used_sources) == len(sources))


def validate_safety(safety: dict[str, Any], now: dt.datetime) -> None:
    """Validate operator inputs without treating their locators as proven cash."""
    current = safety.get("schema_version") == "btc5m-restart-safety-facts/3"
    _keys(safety, CURRENT_SAFETY_KEYS if current else SAFETY_KEYS)
    _require(safety["schema_version"] in ("btc5m-restart-safety-facts/2", "btc5m-restart-safety-facts/3") and len(canonical(safety) + b"\n") <= 49152)
    _id(safety["takeover_ref"])
    _scope(safety, now)
    _require(safety["funds_ownership_confirmed"] is True, "RESTART_OCCUPANCY_UNKNOWN")
    sources = safety["source_evidence_sha256"]
    _require(type(sources) is list and 0 < len(sources) <= 16)
    paths = set()
    for source in sources:
        _keys(source, {"path", "sha256"})
        _source(source)
        _require(source["path"] not in paths)
        paths.add(source["path"])
    if current:
        confirmation = safety["operator_confirmation"]
        _keys(confirmation, {"subject", "confirmed_at", "scope"})
        _id(confirmation["subject"])
        _require(confirmation["scope"] == CONFIRMATION_SCOPE)
        confirmed = _time(confirmation["confirmed_at"], millis=True)
        _require(_time(safety["not_before"]) <= confirmed <= now, "RESTART_APPROVAL_EXPIRED")
    else:
        validate_settlement_set(safety["startup_settlement_evidence"], safety)


def _scope(outer: dict[str, Any], now: dt.datetime) -> None:
    for key in ("old_run_id", "old_risk_window_id", "old_authorization_ref", "deployment_id"):
        _id(outer[key])
    if outer["schema_version"] not in ("btc5m-restart-safety-facts/3", FINAL_SCHEMAS[1]):
        _require(outer["old_run_id"] == OLD_RUN)
    for key in ("old_candidate_digest", "old_activation_sha256"):
        _digest(outer[key])
    _account(outer["account_identity"])
    _require(outer["asset"] == {"collateral_symbol": "USDT", "collateral_decimals": 18, "chain_id": 56})
    orders = outer["declared_orders"]
    _require(type(orders) is list and bool(orders) and all(type(order) is str and re.fullmatch(r"0x[0-9a-fA-F]{64}", order) for order in orders)
             and len(set(orders)) == len(orders), "DECLARED_ORDERS_MISMATCH")
    for key, expected in [("known_entrances_not_concurrent", True), ("occupancy_known_clear", True),
                          ("old_loss_latched", False), ("other_hard_stop", False)]:
        _require(outer[key] is expected, "RESTART_OCCUPANCY_UNKNOWN")
    _require(_time(outer["not_before"]) <= now < _time(outer["expires_at"]), "RESTART_APPROVAL_EXPIRED")


def validate_final(data: dict[str, Any], now: dt.datetime | None = None) -> dict[str, Any]:
    """Validate all final bindings, returning complete exact native money inputs."""
    _require(classify_public_run(data) == "FINAL", "RESTART_APPROVAL_REQUIRED")
    approval = data[APPROVAL]
    current = approval["schema_version"] == FINAL_SCHEMAS[1]
    _keys(approval, BASE_KEYS | (CURRENT_NEW_KEYS if current else NEW_KEYS))
    started = _time(approval["started_at"], millis=True)
    deadline = _time(approval["deadline_at"], millis=True)
    _scope(approval, started if now is None else now)
    _require(_time(approval["not_before"]) <= started < _time(approval["expires_at"]))
    params = _nonloss(data)
    for key in ("run_id", "risk_window_id", "authorization_ref", "attempt_id"):
        _id(approval[key])
    _require(approval["run_id"] != approval["old_run_id"] and approval["risk_window_id"] != approval["old_risk_window_id"]
             and approval["authorization_ref"] != approval["old_authorization_ref"] and approval["attempt_id"] == approval["run_id"],
             "RESTART_APPROVAL_REPLAYED")
    _keys(approval["candidate_identity"], {"binary_sha256"})
    for digest in [approval["candidate_identity"]["binary_sha256"], *(approval[key] for key in (
            "public_config_sha256", "verified_evidence_sha256", "current_takeover_facts_sha256" if current else "startup_settlement_facts_sha256"))]:
        _digest(digest)
    _require(approval["loss_policy"] == POLICY and _integer(approval["max_loss_bps"], 1, 10000) == params["bps"]
             and _integer(approval["duration_seconds"], 1) == params["duration"]
             and approval["operations_mode"] == params["operations_mode"])
    _require(deadline == started + dt.timedelta(seconds=params["duration"]))
    if now is not None:
        _require(started <= now < deadline, "RESTART_APPROVAL_EXPIRED")
    cash = _decimal(approval["cash_atoms"])
    loss = derive_loss_atoms(cash, params["bps"])
    _require(_decimal(approval["budget_atoms"]) == params["budget"] <= cash
             and _decimal(approval["remaining_loss_atoms"]) == loss
             and _money(data["strategies"]["limits"]["max_loss_usd"]) == loss, "RESTART_RISK_NOT_EXPRESSIBLE")
    _require(hashlib.sha256(canonical({key: value for key, value in data.items() if key != APPROVAL})).hexdigest()
             == approval["public_config_sha256"])
    if current:
        safety = approval["current_takeover_evidence"]
        _require(type(safety) is dict and safety.get("schema_version") == "btc5m-restart-safety-facts/3")
        validate_safety(safety, started if now is None else now)
        _require(all(safety[key] == approval[key] for key in BASE_KEYS & CURRENT_SAFETY_KEYS))
        for key in ("cash_atoms", "remaining_loss_atoms", "budget_atoms"):
            _decimal(approval[key])
    else:
        validate_settlement_set(approval["startup_settlement_evidence"], approval)
    return {**params, "loss": loss}


@dataclass(frozen=True)
class RestartObservationIntent:
    """Immutable bounded frame bytes; not a final or reusable trade permit."""
    frame: bytes


def bind_observation(data: dict[str, Any], safety: dict[str, Any], binding: dict[str, Any],
                     intent_bytes: bytes, now: dt.datetime) -> RestartObservationIntent:
    """Bind the original intent and current operator facts before read1."""
    parse_intent(data)
    validate_safety(safety, now)
    _keys(binding, BIND_KEYS)
    for key in ("run_id", "risk_window_id", "authorization_ref", "attempt_id"):
        _id(binding[key])
    _require(binding["attempt_id"] == binding["run_id"] and all(binding[key] != safety["old_" + key]
             for key in ("run_id", "risk_window_id", "authorization_ref")))
    _keys(binding["candidate_identity"], {"binary_sha256"})
    _digest(binding["candidate_identity"]["binary_sha256"])
    _require(intent_bytes == canonical(data) + b"\n")
    frame = {"kind": "btc5m-startup-observation/2" if safety["schema_version"] == "btc5m-restart-safety-facts/3" else "btc5m-startup-observation/1", "intent_sha256": hashlib.sha256(intent_bytes).hexdigest(),
             "safety_facts_sha256": _sha(safety), "safety_facts": safety, "binding": binding}
    encoded = canonical(frame) + b"\n"
    _require(len(encoded) <= 65536)
    return RestartObservationIntent(encoded)


def verify_preparation(value: dict[str, Any], phase: str, *, frame: bytes | None = None,
                       approval: dict[str, Any] | None = None) -> dict[str, Any]:
    """Verify the full native facts and their two distinct canonical LF digests."""
    if ((frame is not None and json.loads(frame).get("kind") == "btc5m-startup-observation/2")
            or (approval is not None and approval.get("schema_version") == FINAL_SCHEMAS[1])):
        return _verify_current_preparation(value, phase, frame=frame, approval=approval)
    common = set("phase approval_cash_checked settlement_set_sha256 settlement_facts_sha256 settlement_facts".split())
    fields = set("intent_sha256 context_sha256 safety_facts_sha256".split()) if phase == "OBSERVATION" else {"verified_evidence_sha256", "public_config_sha256"}
    _keys(value, common | fields)
    _require(value["phase"] == phase and value["approval_cash_checked"] is (phase == "FINAL"))
    facts = value["settlement_facts"]
    _keys(facts, set("schema_version settlement_set_sha256 binding old_target paid zero".split()))
    _require(facts["schema_version"] == "btc5m-startup-settlement-facts/1" and len(canonical(facts) + b"\n") <= 32768
             and value["settlement_facts_sha256"] == _sha(facts)
             and facts["settlement_set_sha256"] == value["settlement_set_sha256"])
    if phase == "OBSERVATION":
        _require(type(frame) is bytes)
        context = json.loads(frame)
        outer = context["safety_facts"]
        _require(value["context_sha256"] == hashlib.sha256(frame).hexdigest()
                 and value["intent_sha256"] == context["intent_sha256"]
                 and value["safety_facts_sha256"] == context["safety_facts_sha256"])
        binding = context["binding"]
    else:
        _require(type(approval) is dict)
        outer = approval
        binding = {key: approval[key] for key in BIND_KEYS}
        _require(all(value[key] == approval[key] for key in ("verified_evidence_sha256", "public_config_sha256"))
                 and value["settlement_facts_sha256"] == approval["startup_settlement_facts_sha256"])
    _require(facts["binding"] == binding and facts["old_target"] == {key: outer[key] for key in OLD_KEYS}
             and value["settlement_set_sha256"] == _sha(outer["startup_settlement_evidence"]))
    return facts


def bind_controller(data: dict[str, Any], *, run: str, window: str, authorization: str,
                    mode: str, deadline: dt.datetime, entry_utc: dt.datetime, entry_boot: float,
                    identity: dict[str, Any], declared: list[str]) -> float:
    """Bind the controller and consume preparation time on its monotonic clock."""
    validate_final(data, entry_utc)
    approval = data[APPROVAL]
    _require([run, window, authorization, mode, declared] == [approval["run_id"], approval["risk_window_id"],
        approval["authorization_ref"], approval["operations_mode"], approval["declared_orders"]])
    _require(deadline == _time(approval["deadline_at"], millis=True)
             and identity["binary_sha256"] == approval["candidate_identity"]["binary_sha256"])
    elapsed = (entry_utc - _time(approval["started_at"], millis=True)).total_seconds()
    _require(math.isfinite(entry_boot) and 0 <= elapsed <= entry_boot)
    return entry_boot - elapsed


def materialize_final(data: dict[str, Any], safety: dict[str, Any], binding: dict[str, Any], cash: int,
                      preparation: dict[str, Any], verified_evidence_sha256: str,
                      started: dt.datetime) -> dict[str, Any]:
    """Materialize only derived loss and one complete approval, without any I/O."""
    params = parse_intent(data)
    validate_safety(safety, started)
    _require(params["budget"] <= cash, "CASH_BUDGET_MISMATCH")
    loss = derive_loss_atoms(cash, params["bps"])
    _digest(verified_evidence_sha256)
    result = copy.deepcopy(data)
    micros = loss // QUANTUM
    token = f"{micros // 1000000}.{micros % 1000000:06d}".rstrip("0").rstrip(".")
    result["strategies"]["limits"]["max_loss_usd"] = json.loads(token)
    _require(_money(result["strategies"]["limits"]["max_loss_usd"]) == loss, "RESTART_RISK_NOT_EXPRESSIBLE")
    copied = BASE_KEYS - {"candidate_identity", "public_config_sha256", "run_id", "risk_window_id", "authorization_ref", "attempt_id",
                         "verified_evidence_sha256", "cash_atoms", "remaining_loss_atoms"}
    approval = {key: copy.deepcopy(safety[key]) for key in copied}
    started = started.replace(microsecond=started.microsecond // 1000 * 1000)
    current = safety["schema_version"] == "btc5m-restart-safety-facts/3"
    approval.update(binding, schema_version=FINAL_SCHEMAS[int(current)], loss_policy=POLICY,
                    max_loss_bps=params["bps"], budget_atoms=str(params["budget"]), operations_mode=params["operations_mode"],
                    duration_seconds=params["duration"], started_at=started.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                    deadline_at=(started + dt.timedelta(seconds=params["duration"])).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                    verified_evidence_sha256=verified_evidence_sha256, cash_atoms=str(cash), remaining_loss_atoms=str(loss),
                    public_config_sha256=hashlib.sha256(canonical(result)).hexdigest())
    if current:
        facts = preparation["current_takeover_facts"]
        _validate_current_facts(facts, safety, binding)
        _require(preparation["current_takeover_facts_sha256"] == _sha(facts)
                 and facts["account_facts"]["collateral_atoms"] == str(cash))
        approval.update(current_takeover_evidence=copy.deepcopy(safety),
                        current_takeover_facts_sha256=preparation["current_takeover_facts_sha256"])
    else:
        approval.update(startup_settlement_evidence=copy.deepcopy(safety["startup_settlement_evidence"]),
                        startup_settlement_facts_sha256=preparation["settlement_facts_sha256"])
    result[APPROVAL] = approval
    validate_final(result, started)
    _require(len(canonical(result) + b"\n") <= 131072)
    return result


def _validate_current_facts(facts: Any, safety: dict[str, Any], binding: dict[str, Any]) -> None:
    _keys(facts, {"schema_version", "binding", "old_target", "safety_facts_sha256", "account_facts"})
    _require(facts["schema_version"] == "btc5m-current-takeover-facts/1"
             and len(canonical(facts) + b"\n") <= 32768 and facts["binding"] == binding
             and facts["old_target"] == {key:safety[key] for key in OLD_KEYS}
             and facts["safety_facts_sha256"] == _sha(safety))
    account = facts["account_facts"]
    _keys(account, set("collateral_atoms gas_atoms positions positions_explained settled_zero retired_history_claims open_orders".split()))
    _decimal(account["collateral_atoms"])
    _decimal(account["gas_atoms"])
    _require(account["positions"] == [] and account["open_orders"] == [] and account["positions_explained"] is True)
    keys = set("token market_id condition_id yes_token no_token inventory_atoms chain_inventory_atoms oracle_status trading_status outcome_status payout_millionths".split())
    seen = set()
    count = 0
    for name in ("settled_zero", "retired_history_claims"):
        rows = account[name]
        _require(type(rows) is list)
        previous = -1
        for row in rows:
            _keys(row, keys | ({"claim_atoms"} if name == "retired_history_claims" else set()))
            token, yes, no, quantity, chain = (_decimal(row[key]) for key in
                ("token", "yes_token", "no_token", "inventory_atoms", "chain_inventory_atoms"))
            _require(token > previous and token not in seen and yes != no and token in (yes, no) and quantity > 0)
            seen.add(token)
            previous = token
            count += 1
            _integer(row["market_id"], 1)
            _hash(row["condition_id"])
            payout = _integer(row["payout_millionths"])
            _require(row["oracle_status"] == "RESOLVED" and row["trading_status"] == "CLOSED"
                     and row["outcome_status"] in ("WON", "LOST"))
            if name == "settled_zero":
                _require(payout == 0 and row["outcome_status"] == "LOST" and chain in (0, quantity))
            else:
                _require(payout in (500000, 1000000) and chain == 0
                         and (payout == 500000 or row["outcome_status"] == "WON")
                         and _decimal(row["claim_atoms"]) == quantity * payout // 1000000)
    _require(count <= len(safety["declared_orders"]))


def _verify_current_preparation(value: dict[str, Any], phase: str, *, frame: bytes | None,
                                approval: dict[str, Any] | None) -> dict[str, Any]:
    _require(phase in ("OBSERVATION", "FINAL"))
    fields = {"intent_sha256", "context_sha256", "safety_facts_sha256"} if phase == "OBSERVATION" else {"verified_evidence_sha256", "public_config_sha256"}
    _keys(value, {"phase", "approval_cash_checked", "current_takeover_facts", "current_takeover_facts_sha256"} | fields)
    _require(value["phase"] == phase and value["approval_cash_checked"] is (phase == "FINAL"))
    if phase == "OBSERVATION":
        _require(type(frame) is bytes)
        context = json.loads(frame)
        safety, binding = context["safety_facts"], context["binding"]
        _require(value["context_sha256"] == hashlib.sha256(frame).hexdigest()
                 and value["intent_sha256"] == context["intent_sha256"]
                 and value["safety_facts_sha256"] == context["safety_facts_sha256"])
    else:
        _require(type(approval) is dict)
        safety = approval["current_takeover_evidence"]
        binding = {key:approval[key] for key in BIND_KEYS}
        _require(all(value[key] == approval[key] for key in fields)
                 and value["current_takeover_facts_sha256"] == approval["current_takeover_facts_sha256"])
    facts = value["current_takeover_facts"]
    _validate_current_facts(facts, safety, binding)
    _require(value["current_takeover_facts_sha256"] == _sha(facts))
    if phase == "FINAL":
        _require(facts["account_facts"]["collateral_atoms"] == approval["cash_atoms"], "CASH_BUDGET_MISMATCH")
    return facts
