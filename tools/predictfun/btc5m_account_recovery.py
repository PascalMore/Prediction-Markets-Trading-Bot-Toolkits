"""Pure qualification of settled orders after recognized account/inventory stops.

No network, signing, processes or persistence. A new proof never repairs the
old incomplete final and never establishes current account availability.
"""
import datetime as dt
import hashlib
import re
from pathlib import Path
from typing import Any

import btc5m_live_events as live

_1D6A_PLANES = frozenset({"signer", "venue", "chain", "guard"})
_1D6A_WRITER_KEYS = "plane writer_id capability"
_1D6A_WINDOW_KEYS = "run_id risk_window_id authorization_ref account_identity"
_1D6A_ASCII_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
_1D6A_LOSS_ATOMS = 20 * 10**18


def _check_1d6a_risk_bounds(manifest: dict) -> None:
    """Reject malformed or exhausted carried risk before any slot can run."""
    upper_bound = manifest.get("U_old_atoms")
    limit = manifest.get("L_old_atoms")
    live.require(type(upper_bound) is int and type(limit) is int
                 and 0 < upper_bound < limit == _1D6A_LOSS_ATOMS,
                 "CHECKPOINT_OLD_RISK")


def _1d6a_object(value: Any) -> dict[str, Any]:
    if type(value) is not dict:
        raise live.LiveInvalid()
    return value


def _1d6a_id(value: Any) -> str:
    live.require(type(value) is str and _1D6A_ASCII_ID.fullmatch(value) is not None)
    return value


def _1d6a_time(value: Any) -> dt.datetime:
    live.require(type(value) is str and value.isascii() and value.endswith("Z"))
    return live.timestamp(value)


def _1d6a_writer(record: dict) -> tuple[str, str, str]:
    plane, writer, capability = (_1d6a_id(record[key]) for key in _1D6A_WRITER_KEYS.split())
    live.require(plane in _1D6A_PLANES and ((writer == "none") == (capability == "none")))
    return plane, writer, capability


def _1d6a_window(record: dict, binding: dict) -> None:
    for key in ("run_id", "risk_window_id", "authorization_ref"):
        live.require(_1d6a_id(record[key]) == binding[key])
    identity = record["account_identity"]
    live.exact(identity, live.ACCOUNT_ID_KEYS)
    live.require(type(identity["chain_id"]) is int and identity["chain_id"] == 56
                 and identity == binding["account_identity"])
    for key in identity.keys() - {"chain_id"}:
        _1d6a_id(identity[key])


def _check_1d6a_exclusive_control(evidence: Any, *, binding: dict, expected_digest: str,
                                 control_plane_id: str, operator_id: str, now: dt.datetime,
                                 required_from: dt.datetime, required_until: dt.datetime) -> None:
    """Check the projection bound by an independently verified deployment approval.

    The caller must supply authority and coverage from that approval, not the manifest,
    and decode the manifest with the strict duplicate-rejecting reader. This consistency
    check does not establish the origin or completeness of an unapproved inventory.
    """
    live.exact(evidence, _1D6A_WINDOW_KEYS + " schema control_plane_id effective_at_utc "
               "valid_until_utc inventory receipts")
    _1d6a_window(evidence, binding)
    live.require(evidence["schema"] == "btc5m-1d6a-exclusive-control.v1"
                 and _1d6a_id(evidence["control_plane_id"]) == control_plane_id)
    effective = _1d6a_time(evidence["effective_at_utc"])
    expires = _1d6a_time(evidence["valid_until_utc"])
    live.require(effective <= required_from <= now < expires and now < required_until <= expires)
    inventory, receipts = evidence["inventory"], evidence["receipts"]
    live.require(type(inventory) is list and type(receipts) is list)
    expected = set()
    for item in inventory:
        entry = _1d6a_object(item)
        live.exact(entry, _1D6A_WRITER_KEYS)
        key = _1d6a_writer(entry)
        live.require(key[1] != "none" and key not in expected)
        expected.add(key)
    expected.update((plane, "none", "none") for plane in _1D6A_PLANES - {k[0] for k in expected})

    seen, receipt_ids = set(), set()
    for item in receipts:
        common = (_1D6A_WRITER_KEYS + " " + _1D6A_WINDOW_KEYS
                  + " source_id receipt_id kind state effective_at_utc")
        receipt = _1d6a_object(item)
        kind = receipt.get("kind")
        if kind == "exclusive_grant":
            live.exact(receipt, common + " controller_id")
        elif kind in ("revocation", "disablement"):
            live.exact(receipt, common + " cutoff_at_utc terminated_at_utc in_flight_count")
        elif kind == "empty_inventory":
            live.exact(receipt, common)
        else:
            raise live.LiveInvalid()
        key = _1d6a_writer(receipt)
        _1d6a_window(receipt, binding)
        receipt_id = _1d6a_id(receipt["receipt_id"])
        applied = _1d6a_time(receipt["effective_at_utc"])
        live.require(_1d6a_id(receipt["source_id"]) == control_plane_id
                     and receipt_id not in receipt_ids and applied <= effective
                     and key in expected and key not in seen)
        if kind == "empty_inventory":
            live.require(key[1] == "none" and receipt["state"] == "empty")
        elif kind == "exclusive_grant":
            live.require(key[1] != "none" and receipt["state"] == "exclusive"
                         and _1d6a_id(receipt["controller_id"]) == operator_id)
        else:
            state = "revoked" if kind == "revocation" else "disabled"
            live.require(key[1] != "none" and receipt["state"] == state
                         and type(receipt["in_flight_count"]) is int
                         and receipt["in_flight_count"] == 0
                         and _1d6a_time(receipt["cutoff_at_utc"]) <= applied
                         and _1d6a_time(receipt["cutoff_at_utc"])
                         <= _1d6a_time(receipt["terminated_at_utc"]) <= effective)
        seen.add(key)
        receipt_ids.add(receipt_id)
    live.require(seen == expected and hashlib.sha256(live.canonical(evidence)).hexdigest()
                 == expected_digest)


def _decode_1d6a_manifest(raw: bytes, approval: dict, *, binding: dict, now: dt.datetime,
                          required_from: dt.datetime, required_until: dt.datetime) -> dict:
    """Bind raw manifest bytes and projection to the already authenticated approval.

    This is not the approval reader or full checkpoint qualification; callers must
    also validate the anchor, reconciliation history, deployment and native pins.
    """
    length = approval.get("checkpoint_manifest_bytes")
    live.require(type(length) is int and 0 < length == len(raw) <= 1024 * 1024
                 and hashlib.sha256(raw).hexdigest() == approval.get("checkpoint_manifest_sha256"))
    manifest = _1d6a_object(live.strict_json(raw))
    for key in _1D6A_WINDOW_KEYS.split():
        live.require(key in approval and key in manifest and manifest[key] == approval[key])
    _1d6a_window(approval, binding)
    _1d6a_window(manifest, binding)
    _check_1d6a_exclusive_control(
        manifest.get("exclusive_control"), binding=binding,
        expected_digest=_1d6a_id(approval.get("exclusive_control_sha256")),
        control_plane_id=_1d6a_id(approval.get("control_plane_id")),
        operator_id=_1d6a_id(approval.get("operator_id")), now=now,
        required_from=required_from, required_until=required_until)
    _check_1d6a_risk_bounds(manifest)
    return manifest


_1D6A_OLD_RUN = "btc5m-live-1d6a37813fbe4b7e"
_1D6A_RUN_PREFIX = "btc5m-live-1d6a-cp-"
_1D6A_AUTH_PREFIX = "1d6a-cp-"
_1D6A_BUDGET_ATOMS = 66872000000000000002
_1D6A_USDT = "0x55d398326f99059ff775485246999027b3197955"
_1D6A_PREFIX = {
    "number": 136428933,
    "hash": "0xb55407bab449c32f3acc5ac9b26a20718e2169cf75d4a3510066169d90267487",
    "cash_atoms": 87644512986227323800,
    "anchor_atoms": 92309112986227323800,
    "bridge_sha256": "1e95ec6f9720f7c9f50c7a2e4575564b9da08d4a382fcaa5ac8e86379fdd43ce",
    "prefix_sha256": "d8c4162cbe9b53588a934806a990402d949cb2d8442898ba6feea7db767c5668",
}


def _check_1d6a_declared_views(manifest: dict) -> None:
    checkpoint = manifest["C"]
    orders = manifest["declared_orders"]
    order_rank = {order: index for index, order in enumerate(orders)}
    expiries = manifest["signed_expiries"]
    live.require(type(expiries) is list and 0 < len(expiries) == len(orders))
    for order, row in zip(orders, expiries):
        live.exact(row, "order_hash maker signer market_id token_id side exchange expiration "
                        "original_signed_order_sha256")
        live.require(row["order_hash"] == order
                     and all(type(row[key]) is str and re.fullmatch(r"0x[0-9a-f]{40}", row[key])
                             is not None for key in ("maker", "signer", "exchange"))
                     and type(row["market_id"]) is int and 0 < row["market_id"] < 2**64
                     and type(row["token_id"]) is str
                     and re.fullmatch(r"0|[1-9][0-9]{0,77}", row["token_id"]) is not None
                     and int(row["token_id"]) < 2**256
                     and type(row["side"]) is int and row["side"] in (0, 1)
                     and type(row["expiration"]) is int and 0 < row["expiration"] < 2**63
                     and type(row["original_signed_order_sha256"]) is str
                     and live.DIGEST.fullmatch(row["original_signed_order_sha256"]) is not None)
    keys = manifest["state_keys"]
    receipts = manifest["declared_receipts"]
    live.require(type(keys) is list and type(receipts) is list)
    state_rows = set()
    for key in keys:
        live.exact(key, "kind order_hash market_id token_id is_neg_risk is_yield_bearing")
        kind, order, market, token, neg, yld = (key[field] for field in (
            "kind", "order_hash", "market_id", "token_id", "is_neg_risk", "is_yield_bearing"))
        live.require(kind in ("registry", "inventory", "order_status", "valid_nonce")
                     and type(order) is str and order in order_rank
                     and type(market) is int and 0 < market < 2**64
                     and type(token) is str and re.fullmatch(r"0|[1-9][0-9]{0,77}", token)
                     is not None and int(token) < 2**256
                     and type(neg) is bool and type(yld) is bool)
        row = (kind, order, market, token, neg, yld)
        live.require(row not in state_rows)
        state_rows.add(row)

    previous = (-1, -1)
    block_hashes, last_logs, txs = {}, {}, set()
    identity = "transactionHash transactionIndex blockNumber blockHash"
    for row in receipts:
        live.exact(row, "tx_hash block_number block_hash tx_index order_hashes source_evidence_sha256 receipt")
        tx, number, block, index = (row[name] for name in ("tx_hash", "block_number", "block_hash", "tx_index"))
        live.require(type(tx) is str and re.fullmatch(r"0x[0-9a-f]{64}", tx) is not None
                     and tx not in txs and type(number) is int and 0 <= number <= checkpoint["number"]
                     and type(block) is str and re.fullmatch(r"0x[0-9a-f]{64}", block) is not None
                     and (number < checkpoint["number"] or block == checkpoint["hash"])
                     and type(index) is int and 0 <= index < 2**64 and previous < (number, index)
                     and block_hashes.setdefault(number, block) == block
                     and row["source_evidence_sha256"] == manifest["coverage"]["evidence_sha256"])
        orders = row["order_hashes"]
        live.require(type(orders) is list and bool(orders)
                     and all(type(order) is str and order in order_rank for order in orders))
        ranks = [order_rank[order] for order in orders]
        live.require(all(left < right for left, right in zip(ranks, ranks[1:])))
        receipt = row["receipt"]
        live.exact(receipt, identity + " status logs")
        fields = dict(zip(identity.split(), (tx, hex(index), hex(number), block)))
        live.require(receipt["status"] == "0x1" and type(receipt["logs"]) is list
                     and all(receipt[key] == value for key, value in fields.items()))
        for log in receipt["logs"]:
            live.exact(log, identity + " removed logIndex address topics data")
            log_index = log["logIndex"]
            address, topics, data = log["address"], log["topics"], log["data"]
            live.require(log["removed"] is False
                         and all(log[key] == value for key, value in fields.items())
                         and type(log_index) is str and re.fullmatch(r"0x(?:0|[1-9a-f][0-9a-f]{0,15})", log_index)
                         is not None and int(log_index, 16) > last_logs.get(number, -1)
                         and type(address) is str and re.fullmatch(r"0x[0-9a-f]{40}", address) is not None
                         and type(topics) is list and len(topics) <= 4
                         and all(type(topic) is str and re.fullmatch(r"0x[0-9a-f]{64}", topic)
                                 is not None for topic in topics)
                         and type(data) is str and re.fullmatch(r"0x(?:[0-9a-f]{2})*", data) is not None)
            last_logs[number] = int(log_index, 16)
        previous = (number, index)
        txs.add(tx)


def _qualify_1d6a(approval_raw: bytes, manifest_raw: bytes, *, binding: dict,
                  expected: dict, now: dt.datetime, required_until: dt.datetime) -> dict:
    """Validate protected approval and its independently checked checkpoint projection."""
    approval = _1d6a_object(live.strict_json(approval_raw))
    binding_keys = ("old_run_id old_guard_sha256 old_activation_sha256 deployment_id "
                    "candidate_sha256 public_config_sha256 reconcile_sha256 controller_sha256 "
                    "budget_atoms usdt_address")
    live.exact(approval, _1D6A_WINDOW_KEYS + " " + binding_keys +
               " schema effective_at_utc valid_until_utc control_plane_id operator_id "
               "independent_reviewer_id exclusive_control_sha256 checkpoint_manifest_bytes "
               "checkpoint_manifest_sha256")
    live.require(approval["schema"] == "btc5m-1d6a-checkpoint-approval.v1"
                 and _1d6a_time(approval["effective_at_utc"]) <= now < required_until
                 <= _1d6a_time(approval["valid_until_utc"]))
    for key in binding_keys.split():
        live.require(approval[key] == expected[key])
    independent = _1d6a_id(approval["independent_reviewer_id"])
    live.require(independent != _1d6a_id(approval["operator_id"]))
    manifest = _decode_1d6a_manifest(manifest_raw, approval, binding=binding, now=now,
                                    required_from=now, required_until=required_until)
    live.exact(manifest, _1D6A_WINDOW_KEYS + " " + binding_keys +
               " schema exclusive_control P C cash_C U_old_atoms L_old_atoms "
               " independent_review declared_orders coverage state_keys declared_receipts signed_expiries"
               " slot_public_config_sha256")
    live.require(manifest["schema"] == "btc5m-1d6a-checkpoint.v1")
    slot_digest = manifest["slot_public_config_sha256"]
    live.require(type(slot_digest) is str and live.DIGEST.fullmatch(slot_digest) is not None,
                 "CHECKPOINT_SLOT_CONFIG")
    for key in binding_keys.split():
        live.require(manifest[key] == expected[key])
    review = manifest["independent_review"]
    live.exact(review, "reviewer_id evidence_sha256 valid_until_utc")
    live.require(review["reviewer_id"] == independent
                 and live.DIGEST.fullmatch(_1d6a_id(review["evidence_sha256"])) is not None
                 and required_until <= _1d6a_time(review["valid_until_utc"]))
    live.require(manifest["P"] == _1D6A_PREFIX)
    checkpoint = manifest["C"]
    live.exact(checkpoint, "chain number hash timestamp")
    live.require(type(checkpoint["chain"]) is int and checkpoint["chain"] == 56
                 and type(checkpoint["number"]) is int
                 and _1D6A_PREFIX["number"] <= checkpoint["number"] < 2**64
                 and re.fullmatch(r"0x[0-9a-f]{64}", _1d6a_id(checkpoint["hash"])) is not None)
    age = now - _1d6a_time(checkpoint["timestamp"])
    live.require(dt.timedelta() <= age < dt.timedelta(seconds=60), "CHECKPOINT_STALE")
    orders = manifest["declared_orders"]
    live.require(type(orders) is list and len(orders) <= 256
                 and all(type(order) is str and re.fullmatch(r"0x[0-9a-f]{64}", order)
                         for order in orders) and len(set(orders)) == len(orders))
    coverage = manifest["coverage"]
    live.exact(coverage, "ordered_legs_sha256 evidence_bytes evidence_sha256 "
                         "debit_atoms credit_atoms cash_fee_atoms")
    for key in ("ordered_legs_sha256", "evidence_sha256"):
        live.require(live.DIGEST.fullmatch(_1d6a_id(coverage[key])) is not None)
    for key in ("evidence_bytes", "debit_atoms", "credit_atoms", "cash_fee_atoms"):
        live.require(type(coverage[key]) is int and 0 <= coverage[key] < 2**128)
    debit, credit, fees = (coverage[key] for key in ("debit_atoms", "credit_atoms", "cash_fee_atoms"))
    cash = manifest["cash_C"]
    live.require(coverage["evidence_bytes"] > 0 and type(cash) is int
                 and _1D6A_BUDGET_ATOMS <= cash < 2**128
                 and cash == _1D6A_PREFIX["cash_atoms"] + credit - debit - fees
                 and 6938200000000000000 + debit + fees <= manifest["U_old_atoms"],
                 "CHECKPOINT_CASH_BASIS")
    _check_1d6a_declared_views(manifest)
    return manifest


LEGACY_BINARY_SHA256 = "1d693ed2d00795f9c958eb22d43410b0c4d1f1ad46fe88ce61efc8d49107b792"
LEGACY_FILES_SHA256 = "6de472f32a0076c26ba1888844b5c91c2468f0aa092144d769bc9d5e0e820238"
SETTLED_BINARY_SHA256 = "9e437aa8fc047bbeccc60d5895e9d3418848819e7be9b16bf080fb2b4fbd78e3"
SETTLED_FILES_SHA256 = "83b07c5e21547216526189db6d111b82a8b7140c4a5dd17b9394a7e9e745d960"

SETTLED_DATA_RUN = "btc5m-live-6f81c6cf5f724702"
SETTLED_DATA_GAS = ("data/reports/2026-11-27-btc5m-data-unavailable-stop/evidence/"
                    "takeover-gas-6f81c6cf5f724702/chain-audit-projection.json")
SETTLED_DATA_GAS_SHA256 = "7d0e49b72b0cab4064f0066624fce8787c3cd5b920bc0363dee08f4f695f6eb8"


READ_UNAVAILABLE_BINARY_SHA256 = "bee8cbc4ab916133dcf2bd86306c65d0d0923d1009f2300880601c506e652dd1"
READ_UNAVAILABLE_FILES_SHA256 = "c43ab1fcfa475880520420aa5422e3c7bdc376c88f7aee0c6485f00ff31fd662"


def known_read_unavailable(ended: dict) -> bool:
    """Recognize only the audited, normal-exit, null-detail read stop envelope."""
    return (ended.get("audit_complete") is True and ended.get("cash_complete") is False
            and ended.get("execution_complete") is False and ended.get("takeover_required") is True
            and ended.get("incomplete_reason") == "FACT_INCOMPLETE"
            and "incomplete_detail" in ended and ended["incomplete_detail"] is None
            and ended.get("exit_facts") == {"child_returncode": 0, "child_signal": None,
                "forced_cleanup": False, "launcher_exit": 0, "stop_reason": "READ_UNAVAILABLE"})


def known_ended(ended: dict) -> bool:
    """Recognize supported envelopes; qualify still binds each to exact sources."""
    return (ended.get("audit_complete") is True
            and ended.get("cash_complete") is False
            and ended.get("execution_complete") is False
            and ended.get("takeover_required") is True
            and ended.get("incomplete_reason") == "FACT_INCOMPLETE"
            and ended.get("incomplete_detail") in ("UNKNOWN", "INVENTORY_MISMATCH")
            and ended.get("exit_facts") == {"child_returncode": 0, "child_signal": None,
                "forced_cleanup": False, "launcher_exit": 0, "stop_reason": "RECONCILIATION_REQUIRED"})


def _execution_facts(execution: dict) -> dict:
    """Project all original execution fields except receipt time and generation."""
    return {key: value for key, value in execution.items() if key not in ("observed_at", "generation")}


def _check_tail(checkpoint: Any, event: dict, tail: list[dict], relations: Any,
                stop_detail: str | None = "UNKNOWN",
                stop_reason: str = "RECONCILIATION_REQUIRED") -> None:
    """Require every event after reconciliation to carry no new economic fact."""
    live.require(bool(tail) and tail[-1] == relations.final
                 and all(frame["event_seq"] == checkpoint.seq + index for index, frame in enumerate(tail, 1))
                 and tail[-1]["event_seq"] == relations.seq
                 and set(relations.attempts) == set(checkpoint.attempts)
                 and relations.claims == checkpoint.claims)
    generations = {key: item["execution"]["generation"] for key, item in checkpoint.attempts.items()
                   if item["execution"] is not None}
    stops = 0
    for frame in tail:
        kind, payload, accounting = frame["event_kind"], frame["payload"], frame["accounting"]
        live.require(not accounting["loss_latched"] and accounting["reserved"] == "0"
                     and accounting["cost"] == "0" and accounting["pending_claim_value"] is None)
        if accounting["status"] == "COMPLETE":
            live.require({k: v for k, v in accounting.items() if k != "mark_time"}
                         == {k: v for k, v in event["accounting"].items() if k != "mark_time"})
        else:
            live.require(accounting["status"] == "INCOMPLETE" and accounting["reason"] == "FACT_INCOMPLETE")
        if kind == "execution":
            key = payload["attempt_id"]
            live.require(key in generations and all(int(value) == 0 for value in payload["delta"].values())
                         and _execution_facts(payload) == _execution_facts(checkpoint.attempts[key]["execution"])
                         and payload["generation"] >= generations[key])
            generations[key] = payload["generation"]
        elif kind == "decision":
            decision = payload["decision"]
            live.require(stops == 0 and decision["phase"] == "EVALUATE"
                         and decision["candidate_id"] is None and decision["selected_token"] is None)
        elif kind == "stop":
            live.require(payload["reason"] == stop_reason
                         and payload["stop_detail"] == stop_detail and stops == 0)
            stops += 1
        elif kind == "recovery":
            live.require(stops == 1 and payload == {"policy": "COLD_START_REFUSE",
                         "reason": stop_reason, "state": "HANDOFF"})
        elif kind == "final":
            live.require(stops == 1 and frame == tail[-1])
        else:
            live.require(False)
    live.require(stops == 1)
    for key, before in checkpoint.attempts.items():
        after = relations.attempts[key]
        live.require({k: v for k, v in before.items() if k != "execution"}
                     == {k: v for k, v in after.items() if k != "execution"})
        if before["execution"] is not None:
            live.require(_execution_facts(before["execution"]) == _execution_facts(after["execution"])
                         and after["execution"]["generation"] == generations[key])


def qualify_read_unavailable(*, started: dict, ended: dict, relations: Any, checkpoint: Any,
            checkpoint_event: dict, tail: list[dict], old_native: dict,
            old_params: dict, seed: dict, initial: dict | None, prefix: list[dict]) -> dict:
    """Qualify the pinned zero-fill read stop, never a repaired historical final.

    The caller has replayed the entire canonical prefix through LiveRelations
    and bound native/seed/public C0. Only fresh complete reads may admit a run.
    """
    candidate = started["candidate_identity"]
    live.require(known_read_unavailable(ended)
                 and candidate["binary_sha256"] == READ_UNAVAILABLE_BINARY_SHA256
                 and hashlib.sha256(live.canonical(candidate["files"])).hexdigest() == READ_UNAVAILABLE_FILES_SHA256
                 and checkpoint is not None and initial is not None and relations.final is not None)
    live.require(relations.final["payload"] == {
        "audit_complete": True, "cash_complete": False, "execution_complete": False,
        "positions": [], "run_status": "INCOMPLETE", "stop_detail": None,
        "stop_reason": "READ_UNAVAILABLE", "takeover_required": True, "unresolved": []}
        and not relations.latched and not checkpoint.latched and not checkpoint.stopped
        and not checkpoint.cash_pending and not relations.cash_pending
        and checkpoint.claims == relations.claims == {}
        and checkpoint.positions == relations.positions == []
        and checkpoint.reconciled_open_hashes == relations.reconciled_open_hashes == [])
    budget, account = old_params["budget"], old_native["account"]
    live.require(type(seed.get("committed_budget_atoms")) is int
                 and seed["committed_budget_atoms"] == budget and budget > 0
                 and account.get("positions") == []
                 and all(type(account.get(key)) is list for key in ("claimed_win", "settled_zero"))
                 and initial["event_kind"] == "reconciliation"
                 and initial["payload"]["scope"] == "STARTUP"
                 and initial["payload"]["complete"] is True
                 and not initial["payload"]["foreign_risk"]
                 and initial["payload"]["positions"] == initial["payload"]["open_hashes"] == []
                 and initial["payload"]["collateral_atoms"] == account["collateral_atoms"]
                 and initial["accounting"]["cash"] == str(budget))
    snapshot, accounting = checkpoint_event["payload"], checkpoint_event["accounting"]
    live.require(checkpoint_event["event_kind"] == "reconciliation"
                 and checkpoint_event["event_seq"] == checkpoint.seq
                 and snapshot["scope"] == "RUNTIME" and snapshot["complete"] is True
                 and not snapshot["foreign_risk"] and snapshot["open_hashes"] == snapshot["positions"] == []
                 and snapshot["collateral_atoms"] == account["collateral_atoms"]
                 and accounting["status"] == "COMPLETE" and accounting["reason"] == "NONE"
                 and all(accounting[key] == str(budget) for key in ("cash", "nav", "available"))
                 and all(accounting[key] == "0" for key in ("cost", "reserved", "realized", "unrealized", "net_pnl")))
    _check_tail(checkpoint, checkpoint_event, tail, relations, None, "READ_UNAVAILABLE")
    # Never let a healthy last checkpoint erase earlier unknown execution,
    # fees, inventory or payouts. Transient MAY_HAVE_SUBMITTED/UNKNOWN is the
    # producer's send intent; every such owner must end as ACCEPTED + Final ZERO.
    live.require(len(prefix) == relations.seq and prefix[-1] == relations.final
                 and all(frame["event_seq"] == index for index, frame in enumerate(prefix, 1)))
    for frame in prefix:
        payload, book, kind = frame["payload"], frame["accounting"], frame["event_kind"]
        live.require(not book["loss_latched"] and book["cost"] == "0"
                     and book["pending_claim_value"] is None and kind != "payout")
        for key in ("cash", "nav"):
            live.require(book[key] is None or book[key] == str(budget))
        for key in ("realized", "unrealized", "net_pnl"):
            live.require(book[key] in (None, "0"))
        if kind == "execution":
            live.require(payload["quantity_class"] == "ZERO" and payload["pages_complete"] is True
                         and payload["gross_q_atoms"] == payload["accounting_gross_q_atoms"] == "0"
                         and payload["final_gross_q_atoms"] in (None, "0")
                         and all(value == "0" for value in payload["delta"].values())
                         and all(fact == {"atoms": "0", "coverage_gross_atoms": "0",
                                          "reason": "NONE", "status": "KNOWN"}
                                 for name, fact in payload["facts"].items() if name != "vwap"))
        elif kind == "reconciliation" and payload["complete"]:
            live.require(not payload["foreign_risk"] and payload["positions"] == []
                         and payload["collateral_atoms"] == account["collateral_atoms"])
    zero_orders = []
    for key, attempt in checkpoint.attempts.items():
        if checkpoint._zero_risk_unsent(attempt):
            live.require(attempt["hash"] not in seed["declared_orders"])
            continue
        execution = attempt["execution"]
        live.require(attempt["submission"] == "ACCEPTED" and attempt["hash"] is not None
                     and attempt["venue"] is not None and attempt["remaining"] == 0
                     and attempt["hash"] not in seed["declared_orders"]
                     and execution is not None and checkpoint._execution_closed(execution)
                     and execution["quantity_class"] == "ZERO"
                     and execution["gross_q_atoms"] == execution["final_gross_q_atoms"] == "0"
                     and execution["signed_hash"] == attempt["hash"]
                     and execution["venue_order_id"] == attempt["venue"]
                     and checkpoint.reconciled_generations.get(key) == execution["generation"]
                     and all(value == 0 for value in attempt["applied"].values()))
        zero_orders.append({"signed_hash": attempt["hash"], "venue_order_id": attempt["venue"],
            "market_id": attempt["identity"][0], "token": attempt["identity"][1],
            "checkpoint_generation": execution["generation"],
            "final_generation": relations.attempts[key]["execution"]["generation"]})
    live.require(bool(zero_orders))
    return {"proof_kind": "READ_UNAVAILABLE_ZERO_FILL_PLUS_FRESH_NATIVE_REQUIRED",
            "old_run_id": started["run_id"], "old_stop_detail": None, "old_final_preserved": True,
            "checkpoint_event_seq": checkpoint.seq, "final_event_seq": relations.seq,
            "prior_budget_atoms": str(budget), "next_budget_atoms": str(budget),
            "gross_spend_atoms": "0", "net_loss_atoms": "0", "confirmed_window_claim_atoms": "0",
            "economic_orders": [], "zero_fill_orders": zero_orders,
            "window_order_hashes": [item["signed_hash"] for item in zero_orders],
            "expected_history": {key: list(account[key]) for key in ("claimed_win", "settled_zero")}}


R20_BINARY_SHA256 = "e7528b592527f362e1442a0aa35fea66ebc5aee9d39042bbe5dde76f6bd2ff6c"
R20_FILES_SHA256 = "550a1de3da75615795aa34e081f73d050d1b2bf1a5d538b897c8354fd9db8785"


def known_r20_fact_incomplete(ended: dict) -> bool:
    """Match the R20 stop envelope; the leaf separately verifies the deployment."""
    return (ended.get("audit_complete") is True and ended.get("cash_complete") is False
            and ended.get("execution_complete") is False and ended.get("takeover_required") is True
            and ended.get("incomplete_reason") == ended.get("incomplete_detail") == "FACT_INCOMPLETE"
            and ended.get("exit_facts") == {"child_returncode": 0, "child_signal": None,
                "forced_cleanup": False, "launcher_exit": 0, "stop_reason": "FACT_INCOMPLETE"})


def _r20_unproven(execution: dict, final: dict) -> bool:
    """An observation may forget only settlement, not add or revise a fact."""
    changed = {"closure", "pages_complete", "final_gross_q_atoms",
               "reason", "facts", "delta", "observed_at", "generation"}
    unknown = {"atoms": None, "coverage_gross_atoms": final["gross_q_atoms"],
               "reason": "FACT_INCOMPLETE", "status": "UNKNOWN"}
    return (execution["closure"] == "UNPROVEN" and execution["pages_complete"] is False
            and execution["gross_q_atoms"] not in (None, "0")
            and execution["final_gross_q_atoms"] is None and execution["reason"] == "FACT_INCOMPLETE"
            and execution["settlement_status"] == "MATCHED"
            and all(value is None for value in execution["delta"].values())
            and all(execution[key] == final[key] for key in execution.keys() - changed)
            and execution["facts"] == {**final["facts"], "net_cash": unknown, "net_inventory": unknown})


def _check_r20_tail(checkpoint: Any, event: dict, tail: list[dict], relations: Any) -> None:
    live.require(bool(tail) and tail[-1] == relations.final and relations.stop_reason == "FACT_INCOMPLETE"
                 and not relations.cash_pending and relations.claims == checkpoint.claims
                 and relations.positions == relations.reconciled_open_hashes == []
                 and relations.reconciled_generations == checkpoint.reconciled_generations
                 and checkpoint.attempts.keys() == relations.attempts.keys())
    generations = dict(checkpoint.reconciled_generations)
    degraded_seq = None
    stopped = handed_off = False
    for frame in tail:
        kind, payload, book = frame["event_kind"], frame["payload"], frame["accounting"]
        live.require(not book["loss_latched"] and book["cost"] == book["reserved"] == "0"
                     and book["pending_claim_value"] is None)
        if book["status"] == "COMPLETE":
            live.require({key: value for key, value in book.items() if key != "mark_time"}
                         == {key: value for key, value in event["accounting"].items() if key != "mark_time"})
        else:
            live.require(book["status"] == "INCOMPLETE" and book["reason"] == "FACT_INCOMPLETE"
                         and all(book[key] is None for key in
                                 ("cash", "nav", "available", "realized", "unrealized", "net_pnl")))
        if kind == "execution":
            key = payload["attempt_id"]
            live.require(not handed_off and key in generations and payload["generation"] >= generations[key])
            before = checkpoint.attempts[key]["execution"]
            if payload["closure"] == "FINAL":
                omitted = {"observed_at", "generation", "delta"}
                live.require(all(value == "0" for value in payload["delta"].values())
                             and all(payload[name] == before[name] for name in payload.keys() - omitted))
            else:
                live.require(_r20_unproven(payload, before))
                if degraded_seq is None:
                    degraded_seq = frame["event_seq"]
            generations[key] = payload["generation"]
        elif kind == "decision":
            decision = payload["decision"]
            live.require(not stopped and decision["phase"] == "EVALUATE"
                         and decision["candidate_id"] is None and decision["selected_token"] is None)
        elif kind == "stop":
            live.require(not stopped and degraded_seq == frame["event_seq"] - 1
                         and payload["reason"] == payload["stop_detail"] == "FACT_INCOMPLETE"
                         and payload["takeover_required"] is True)
            stopped = True
        elif kind == "recovery":
            live.require(stopped and not handed_off and payload == {"policy": "COLD_START_REFUSE",
                         "reason": "FACT_INCOMPLETE", "state": "HANDOFF"})
            handed_off = True
        else:
            live.require(stopped and handed_off and kind == "final" and frame == tail[-1])
    live.require(stopped and handed_off)
    for key, before in checkpoint.attempts.items():
        after = relations.attempts[key]
        live.require({name: value for name, value in before.items() if name != "execution"}
                     == {name: value for name, value in after.items() if name != "execution"})


def _r20_prior_claims(history: dict) -> int:
    """Validate the old native settlement records before using their cash."""
    tokens, claimed = set(), 0
    for group, records in history.items():
        positive = group == "claimed_win"
        for record in records:
            live.exact(record, "market_id token oracle_status outcome_status payout_millionths trading_status"
                       + (" inventory_atoms claim_atoms" if positive else ""))
            token = record["token"]
            live.require(type(record["market_id"]) is int and record["market_id"] > 0
                         and type(token) is str and token.isascii() and token.isdecimal() and int(token) > 0
                         and token not in tokens and record["oracle_status"] == "RESOLVED"
                         and record["trading_status"] == "CLOSED"
                         and record["outcome_status"] == ("WON" if positive else "LOST")
                         and type(record["payout_millionths"]) is int
                         and record["payout_millionths"] == (1000000 if positive else 0))
            tokens.add(token)
            if positive:
                amount = record["claim_atoms"]
                live.require(type(amount) is str and amount.isascii() and amount.isdecimal()
                             and int(amount) > 0 and record["inventory_atoms"] == amount)
                claimed += int(amount)
    return claimed


def qualify_r20(*, started: dict, ended: dict, relations: Any, checkpoint: Any,
                checkpoint_event: dict | None, tail: list[dict], old_native: dict,
                old_params: dict, seed: dict, initial: dict | None) -> dict:
    """Recover only the R20 post-Final reread stop, subject to double fresh proof."""
    candidate = started["candidate_identity"]
    live.require(known_r20_fact_incomplete(ended) and candidate["binary_sha256"] == R20_BINARY_SHA256
                 and len(candidate["files"]) == 95
                 and hashlib.sha256(live.canonical(candidate["files"])).hexdigest() == R20_FILES_SHA256)
    return _qualify_settled(started=started, ended=ended, relations=relations, checkpoint=checkpoint,
                            checkpoint_event=checkpoint_event, tail=tail, old_native=old_native,
                            old_params=old_params, seed=seed, initial=initial, r20=True)


def qualify(*, started: dict, ended: dict, relations: Any, checkpoint: Any,
            checkpoint_event: dict | None, tail: list[dict], old_native: dict,
            old_params: dict, seed: dict, initial: dict | None) -> dict:
    """Qualify the original account and settled-inventory envelopes."""
    return _qualify_settled(started=started, ended=ended, relations=relations, checkpoint=checkpoint,
                            checkpoint_event=checkpoint_event, tail=tail, old_native=old_native,
                            old_params=old_params, seed=seed, initial=initial, r20=False)


def qualify_settled_data(*, started: dict, ended: dict, relations: Any,
                         checkpoint_event: dict | None, initial: dict | None,
                         old_native: dict, old_params: dict, seed: dict,
                         gas_raw: bytes, sources: dict[str, str]) -> dict:
    """Qualify just the frozen settled stop; neither finish it nor admit live risk."""
    gas_digest = hashlib.sha256(gas_raw).hexdigest()
    live.require(gas_digest == SETTLED_DATA_GAS_SHA256 and started["run_id"] == SETTLED_DATA_RUN)
    gas = live.strict_json(gas_raw)
    payer = started["account_identity"]["signer_address"].lower()
    live.require(gas["source_sha256"] == sources and gas["run_id"] == SETTLED_DATA_RUN
                 and gas["payer_binding_sha256"] == hashlib.sha256(payer.encode()).hexdigest()
                 and gas["chain_id"] == started["account_identity"]["chain_id"] == 56
                 and gas["scope"] == "DIRECT_BSC_L1_TRANSACTION_FEES_OF_ENROLLED_SIGNER_ONLY")
    if initial is None or checkpoint_event is None or relations.final is None:
        raise live.LiveInvalid()
    live.require(not relations.latched and not relations.cash_pending
                 and relations.positions == relations.reconciled_open_hashes == [])
    final = relations.final["payload"]
    book = relations.final["accounting"]
    live.require(final == {"audit_complete": True, "cash_complete": True, "execution_complete": True,
                           "positions": [], "run_status": "STOPPED", "stop_detail": None,
                           "stop_reason": "DATA_UNAVAILABLE", "takeover_required": True, "unresolved": []}
                 and ended["exit_facts"] == {"child_returncode": 0, "child_signal": None,
                     "forced_cleanup": False, "launcher_exit": 0, "stop_reason": "DATA_UNAVAILABLE"}
                 and book["gas_status"] == "NOT_MEASURED" and book["gas_paid_atoms"] is None
                 and book["status"] == "COMPLETE" and book["reason"] == "NONE"
                 and not book["loss_latched"] and book["pending_claim_value"] is None
                 and book["cost"] == book["reserved"] == book["unrealized"] == "0")
    account = old_native["account"]
    history = {key: list(account[key]) for key in ("claimed_win", "settled_zero")}
    prior_claims = _r20_prior_claims(history)
    budget, orders = old_params["budget"], seed["declared_orders"]
    opening = initial["payload"]
    live.require(len(orders) == len(set(orders)) == 25 and seed["committed_budget_atoms"] == budget
                 and orders == old_native["reconciliation"]["declared_orders"]
                 and account["positions"] == account["open_orders"] == []
                 and opening["scope"] == "STARTUP" and opening["complete"] is True
                 and opening["foreign_risk"] is False and opening["positions"] == opening["open_hashes"] == []
                 and opening["collateral_atoms"] == account["collateral_atoms"] == str(budget + prior_claims)
                 and initial["accounting"]["cash"] == str(budget))

    spend = received = 0
    economic_orders, zero_fill_orders, window_orders, claim_owners = [], [], [], set()
    for key, attempt in relations.attempts.items():
        if relations._zero_risk_unsent(attempt):
            live.require(attempt["hash"] not in orders)
            continue
        execution, applied = attempt["execution"], attempt["applied"]
        order_hash = attempt["hash"]
        live.require(attempt["submission"] == "ACCEPTED" and attempt["remaining"] == 0
                     and order_hash is not None and order_hash not in orders + window_orders
                     and attempt["venue"] is not None and execution is not None
                     and relations._execution_closed(execution)
                     and execution["signed_hash"] == order_hash
                     and execution["venue_order_id"] == attempt["venue"]
                     and int(execution["gross_q_atoms"]) == applied["gross_q_atoms"]
                     and all(int(execution["facts"][name]["atoms"]) == applied[name + "_atoms"]
                             for name in ("gross_cash", "collateral_fee", "share_fee", "net_cash", "net_inventory")))
        window_orders.append(order_hash)
        market, token = attempt["identity"]
        entry = {"signed_hash": order_hash, "venue_order_id": attempt["venue"],
                 "market_id": int(market), "token": token, "final_generation": execution["generation"]}
        if execution["quantity_class"] == "ZERO":
            live.require(all(amount == 0 for amount in applied.values()) and key not in relations.claims)
            zero_fill_orders.append(entry)
            continue
        cost, shares = applied["net_cash_atoms"], applied["net_inventory_atoms"]
        live.require(cost > 0 and shares > 0 and key in relations.claims)
        claim = relations.claims[key]
        settled, paid, _ = claim["value"]
        live.require(settled == shares and paid in (0, shares) and (not paid or claim["confirmed"]))
        claim_owners.add(key)
        spend += cost
        received += paid
        record = {"market_id": int(market), "token": token, "oracle_status": "RESOLVED",
                  "trading_status": "CLOSED", "outcome_status": "WON" if paid else "LOST",
                  "payout_millionths": 1000000 if paid else 0}
        if paid:
            record.update(inventory_atoms=str(shares), claim_atoms=str(paid))
        history["claimed_win" if paid else "settled_zero"].append(record)
        economic_orders.append({**entry, "net_cost_atoms": str(cost),
                                "net_inventory_atoms": str(shares), "claim_atoms": str(paid)})

    net_loss, next_budget = spend - received, budget - spend
    checkpoint = checkpoint_event["payload"]
    live.require((len(economic_orders), len(zero_fill_orders)) == (6, 1)
                 and set(relations.claims) == claim_owners and next_budget > 0
                 and 0 < net_loss < old_params["loss"]
                 and book["cash"] == book["nav"] == book["available"] == str(next_budget + received)
                 and book["realized"] == book["net_pnl"] == str(-net_loss)
                 and _r20_prior_claims(history) == prior_claims + received
                 and checkpoint["foreign_risk"] is False
                 and checkpoint["positions"] == checkpoint["open_hashes"] == []
                 and checkpoint["collateral_atoms"] == str(next_budget + prior_claims + received))
    return {"proof_kind": "SETTLED_DATA_UNAVAILABLE_PLUS_FRESH_NATIVE_REQUIRED",
            "old_run_id": SETTLED_DATA_RUN, "old_final_preserved": True,
            "final_event_seq": relations.seq, "prior_budget_atoms": str(budget),
            "next_budget_atoms": str(next_budget), "net_loss_atoms": str(net_loss),
            "gross_spend_atoms": str(spend), "confirmed_window_claim_atoms": str(received),
            "economic_orders": economic_orders, "zero_fill_orders": zero_fill_orders,
            "window_order_hashes": window_orders, "expected_history": history,
            "gas_proof_sha256": gas_digest,
            "historical_gas": {"original_status": book["gas_status"],
                               "original_paid_atoms": book["gas_paid_atoms"],
                               "direct_fee_atoms": gas["direct_signer_fee_atoms_derived"]}}


R3_SETTLED_RUN = "btc5m-live-69c0493ebcb84f87"
R3_GAS_PATH = ("2026-11-29-btc5m-r3-restricted-takeover/evidence/"
               "chain-audit-projection-69c0493.json")
R3_PAYOUT_PATH = ("2026-11-28-btc5m-inventory-reconciliation/evidence/"
                  "r22-bsc-payout-projection.json")
R3_GAS_SHA = "dd9d1b420c5bbc65eed1834a16ff60d23a448b117b7b02b781eccff9fffd019f"
R3_PAYOUT_SHA = "f0241dbdda08b3959f404ac4860c7b1d191a9771a308e093ecf20f14cc3a1023"


def _r3_projection(root: Path, path: str, expected: str) -> dict:
    raw = live._read_file(root / "data/reports" / path, 64 * 1024)
    live.require(hashlib.sha256(raw).hexdigest() == expected)
    return live.strict_json(raw)


def qualify_r3(*, started: dict, ended: dict, relations: Any,
               checkpoint_event: dict | None, initial: dict | None,
               old_native: dict, old_params: dict, seed: dict, root,
               sources: dict[str, str]) -> dict:
    """Qualify only the byte-pinned R3 window, not arbitrary inventory mismatches."""
    stop, detail = "RECONCILIATION_REQUIRED", "INVENTORY_MISMATCH"
    candidate = started["candidate_identity"]
    live.require(started["run_id"] == ended["run_id"] == R3_SETTLED_RUN
                 and candidate["binary_sha256"] == "4e9d2dd2d6557354c221b070062069344d232366406fdff60436b3529c83b48c"
                 and hashlib.sha256(live.canonical(candidate["files"])).hexdigest()
                 == "a62811405fc4ec5245554c0f4a7c734c4ad725c5804248fcc786132c5bd019d0"
                 and ended["exit_facts"] == {"child_returncode": 0, "child_signal": None,
                     "forced_cleanup": False, "launcher_exit": 0, "stop_reason": stop}
                 and ended["incomplete_detail"] == detail)
    if initial is None or checkpoint_event is None or relations.final is None:
        raise live.LiveInvalid()
    final = relations.final
    book = final["accounting"]
    live.require(final["payload"] == {"audit_complete": True, "cash_complete": True,
                 "execution_complete": True, "positions": [], "run_status": "STOPPED",
                 "stop_detail": detail, "stop_reason": stop, "takeover_required": True, "unresolved": []}
                 and relations.stop_reason == stop and not relations.latched and not relations.cash_pending
                 and relations.positions == relations.reconciled_open_hashes == []
                 and book["status"] == "COMPLETE" and book["reason"] == "NONE"
                 and book["cost"] == book["reserved"] == book["unrealized"] == "0"
                 and not book["loss_latched"] and book["pending_claim_value"] is None
                 and book["gas_status"] == "NOT_MEASURED" and book["gas_paid_atoms"] is None)
    gas = _r3_projection(root, R3_GAS_PATH, R3_GAS_SHA)
    payout = _r3_projection(root, R3_PAYOUT_PATH, R3_PAYOUT_SHA)
    account_id = started["account_identity"]
    payer = hashlib.sha256(account_id["signer_address"].lower().encode()).hexdigest()
    live.require(gas["run_id"] == payout["run_id"] == R3_SETTLED_RUN
                 and gas["chain_id"] == payout["chain_id"] == account_id["chain_id"] == 56
                 and gas["source_sha256"] == sources and gas["payer_binding_sha256"] == payer
                 and gas["window_utc"] == {"started": started["started_at"], "final_event": final["event_time"]}
                 and gas["bounds"]["before"]["height"] == 136147377
                 and gas["bounds"]["after"]["height"] == 136148807
                 and gas["scope"] == "DIRECT_BSC_L1_TRANSACTION_FEES_OF_ENROLLED_SIGNER_ONLY"
                 and gas["original_audit_gas"] == {"status": book["gas_status"], "paid_atoms": book["gas_paid_atoms"]}
                 and gas["direct_signer_fee_atoms_derived"] == "0"
                 and payout["inputs"] == {name: sources[name] for name in ("events.jsonl", "started.json")})

    account, budget = old_native["account"], old_params["budget"]
    history = {key: list(account[key]) for key in ("claimed_win", "settled_zero")}
    prior_claims = _r20_prior_claims(history)
    orders = seed["declared_orders"]
    opening = initial["payload"]
    live.require(len(orders) == len(set(orders)) == 32 and seed["committed_budget_atoms"] == budget
                 and old_native["reconciliation"]["declared_orders"] == orders
                 and account["positions"] == account["open_orders"] == []
                 and opening["scope"] == "STARTUP" and opening["complete"] is True
                 and opening["positions"] == opening["open_hashes"] == [] and not opening["foreign_risk"]
                 and opening["collateral_atoms"] == account["collateral_atoms"] == str(budget + prior_claims)
                 and initial["accounting"]["cash"] == str(budget))

    economic, owner_keys, window_orders = [], set(), []
    spend = received = 0
    for key, owner in relations.attempts.items():
        if relations._zero_risk_unsent(owner):
            live.require(owner["hash"] not in orders and key not in relations.claims)
            continue
        execution, applied = owner["execution"], owner["applied"]
        order_hash, venue = owner["hash"], owner["venue"]
        live.require(owner["submission"] == "ACCEPTED" and owner["remaining"] == 0
                     and order_hash is not None and order_hash not in orders + window_orders
                     and venue is not None and execution is not None and relations._execution_closed(execution)
                     and execution["signed_hash"] == order_hash and execution["venue_order_id"] == venue
                     and int(execution["gross_q_atoms"]) == applied["gross_q_atoms"]
                     and all(int(execution["facts"][name]["atoms"]) == applied[name + "_atoms"]
                             for name in ("gross_cash", "collateral_fee", "share_fee", "net_cash", "net_inventory"))
                     and key in relations.claims)
        market, token = owner["identity"]
        cost, shares = applied["net_cash_atoms"], applied["net_inventory_atoms"]
        claim = relations.claims[key]
        settled, paid, _ = claim["value"]
        live.require(cost > 0 and shares > 0 and settled == shares and paid in (0, shares))
        record = {"market_id": int(market), "token": token, "oracle_status": "RESOLVED",
                  "trading_status": "CLOSED", "outcome_status": "WON" if paid else "LOST",
                  "payout_millionths": 1000000 if paid else 0}
        if paid:
            live.require(claim["confirmed"] and not received and payout["market_id"] == market
                         and payout["position_id"] == token and payout["position_and_payout_atoms"] == str(paid)
                         and payout["receipt_validation"]["status"] == "SUCCESS")
            record.update(inventory_atoms=str(shares), claim_atoms=str(paid))
        history["claimed_win" if paid else "settled_zero"].append(record)
        owner_keys.add(key)
        window_orders.append(order_hash)
        economic.append({"signed_hash": order_hash, "venue_order_id": venue, "market_id": int(market),
                         "token": token, "final_generation": execution["generation"],
                         "net_cost_atoms": str(cost), "net_inventory_atoms": str(shares), "claim_atoms": str(paid)})
        spend += cost
        received += paid

    next_budget = budget - spend
    before = next_budget + prior_claims
    after = before + received
    anchor = payout["archive_state"]
    checkpoint = checkpoint_event["payload"]
    live.require(len(economic) == 2 and set(relations.claims) == owner_keys and received > 0
                 and next_budget > 0 and 0 < spend < old_params["loss"]
                 and _r20_prior_claims(history) == prior_claims + received
                 and anchor["cash_anchor_exclusive_atoms"] == anchor["cash_immediately_before_payout_block_atoms"] == str(before)
                 and anchor["shares_anchor_atoms"] == anchor["shares_immediately_before_payout_block_atoms"] == str(received)
                 and anchor["shares_at_payout_block_atoms"] == anchor["shares_at_failed_observation_block_atoms"] == "0"
                 and anchor["cash_end_atoms"] == checkpoint["collateral_atoms"] == str(after)
                 and checkpoint["scope"] == "RUNTIME" and checkpoint["complete"] is True
                 and not checkpoint["foreign_risk"] and checkpoint["positions"] == checkpoint["open_hashes"] == []
                 and book["cash"] == book["nav"] == book["available"] == str(next_budget + received)
                 and book["net_pnl"] == book["realized"] == str(received - spend))
    return {"proof_kind": "R3_SETTLED_INVENTORY_PLUS_FRESH_NATIVE_REQUIRED",
            "old_run_id": R3_SETTLED_RUN, "old_final_preserved": True, "old_stop_detail": detail,
            "checkpoint_event_seq": checkpoint_event["event_seq"], "final_event_seq": relations.seq,
            "prior_budget_atoms": str(budget), "next_budget_atoms": str(next_budget),
            "gross_spend_atoms": str(spend), "net_loss_atoms": str(spend),
            "confirmed_window_claim_atoms": str(received), "economic_orders": economic,
            "window_order_hashes": window_orders, "expected_history": history,
            "gas_proof_sha256": R3_GAS_SHA, "payout_proof_sha256": R3_PAYOUT_SHA,
            "historical_gas": {"original_status": book["gas_status"], "original_paid_atoms": book["gas_paid_atoms"],
                               "direct_fee_atoms": gas["direct_signer_fee_atoms_derived"]}}


def _qualify_settled(*, started: dict, ended: dict, relations: Any, checkpoint: Any,
                     checkpoint_event: dict | None, tail: list[dict], old_native: dict,
                     old_params: dict, seed: dict, initial: dict | None, r20: bool) -> dict:
    """Derive C0 and exact expected history from fully replayed settled owners."""
    candidate = started["candidate_identity"]
    stop_detail = ended.get("incomplete_detail")
    supported = {"UNKNOWN": (LEGACY_BINARY_SHA256, LEGACY_FILES_SHA256),
                 "INVENTORY_MISMATCH": (SETTLED_BINARY_SHA256, SETTLED_FILES_SHA256)}
    live.require((r20 or (known_ended(ended) and supported.get(stop_detail) == (
                     candidate["binary_sha256"], hashlib.sha256(live.canonical(candidate["files"])).hexdigest())))
                 and checkpoint is not None and relations.final is not None)
    if checkpoint_event is None or initial is None:
        raise live.LiveInvalid()
    stop_reason = "FACT_INCOMPLETE" if r20 else "RECONCILIATION_REQUIRED"
    final = relations.final["payload"]
    live.require(final == {"audit_complete": True, "cash_complete": False, "execution_complete": False,
                 "positions": [], "run_status": "INCOMPLETE", "stop_detail": stop_detail,
                 "stop_reason": stop_reason, "takeover_required": True, "unresolved": []}
                 and not relations.latched and not checkpoint.latched and not checkpoint.stopped
                 and not checkpoint.cash_pending and checkpoint.positions == []
                 and checkpoint.reconciled_open_hashes == [])
    snapshot, accounting = checkpoint_event["payload"], checkpoint_event["accounting"]
    live.require(checkpoint_event["event_seq"] == checkpoint.seq
                 and checkpoint_event["event_kind"] == "reconciliation" and snapshot["scope"] == "RUNTIME"
                 and snapshot["complete"] is True and snapshot["foreign_risk"] is False
                 and snapshot["open_hashes"] == [] and snapshot["positions"] == []
                 and accounting["status"] == "COMPLETE" and accounting["reason"] == "NONE"
                 and accounting["cost"] == "0" and accounting["reserved"] == "0"
                 and accounting["pending_claim_value"] is None and not accounting["loss_latched"])
    if r20:
        _check_r20_tail(checkpoint, checkpoint_event, tail, relations)
    else:
        _check_tail(checkpoint, checkpoint_event, tail, relations, stop_detail)
    account, budget = old_native["account"], old_params["budget"]
    live.require(account.get("positions") == [] and all(type(account.get(k)) is list for k in ("claimed_win", "settled_zero"))
                 and initial["payload"]["scope"] == "STARTUP" and initial["payload"]["complete"] is True
                 and initial["payload"]["foreign_risk"] is False and initial["payload"]["positions"] == []
                 and initial["payload"]["open_hashes"] == []
                 and initial["payload"]["collateral_atoms"] == account["collateral_atoms"]
                 and initial["accounting"]["cash"] == str(budget)
                 and type(seed.get("committed_budget_atoms")) is int and seed["committed_budget_atoms"] == budget)
    if r20:
        live.require(len(seed["declared_orders"]) == len(set(seed["declared_orders"]))
                     and initial["accounting"]["status"] == "COMPLETE"
                     and initial["accounting"]["cost"] == initial["accounting"]["reserved"] == "0")
    owners = {}
    zero_fill_orders = []
    window_order_hashes = []
    for key, attempt in checkpoint.attempts.items():
        if checkpoint._zero_risk_unsent(attempt):
            live.require(attempt["hash"] not in seed["declared_orders"])
            continue
        execution, applied = attempt["execution"], attempt["applied"]
        live.require(attempt["submission"] == "ACCEPTED" and attempt["hash"] is not None
                     and attempt["hash"] not in seed["declared_orders"] and attempt["venue"] is not None
                     and attempt["remaining"] == 0 and execution is not None and checkpoint._execution_closed(execution)
                     and execution["signed_hash"] == attempt["hash"] and execution["venue_order_id"] == attempt["venue"]
                     and checkpoint.reconciled_generations.get(key) == execution["generation"]
                     and all(int(execution["facts"][name]["atoms"]) == applied[name + "_atoms"]
                             for name in ("gross_cash", "collateral_fee", "share_fee", "net_cash", "net_inventory")))
        if r20:
            # A complete-looking frame with null deltas is not an applied
            # generation. Do not synthesize a receipt using an older watermark.
            live.require(execution["reason"] == "NONE" and execution["settlement_status"] != "CONFLICT"
                         and int(execution["gross_q_atoms"]) == applied["gross_q_atoms"]
                         and all(value is not None for value in execution["delta"].values())
                         and all(fact["reason"] == "NONE" for name, fact in execution["facts"].items()
                                 if name != "vwap" or fact["status"] == "KNOWN"))
        window_order_hashes.append(attempt["hash"])
        if (r20 or stop_detail == "INVENTORY_MISMATCH") and execution["quantity_class"] == "ZERO":
            live.require(execution["gross_q_atoms"] == execution["final_gross_q_atoms"] == "0"
                         and all(value == 0 for value in applied.values())
                         and key not in checkpoint.claims)
            zero_fill_orders.append({"signed_hash": attempt["hash"], "venue_order_id": attempt["venue"],
                "market_id": attempt["identity"][0], "token": attempt["identity"][1],
                "checkpoint_generation": execution["generation"],
                "final_generation": relations.attempts[key]["execution"]["generation"]})
            continue
        live.require(applied["net_cash_atoms"] > 0 and applied["net_inventory_atoms"] > 0)
        owners[key] = attempt
    live.require(bool(owners) and set(checkpoint.claims) == set(owners)
                 and len({item["identity"] for item in owners.values()}) == len(owners))
    history = {key: list(account[key]) for key in ("claimed_win", "settled_zero")}
    prior_claims = _r20_prior_claims(history) if r20 else 0
    orders, received = [], 0
    for key, attempt in owners.items():
        market, token = attempt["identity"]
        shares, claim, _ = checkpoint.claims[key]["value"]
        live.require(shares == attempt["applied"]["net_inventory_atoms"] and claim in (0, shares)
                     and (claim == 0 or checkpoint.claims[key]["confirmed"])
                     and not any(item.get("token") == token for records in history.values() for item in records))
        base = {"market_id": int(market), "token": token, "oracle_status": "RESOLVED", "trading_status": "CLOSED"}
        if claim:
            history["claimed_win"].append({**base, "outcome_status": "WON", "payout_millionths": 1000000,
                "inventory_atoms": str(shares), "claim_atoms": str(claim)})
            received += claim
        else:
            history["settled_zero"].append({**base, "outcome_status": "LOST", "payout_millionths": 0})
        orders.append({"signed_hash": attempt["hash"], "venue_order_id": attempt["venue"],
            "checkpoint_generation": attempt["execution"]["generation"],
            "final_generation": relations.attempts[key]["execution"]["generation"],
            "net_cost_atoms": str(attempt["applied"]["net_cash_atoms"]),
            "net_inventory_atoms": str(shares), "claim_atoms": str(claim)})
    spent = sum(item["applied"]["net_cash_atoms"] for item in owners.values())
    if r20:
        live.require(account["collateral_atoms"] == str(budget + prior_claims)
                     and snapshot["collateral_atoms"] == str(budget + prior_claims - spent + received))
    live.require(0 < spent < old_params["loss"] and budget > spent
                 and accounting["cash"] == str(budget - spent + received)
                 and accounting["net_pnl"] == str(received - spent)
                 and accounting["realized"] == accounting["net_pnl"]
                 and accounting["nav"] == accounting["cash"] and accounting["available"] == accounting["cash"]
                 and accounting["unrealized"] == "0")
    result = {"proof_kind": "LEGACY_FINAL_ACCOUNT_READ_PLUS_FRESH_NATIVE_REQUIRED",
            "old_run_id": started["run_id"], "old_stop_detail": stop_detail, "old_final_preserved": True,
            "checkpoint_event_seq": checkpoint_event["event_seq"], "final_event_seq": relations.seq,
            "prior_budget_atoms": str(budget), "next_budget_atoms": str(budget - spent),
            "gross_spend_atoms": str(spent), "net_loss_atoms": str(spent),
            "confirmed_window_claim_atoms": str(received), "economic_orders": orders,
            "expected_history": history}
    if r20 or stop_detail == "INVENTORY_MISMATCH":
        result.update(proof_kind=("R20_CLOSED_REREAD_PLUS_FRESH_NATIVE_REQUIRED" if r20 else
                                 "SETTLED_INVENTORY_PLUS_FRESH_NATIVE_REQUIRED"),
                      zero_fill_orders=zero_fill_orders, window_order_hashes=window_order_hashes)
    return result
