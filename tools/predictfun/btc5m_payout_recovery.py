"""Qualification of two specifically recognized legacy output-audit failures.

No account reads, signing, persistence or process control. A derived stop frame
never becomes the old run's missing final; fresh native reads remain mandatory.
"""
from collections import Counter
import hashlib
from pathlib import Path
from typing import Any

import btc5m_live_events as live


LEGACY_CONTROLLER_SHA256 = "0d08e75e383a3b0194d8a65cf6b27d9c0ed239799e63871aac09ad2460a8653d"
LEGACY_READER_SHA256 = "74656123900ee64a93bcdb1b2b5ab6061c7cdfb62dce2ec81e29daea5cb56c45"
LEGACY_BINARY_SHA256 = "1d693ed2d00795f9c958eb22d43410b0c4d1f1ad46fe88ce61efc8d49107b792"

EXECUTION_RUN = "btc5m-live-4d633f8696984a73"
_EXECUTION_SOURCE = {
    "started.json": "4698e858af2a5d35f140d91a7b2cb154190b8e19fd19c890b35d695c5aff5a1a",
    "ended.json": "4c19bdb4d6ba3761059d869e798b7e51b1baa611c330d86a3bcef7d57426f6cf",
    "public-config.json": "d91f12bf1fa02e0d68f917677b6fd3d21e555101153b7b5583f61e2b756a306e",
    "live-context.json": "1a645124cc123cb2cc620f3cb86a129aad6a9caca50cd22739d29f191466bd0e",
    "events.jsonl": "8c845ccc74384aefeb04fb06b9da2281cb1e01f72b8d965b8806ed42bd999dce",
    "stop-output.json": "e241b013d050b154f119bf0e3c01cd043eec0fa7006b3a3438603e7ef7009c26",
    "seed": "8e28b70d458d6f67368dd576f6df402f7b426224502277021fea09fb30e306d1",
    "native": "4503ef48efdb480498047126e5c49d36ae88e3dcc8c4015338d632bf824d1a0b",
}
_EXECUTION_AUTHORITY = {
    "chain-orderfilled.json": "7eea29e8916e5a678ce5f2855a67ba0ae46f3e5633586a8b49fcf68c071841f2",
    "venue-order-matches.json": "7d00a30ba6a01809722b9762786bbf20745fcd6363dadb41ccd81ef61985b731",
    "root-cause-arithmetic.json": "256a871164e88f18300f9c38535079046ec3c9e6b6f916030201de3f284e9049",
}


def known_ended(ended: dict[str, Any]) -> bool:
    """Recognize only the bounded normal-child-exit OUTPUT_INVALID shape."""
    expected = {"schema_version": "btc5m-controlled-live.v1", "run_id": ended.get("run_id"),
                "audit_complete": False, "cash_complete": False, "execution_complete": False,
                "takeover_required": True, "final_accounting": None, "final_event_seq": None,
                "incomplete_detail": None, "incomplete_reason": "AUDIT_UNAVAILABLE",
                "exit_facts": {"child_returncode": 0, "child_signal": None, "forced_cleanup": False,
                               "launcher_exit": 1, "stop_reason": "OUTPUT_INVALID"}}
    return live.canonical(ended) == live.canonical(expected)


def _stopping_frame(record: dict, started: dict, relations: Any,
                    owners: dict[str, dict]) -> tuple[Any, bool, str]:
    """Stage a separately labelled derived frame, not a historical wire repair."""
    live.exact(record, "schema_version run_id bytes child_returncode newline_terminated "
               "occurred_at stream text truncated")
    live.require(record["schema_version"] == "btc5m-stop-output/1"
                 and record["run_id"] == started["run_id"] and record["stream"] == "stdout"
                 and record["newline_terminated"] is True and record["truncated"] is False
                 and type(record["child_returncode"]) is int and record["child_returncode"] == 0
                 and type(record["bytes"]) is int and 0 < record["bytes"] <= live.MAX_LINE_BYTES)
    raw = record["text"]
    live.require(type(raw) is str and raw.startswith("BTC5M_EVENT ")
                 and raw.endswith("\n") and raw.count("\n") == 1 and "\r" not in raw)
    derived = '<REDACTED>' in raw
    if derived:
        live.require(raw.count('<REDACTED>') == 1 and raw.count('"token":<REDACTED>') == 1)
        tentative = live.strict_json(raw[len("BTC5M_EVENT "):].replace('"token":<REDACTED>', '"token":null'))
        matches = [item for item in owners.values() if item["identity"][0] == tentative.get("market_id")]
        live.require(len(matches) == 1)
        raw = raw.replace('"token":<REDACTED>', '"token":' + live.canonical(matches[0]["identity"][1]).decode())
    live.require(len(raw.encode("utf-8")) == record["bytes"])
    event = live.validate_live_event(raw.encode(), started["public_config_identity"])
    live.require(event["event_kind"] == "payout" and event["payload"]["status"] == "CASH_PENDING"
                 and event["payload"]["reason"] == "CASH_PENDING"
                 and event["payload"]["cash_received_atoms"] is None
                 and event["payload"]["tx_hash"] is None)
    identity = (event["market_id"], event["token"])
    economic = [item for item in owners.values() if item["identity"] == identity]
    non_economic = [item for item in relations.attempts.values()
                    if item["identity"] == identity and relations._zero_risk_unsent(item)]
    live.require(len(economic) == 1 and bool(non_economic))
    # The recognized legacy _payout failed uniqueness here. All its other
    # validations, including sequence, shares, rate and accounting, must pass.
    return relations.stage(event), derived, event["event_time"]


def qualify(*, started: dict, ended: dict, relations: Any, last: dict,
            record: dict, old_native: dict, old_params: dict, seed: dict,
            initial: dict | None) -> dict[str, Any]:
    """Derive a bounded new-window basis from a fully replayed legacy prefix.

    Caller must first bind metadata/guard, seed/native SHA and the old preflight.
    The returned expected history is not a claim that cash has already arrived.
    """
    candidate = started["candidate_identity"]
    files = candidate["files"]
    live.require(known_ended(ended) and relations.final is None and relations.seq > 0
                 and not relations.latched and relations.stop_reason in (None, "CASH_PENDING")
                 and candidate["binary_sha256"] == LEGACY_BINARY_SHA256
                 and files.get("tools/predictfun/btc5m_control.py") == LEGACY_CONTROLLER_SHA256
                 and files.get("tools/predictfun/btc5m_live_events.py") == LEGACY_READER_SHA256)
    live.require(last["event_kind"] == "reconciliation" and last["payload"]["complete"] is True
                 and last["payload"]["foreign_risk"] is False
                 and last["payload"]["open_hashes"] == [] and last["payload"]["positions"] == []
                 and relations.positions == [] and relations.reconciled_open_hashes == []
                 and last["accounting"]["reserved"] == "0")
    account = old_native["account"]
    live.require(account.get("positions") == [] and initial is not None
                 and initial["payload"]["scope"] == "STARTUP"
                 and initial["payload"]["complete"] is True
                 and initial["payload"]["foreign_risk"] is False
                 and initial["payload"]["collateral_atoms"] == account["collateral_atoms"]
                 and initial["payload"]["open_hashes"] == [] and initial["payload"]["positions"] == []
                 and all(type(account.get(key)) is list for key in ("claimed_win", "settled_zero")))
    owners = {}
    for key, attempt in relations.attempts.items():
        if relations._zero_risk_unsent(attempt):
            live.require(attempt["hash"] not in seed["declared_orders"])
            continue
        execution = attempt["execution"]
        applied = attempt["applied"]
        live.require(attempt["submission"] == "ACCEPTED" and attempt["hash"] is not None
                     and attempt["venue"] is not None and attempt["remaining"] == 0
                     and execution is not None and relations._execution_closed(execution)
                     and execution["signed_hash"] == attempt["hash"]
                     and execution["venue_order_id"] == attempt["venue"]
                     and relations.reconciled_generations.get(key) == execution["generation"]
                     and applied["net_cash_atoms"] > 0 and applied["net_inventory_atoms"] > 0
                     and attempt["hash"] not in seed["declared_orders"])
        live.require(all(int(execution["facts"][name]["atoms"]) == applied[name + "_atoms"]
                         for name in ("gross_cash", "collateral_fee", "share_fee", "net_cash", "net_inventory")))
        owners[key] = attempt
    live.require(bool(owners) and len({item["identity"] for item in owners.values()}) == len(owners))
    spent = sum(item["applied"]["net_cash_atoms"] for item in owners.values())
    budget = old_params["budget"]
    live.require(type(seed.get("committed_budget_atoms")) is int
                 and seed["committed_budget_atoms"] == budget and 0 < spent < old_params["loss"]
                 and budget > spent and last["accounting"]["cash"] == str(budget - spent))
    staged, derived, failure_time = _stopping_frame(record, started, relations, owners)
    # The frame's own time is validated by stage. Capture time must also be a
    # valid timestamp inside the original authorized window, after the prefix.
    capture = live.timestamp(record["occurred_at"])
    live.require(live.timestamp(started["started_at"]) <= live.timestamp(last["event_time"])
                 <= live.timestamp(failure_time) <= capture <= live.timestamp(started["deadline_at"]))
    live.require(set(staged.claims) == set(owners))
    history = {key: list(account[key]) for key in ("claimed_win", "settled_zero")}
    orders = []
    for key, attempt in owners.items():
        market, token = attempt["identity"]
        live.require(not any(item.get("token") == token for records in history.values() for item in records))
        shares, claim, _payout = staged.claims[key]["value"]
        live.require(claim in (0, shares) and shares == attempt["applied"]["net_inventory_atoms"])
        base = {"market_id": int(market), "token": token,
                "oracle_status": "RESOLVED", "trading_status": "CLOSED"}
        if claim:
            history["claimed_win"].append({**base, "outcome_status": "WON", "payout_millionths": 1000000,
                "claim_atoms": str(claim), "inventory_atoms": str(shares)})
        else:
            history["settled_zero"].append({**base, "outcome_status": "LOST", "payout_millionths": 0})
        orders.append({"signed_hash": attempt["hash"], "venue_order_id": attempt["venue"],
                       "generation": attempt["execution"]["generation"],
                       "net_cost_atoms": str(attempt["applied"]["net_cash_atoms"]),
                       "net_inventory_atoms": str(shares), "claim_atoms": str(claim)})
    return {"old_run_id": started["run_id"], "old_audit_complete": False,
            "native_final_missing": True, "derived_token": derived, "prefix_event_seq": relations.seq,
            "prior_budget_atoms": str(budget), "next_budget_atoms": str(budget - spent),
            "gross_spend_atoms": str(spent), "net_loss_atoms": str(spent),
            "economic_orders": orders, "expected_history": history,
            "proof_kind": "LEGACY_PAYOUT_OWNER_PREFIX_PLUS_FRESH_NATIVE_REQUIRED"}


def _execution_stop(record: dict, started: dict, relations: Any, last: dict,
                    owner: dict) -> dict:
    """Replay the one preserved diagnostic, never install it into the old audit."""
    market, token = owner["identity"]
    text = record["text"]
    # Only this pinned capture, with its sole redacted public token, is eligible.
    live.require(record["run_id"] == EXECUTION_RUN and record["stream"] == "stdout"
                 and record["child_returncode"] == 0 and record["newline_terminated"] is True
                 and record["truncated"] is False and text.count("<REDACTED>") == 1
                 and text.count('"token":<REDACTED>') == 1)
    wire = text.replace('"token":<REDACTED>', '"token":' + live.canonical(token).decode()).encode()
    live.require(len(wire) == record["bytes"])
    event = live.validate_live_event(wire, started["public_config_identity"])
    facts = event["payload"]
    before = last["payload"]
    live.require(event["event_kind"] == "execution" and (event["market_id"], event["token"]) == (market, token)
                 and all(facts[key] == before[key] for key in ("attempt_id", "signed_hash", "venue_order_id"))
                 and live.timestamp(started["started_at"]) <= live.timestamp(last["event_time"])
                 <= live.timestamp(event["event_time"]) <= live.timestamp(record["occurred_at"])
                 <= live.timestamp(started["deadline_at"])
                 and facts["generation"] == before["generation"] + 1
                 and facts["quantity_class"] == "PARTIAL" and facts["closure"] == "UNPROVEN"
                 and facts["reason"] == "FACT_INCOMPLETE" and facts["pages_complete"] is False
                 and before["accounting_gross_q_atoms"] == "0" and facts["accounting_gross_q_atoms"] is None
                 and all(fact["status"] == "UNKNOWN" for fact in facts["facts"].values())
                 and all(value is None for value in facts["delta"].values())
                 and event["accounting"]["reserved"] == str(owner["remaining"]))
    staged = relations.stage(event)
    live.require(staged.seq == 52 and staged.final is None and not staged.latched
                 and staged.attempts[facts["attempt_id"]]["applied"] == owner["applied"])
    return facts


def _execution_cost(root: Path, owner: dict, facts: dict) -> tuple[int, int]:
    """Cross-bind the pinned complete venue list to receipt maker debits and share fees."""
    records = []
    directory = root / "data/reports/2026-11-26-btc5m-history-not-closed-root-cause/evidence"
    for name, expected in _EXECUTION_AUTHORITY.items():
        raw = live._read_file(directory / name, live.MAX_LINE_BYTES)
        live.require(hashlib.sha256(raw).hexdigest() == expected)
        records.append(live.strict_json(raw))
    chain, venue, arithmetic = records
    market, token = owner["identity"]
    live.require(chain["our_order_hash"] == venue["order_hash"] == owner["hash"]
                 and str(venue["market"]["id"]) == market
                 and venue["market"]["status"] == "RESOLVED"
                 and venue["market"]["tradingStatus"] == "CLOSED")
    matches = venue["matches"]
    legs = {leg["tx"]: leg for leg in matches["legs"]}
    rows = chain["rows"]
    live.require(matches["cursor_present"] is False and len(rows) == matches["count"] == len(legs) == 2
                 and {row["tx"] for row in rows} == set(legs))
    cash = gross = fees = 0
    for row in rows:
        leg = legs[row["tx"]]
        live.require(row["status"] == "0x1" and row["makerAssetId"] == "0" and row["takerAssetId"] == token
                     and leg["quoteType"] == "Bid" and leg["fee"]["type"] == "SHARES"
                     and leg["amount"] == row["takerAmountFilled"] and leg["fee"]["amount"] == row["fee"])
        cash += int(row["makerAmountFilled"])
        gross += int(row["takerAmountFilled"])
        fees += int(row["fee"])
    net = gross - fees
    requested, maximum_cash = map(int, owner["bound"])
    live.require(0 < gross < requested and gross == int(facts["gross_q_atoms"])
                 and 0 < cash <= maximum_cash <= owner["remaining"] and 0 <= fees < gross
                 and net >= int(owner["min_net_shares_atoms"])
                 and chain["aggregate"] == {"authoritative_cash_atoms": str(cash),
                     "authoritative_shares_atoms": str(gross), "fee_atoms": str(fees),
                     "net_inventory_atoms": str(net)}
                 and arithmetic["chain_authoritative_cash_atoms"] == str(cash)
                 and arithmetic["net_inventory_atoms"] == str(net))
    return cash, net


def qualify_execution(*, started: dict, ended: dict, relations: Any, last: dict,
                      record: dict, old_native: dict, old_params: dict, seed: dict,
                      initial: dict, order_events: list[dict], source_sha256: dict,
                      root: Path) -> dict[str, Any]:
    """Admit only the audited one-order prefix to *fresh* read-only closure checks."""
    # started binds the original binary/controller/reader identities together.
    # Those exact versions require a durable PREPARED before ACK; the atomic
    # handoff consumes that ACK once. The controller stops ACK on first refusal.
    live.require(started["run_id"] == EXECUTION_RUN and source_sha256 == _EXECUTION_SOURCE
                 and known_ended(ended) and relations.seq == 51 and relations.final is None
                 and not relations.latched and not relations.stopped and not relations.claims
                 and relations.positions == [] and relations.reconciled_open_hashes == []
                 and len(relations.attempts) == 1)
    owner, = relations.attempts.values()
    live.require([(item["attempt_phase"], item["submission"]) for item in order_events]
                 == [("PREPARED", "NOT_SUBMITTED"), ("MAY_HAVE_SUBMITTED", "UNKNOWN"),
                     ("SUBMITTED", "ACCEPTED")]
                 and all(item["signed_hash"] == owner["hash"] for item in order_events)
                 and order_events[-1]["venue_order_id"] == owner["venue"] is not None
                 and owner["acked"] and owner["send_observed"] and owner["remaining"] > 0
                 and not any(owner["applied"].values())
                 and last["event_kind"] == "execution" and last["payload"] == owner["execution"]
                 and last["payload"]["closure"] == "OPEN" and last["payload"]["gross_q_atoms"] == "0"
                 and last["payload"]["pages_complete"] is True
                 and last["accounting"]["reserved"] == str(owner["remaining"]))
    account, prior = old_native["account"], old_params["budget"]
    declarations = seed["declared_orders"]
    live.require(len(declarations) == len(set(declarations)) == 16 and owner["hash"] not in declarations
                 and seed["committed_budget_atoms"] == prior
                 and initial is not None and initial["payload"]["scope"] == "STARTUP"
                 and initial["payload"]["complete"] is True and initial["payload"]["foreign_risk"] is False
                 and initial["payload"]["collateral_atoms"] == account["collateral_atoms"]
                 and initial["payload"]["open_hashes"] == [] and initial["payload"]["positions"] == []
                 and account.get("positions") == [])
    history = {key: list(account[key]) for key in ("claimed_win", "settled_zero")}
    market, token = owner["identity"]
    live.require(not any(item["token"] == token for group in history.values() for item in group))
    facts = _execution_stop(record, started, relations, last, owner)
    cost, inventory = _execution_cost(root, owner, facts)
    live.require(0 < cost < min(prior, old_params["loss"]))
    # Expected zero is a condition to prove on BOTH complete, fresh reads,
    # not a payout or Final inferred from the diagnostic or archived balance.
    history["settled_zero"].append({"market_id": int(market), "token": token,
        "oracle_status": "RESOLVED", "trading_status": "CLOSED", "outcome_status": "LOST",
        "payout_millionths": 0})
    return {"old_run_id": EXECUTION_RUN, "old_audit_complete": False, "native_final_missing": True,
            "derived_token": True, "prefix_event_seq": relations.seq, "failure_event_seq": 52,
            "prior_budget_atoms": str(prior), "next_budget_atoms": str(prior - cost),
            "gross_spend_atoms": str(cost), "net_loss_atoms": str(cost), "expected_history": history,
            "economic_orders": [{"signed_hash": owner["hash"], "venue_order_id": owner["venue"],
                                 "net_cost_atoms": str(cost), "net_inventory_atoms": str(inventory)}],
            "proof_kind": "LEGACY_PARTIAL_EXECUTION_PLUS_FRESH_NATIVE_REQUIRED",
            "authority_sha256": dict(_EXECUTION_AUTHORITY)}


PARTIAL_RELEASE_RUN = "btc5m-live-30672154e6f24629"
_PARTIAL_ARCHIVE = Path("data/reports/2026-11-29-btc5m-controlled-paper/evidence")
_PARTIAL_AUTHORITY_DIR = Path("data/reports/2026-11-29-btc5m-partial-fill-release/evidence")
_PARTIAL_SOURCE = {
    "started.json": "6b262a4d1dd48905e18aa298c7d9a4505f7c1dd5f3d7e779086d810abd3fc3fa",
    "ended.json": "2fc6b19829ef628728bc1a34be392ae5fb5d9fe416bd56c9e171bfd5508d3458",
    "public-config.json": "811b06c8f744f97543e7fab4009a0bc8596a4e9219fa179d4a104857e4508cb4",
    "live-context.json": "83076083f300d70f407104f712d5fea9bafd0f07534a048312e643d54476e57a",
    "events.jsonl": "1644a89b6f6feff3c30788addb89d51e928434efee7a075473c8dc657097a778",
    "stop-output.json": "d2c82b763253ff42f5986045405064ab22d3a237f00f2b7bf72f18114a7afce8",
    "seed": "13d66b04a95d1d8c19ba68c95b0cf064cc53b15f7a57bb2c42eef4e2416e0d5f",
    "native": "a484cc2cb3bafd92b19c13266bb80cac4dfb6c7c571c4990d091ed8e000011ca",
}
_PARTIAL_AUTHORITY = {
    "prelaunch-closure-assessment.json": "60c060bb4a884110f530324a5cd2bdffe4ed48d4dab521902a2a0bc1d2797d34",
    "post-stop-read-01/sanitized-receipt.json": "ed4194dad36122fd5b193f535806d2b3393f821ed3e141fa95e9a4c712342b93",
    "post-stop-read-01/public-chain-sixth-order-exact-audit-hash.json": "6893afb478f142e20e1cc474b830afcebb2a7a4aa744b998bb7d3a1ea19efc5d",
}


def _partial_release_stop(record: dict, started: dict, relations: Any, last: dict,
                          owner: dict) -> None:
    market, token = owner["identity"]
    text = record["text"]
    live.require(text.count("<REDACTED>") == text.count('"token":<REDACTED>') == 1)
    wire = text.replace('"token":<REDACTED>', '"token":' + live.canonical(token).decode()).encode()
    live.require(record["stream"] == "stdout" and record["child_returncode"] == 0
                 and record["newline_terminated"] is True and record["truncated"] is False
                 and len(wire) == record["bytes"] == 818)
    event = live.validate_live_event(wire, started["public_config_identity"])
    live.require(event["event_seq"] == relations.seq + 1 == 1779
                 and event["event_kind"] == "reservation"
                 and (event["market_id"], event["token"]) == (market, token)
                 and event["accounting"] == last["accounting"]
                 and event["payload"] == {"action": "RELEASE", "attempt_id": "6",
                     "candidate_id": owner["candidate"], "reason": "NONE",
                     "remaining_atoms": "1", "worst_cash_atoms": str(owner["worst"])}
                 and live.timestamp(started["started_at"]) <= live.timestamp(last["event_time"])
                 <= live.timestamp(event["event_time"]) <= live.timestamp(record["occurred_at"])
                 <= live.timestamp(started["deadline_at"]))
    # Exact frozen frame is rejected by the unchanged legacy relation checker:
    # the owner is not closed, and the frame still reports a one-atom reserve.
    live.require(not relations._closed(owner))
    try:
        relations.stage(event)
    except live.LiveInvalid as error:
        live.require(error.reason == "OUTPUT_INVALID")
    else:
        live.require(False)


def _partial_authority(root: Path, prefix: list[dict], owner: dict) -> tuple[int, int]:
    values = []
    for name, expected in _PARTIAL_AUTHORITY.items():
        raw = live._read_file(root / _PARTIAL_AUTHORITY_DIR / name, live.MAX_LINE_BYTES)
        live.require(hashlib.sha256(raw).hexdigest() == expected)
        values.append(live.strict_json(raw))
    assessment, discovery, chain = values
    execution = owner["execution"]
    prepared = prefix[1769]
    live.require(all(value["run_id"] == PARTIAL_RELEASE_RUN for value in values)
                 and assessment["receipt_hash"] == _PARTIAL_AUTHORITY["post-stop-read-01/sanitized-receipt.json"]
                 and assessment["fresh_anchor_reads_accepted"] == chain["fresh_anchored_account_reads"] == 0
                 and discovery["native_exit"] == 4 and discovery["reconciliation_complete"] is False
                 and discovery["orders_declared"] == 40 and discovery["sixth_token_settled_zero_records"] == 1
                 and discovery["sixth_token_claimed_win_records"] == 0
                 and chain["audit_prefix_sha256"] == _PARTIAL_SOURCE["events.jsonl"]
                 and chain["started_sha256"] == _PARTIAL_SOURCE["started.json"]
                 and chain["signed_order_hash"] == owner["hash"]
                 and chain["owner_and_outcome_token_match_audit"] is True
                 and chain["canonical_settlement_block"]["both_transaction_receipts_match"] is True
                 and chain["signed_lifetime"]["prepared_at"] == prepared["event_time"]
                 and chain["signed_lifetime"]["expires_at"] == owner["expires_at"])
    seqs = chain["audit_event_seqs"]
    live.require(seqs == [1770, 1772, 1773, 1778]
                 and all(prefix[seq - 1]["payload"]["signed_hash"] == owner["hash"] for seq in seqs))
    legs = chain["legs"]
    live.require(len(legs) == 2 and legs[-1]["transaction_hash"] == execution["tx_hash"]
                 and len({leg["transaction_hash"] for leg in legs}) == 2
                 and [(leg["order_filled_log_index"], leg["orders_matched_log_index"]) for leg in legs]
                 == [(3388, 3389), (3409, 3410)])
    for fact, field in (("gross_q", "gross_shares_atoms"), ("net_cash", "cash_atoms"),
                        ("net_inventory", "owner_net_inventory_atoms"), ("share_fee", "share_fee_atoms")):
        name = fact + "_atoms"
        live.require(sum(int(leg[field]) for leg in legs) == int(chain["amounts"][name])
                     == owner["applied"][name])
    return int(discovery["collateral_atoms"]), int(assessment["accounting"]["candidate_next_c0_atoms"])


def qualify_partial_release(*, started: dict, ended: dict, relations: Any, last: dict,
                            record: dict, old_native: dict, old_params: dict, seed: dict,
                            initial: dict, source_sha256: dict, root: Path, previous: Path,
                            seed_path: Path, prefix: list[dict]) -> dict[str, Any]:
    """Qualify only the frozen 1778-frame partial RELEASE incident for new reads."""
    # The pinned started binds the historical binary and sources. The matched
    # writer fsyncs and reads PREPARED back before ACK; the Rust send permit
    # consumes the bound ACK once. The matched controller closes stdin at the
    # first refusal and never ACKs again, so an accepted send cannot hide after
    # this prefix: it would need another independently durable PREPARED.
    archive = root / _PARTIAL_ARCHIVE
    live.require(previous == archive / PARTIAL_RELEASE_RUN
                 and seed_path == archive / "launch-attempts" / PARTIAL_RELEASE_RUN / "attempt-reserved.json"
                 and started["run_id"] == PARTIAL_RELEASE_RUN and source_sha256 == _PARTIAL_SOURCE
                 and known_ended(ended) and relations.seq == len(prefix) == 1778
                 and relations.final is None and not relations.latched and not relations.stopped
                 and not relations.cash_pending and relations.stop_reason is None)
    live.require(all(not event["accounting"]["loss_latched"]
                     and event["accounting"]["status"] != "CONFLICT"
                     and (event["accounting"]["gas_status"], event["accounting"]["gas_paid_atoms"])
                         == ("NOT_MEASURED", None)
                     and (event["event_kind"] != "reconciliation" or not event["payload"]["foreign_risk"])
                     for event in prefix))
    account, prior = old_native["account"], old_params["budget"]
    declarations = seed["declared_orders"]
    native_identity = old_native["account_identity"]
    live.require(all(str(native_identity[key]).lower() == str(started["account_identity"][key]).lower()
                     for key in ("chain_id", "account_mode", "trading_address", "signer_address"))
                 and len(declarations) == len(set(declarations)) == 34
                 and seed["committed_budget_atoms"] == prior == 72841400000000000001
                 and initial is not None and initial["payload"]["scope"] == "STARTUP"
                 and initial["payload"]["complete"] is True
                 and initial["payload"]["collateral_atoms"] == account["collateral_atoms"]
                 and initial["payload"]["open_hashes"] == initial["payload"]["positions"] == []
                 and account["positions"] == [] and relations.reconciled_open_hashes == [])
    # A new applied fill invalidates the last position read; never interpret
    # the invalidated (None) watermark as a post-fill empty observation.
    checkpoint = next(event for event in reversed(prefix)
                      if event["event_kind"] == "reconciliation" and event["payload"]["complete"])
    live.require(checkpoint["event_seq"] == 1767 and checkpoint["payload"]["positions"] == []
                 and checkpoint["payload"]["open_hashes"] == [] and relations.positions is None)
    owners = {key: owner for key, owner in relations.attempts.items()
              if not relations._zero_risk_unsent(owner)}
    live.require(set(owners) == set("123456") and set(relations.claims) == set("12345")
                 and len({owner["identity"][1] for owner in owners.values()}) == 6
                 and len({owner["venue"] for owner in owners.values()}) == 6)
    for key, owner in owners.items():
        execution: dict = owner["execution"]
        transitions = [(event["payload"]["attempt_phase"], event["payload"]["submission"])
                       for event in prefix if event["event_kind"] == "order"
                       and event["payload"]["attempt_id"] == key]
        live.require(transitions == [("PREPARED", "NOT_SUBMITTED"), ("MAY_HAVE_SUBMITTED", "UNKNOWN"),
                                     ("SUBMITTED", "ACCEPTED")]
                     and owner["acked"] and owner["send_observed"] and owner["submission"] == "ACCEPTED"
                     and owner["hash"] is not None and owner["hash"] not in declarations
                     and owner["venue"] is not None and execution is not None
                     and execution["signed_hash"] == owner["hash"] and execution["venue_order_id"] == owner["venue"]
                     and execution["pages_complete"] is True
                     and int(execution["accounting_gross_q_atoms"]) == owner["applied"]["gross_q_atoms"]
                     and owner["applied"]["net_cash_atoms"] > 0 and owner["applied"]["net_inventory_atoms"] > 0)
        live.require(all(execution["facts"][fact]["status"] == "KNOWN"
                         and execution["facts"][fact]["coverage_gross_atoms"] == execution["gross_q_atoms"]
                         and int(execution["facts"][fact]["atoms"]) == owner["applied"][fact + "_atoms"]
                         for fact in ("gross_cash", "collateral_fee", "net_cash", "share_fee", "net_inventory")))
        if key != "6":
            live.require(owner["remaining"] == 0 and relations._execution_closed(execution))
    live.require(all(owner["hash"] not in declarations for key, owner in relations.attempts.items()
                     if key not in owners))
    sixth = owners["6"]
    execution = sixth["execution"]
    live.require(last["event_kind"] == "execution" and last["payload"] == execution
                 and sixth["identity"][0] == "4870266" and execution["quantity_class"] == "PARTIAL"
                 and execution["closure"] == "UNPROVEN" and execution["final_gross_q_atoms"] is None
                 and int(sixth["bound"][0]) - int(execution["gross_q_atoms"]) == 1
                 and sixth["remaining"] == int(last["accounting"]["reserved"]) == 1
                 and sixth["worst"] - sixth["applied"]["net_cash_atoms"] == 1)
    _partial_release_stop(record, started, relations, last, sixth)
    observed_cash, assessed_budget = _partial_authority(root, prefix, sixth)

    history = {key: list(account[key]) for key in ("claimed_win", "settled_zero")}
    old_claims = sum(int(item["claim_atoms"]) for item in history["claimed_win"])
    live.require(prior + old_claims == int(account["collateral_atoms"]))
    confirmed = {event["event_seq"]: event for event in prefix if event["event_kind"] == "payout"
                 and event["payload"]["status"] == "CASH_CONFIRMED"}
    live.require(set(confirmed) == {952, 1759})
    credited = 0
    for key, owner in owners.items():
        market, token = owner["identity"]
        live.require(not any(item["token"] == token for group in history.values() for item in group))
        base = {"market_id": int(market), "token": token,
                "oracle_status": "RESOLVED", "trading_status": "CLOSED"}
        shares = owner["applied"]["net_inventory_atoms"]
        claim = 0
        if key != "6":
            settlement = relations.claims[key]
            settled_shares, claim, _ = settlement["value"]
            live.require(settled_shares == shares and claim in (0, shares))
            if claim:
                receipt = confirmed[952 if key == "3" else 1759]
                live.require(key in {"3", "5"} and settlement["confirmed"]
                             and (receipt["market_id"], receipt["token"]) == (market, token)
                             and int(receipt["payload"]["cash_received_atoms"]) == claim)
        if claim:
            credited += claim
            history["claimed_win"].append({**base, "outcome_status": "WON", "payout_millionths": 1000000,
                                           "claim_atoms": str(claim), "inventory_atoms": str(shares)})
        else:
            history["settled_zero"].append({**base, "outcome_status": "LOST", "payout_millionths": 0})
    spent = sum(owner["applied"]["net_cash_atoms"] for owner in owners.values())
    next_budget, loss = prior - spent, spent - credited
    orders = [owner["hash"] for owner in owners.values()]
    live.require(len(set(declarations + orders)) == 40
                 and spent == 5969399999999999999 and next_budget == assessed_budget > 0
                 and 0 < loss < old_params["loss"]
                 and old_claims + credited == 25437112986227323798
                 and next_budget + old_claims + credited == observed_cash == 92309112986227323800)
    return {"old_run_id": PARTIAL_RELEASE_RUN, "old_audit_complete": False,
            "native_final_missing": True, "derived_token": True, "prefix_event_seq": relations.seq,
            "failure_event_seq": 1779, "historical_gas": {"status": "NOT_MEASURED", "paid_atoms": None},
            "prior_budget_atoms": str(prior), "next_budget_atoms": str(next_budget),
            "gross_spend_atoms": str(spent), "net_loss_atoms": str(loss),
            "expected_cash_atoms": str(observed_cash), "expected_history": history,
            "economic_orders": [{"signed_hash": owner["hash"], "venue_order_id": owner["venue"],
                                 "net_cost_atoms": str(owner["applied"]["net_cash_atoms"]),
                                 "net_inventory_atoms": str(owner["applied"]["net_inventory_atoms"])}
                                for owner in owners.values()],
            "proof_kind": "LEGACY_PARTIAL_RELEASE_PLUS_FRESH_NATIVE_REQUIRED",
            "authority_sha256": dict(_PARTIAL_AUTHORITY)}


def is_partial_release(basis: dict | None) -> bool:
    """Select extra fresh-read binding only for this historical qualification."""
    return basis is not None and basis.get("proof_kind") == "LEGACY_PARTIAL_RELEASE_PLUS_FRESH_NATIVE_REQUIRED"


def fresh_history_matches(basis: dict, projection: dict) -> bool:
    """Require explicit empty inventory and exact complete history multisets."""
    account = projection["account"]
    if account.get("positions") != []:
        return False
    for key in ("claimed_win", "settled_zero"):
        records = account.get(key)
        if type(records) is not list or any(type(item) is not dict for item in records):
            return False
        if Counter(live.canonical(item) for item in records) != Counter(
                live.canonical(item) for item in basis["expected_history"][key]):
            return False
    return True
