"""R16 consumer regressions using original Rust output, without live venue access."""
from __future__ import annotations

import copy
import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from test_btc5m_live_events import native_stream, metadata, ended_from_native
import btc5m_control as control
import btc5m_live_events as live


# The pipe child replays intact Rust frames, never trading or signing. At an
# ACK it checks the on-disk prefix before emitting any subsequent frame.
_R22_PIPE_CHILD = r'''
import json
import signal
import sys
from pathlib import Path

signal.signal(signal.SIGINT, signal.SIG_IGN)
wire, events_path, fault_at = sys.argv[1:]
fault_at = int(fault_at)
expected = []
for index, frame in enumerate(Path(wire).read_bytes().splitlines(keepends=True)):
    if index == fault_at:
        sys.stdout.buffer.write(b"BTC5M_EVENT {\n")
        sys.stdout.buffer.flush()
        # EOF is the supervisor's stop barrier. Send the original closure and
        # following order frames only after it; no further ACK is allowed.
        if sys.stdin.buffer.read() != b"":
            sys.exit(43)
    sys.stdout.buffer.write(frame)
    sys.stdout.buffer.flush()
    if 0 <= fault_at <= index:
        continue
    event = json.loads(frame[len(b"BTC5M_EVENT "):])
    expected.append(event["event_seq"])
    payload = event["payload"]
    if (event["event_kind"] == "order" and payload["attempt_phase"] == "PREPARED"
            and payload["signed_hash"] is not None and payload["reason"] == "NONE"):
        ack = f"A {event['event_seq']} {payload['signed_hash']}\n".encode("ascii")
        if sys.stdin.buffer.readline() != ack:
            sys.exit(42)
        persisted = [json.loads(line) for line in Path(events_path).read_bytes().splitlines()]
        if [row["event_seq"] for row in persisted] != expected or (
                persisted[-1]["payload"]["signed_hash"] != payload["signed_hash"]):
            sys.exit(44)
'''


def _r22_prepared(event: dict) -> bool:
    payload = event["payload"]
    return (event["event_kind"] == "order" and payload["attempt_phase"] == "PREPARED"
            and payload["signed_hash"] is not None and payload["reason"] == "NONE")


def _r22_new_risk(event: dict) -> bool:
    kind, payload = event["event_kind"], event["payload"]
    return (_r22_prepared(event)
            or (kind == "reservation" and payload["action"] == "RESERVE")
            or (kind == "decision" and payload["decision"]["phase"] == "FINAL_SEND"))


def test_rr27_archived_refusal_extracts_only_accepted_constraints() -> None:
    import hashlib
    directory = Path(__file__).resolve().parents[8] / "data/reports/2026-12-08-btc5m-controlled-paper/evidence/btc5m-live-20261208-232827"
    names = ("started.json", "public-config.json", "live-context.json", "ended.json", "events.jsonl", "stop-output.json")
    raw = {name:(directory / name).read_bytes() for name in names}
    hashes = {name:hashlib.sha256(data).hexdigest() for name, data in raw.items()}
    started, public, context = (live.strict_json(raw[name]) for name in names[:3])
    live.check_metadata(started, public, context)
    events = [live.validate_live_event(live.EVENT_PREFIX + line, started["public_config_identity"])
              for line in raw["events.jsonl"].splitlines(keepends=True)]
    stop, ended = live.strict_json(raw["stop-output.json"]), live.strict_json(raw["ended.json"])
    constraints = live.archived_unknown_constraints(events, stop, ended, started["public_config_identity"])
    assert len(constraints) == 1
    row = constraints[0]
    assert (row["candidate_id"], row["attempt_id"], row["prepared_seq"], row["send_permit_seq"]) == ("34", "3", 85, 87)
    assert row["signed_hash"] == "0x45c5c72b98369eed7e392d60a99ff5685b04eab5d13c825038cb187d3bf20ddf"
    assert row["request_gross_atoms"] == "1490000000000000000"
    assert row["max_cash_atoms"] == "998300000000000000"
    assert row["min_net_shares_atoms"] == "1460200000000000000"
    assert row["removal_locked_until"] is None and row["known_execution"] == []
    assert row["accounting"] == events[-1]["accounting"]
    for name, value in (("bytes", stop["bytes"] + 1), ("truncated", True), ("stream", "stderr"),
                        ("text", stop["text"] + "\n")):
        broken = dict(stop, **{name:value})
        try:
            live.archived_unknown_constraints(events, broken, ended, started["public_config_identity"])
        except live.LiveInvalid:
            pass
        else:
            raise AssertionError(f"accepted corrupted archived refusal: {name}")
    assert {name:hashlib.sha256((directory / name).read_bytes()).hexdigest() for name in names} == hashes


class R27UnknownTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        target = Path(os.environ["CARGO_TARGET_DIR"])
        binaries = [path for path in (target / "debug/deps").glob("polymarket_toolkits-*")
                    if path.is_file() and os.access(path, os.X_OK) and path.suffix == ""]
        if len(binaries) != 1:
            raise AssertionError(f"expected one freshly built test binary: {binaries}")
        cls.binary = binaries[0]
        cls.frames = cls._native_frames("timeout")
        cls.events = [live.validate_live_event(frame) for frame in cls.frames]

    @staticmethod
    def _native_frames(mode: str) -> list[bytes]:
        selector = ("bot::runtime::live_control::r16_diagnostics::"
                    f"rr27_{mode}_original_supervisor_probe")
        process = subprocess.Popen([str(R27UnknownTests.binary), selector, "--exact", "--ignored", "--nocapture"],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        assert process.stdin is not None and process.stdout is not None and process.stderr is not None
        frames = []
        for frame in process.stdout:
            if not frame.startswith(live.EVENT_PREFIX):
                continue
            event = live.validate_live_event(frame)
            frames.append(frame)
            if _r22_prepared(event):
                process.stdin.write(f"A {event['event_seq']} {event['payload']['signed_hash']}\n".encode())
                process.stdin.flush()
        process.wait(timeout=30)
        stderr = process.stderr.read()
        if process.returncode != 0:
            raise AssertionError((process.returncode, stderr))
        events = [live.validate_live_event(frame) for frame in frames]
        if not events or events[-1]["event_kind"] != "final":
            raise AssertionError("original producer did not reach FINAL")
        return frames

    def test_rr27_original_timeout_full_stream_reaches_store_and_reader(self) -> None:
        with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"], prefix="rr27-unknown-") as root:
            store = live.LiveEventStore(Path(root) / "run", *metadata(self.frames[0]))
            try:
                for frame in self.frames:
                    store.append(frame)
                final = store.relations.final
                assert final is not None
                self.assertFalse(final["payload"]["execution_complete"])
                self.assertFalse(final["payload"]["cash_complete"])
                self.assertTrue(final["payload"]["takeover_required"])
                store.finish(ended_from_native(final))
                result = live.read_live_run(store.directory)
                self.assertEqual(result["events"], self.events)
                self.assertEqual(result["status"], "INCOMPLETE")
            finally:
                store.close()


    def test_rr27_original_timeout_and_403_through_supervisor(self) -> None:
        for mode in ("timeout", "jurisdiction403"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory(
                    dir=os.environ["TMPDIR"], prefix="rr27-supervisor-") as root:
                frozen_metadata = metadata(self.frames[0])
                (Path(root) / "data/reports/component/evidence").mkdir(parents=True)
                store = live.LiveEventStore(Path(root) / "data/reports/component/evidence" / frozen_metadata[0]["run_id"], *frozen_metadata)
                selector = ("bot::runtime::live_control::r16_diagnostics::"
                            f"rr27_{mode}_original_supervisor_probe")
                process = subprocess.Popen([str(self.binary), selector, "--exact", "--ignored", "--nocapture"],
                                           stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                try:
                    now = datetime.datetime.now(datetime.timezone.utc)
                    facts, final = control.supervise(process, store, now, control.boottime(), run_seconds=10)
                    control.finish_live_evidence(store, facts, final)
                    result = live.read_live_run(store.directory)
                    self.assertEqual(facts["child_returncode"], 0, facts)
                    self.assertNotEqual(facts["stop_reason"], "OUTPUT_INVALID", facts)
                    self.assertFalse(facts["forced_cleanup"])
                    assert final is not None
                    self.assertFalse(final["payload"]["execution_complete"])
                    self.assertFalse(final["payload"]["cash_complete"])
                    self.assertTrue(final["payload"]["takeover_required"])
                    self.assertEqual(result["status"], "INCOMPLETE", result["reasons"])
                    self.assertEqual(result["ended"]["final_event_seq"], final["event_seq"])
                    self.assertEqual(len(final["payload"]["unresolved"]), 1)
                    # The actual repaired producer output is not the archived
                    # OUTPUT_INVALID input. Exercise the production classifier,
                    # not just the pure old-refusal helper or ended.reason.
                    import btc5m_launch as launch
                    import btc5m_live_guard as guard
                    from unittest import mock
                    started, _, context = frozen_metadata
                    activation = {'schema_version':'btc5m-live-activation/1', 'takeover_ref':'rr27-a-predecessor',
                        **{key:context[key] for key in ('authorization_ref','risk_window_id','operations_mode','account_identity','deadline_at','candidate_digest','gas_policy')},
                        'not_before':context['started_at'], 'storage_binding':{'deployment_id':'r27-fixture-dep',
                            'database':'tradingagents','collection':'07_trading_btc5m_live_guard','credential_env':guard.CREDENTIAL_ENV,
                            'endpoint_id':{'scheme':'mongodb','hosts':['127.0.0.1:27017'],'replica_set':None,'tls':False}}}
                    old_bytes = live.canonical(activation) + b'\n'
                    safety = {'schema_version':'btc5m-restart-safety-facts/3','account_identity':context['account_identity'],
                        'asset':context['asset_units'], 'deployment_id':'r27-fixture-dep',
                        **{'old_'+key:started[key] for key in ('run_id','risk_window_id','authorization_ref')},
                        'old_candidate_digest':context['candidate_digest']}
                    existing = {key:started[key] for key in ('run_id','risk_window_id','authorization_ref')}
                    existing['candidate_digest'] = context['candidate_digest']
                    with mock.patch.object(launch, 'ROOT', Path(root)), mock.patch.object(
                            live, 'archived_unknown_constraints', wraps=live.archived_unknown_constraints) as classify_old, mock.patch.object(
                            live, 'validate_live_event', wraps=live.validate_live_event) as validate, mock.patch.object(
                            guard, 'validate_activation', wraps=guard.validate_activation) as validate_old, mock.patch.object(
                            os, 'open', wraps=os.open) as open_source:
                        try:
                            _, classified = launch._read_predecessor_protection(existing, old_bytes, safety,
                                max(datetime.datetime.now(datetime.timezone.utc), live.timestamp(final['event_time'])), recovery={})
                        except launch.Refused as error:
                            self.assertEqual(error.reason, 'RESTART_OCCUPANCY_UNKNOWN')
                        else:
                            self.assertIsNone(classified)
                        classify_old.assert_not_called()
                        self.assertEqual(validate.call_count, final['event_seq'])
                        validate_old.assert_called_once()
                        self.assertEqual(open_source.call_count, 5)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=5)
                    store.close()

    def test_rr27_used_pair_and_intervening_economics_are_not_self_loops(self) -> None:
        post_index = next(index for index, event in enumerate(self.events)
                          if event["event_kind"] == "order"
                          and event["payload"]["reason"] == "FACT_INCOMPLETE")
        relation = live.LiveRelations(self.events[0]["run_id"], self.events[0]["risk_window_id"])
        for event in self.events[:post_index]:
            relation = relation.stage(event)
        post = self.events[post_index]
        accepted = relation.stage(post)
        third = copy.deepcopy(post)
        third["event_seq"] += 1
        with self.assertRaises(live.LiveInvalid):
            accepted.stage(third)
        for key in ("remaining", "execution", "applied", "watermark"):
            changed = copy.deepcopy(relation)
            attempt = changed.attempts[post["payload"]["attempt_id"]]
            if key == "remaining":
                attempt[key] -= 1
            elif key == "execution":
                attempt[key] = {"closure": "OPEN"}
            elif key == "applied":
                attempt[key]["net_cash_atoms"] += 1
            else:
                attempt[key]["gross_q"] = 1
            with self.subTest(key=key), self.assertRaises(live.LiveInvalid):
                changed.stage(post)
        # A schema-valid intervening accounting change invalidates the pair,
        # even after its old value comes back; a neutral fact is allowed.
        for drift in (False, True):
            changed = relation
            fact = copy.deepcopy(next(event for event in self.events if event["event_kind"] == "reconciliation"))
            fact["accounting"] = copy.deepcopy(post["accounting"])
            fact["event_seq"] = changed.seq + 1
            if drift:
                fact["accounting"]["cost"] = "1"
            changed = changed.stage(fact)
            if drift:
                fact = copy.deepcopy(fact)
                fact["accounting"] = copy.deepcopy(post["accounting"])
                fact["event_seq"] += 1
                changed = changed.stage(fact)
            later = copy.deepcopy(post)
            later["event_seq"] = changed.seq + 1
            if drift:
                with self.assertRaises(live.LiveInvalid):
                    changed.stage(later)
            else:
                changed.stage(later)
        for kind in ("stop", "execution", "reservation"):
            changed = copy.deepcopy(relation)
            changed.economic_generation += 1
            with self.subTest(kind=kind), self.assertRaises(live.LiveInvalid):
                changed.stage(post)

    def test_rr27_pair_negative_controls_leave_store_and_index_unchanged(self) -> None:
        post_index = next(index for index, event in enumerate(self.events)
                          if event["event_kind"] == "order"
                          and event["payload"]["reason"] == "FACT_INCOMPLETE")
        original = self.events[post_index]
        mutations = [
            ("signed_hash", "0x" + "f" * 64), ("candidate_id", "2"), ("attempt_id", "2"),
            ("venue_order_id", "foreign"), ("request_gross_atoms", "2500000000000000001"),
            ("max_cash_atoms", "999999999999999999"), ("min_net_shares_atoms", "2449999999999999999"),
            ("removal_locked_until", original["event_time"]), ("submission", "NOT_SUBMITTED"),
            ("attempt_phase", "PREPARED"), ("reason", "NONE"),
        ]
        cases = []
        for key, value in mutations:
            event = copy.deepcopy(original)
            event["payload"][key] = value
            cases.append((key, event))
        for key, value in (("stage", "FACTS"), ("detail", "NONE"),
                           ("checked_elapsed_ms", 20999), ("tick_started_elapsed_ms", 21000)):
            event = copy.deepcopy(original)
            event["payload"]["diagnostic"][key] = value
            cases.append((key, event))
        event = copy.deepcopy(original)
        event["accounting"]["cost"] = "1"
        cases.append(("accounting", event))
        event = copy.deepcopy(original)
        event["event_time"] = "2020-01-01T00:00:00.000Z"
        cases.append(("time", event))
        for name, event in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory(
                    dir=os.environ["TMPDIR"], prefix="rr27-refused-") as root:
                store = live.LiveEventStore(Path(root) / "run", *metadata(self.frames[0]))
                try:
                    for frame in self.frames[:post_index]:
                        store.append(frame)
                    before = (store.directory / "events.jsonl").read_bytes()
                    index_before = copy.deepcopy(store.relations.__dict__)
                    acks = []
                    with self.assertRaises(live.LiveInvalid):
                        store.append(live.EVENT_PREFIX + live.canonical(event) + b"\n", acks.append)
                    self.assertEqual(acks, [])
                    self.assertEqual(store.relations.__dict__, index_before)
                    self.assertEqual((store.directory / "events.jsonl").read_bytes(), before)
                finally:
                    store.close()


    # Store-boundary regressions share the same original native producer fixture.

    def _prefix(self, root: str):
        index = next(index for index, event in enumerate(self.events)
                     if event["event_kind"] == "order"
                     and event["payload"]["reason"] == "FACT_INCOMPLETE")
        store = live.LiveEventStore(Path(root) / "run", *metadata(self.frames[0]))
        for frame in self.frames[:index]:
            store.append(frame)
        return store, copy.deepcopy(self.events[index])

    def _refused(self, store, event, reason="OUTPUT_INVALID") -> None:
        before = copy.deepcopy(store.relations.__dict__)
        raw = (store.directory / "events.jsonl").read_bytes()
        acks = []
        with self.assertRaisesRegex(live.LiveInvalid, reason):
            store.append(live.EVENT_PREFIX + live.canonical(event) + b"\n", acks.append)
        self.assertEqual(store.relations.__dict__, before)
        self.assertEqual((store.directory / "events.jsonl").read_bytes(), raw)
        self.assertEqual(acks, [])
        self.assertTrue(store.failed)

    def test_rr27_every_envelope_accounting_and_clock_field_is_bound(self) -> None:
        index = next(index for index, event in enumerate(self.events)
                     if event["event_kind"] == "order"
                     and event["payload"]["reason"] == "FACT_INCOMPLETE")
        original = self.events[index]
        cases = []
        for key, value in (("run_id", "foreign"), ("risk_window_id", "foreign"),
                           ("market_id", "999"), ("token", "999"),
                           ("event_seq", index), ("event_seq", index + 2)):
            event = copy.deepcopy(original)
            event[key] = value
            cases.append((key, event))
        for key, value in (("expires_at", "2030-01-01T00:00:00.000Z"), ("diagnostic", None),
                           ("signed_hash", None), ("attempt_phase", "CLOSED")):
            event = copy.deepcopy(original)
            event["payload"][key] = value
            cases.append((key, event))
        event = copy.deepcopy(original)
        event["payload"]["diagnostic"]["checked_at"] = "2020-01-01T00:00:00.000Z"
        cases.append(("checked_at", event))
        for key, value in original["accounting"].items():
            event = copy.deepcopy(original)
            changed = (not value if type(value) is bool else "1" if value is None else
                       "COMPLETE" if key == "status" else "FACT_CONFLICT" if key == "reason" else
                       "MEASURED" if key == "gas_status" else
                       "2020-01-01T00:00:00.000Z" if key == "mark_time" else str(int(value) + 1))
            event["accounting"][key] = changed
            cases.append(("accounting." + key, event))
        for name, event in cases:
            with self.subTest(field=name), tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as root:
                store, _ = self._prefix(root)
                try:
                    self._refused(store, event)
                finally:
                    store.close()

    def test_rr27_actual_intervening_stop_latch_reserve_execution_and_final(self) -> None:
        for kind in ("stop", "loss_latch", "reservation", "execution", "final"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as root:
                store, post = self._prefix(root)
                try:
                    if kind in ("stop", "loss_latch"):
                        intervening = copy.deepcopy(next(event for event in self.events if event["event_kind"] == "stop"))
                        intervening.update(event_seq=post["event_seq"], accounting=copy.deepcopy(post["accounting"]))
                        if kind == "loss_latch":
                            intervening["event_kind"] = "loss_latch"
                            intervening["payload"] = {"latched":True, "trigger_net_pnl_atoms":None,
                                                       "reason":"LOSS_LATCH"}
                            intervening["accounting"]["loss_latched"] = True
                        live.validate_live_event(intervening)
                        store.append(live.EVENT_PREFIX + live.canonical(intervening) + b"\n")
                        post["event_seq"] += 1
                        self._refused(store, post)
                    elif kind == "reservation":
                        duplicate = copy.deepcopy(next(event for event in self.events if event["event_kind"] == "reservation"))
                        duplicate.update(event_seq=post["event_seq"], accounting=copy.deepcopy(post["accounting"]))
                        self._refused(store, duplicate)
                    elif kind == "final":
                        # Original final retains the unresolved reserve. It is not a zero-PnL claim.
                        final = copy.deepcopy(self.events[-1])
                        final["event_seq"] = post["event_seq"]
                        store.append(live.EVENT_PREFIX + live.canonical(final) + b"\n")
                        post["event_seq"] += 1
                        self._refused(store, post)
                    else:
                        tail = next(event for event in self.events if event["event_kind"] == "execution")
                        intervening = copy.deepcopy(tail)
                        intervening.update(event_seq=post["event_seq"], accounting=copy.deepcopy(post["accounting"]))
                        store.append(live.EVENT_PREFIX + live.canonical(intervening) + b"\n")
                        post["event_seq"] += 1
                        self._refused(store, post)
                finally:
                    store.close()

    def test_rr27_unknown_cannot_close_release_or_claim_complete(self) -> None:
        with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as root:
            store, post = self._prefix(root)
            store.close()
        mutations = []
        closed = copy.deepcopy(post)
        closed["payload"].update(attempt_phase="CLOSED", submission="NOT_SUBMITTED")
        mutations.append(("unsent-close", closed))
        release = copy.deepcopy(next(event for event in self.events if event["event_kind"] == "reservation"))
        release.update(event_seq=post["event_seq"], accounting=copy.deepcopy(post["accounting"]))
        release["payload"].update(action="RELEASE", remaining_atoms="0")
        mutations.append(("unproven-release", release))
        final = copy.deepcopy(self.events[-1])
        final["event_seq"] = post["event_seq"]
        final["payload"].update(audit_complete=True, execution_complete=True, cash_complete=True,
                                 takeover_required=False)
        budget = str(live.frozen_window(metadata(self.frames[0])[0]["public_config_identity"])[0])
        final["accounting"].update(status="COMPLETE", reason="NONE", cash=budget, available=budget,
                                     nav=budget, cost="0", realized="0", unrealized="0", net_pnl="0", reserved="0")
        mutations.append(("zero-pnl-final", final))
        for name, event in mutations:
            live.validate_live_event(event)
            with self.subTest(case=name), tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as root:
                store, _ = self._prefix(root)
                try:
                    self._refused(store, event)
                finally:
                    store.close()

    def test_rr27_post_pair_io_failure_never_commits_or_retries(self) -> None:
        from unittest.mock import patch
        for fault in ("write", "flush", "fsync", "readback"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as root:
                store, post = self._prefix(root)
                try:
                    index = copy.deepcopy(store.relations.__dict__)
                    acks = []
                    if fault == "fsync":
                        failure = patch.object(live.os, "fsync", side_effect=OSError("fixture fsync"))
                    elif fault == "readback":
                        failure = patch("btc5m_live_events.open", side_effect=OSError("fixture readback"))
                    else:
                        from unittest.mock import Mock
                        broken = Mock(wraps=store.stream)
                        getattr(broken, fault).side_effect = OSError("fixture " + fault)
                        failure = patch.object(store, "stream", broken)
                    with failure, self.assertRaisesRegex(live.LiveInvalid, "AUDIT_UNAVAILABLE"):
                        store.append(live.EVENT_PREFIX + live.canonical(post) + b"\n", acks.append)
                    self.assertTrue(store.failed)
                    self.assertEqual(store.relations.__dict__, index)
                    self.assertEqual(acks, [])
                    # I/O may already have changed the file; no rollback assertion.
                    with self.assertRaisesRegex(live.LiveInvalid, "AUDIT_UNAVAILABLE"):
                        store.append(live.EVENT_PREFIX + live.canonical(post) + b"\n", acks.append)
                    self.assertEqual(store.relations.__dict__, index)
                finally:
                    store.close()


class R16RelationsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.frames = native_stream(
            "bot::runtime::live_control::candidate_tests::claim_wait::the_real_producer_trades_again_after_the_exact_claim_and_the_reader_follows_it"
        )
        cls.events = [live.validate_live_event(frame) for frame in cls.frames]

    def test_historical_order_missing_diagnostic_is_null_but_object_keys_are_required(self) -> None:
        order = copy.deepcopy(next(event for event in self.events if event["event_kind"] == "order"))
        order["payload"].pop("diagnostic")
        self.assertIsNone(live.validate_live_event(order)["payload"]["diagnostic"])
        diagnostic = {
            "stage": "FACTS", "detail": "BOOK_STALE", "checked_at": order["event_time"],
            "checked_elapsed_ms": 10001, "tick_started_elapsed_ms": 0,
            "book_receipt_age_ms": 10001, "spot_receipt_age_ms": 1,
            "account_receipt_age_ms": 1, "book_request_age_ms": 10002,
            "spot_request_age_ms": 2,
        }
        order["payload"]["diagnostic"] = diagnostic
        live.validate_live_event(order)
        for key in diagnostic:
            broken = copy.deepcopy(order)
            del broken["payload"]["diagnostic"][key]
            with self.subTest(missing=key), self.assertRaises(live.LiveInvalid):
                live.validate_live_event(broken)
        for value in (True, -1, 1.5):
            broken = copy.deepcopy(order)
            broken["payload"]["diagnostic"]["book_receipt_age_ms"] = value
            with self.subTest(age=value), self.assertRaises(live.LiveInvalid):
                live.validate_live_event(broken)

    def test_diagnostic_unknown_and_duplicate_keys_are_refused(self) -> None:
        order = copy.deepcopy(next(event for event in self.events if event["event_kind"] == "order"))
        order["payload"]["diagnostic"] = {"stage": "FACTS", "detail": "NONE", "checked_at": None,
            "checked_elapsed_ms": None, "tick_started_elapsed_ms": None, "book_receipt_age_ms": None,
            "spot_receipt_age_ms": None, "account_receipt_age_ms": None, "book_request_age_ms": None,
            "spot_request_age_ms": None}
        live.validate_live_event(order)
        broken = copy.deepcopy(order)
        broken["payload"]["diagnostic"]["unexpected"] = 0
        with self.assertRaises(live.LiveInvalid):
            live.validate_live_event(broken)
        duplicate = json.dumps(order).replace('"stage": "FACTS"', '"stage": "FACTS", "stage": "FACTS"')
        with self.assertRaises(live.LiveInvalid):
            live.validate_live_event(duplicate.encode())

    def test_first_hard_stop_cannot_be_renamed_by_a_later_cash_stop(self) -> None:
        relation = live.LiveRelations(self.events[0]["run_id"], self.events[0]["risk_window_id"])
        sequence = 0
        for original in self.events:
            if original["event_kind"] == "stop":
                hard = copy.deepcopy(original)
                hard["payload"]["reason"] = "DATA_UNAVAILABLE"
                hard["payload"]["stop_detail"] = "READ_FAILED"
                sequence += 1
                hard["event_seq"] = sequence
                relation = relation.stage(hard)
            event = copy.deepcopy(original)
            sequence += 1
            event["event_seq"] = sequence
            relation = relation.stage(event)
            if event["event_kind"] == "payout" and event["payload"]["status"] == "CASH_CONFIRMED":
                self.assertFalse(relation.cash_pending)
                self.assertTrue(relation.stopped)
                self.assertEqual(relation.stop_reason, "DATA_UNAVAILABLE")
                break
        else:
            self.fail("original producer supplied no confirmed cash")

    def test_one_atom_cash_mutation_cannot_pass_the_relation_index(self) -> None:
        relation = live.LiveRelations(self.events[0]["run_id"], self.events[0]["risk_window_id"])
        for event in self.events:
            if event["event_kind"] == "payout" and event["payload"]["status"] == "CASH_CONFIRMED":
                for offset in (-1, 1):
                    broken = copy.deepcopy(event)
                    cash = str(int(broken["payload"]["claim_value_atoms"]) + offset)
                    broken["payload"]["claim_value_atoms"] = cash
                    broken["payload"]["cash_received_atoms"] = cash
                    with self.subTest(offset=offset), self.assertRaises(live.LiveInvalid):
                        relation.stage(broken)
                return
            relation = relation.stage(event)
        self.fail("original producer supplied no confirmed cash")


    def test_actual_account_adapter_two_orders_have_one_complete_original_reader_run(self) -> None:
        names = (
            ("actual_adapter_result_first_cash_then_second_real_post", 2, 2),
            ("settlement_http503_recovers_and_trades_again", 2, 2),
            ("category_http429_account_recovers_and_trades_again", 2, 1),
            ("original_drive_category_fault_recovers_without_restart_or_duplicate_post", 2, 1),
            ("actual_adapter_cash_first_result_then_second_real_post", 2, 2),
            ("original_drive_result_first_recovers_and_posts_without_restart", 2, 2),
            ("original_drive_cash_first_recovers_and_posts_without_restart", 2, 2),
            ("actual_adapter_two_claims_paid_separately_keep_wait_until_every_owner_closes", 2, 2),
            ("actual_adapter_zero_payout_removes_inventory_without_inventing_a_cash_claim", 1, 0),
            ("closed_reread_preserves_final_without_reapplying_or_stopping", 1, 1),
        )
        for fixture, attempts, confirmed in names:
            with self.subTest(fixture=fixture):
                name = "bot::runtime::live_control::r16_cash_drive::" + fixture
                result = subprocess.run(
                    ["cargo", "test", "--locked", "--offline", "--target-dir", os.environ["CARGO_TARGET_DIR"],
                     "--lib", name, "--", "--exact", "--nocapture"],
                    cwd=Path(__file__).resolve().parents[3], capture_output=True, timeout=120,
                )
                self.assertEqual(result.returncode, 0, result.stderr.decode() + result.stdout.decode())
                self.assertIn(b"1 passed", result.stdout)
                frames = [line + b"\n" for line in result.stdout.splitlines() if line.startswith(live.EVENT_PREFIX)]
                self.assertTrue(frames)
                with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"], prefix="r16-adapter-") as root:
                    store = live.LiveEventStore(Path(root) / "run", *metadata(frames[0]))
                    try:
                        for frame in frames:
                            store.append(frame)
                        final = store.relations.final
                        self.assertIsNotNone(final)
                        self.assertTrue(final["payload"]["cash_complete"])
                        # Original explicit DEADLINE stop retains its conservative handoff flag.
                        self.assertTrue(final["payload"]["takeover_required"])
                        self.assertEqual(final["payload"]["stop_reason"], "DEADLINE")
                        self.assertEqual(final["payload"]["positions"], [])
                        self.assertEqual(len(store.relations.attempts), attempts)
                        self.assertEqual(sum(item["confirmed"] for item in store.relations.claims.values()), confirmed)
                        ended = ended_from_native(final)
                        ended["incomplete_reason"] = None
                        store.finish(ended)
                        read = live.read_live_run(store.directory)
                        self.assertEqual(read["status"], "COMPLETE", read["reasons"])
                        if fixture == "closed_reread_preserves_final_without_reapplying_or_stopping":
                            events = [live.validate_live_event(frame) for frame in frames]
                            executions = [e["payload"] for e in events if e["event_kind"] == "execution"]
                            proven = next(i for i, e in enumerate(executions) if e["closure"] == "FINAL")
                            degraded = [e for e in executions[proven + 1:] if e["closure"] == "UNPROVEN"]
                            self.assertEqual(len(degraded), 2)
                            self.assertTrue(all(not e["pages_complete"] for e in degraded))
                            self.assertTrue(all(all(v is None for v in e["delta"].values()) for e in degraded))
                            self.assertEqual(executions[-1]["closure"], "FINAL")
                            self.assertEqual(set(executions[-1]["delta"].values()), {"0"})
                            self.assertEqual([e["payload"]["reason"] for e in events if e["event_kind"] == "stop"],
                                             ["CASH_PENDING", "DEADLINE"])
                    finally:
                        store.close()


    def _r22_frames(self, fixture: str) -> list[bytes]:
        name = "bot::runtime::live_control::r16_cash_drive::" + fixture
        result = subprocess.run(
            ["cargo", "test", "--locked", "--offline", "--target-dir", os.environ["CARGO_TARGET_DIR"],
             "--lib", name, "--", "--exact", "--nocapture"],
            cwd=Path(__file__).resolve().parents[3], capture_output=True, timeout=120,
        )
        self.assertEqual(result.returncode, 0, result.stderr.decode() + result.stdout.decode())
        self.assertIn(b"1 passed", result.stdout)
        frames = [line for line in result.stdout.splitlines(keepends=True)
                  if line.startswith(live.EVENT_PREFIX)]
        self.assertTrue(frames)
        return frames

    def _supervise_r22(self, frames: list[bytes], *, fault_at: int = -1) -> tuple:
        with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"], prefix="r22-pipe-") as root:
            directory = Path(root) / "run"
            wire = Path(root) / "native.txt"
            wire.write_bytes(b"".join(frames))
            store = live.LiveEventStore(directory, *metadata(frames[0]))
            try:
                process = subprocess.Popen(
                    [sys.executable, "-B", "-c", _R22_PIPE_CHILD, str(wire),
                     str(directory / "events.jsonl"), str(fault_at)],
                    env={"PATH": "/usr/bin:/bin"}, stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )
                now = datetime.datetime.now(datetime.timezone.utc)
                facts, final = control.supervise(process, store, now, control.boottime(),
                                                 run_seconds=10)
                control.finish_live_evidence(store, facts, final)
                read = live.read_live_run(directory)
                persisted = (directory / "events.jsonl").read_bytes()
                self.assertEqual(persisted, b"".join(live.canonical(event) + b"\n"
                                                    for event in read["events"]))
                self.assertEqual(facts["events"], len(read["events"]))
                self.assertEqual(facts["child_returncode"], 0, (facts, read["reasons"]))
                self.assertFalse(facts["forced_cleanup"])
                return facts, final, read, len(store.relations.attempts)
            finally:
                store.close()

    def test_r22_original_drive_stream_and_irreversible_stop(self) -> None:
        frames = self._r22_frames("r22_incident_second_probe_then_original_send")
        facts, final, read, attempts = self._supervise_r22(frames)
        self.assertEqual(facts["launcher_exit"], 0, facts)
        self.assertIsNotNone(final)
        self.assertEqual(final["payload"]["stop_reason"], "DEADLINE")
        self.assertTrue(final["payload"]["takeover_required"])
        self.assertTrue(final["payload"]["cash_complete"])
        self.assertEqual(final["payload"]["positions"], [])
        self.assertEqual(attempts, 2)
        self.assertEqual(read["status"], "COMPLETE", read["reasons"])
        events = read["events"]
        self.assertEqual(events, [live.validate_live_event(frame) for frame in frames])
        target = [event for event in events if event["event_kind"] == "payout"
                  and event["token"] == "77"]
        self.assertEqual([event["payload"]["status"] for event in target],
                         ["CASH_PENDING", "CASH_CONFIRMED"])
        self.assertEqual(target[-1]["payload"]["cash_received_atoms"], "2332400000000000000")
        send = next(event for event in events if event["market_id"] == "2"
                    and event["event_kind"] == "decision"
                    and event["payload"]["decision"]["phase"] == "FINAL_SEND")
        prepared = [event for event in events if _r22_prepared(event)]
        self.assertEqual([event["market_id"] for event in prepared], ["1", "2"])
        fault_at = events.index(target[-1])
        self.assertLess(prepared[0]["event_seq"], target[-1]["event_seq"])
        self.assertLess(target[-1]["event_seq"], prepared[1]["event_seq"])
        self.assertLess(target[-1]["event_seq"], send["event_seq"])

        # After the malformed line closes the control channel, replay the exact
        # remaining bytes (including closure, PREPARED, FINAL_SEND and final).
        facts, final, read, attempts = self._supervise_r22(frames, fault_at=fault_at)
        self.assertEqual((facts["launcher_exit"], facts["stop_reason"], facts["stop_output"]),
                         (1, "OUTPUT_INVALID", "WRITTEN"))
        self.assertIsNone(final)
        self.assertEqual(attempts, 1)
        self.assertEqual(read["events"], events[:fault_at])
        self.assertEqual(read["status"], "INCOMPLETE", read["reasons"])
        ended = read["ended"]
        self.assertEqual(ended["exit_facts"]["stop_reason"], "OUTPUT_INVALID")
        self.assertEqual(ended["incomplete_reason"], "AUDIT_UNAVAILABLE")
        self.assertIsNone(ended["final_event_seq"])
        self.assertFalse(ended["cash_complete"])
        self.assertTrue(ended["takeover_required"])

        late_frames = self._r22_frames("r22_refuses_conflicts_and_late_proof")
        facts, final, read, attempts = self._supervise_r22(late_frames)
        self.assertEqual(facts["launcher_exit"], 0, facts)
        self.assertEqual(read["events"], [live.validate_live_event(frame) for frame in late_frames])
        stops = [event for event in read["events"] if event["event_kind"] == "stop"]
        self.assertTrue(stops)
        for stop in stops:
            self.assertEqual(stop["payload"]["reason"], "RECONCILIATION_REQUIRED")
            self.assertEqual(stop["payload"]["stop_detail"], "INVENTORY_MISMATCH")
        hard_stop = stops[0]
        self.assertFalse(any(_r22_new_risk(event) for event in read["events"]
                             if event["event_seq"] > hard_stop["event_seq"]))
        self.assertFalse(any(event["event_kind"] == "payout"
                             and event["payload"]["status"] == "CASH_CONFIRMED"
                             for event in read["events"]))
        self.assertIsNotNone(final)
        self.assertEqual(final["payload"]["stop_reason"], "RECONCILIATION_REQUIRED")
        self.assertTrue(final["payload"]["takeover_required"])
        self.assertFalse(final["payload"]["cash_complete"])
        self.assertEqual(attempts, 1)
        self.assertEqual(read["status"], "INCOMPLETE", read["reasons"])
        self.assertEqual(read["ended"]["exit_facts"]["stop_reason"], "RECONCILIATION_REQUIRED")
        self.assertEqual(read["ended"]["incomplete_detail"], "INVENTORY_MISMATCH")
        self.assertEqual(read["ended"]["incomplete_reason"], "FACT_INCOMPLETE")
        reserve = next(event for event in events if event["market_id"] == "2"
                       and event["event_kind"] == "reservation"
                       and event["payload"]["action"] == "RESERVE")
        for proposal in (reserve, send):
            with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"], prefix="r22-refuse-") as root:
                store = live.LiveEventStore(Path(root) / "run", *metadata(frames[0]))
                try:
                    index = events.index(proposal)
                    for frame in frames[:index]:
                        store.append(frame)
                    # Only the hard-stop fact comes from the second native run.
                    # Sequence, time and accounting belong to this valid prefix.
                    context = events[index - 1]
                    stop = dict(hard_stop, event_seq=proposal["event_seq"],
                                event_time=context["event_time"], accounting=context["accounting"])
                    store.append(live.EVENT_PREFIX + json.dumps(stop).encode() + b"\n")
                    event_path = store.directory / "events.jsonl"
                    before = event_path.read_bytes()
                    acks = []
                    after_stop = dict(proposal, event_seq=proposal["event_seq"] + 1)
                    with self.assertRaisesRegex(live.LiveInvalid, "OUTPUT_INVALID"):
                        store.append(live.EVENT_PREFIX + json.dumps(after_stop).encode() + b"\n", acks.append)
                    self.assertEqual(acks, [])
                    self.assertEqual(event_path.read_bytes(), before)
                finally:
                    store.close()

    def test_r22_independent_cash_is_audited_once_per_claim(self) -> None:
        frames = self._r22_frames("r22_independent_c_cash_requires_its_own_redemption")
        batches: list[list[bytes]] = [[]]
        for frame in frames:
            batches[-1].append(frame)
            if live.validate_live_event(frame)["event_kind"] == "final":
                batches.append([])
        self.assertEqual(len(batches), 3)
        self.assertEqual(batches[-1], [])
        for stream, success in zip(batches[:2], (True, False)):
            with self.subTest(success=success), tempfile.TemporaryDirectory(
                dir=os.environ["TMPDIR"], prefix="r22-independent-",
            ) as root:
                store = live.LiveEventStore(Path(root) / "run", *metadata(stream[0]))
                try:
                    confirmed = []
                    for frame in stream:
                        event = store.append(frame)
                        if (event["event_kind"] == "payout"
                                and event["payload"]["status"] == "CASH_CONFIRMED"):
                            confirmed.append((event["token"], event["payload"]["cash_received_atoms"]))
                    final = store.relations.final
                    assert final is not None
                    self.assertEqual(sorted(confirmed),
                                     [("177", "2475000000000000000"), ("77", "2475000000000000000")]
                                     if success else [])
                    self.assertEqual(final["payload"]["cash_complete"], success)
                    self.assertEqual(final["payload"]["stop_reason"],
                                     "DEADLINE" if success else "RECONCILIATION_REQUIRED")
                    ended = ended_from_native(final)
                    if success:
                        ended["incomplete_reason"] = None
                    store.finish(ended)
                    self.assertEqual(live.read_live_run(store.directory)["status"],
                                     "COMPLETE" if success else "INCOMPLETE")
                finally:
                    store.close()

    def test_native_adapter_rejection_details_are_strict_valid_projections(self) -> None:
        cases = (
            ("original_limit_depth_and_empty_book_branches_have_typed_preparation_details",
             {("PREPARE", "LIMIT_PRICE"), ("PREPARE", "DEPTH"), ("PREPARE", "EMPTY_BOOK")}),
            ("a_post_failure_is_unknown_not_a_retryable_local_candidate_refusal",
             {("POST", "SUBMISSION_UNKNOWN")}),
        )
        for name, expected in cases:
            result = subprocess.run(
                ["cargo", "test", "--locked", "--offline", "--target-dir", os.environ["CARGO_TARGET_DIR"],
                 "--lib", "bot::runtime::live_control::r16_diagnostics::" + name,
                 "--", "--exact", "--nocapture"],
                cwd=Path(__file__).resolve().parents[3], capture_output=True, timeout=120,
            )
            self.assertEqual(result.returncode, 0, result.stderr.decode() + result.stdout.decode())
            observed = set()
            for line in result.stdout.splitlines(keepends=True):
                if line.startswith(live.EVENT_PREFIX):
                    event = live.validate_live_event(line)
                    if event["event_kind"] == "order" and event["payload"]["diagnostic"]:
                        diagnostic = event["payload"]["diagnostic"]
                        observed.add((diagnostic["stage"], diagnostic["detail"]))
            self.assertTrue(expected <= observed, (expected, observed))


if __name__ == "__main__":
    unittest.main()
