"""Pure qualification of the one frozen pre-send exit. This is not a Final."""
from __future__ import annotations

import datetime as dt
import hashlib
import os
import re
from pathlib import Path, PurePosixPath

import btc5m_live_events as live

RUN = "btc5m-live-4d0577d73dee4106"
PRIOR = "btc5m-live-6baf1ef8d6724dfb"
KIND = "PRE_SEND_EXIT"
C0 = 80760100000000000001
MIN_GAS = 2_000_000_000_000_000
SHA = re.compile(r"[0-9a-f]{64}")
ORDER = re.compile(r"0x[0-9a-fA-F]{64}")
HISTORY = "HISTORY_REQUIRES_TAKEOVER"
IDENTITY = "HISTORY_IDENTITY"
E = "data/reports/2026-11-27-btc5m-controlled-paper/evidence"
R = f"{E}/{RUN}"
A = f"{E}/launch-attempts/{RUN}"
F = "data/reports/2026-11-27-btc5m-fact-incomplete-stop/evidence"
BOT = "skills/trading/auto-trading/prediction-markets/Prediction-Markets-Trading-Bot-Toolkits"
AUTH = "btc5m-auth-20261127141559-1795760159667967068-e9ef582f"
WRAPPER = f"{E}/wrapper/20261127T141559-2447-13708-{AUTH}/dispatch.json"
PROD = PurePosixPath("/home/pascal/workspace/yquant-investment")  # archived argv only
OLD_BINDING = f"{F}/closed-reread-bound-candidate/binding.json"
NEW_BINDING = f"{F}/context-root-production-binding.json"
VALIDATION = f"{F}/context-root-fixed-candidate/validation.md"
INTAKE = f"{F}/pre-send-exit-recovery-intake.json"
INTAKE_SHA = "a98ce32fa6b45395ed79f1e46e7dbccfc95e8ce07099ffdf8f4ea2833456e729"
OLD_TRADE = f"{F}/closed-reread-bound-candidate/polymarket-toolkits"
READER = f"{F}/closed-reread-bound-candidate/btc5m_reconcile"
NEW_TRADE = f"{F}/context-root-fixed-candidate/polymarket-toolkits"
ARTIFACTS = {
    OLD_TRADE: "06954cb544d700c5c18933018aca949d897e67182c5a28668a2cb9b8834e8543",
    READER: "178b251f0e23fdbc6a282471418b75aeecccc20a155ecbce316bd7c23b259f08",
    NEW_TRADE: "66f1286dae49bfc9b4ce2d7e66897c42d1034d20cccd341bfeac8f65d3482f21",
}
SHELL = "scripts/start-btc5m-live.sh"
CAUSAL_SOURCES = {
    "src/main.rs": "87d586b342e99ca9a7fab620cb62b96209d8a5b482c8f3cbb853c88651a79d3b",
    "src/config/controlled_live.rs": "3f4b297a207c65207766d4ad961289bd6812b9bc7298c087d370eeb026138883",
}
EXTRA = {
    f"{A}/superseded-activation.json": "70b61dba63eaa16b23dcfa8fe0adad062315be725bd24521d55b4c4f30793d5b",
    f"{A}/barrier-before-rotation.json": "8c495c297332114815286fbec6dea1f64b264c36851fcaa62fde3ff69d44ff51",
    f"{E}/launch-attempts/{PRIOR}/attempt-reserved.json": "7d834efcb31b2f640da05cf8a33292095266a0b5b9a59aba352008a0d1e95276",
    **{f"{A}/{name}": "04f0d01e1abc9ceb42687bc4041a2afb6403ed998af5e507e4f879c938424ff6"
       for name in ("account-read-config.json", "public-config.json")},
    WRAPPER: "5bd1cd098de01cdd73bd9011cd68752bc17de79994d61a0ae61117fc0001e05a",
    VALIDATION: "c4147bc64ac4dc6e587bb966ba79a83ec49f42e3bf392416de9dc981f64189fc",
    SHELL: "d34fc27601941c242f3c9dce34c4b98c307b80c7de45891d0e4f89dbbf30cd66",
    **{f"{BOT}/{path}": digest for path, digest in CAUSAL_SOURCES.items()},
}
METADATA = ("started.json", "ended.json", "public-config.json", "live-context.json")
FROZEN = ({f"{R}/{name}" for name in (*METADATA, "events.jsonl", "run-log.txt")}
          | {f"{A}/{name}.json" for name in ("attempt-reserved", "barrier-rotation", "launch-dispatch",
             "account-read-recovery", "reconciliation-pass-1", "reconciliation-pass-2", "reconciliation")}
          | {OLD_BINDING, NEW_BINDING})
BYTE_PATHS = FROZEN | EXTRA.keys() | {INTAKE}
START = "2026-11-27T06:17:16.121Z"
DEADLINE = "2026-11-28T06:17:16.121Z"
DIGEST = "dcd196c3a0bfd80bac619b48d57676783dcfe10fc8b8e7af1f48d24e794f7c0d"
ACTIVATION_SHA = "beb2fc8d07a82ee950484e24520a084f9e47225245f04703e27f43d95aee6f13"
HISTORY_KEYS = ("claimed_win", "settled_zero")


def live_paths(project_root: Path, started_at: dt.datetime | None, run_id: str,
               supplied_evidence_root: Path | None) -> tuple[Path, Path, Path]:
    """Compute canonical paths without I/O; only date equality waits for final T."""
    _require(project_root.is_absolute() and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", run_id) is not None,
             "LIVE_CONTEXT_PATH")
    date = None
    if started_at is not None:
        _require(started_at.tzinfo is not None, "LIVE_CONTEXT_PATH")
        date = started_at.astimezone(dt.timezone(dt.timedelta(hours=8))).date().isoformat()
    if supplied_evidence_root is None:
        _require(date is not None, "LIVE_CONTEXT_PATH")
        supplied_evidence_root = project_root / f"data/reports/{date}-btc5m-controlled-paper/evidence"
    root = Path(supplied_evidence_root)
    _require(root.is_absolute() and root.name == "evidence"
             and root.parent.parent == project_root / "data/reports", "LIVE_CONTEXT_PATH")
    match = re.fullmatch(r"(\d{4}-\d{2}-\d{2})-btc5m-controlled-paper", root.parent.name)
    if match is None:
        raise Rejected("LIVE_CONTEXT_PATH")
    try:
        day = dt.date.fromisoformat(match[1]).isoformat()
    except ValueError:
        raise Rejected("LIVE_CONTEXT_PATH") from None
    _require(date is None or day == date, "LIVE_CONTEXT_PATH")
    return root.parent, root, root / run_id / "live-context.json"


class ChildExitCapture:
    """Hash original streams without retaining output or changing supervision."""

    def __init__(self) -> None:
        self._counts = {name: 0 for name in ("stdout", "stderr")}
        self._hashes = {name: hashlib.sha256() for name in self._counts}
        self._eof = {name: False for name in self._counts}
        self._overflow = {name: False for name in self._counts}

    def feed(self, stream: str, chunk: bytes) -> None:
        """Observe each actual os.read result before parsing, redaction or dropping."""
        if not chunk:
            self._eof[stream] = True
            return
        self._counts[stream] += len(chunk)
        self._hashes[stream].update(chunk)
        self._overflow[stream] |= self._counts[stream] > 65536 or self._eof[stream]

    def snapshot(self) -> dict:
        """Return complete public stream measurements, never raw output."""
        return {name: {"bytes": count, "sha256": self._hashes[name].hexdigest(),
                       "eof": self._eof[name], "overflow": self._overflow[name]}
                for name, count in self._counts.items()}

    def receipt(self, run_id: str, identity: dict, argv: list[str], *, ended_bytes: bytes,
                context_bytes: bytes, public_bytes: bytes) -> bytes:
        """Encode measurements with the caller's readback of the persisted ending."""
        ended = live.strict_json(ended_bytes)
        facts = ended["exit_facts"]
        _require(set(facts) == set("launcher_exit child_returncode child_signal forced_cleanup stop_reason".split()))
        audited = list(argv)
        audited[audited.index("--predict-rpc-url") + 1] = "[REDACTED]"
        receipt = {"schema_version": "btc5m-child-exit-evidence/1", "run_id": run_id,
                   "attempt_id": run_id, "candidate_identity": identity, "child_argv": audited,
                   "context_sha256": _sha(context_bytes),
                   "public_config_file_sha256": _sha(public_bytes),
                   **self.snapshot(), "exit_facts": facts}
        raw = live.canonical(receipt) + b"\n"
        _require(len(raw) <= 65536)
        return raw


class Rejected(Exception):
    """An existing public reason, without evidence values."""

    @property
    def reason(self) -> str:
        return self.args[0]


def _require(condition: bool, reason: str = IDENTITY) -> None:
    if not condition:
        raise Rejected(reason)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _equal(left: object, right: object) -> bool:
    # Unlike Python container equality, distinguish true from 1 and 1 from 1.0.
    return live.canonical(left) == live.canonical(right)


def _time(text: str) -> dt.datetime:
    value = dt.datetime.fromisoformat(text)
    if value.tzinfo is None:
        raise ValueError("missing timezone")
    return value


def _millis(value: dt.datetime) -> dt.datetime:
    return value.replace(microsecond=value.microsecond // 1000 * 1000)


def _atoms(text: str) -> int:
    if type(text) is not str or not re.fullmatch(r"[0-9]+", text):
        raise ValueError("not atoms")
    return int(text)


def history(account: object) -> dict[str, list[bytes]]:
    """Canonical records with multiplicity preserved; never default missing lists."""
    if type(account) is not dict or any(type(account.get(key)) is not list
            or any(type(row) is not dict for row in account[key]) for key in HISTORY_KEYS):
        raise Rejected("RECONCILIATION_FACTS")
    return {key: sorted(live.canonical(row) for row in account[key]) for key in HISTORY_KEYS}


def fresh_history_matches(basis: dict, value: dict) -> bool:
    """Compare both complete multisets against the frozen history."""
    return history(value.get("account")) == basis["history"]


def sample(value: dict, *, earliest: dt.datetime, now: dt.datetime,
           max_age: int) -> tuple[dt.datetime, dt.datetime]:
    """Validate a complete sample envelope and bind observation to its call."""
    fact = "RECONCILIATION_FACTS"
    try:
        _require(value["schema_version"] == "btc5m-reconciliation-read.v2"
                 and value["venue"] == "predict_fun", fact)
        account = value["account"]
        _require(account.get("positions") == [] and account.get("open_orders") == [], fact)
        obs = value["observation"]
        _require(type(obs["chain_id"]) is int and obs["chain_id"] == 56
                 and obs["anchor_semantics"] == "NATIVE_FIXED_BLOCK_WITHIN_OBSERVED_RANGE", fact)
        before, after = obs["block_before"], obs["block_after"]
        for point in (before, after):
            _require(type(point["number"]) is int and point["number"] > 0
                     and ORDER.fullmatch(point["hash"]) is not None, fact)
        start, finish = _time(obs["started_at"]), _time(obs["finished_at"])
        _require(before["number"] <= after["number"]
                 and _time(before["time_utc"]) <= _time(after["time_utc"]) <= finish, fact)
    except (LookupError, TypeError, ValueError, AttributeError):
        raise Rejected(fact) from None
    _require(max(_millis(earliest), now - dt.timedelta(seconds=max_age)) <= start <= finish <= now,
             "STALE_RECONCILIATION")
    return start, finish


def _bound_digests(evidence: dict[str, bytes], artifacts: dict[str, tuple[str, int]]) -> dict:
    _require(evidence.keys() == BYTE_PATHS and artifacts.keys() == ARTIFACTS.keys())
    _require(_sha(evidence[INTAKE]) == INTAKE_SHA)
    intake = live.strict_json(evidence[INTAKE])
    frozen = intake["source_sha256"]
    _require(type(frozen) is dict and frozen.keys() == FROZEN
             and all(type(digest) is str and SHA.fullmatch(digest) for digest in frozen.values())
             and intake["run_id"] == RUN and intake["archived_audit_status"] == "INCOMPLETE")
    expected = {**frozen, **EXTRA, INTAKE: INTAKE_SHA}
    _require(all(_sha(evidence[path]) == digest for path, digest in expected.items()))
    _require(all(artifacts[path] == (digest, 0o500) for path, digest in ARTIFACTS.items()))
    return {**expected, **ARTIFACTS}


def _window(started: dict, context: dict, ended: dict, existing: dict, old_bytes: bytes,
            old_activation: dict, binding: dict, previous_activation: dict, now: dt.datetime,
            dispatched: dt.datetime) -> None:
    account = started["account_identity"]
    mode = "unattended"
    _require(live.candidate_digest(started) == DIGEST and _sha(old_bytes) == ACTIVATION_SHA
             and binding["activation_sha256_unchanged"] == ACTIVATION_SHA)
    common = dict(run_id=RUN, risk_window_id=RUN, authorization_ref=AUTH,
                  started_at=START, deadline_at=DEADLINE, operations_mode=mode,
                  recovery_policy="COLD_START_REFUSE", cash_recovery_policy="MANUAL_PAUSE")
    _require(all(started[key] == context[key] == value for key, value in common.items())
             and context["candidate_digest"] == DIGEST
             and started["strategy_contract"] == "phase1_net_shares"
             and _equal(context["asset_units"], started["asset_units"]))
    _require(_equal({key: existing[key] for key in ("run_id", "risk_window_id", "authorization_ref",
                    "candidate_digest", "state")}, dict(run_id=RUN, risk_window_id=RUN,
                    authorization_ref=AUTH, candidate_digest=DIGEST, state="ARMED"))
             and _equal({key: v for key, v in existing["scope"].items() if key != "host"}, account)
             and _millis(dispatched) <= _time(existing["armed_at"]) <= min(now, _time(DEADLINE)))
    _require(_equal(old_activation, dict(schema_version="btc5m-live-activation/1",
        authorization_ref=AUTH, risk_window_id=RUN, candidate_digest=DIGEST,
        not_before=START, deadline_at=DEADLINE, operations_mode=mode,
        account_identity=account, gas_policy=context["gas_policy"], takeover_ref=AUTH,
        storage_binding=previous_activation["storage_binding"])))
    _require(_equal(ended, dict(schema_version="btc5m-controlled-live.v1", run_id=RUN,
        audit_complete=False, cash_complete=False, execution_complete=False, takeover_required=True,
        final_accounting=None, final_event_seq=None, incomplete_detail=None,
        incomplete_reason="AUDIT_UNAVAILABLE", exit_facts=dict(stop_reason="PROCESS_FAILED",
        launcher_exit=1, child_returncode=1, child_signal=None, forced_cleanup=False))))


def _causal_binding(started: dict, old: dict, new: dict) -> None:
    identity = started["candidate_identity"]
    files = identity["files"]
    _require(_equal(identity, old["public_identity"])
             and identity["main_head"] == "08beb4d11092192f87a89352f32f0233c9cb9558"
             and identity["bot_head"] == "5616a56e8d7540783ebdc40d6245230f1a7729bb"
             and identity["binary_sha256"] == ARTIFACTS[OLD_TRADE]
             and all(files[path] == digest for path, digest in CAUSAL_SOURCES.items())
             and all(SHA.fullmatch(files[name]) for name in
                     ("Cargo.lock", "Cargo.toml", "tools/predictfun/btc5m_control.py"))
             and old["source_identity_sha256"] == "c513f25437e59d323b7f9828e8b338f7e1e77e0f2e8537ef0e3fa1e8e37aefdc"
             and old["shell_entrypoint_sha256"] == EXTRA[SHELL])
    for path in (OLD_TRADE, READER):
        record = old["selected"][PurePosixPath(path).name]
        _require((record["path"], record["sha256"], record["mode"])
                 == (str(PROD / path), ARTIFACTS[path], "0500"))
    trade = new["trade_binary"]
    _require((trade["previous_path"], trade["previous_sha256"], trade["selected_path"],
              trade["selected_sha256"], trade["mode"], trade["cargo_manifest_dir"])
             == (str(PROD / OLD_TRADE), ARTIFACTS[OLD_TRADE], str(PROD / NEW_TRADE),
                 ARTIFACTS[NEW_TRADE], "0500", str(PROD / BOT))
             and new["failed_window"] == RUN
             and _equal(new["reconciler_unchanged"], dict(path=str(PROD / READER), sha256=ARTIFACTS[READER]))
             and _equal(new["entrypoint"], dict(path=str(PROD / SHELL), sha256=EXTRA[SHELL])))
    _require(_equal(new["independent_offline_validate"], dict(task="t_6b2c9b97", run=4179,
                    sha256=EXTRA[VALIDATION], report=str(PROD / VALIDATION)))
             and _equal(new["native_probe"]["exit"], 0)
             and _equal(new["native_probe"]["cases"], {
                 label: dict(native_exit=1, reason=reason) for label, reason in
                 (("old_canonical", "LIVE_CONTEXT_PATH"), ("fixed_canonical", "CONTROL_CHANNEL"),
                  ("fixed_wrong", "LIVE_CONTEXT_PATH"))}))


def _invocation(dispatch: dict, wrapper: dict, seed: dict, account: dict,
                orders: list[str], start: dt.datetime) -> dt.datetime:
    fixed = ["--mode", "signed-future-live", "--config", str(PROD / A / "public-config.json"),
             "--run-id", RUN, "--predict-budget-confirmation",
             f"56:{account['trading_address']}:predict-account", "--predict-rpc-url",
             "https://bsc-dataseed.bnbchain.org", "--live-contract", "phase1_net_shares",
             "--operations-mode", "unattended", "--risk-window-id", RUN,
             "--authorization-ref", AUTH, "--deadline-at", DEADLINE]
    argv = fixed + [arg for order in orders for arg in ("--predict-reconciled-order", order)]
    _require(_equal(dispatch, dict(controller_argv=argv, automatic_retry=False, run_id=RUN,
              launcher_pid=dispatch["launcher_pid"], dispatched_utc=dispatch["dispatched_utc"],
              operations_mode="unattended", deadline_at=DEADLINE, controller_invocations=1,
              binary_sha256=ARTIFACTS[OLD_TRADE]))
             and type(dispatch["launcher_pid"]) is int and dispatch["launcher_pid"] > 0)
    prefix = PROD / BOT / "tools/predictfun"
    _require(wrapper["cwd"] == str(PROD) and wrapper["authorization_ref"] == AUTH
             and _equal(wrapper["pid"], dispatch["launcher_pid"])
             and wrapper["argv"] == [str(PROD / ".venv/bin/python"), str(prefix / "btc5m_launch.py"),
                 "--auto-prepare", "--operations-mode", "unattended", "--authorization-ref", AUTH,
                 "--config", str(prefix / "btc5m-controlled-paper.json")])
    reserve, dispatched = _time(seed["reserved_utc"]), _time(dispatch["dispatched_utc"])
    # The controller constructs the child manifest from UTC+08 and the fixed run.
    date = dispatched.astimezone(dt.timezone(dt.timedelta(hours=8))).date()
    manifest = PROD / f"data/reports/{date}-btc5m-controlled-paper/evidence/{RUN}/live-context.json"
    _require(_time(wrapper["dispatched_at"]) < reserve <= dispatched and _millis(reserve) == start
             and manifest == PROD / R / "live-context.json")
    return dispatched


def _old_reads(first: dict, second: dict, summary: dict, proof: dict, orders: list[str],
               account: dict, hashes: dict, reserve: dt.datetime, earliest: dt.datetime,
               max_age: int) -> dict:
    _require(_equal(summary, {**second, "finished_at": second["observation"]["finished_at"]})
             and proof["old_run_id"] == PRIOR and _atoms(proof["next_budget_atoms"]) == C0
             and proof["fresh_read_sha256"] == [hashes[f"{A}/reconciliation-pass-{i}.json"]
                                                for i in (1, 2)], HISTORY)
    expected = history(proof["expected_history"])
    return _check_account_read_pair(first, second, orders=orders, account=account,
        expected_history=expected, cash_anchor_atoms=C0, earliest=earliest,
        reserve=reserve, max_age=max_age)


def _check_account_read_pair(first: dict, second: dict, *, orders: list[str], account: dict,
                             expected_history: dict, cash_anchor_atoms: int,
                             earliest: dt.datetime, reserve: dt.datetime, max_age: int) -> dict:
    """Check the original two-read safety segment against caller-frozen facts."""
    try:
        for value in (first, second):
            _, earliest = sample(value, earliest=earliest, now=reserve, max_age=max_age)
            identity = value["account_identity"]
            native_scope = {**identity, "venue": "PREDICT_FUN"}
            live.check_account_identity(native_scope)
            for key in ("trading_address", "signer_address"):
                native_scope[key] = native_scope[key].lower()
            facts = value["account"]
            _require(_equal(native_scope, account) and value["read_only"] is True
                     and _equal(value["reconciliation"], dict(complete=True,
                          positions_match_history=True, declared_orders=orders))
                     and facts["pagination_complete"] is True and facts["positions_explained"] is True
                     and _atoms(facts["gas_atoms"]) >= MIN_GAS and history(facts) == expected_history
                     and _atoms(facts["collateral_atoms"]) == cash_anchor_atoms + sum(
                         _atoms(row["claim_atoms"]) for row in facts["claimed_win"]), HISTORY)
    except (Rejected, live.LiveInvalid):
        raise Rejected(HISTORY) from None
    left, right = (value["account"] for value in (first, second))
    _require(_equal({k: v for k, v in left.items() if k not in HISTORY_KEYS},
                    {k: v for k, v in right.items() if k not in HISTORY_KEYS}), HISTORY)
    return expected_history


REUSABLE_RELEASE = "data/reports/2026-12-08-btc5m-reusable-restart/evidence/artifacts.json"
# Ordinary release depfile/Cargo manifest measured offline; never supplied by S3.
_R28_PAIR = "ac354f66e4c704b9103df6d610014b13c12df59792f9b65d9d4aae919b8603a0"
_R28_MANIFEST = (
    "data/reports/2026-12-24-btc5m-r28-offline-candidate/evidence/artifacts-recovery-expiry-v6c.json",
    "6f63977b791bd089ccaf3b2d3714db54205e3c6fd6f937e1914a278daaf0b814",
)
_R28_WITNESS_SHA = "6c2ad8616b2de2025164e5278a26fe4f896143d491fab462e1b3469b53dbc465"
_R28_CAUSAL_SOURCES = {
    "src/main.rs": "05d70ed65ec4e8f2d191748ae812206bf8fb536f489ca2098faf417e4390226f",
    "src/config/controlled_live.rs": "a7cb57ee9c35741277a3d19adbb9e3bf1ba1a9cf22b83cb67e4091999689e016",
}
REUSABLE_RELEASES = {
    _R28_PAIR: _R28_MANIFEST[1],
    "660e28a8d3ad83d6dbc60092f96fdf931ad05921f6a4e4a283a736dd936455db":
        "d37bcc7890cf362becd47b45bf11685ce802a3afce96e77a9515b6d0e963ef5d",
    "c0dcd935faebcbd14c6ac6297a577faef448184eeacd31f26707c687f0156cf0":
        "2feaf3a010ac7efd324af757e65833cd0d2b3729e2843c2d84e307e14352d05c",
    "76b1e986ba0f6ef1dfa858ba9472d5c34387b942bc4eea161a1642c9aa10a8d9":
        "4b5a7d2d9836451da352b4731f42eb5e4385cee426e2d8ffdfe0cd4a2e0a4c4e",
    "6b6c307a62625a2c6ec8967481fff9c05ae427d52c6d5ed13020e7b5397d19ee":
        "c1156951e5974e0f4167fb85912204f620e6806b27d1c802b0882d1bf90a60a4",
    "71246f004bf03df9310169133a20e843e23a40825584879ae9b32fd7c05e3d4d":
        "fa49e2f3eb33ca283b5b9cd16e04afc885e429f15433ed3d5aa702dadc28e36b",
    "d195f08010f302ee43966a004bb6b871f1d8a5e3d46bbcd9b41cb0b662248aa7":
        "d1612864f7c2a2ea592f8c372dcbd5517ef23c3a8cbc58b086903713baf3da4a",
    "448d6d5ece2a5b58a133df9c8bd8ea1b2f259ebd1e37df6bac9a625d855fbcfe":
        "8a49682bc1a9c0db53096a8d1d20b52e86ee5ab695e99243cf100473504f6403",
    "44d077d714afe171a2b55890eec021019ee8b9a3de853560d8ab15aaea919d97":
        "daec096ad82fff03393ef3dd242017e5ae344232f03aab3a841a1cf935106058",
}
_REUSABLE_RELEASE_PATHS = {
    _R28_PAIR: _R28_MANIFEST[0],
    "660e28a8d3ad83d6dbc60092f96fdf931ad05921f6a4e4a283a736dd936455db": REUSABLE_RELEASE,
    "c0dcd935faebcbd14c6ac6297a577faef448184eeacd31f26707c687f0156cf0":
        "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-v2.json",
    "76b1e986ba0f6ef1dfa858ba9472d5c34387b942bc4eea161a1642c9aa10a8d9":
        "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-v3.json",
    "6b6c307a62625a2c6ec8967481fff9c05ae427d52c6d5ed13020e7b5397d19ee":
        "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-m2-v1.json",
    "71246f004bf03df9310169133a20e843e23a40825584879ae9b32fd7c05e3d4d":
        "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-expiry-v1.json",
    "d195f08010f302ee43966a004bb6b871f1d8a5e3d46bbcd9b41cb0b662248aa7":
        "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-expiry-v3.json",
    "448d6d5ece2a5b58a133df9c8bd8ea1b2f259ebd1e37df6bac9a625d855fbcfe":
        "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-expiry-v4.json",
    "44d077d714afe171a2b55890eec021019ee8b9a3de853560d8ab15aaea919d97":
        "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-expiry-v6.json",
}


_V6_PAIR = "44d077d714afe171a2b55890eec021019ee8b9a3de853560d8ab15aaea919d97"
_V6_MANIFESTS = (
    (_REUSABLE_RELEASE_PATHS[_V6_PAIR], REUSABLE_RELEASES[_V6_PAIR]),
    ("data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-expiry-v6b.json",
     "5583827ac33a490837f4bd4f2f14bceceb2227f1ff703df2c5a608f1b8cdf33f"),
)
_V6C_MANIFEST = (
    "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts-recovery-expiry-v6c.json",
    "437b9c61625199d8730879b3a7f1ea373874813dfa26f7a6594886b26aa61e61",
)
_V6_WITNESS = "src/service/predict_fun/account/runtime_claims/current_takeover.rs"
_V6_GROUPS = {
    "old": ("ed1f7a293243761e200e8d7c37e1d29e1db5245a5a3725f026b441410692ae81",
            "recovery-expiry-v6",
            ("5411bea7ac528b5686e58fef1eafdf84560ab15420d28795c77971246f4145a0",
             "6af9b277452cb9fa9ade6016928139e7eb3f906919e7f52c260e5f873b6a4bd9")),
    "new": ("a7d3099149ce82ed9f08673805206cb62bb5ec0c3954f572d4841d87d9adf422",
            "recovery-expiry-v6c",
            ("be3355ef77624a882dfd5b731804395df7a70e418994ed2ef4f729455e213630",
             "ff2cce1a7174e492a87767659a74005d01ed4078419b520d5752844b23c55ad9")),
}


def _v6_group() -> str:
    """Partition the controlled ELF key by its fixed raw source identity."""
    digest = _sha(live._read_file(Path(PROD / BOT / _V6_WITNESS), 1048576))
    _require(set(_V6_GROUPS) == {"old", "new"}
             and len({row[0] for row in _V6_GROUPS.values()}) == 2, IDENTITY)
    groups = [group for group, row in _V6_GROUPS.items() if row[0] == digest]
    _require(len(groups) == 1, HISTORY)
    return groups[0]


def _v6_pair_inputs(group: str = "old") -> dict[str, dict[str, str]]:
    """Measure both immutable depfiles and their complete current raw inputs."""
    bot = Path(PROD / BOT)
    _require(group in _V6_GROUPS, IDENTITY)
    _, release, depfile_shas = _V6_GROUPS[group]
    directory = Path(PROD / "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts") / release
    measured = {}
    for target, binary_sha in (("polymarket-toolkits", _V6_PAIR),
            ("btc5m_reconcile", "c3f46d6f2bd522e436e4187aaeb27b50a4ac034d4a1fbd395e785d29898564f5")):
        binary = directory / target
        info = binary.stat()
        _require(_sha(live._read_file(binary, 268435456)) == binary_sha
                 and info.st_mode & 0o777 == 0o500
                 and info.st_nlink == 1 and info.st_uid == os.getuid(), IDENTITY)
        depfile_raw = live._read_file(directory / (target + ".d"), 131072)
        _require(_sha(depfile_raw) == depfile_shas[target == "btc5m_reconcile"], IDENTITY)
        depfile = depfile_raw.decode()
        paths = {str(Path(name).relative_to(bot))
                 for name in depfile.splitlines()[0].split(": ", 1)[1].split()}
        paths.update(("Cargo.toml", "Cargo.lock"))
        _require(0 < len(paths) <= 128 and all(not Path(name).is_absolute()
                 and ".." not in Path(name).parts for name in paths), IDENTITY)
        sources, total = {}, 0
        for name in sorted(paths):
            raw = live._read_file(bot / name, 4194304 - total)
            total += len(raw)
            sources[name] = _sha(raw)
        measured[target] = sources
    return measured


def _r28_read(path: Path, limit: int, *, sealed: bool = False) -> bytes:
    """Require stable, owner-only provenance in addition to the bounded no-link read."""
    before = path.lstat()
    _require(before.st_uid == os.getuid() and before.st_nlink == 1
             and (not sealed or before.st_mode & 0o7777 == 0o500), IDENTITY)
    raw = live._read_file(path, limit)
    after = path.lstat()
    _require(os.path.samestat(before, after) and before.st_ctime_ns == after.st_ctime_ns
             and len(raw) == after.st_size, IDENTITY)
    return raw


def _r28_pair_inputs() -> dict[str, dict[str, str]]:
    """Authenticate the sole R28 manifest against both sealed targets and current inputs."""
    bot = Path(PROD / BOT)
    path, digest = _R28_MANIFEST
    manifests = (*_V6_MANIFESTS, _V6C_MANIFEST, _R28_MANIFEST)
    _require(len(manifests) == len({p for p, _ in manifests}) == len({h for _, h in manifests}) == 4
             and _R28_PAIR != _V6_PAIR and set(_V6_GROUPS) == {"old", "new"}
             and len({_R28_WITNESS_SHA} | {row[0] for row in _V6_GROUPS.values()}) == 3
             and _REUSABLE_RELEASE_PATHS[_R28_PAIR] == path and REUSABLE_RELEASES[_R28_PAIR] == digest
             and list(_REUSABLE_RELEASE_PATHS.values()).count(path) == 1
             and list(REUSABLE_RELEASES.values()).count(digest) == 1, IDENTITY)
    _require(_sha(_r28_read(bot / _V6_WITNESS, 1048576)) == _R28_WITNESS_SHA, HISTORY)
    manifest_path = Path(PROD / path)
    directory = manifest_path.parent / "artifacts/recovery-expiry-v6c"
    raw = _r28_read(manifest_path, 131072, sealed=True)
    _require(_sha(raw) == digest, IDENTITY)
    manifest = live.strict_json(raw)
    targets = {
        "polymarket-toolkits": (_R28_PAIR,
            "4dc6223f0cae2e4b4693fda8ab5fa79dc4a27b6debfda7d96fc782eb461acfa1"),
        "btc5m_reconcile": ("4a91a0d6cdad8df4345f05309f50919e00b07be7cfaefb6da19e03455b5283c9",
            "955acb91cf5d73785c2292d0874df98d7e7c3934a72118d716df7280a11353e8"),
    }
    _require(set(manifest) == set(targets), IDENTITY)
    measured = {}
    for target, (binary_sha, dep_sha) in targets.items():
        binary = directory / target
        _require(_sha(_r28_read(binary, 268435456, sealed=True)) == binary_sha, IDENTITY)
        dep = _r28_read(directory / (target + ".d"), 131072, sealed=True)
        _require(_sha(dep) == dep_sha, IDENTITY)
        output, names = dep.decode().splitlines()[0].split(": ", 1)
        paths = [str(Path(name).relative_to(bot)) for name in names.split()]
        paths.extend(("Cargo.toml", "Cargo.lock"))
        _require(output == f"/work/target/release/{target}" and 0 < len(paths) <= 128
                 and len(paths) == len(set(paths)) and all(".." not in Path(p).parts for p in paths),
                 IDENTITY)
        sources, total = {}, 0
        for name in paths:
            source = _r28_read(bot / name, 4194304 - total)
            total += len(source)
            sources[name] = _sha(source)
        _require(sources[_V6_WITNESS] == _R28_WITNESS_SHA
                 and manifest[target] == {"path": str(binary), "sha256": binary_sha,
                                          "depfile_inputs": sources}, HISTORY)
        measured[target] = sources
    _require(all(measured["polymarket-toolkits"][name] == sha
                 for name, sha in _R28_CAUSAL_SOURCES.items()), HISTORY)
    return measured


def _release_selector(binary_sha: str) -> tuple[str, str]:
    """Select only a fixed release, measuring both targets for controlled pairs."""
    _require(REUSABLE_RELEASES.keys() == _REUSABLE_RELEASE_PATHS.keys()
             and binary_sha in REUSABLE_RELEASES, HISTORY)
    if binary_sha == _R28_PAIR:
        try:
            _r28_pair_inputs()
            return _R28_MANIFEST
        except (OSError, ValueError, LookupError, TypeError, live.LiveInvalid):
            raise Rejected(HISTORY) from None
    if binary_sha != _V6_PAIR:
        return _REUSABLE_RELEASE_PATHS[binary_sha], REUSABLE_RELEASES[binary_sha]
    try:
        _require(len(_V6_MANIFESTS) == 2 and len(set(_V6_MANIFESTS)) == 2, IDENTITY)
        _require(len(_V6C_MANIFEST) == 2 and _V6C_MANIFEST not in _V6_MANIFESTS, IDENTITY)
        group = _v6_group()
        candidates = _V6_MANIFESTS if group == "old" else (_V6C_MANIFEST,)
        measured = _v6_pair_inputs(group)
        matches = []
        for path, digest in candidates:
            raw = live._read_file(Path(PROD / path), 131072)
            _require(_sha(raw) == digest, IDENTITY)
            manifest = live.strict_json(raw)
            _require(set(manifest) == set(measured), IDENTITY)
            directory = Path(PROD / "data/reports/2026-12-09-btc5m-r27-offline-candidate/evidence/artifacts") / _V6_GROUPS[group][1]
            _require(all(set(row) == {"path", "sha256", "depfile_inputs"}
                         and row["path"] == str(directory / target)
                         and row["sha256"] == (_V6_PAIR if target == "polymarket-toolkits" else
                             "c3f46d6f2bd522e436e4187aaeb27b50a4ac034d4a1fbd395e785d29898564f5")
                         and row["depfile_inputs"].get(_V6_WITNESS) == _V6_GROUPS[group][0]
                         for target, row in manifest.items()), IDENTITY)
            if all(manifest[target]["depfile_inputs"] == inputs
                   for target, inputs in measured.items()):
                matches.append((path, digest))
        _require(len(matches) == 1, HISTORY)
        return matches[0]
    except (OSError, ValueError, LookupError, TypeError, live.LiveInvalid):
        raise Rejected(HISTORY) from None


REUSABLE_CAUSAL_SOURCES = {
    "src/main.rs": "7d9e9b28c687a01357bd735d3a7f9c00d98d88a00582cd2dcb0f593718379088",
    "src/config/controlled_live.rs": "e946ece11ca7687c3e9ba7c66b2a4c362ea20a9b551044d83a3043bfa00eeed6",
}


def qualify_reusable_pre_send(evidence_bytes: dict[str, bytes], artifact_facts: dict, *,
                             predecessor: dict, activation_bytes: bytes, now: dt.datetime) -> dict:
    """Qualify one release-bound early exit; grant neither cash nor trading permission.

    The caller reads the unique direct predecessor under its original account lock.
    Artifact facts are measured from fixed release paths, not operator evidence.
    """
    try:
        return _reusable_bound(evidence_bytes, artifact_facts, predecessor, activation_bytes, now)
    except (live.LiveInvalid, LookupError, TypeError, ValueError, AttributeError, OverflowError):
        raise Rejected(HISTORY) from None


def _reusable_bound(evidence, artifacts, predecessor, activation_bytes, now):
    _require(0 < len(evidence) <= 16, HISTORY)
    _require(all(type(name) is str and not PurePosixPath(name).is_absolute()
                 and ".." not in PurePosixPath(name).parts and type(raw) is bytes
                 for name, raw in evidence.items()), HISTORY)
    run = predecessor["old_run_id"]
    _require(re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", run) is not None)
    locations = [name for name in evidence if name.endswith(f"/{run}/started.json")]
    _require(len(locations) == 1, HISTORY)
    directory = PurePosixPath(locations[0]).parent
    root = directory.parent
    attempt = root / "launch-attempts" / run

    def raw(name, *, base=directory, limit=65536):
        value = evidence[str(base / name)]
        _require(len(value) <= limit, HISTORY)
        return value

    def load(name, *, base=directory, limit=65536):
        return live.strict_json(raw(name, base=base, limit=limit))

    started, ended, public, context = (load(name, limit=limit) for name, limit in (
        ("started.json", 1048576), ("ended.json", 1048576),
        ("public-config.json", 1048576), ("live-context.json", 65536)))
    live.check_metadata(started, public, context)
    activation = live.strict_json(activation_bytes)
    _require(_sha(activation_bytes) == predecessor["old_activation_sha256"])
    _require(live.candidate_digest(started) == predecessor["old_candidate_digest"])
    for key in ("run_id", "risk_window_id", "authorization_ref"):
        _require(started[key] == predecessor["old_" + key])
    _require(all(activation[key] == context[key] for key in
                 ("authorization_ref", "risk_window_id", "candidate_digest", "account_identity",
                  "operations_mode", "gas_policy")))
    _require(activation["not_before"] == started["started_at"]
             and activation["deadline_at"] == started["deadline_at"]
             and _time(started["started_at"]) <= now)
    _, canonical_root, _ = live_paths(Path(PROD), _time(started["started_at"]), run, Path(PROD / root))
    _require(str(canonical_root) == str(PROD / root))
    identity = started["candidate_identity"]
    binary_sha = identity["binary_sha256"]
    release_path, release_sha = _release_selector(binary_sha)
    manifest_raw = evidence[release_path]
    _require(len(manifest_raw) <= 131072
             and _sha(manifest_raw) == release_sha, HISTORY)
    manifest = live.strict_json(manifest_raw)["polymarket-toolkits"]
    _require(artifacts["binary"] == (manifest["path"], binary_sha, 0o500)
             and manifest["sha256"] == binary_sha, HISTORY)
    inputs = manifest["depfile_inputs"]
    _require(type(inputs) is dict and 0 < len(inputs) <= 128
             and artifacts["source_bytes"] <= 4194304, HISTORY)
    _require(artifacts["sources"] == inputs, HISTORY)
    causal = _R28_CAUSAL_SOURCES if binary_sha == _R28_PAIR else REUSABLE_CAUSAL_SOURCES
    for name, digest in causal.items():
        _require(inputs[name] == identity["files"][name] == digest, HISTORY)
    for name in ("Cargo.toml", "Cargo.lock"):
        _require(inputs[name] == identity["files"][name], HISTORY)
    producers = artifacts["producer_sources"]
    _require(set(producers) == {"tools/predictfun/btc5m_control.py",
                                "tools/predictfun/btc5m_pre_send_exit_recovery.py"}, HISTORY)
    _require(all(identity["files"][name] == digest for name, digest in producers.items()), HISTORY)
    receipt_raw = raw("child-exit-evidence.json")
    receipt = live.strict_json(receipt_raw)
    _require(receipt_raw == live.canonical(receipt) + b"\n", HISTORY)
    _require(set(receipt) == set("schema_version run_id attempt_id candidate_identity child_argv "
             "context_sha256 public_config_file_sha256 stdout stderr exit_facts".split()), HISTORY)
    _require(receipt["schema_version"] == "btc5m-child-exit-evidence/1"
             and receipt["run_id"] == receipt["attempt_id"] == run
             and _equal(receipt["candidate_identity"], identity)
             and receipt["context_sha256"] == _sha(raw("live-context.json"))
             and receipt["public_config_file_sha256"] == _sha(raw("public-config.json", limit=1048576)), HISTORY)
    dispatch = load("launch-dispatch.json", base=attempt)
    _require(dispatch["run_id"] == run and dispatch["binary_sha256"] == binary_sha
             and dispatch["controller_invocations"] == 1 and dispatch["automatic_retry"] is False)
    _require(_equal(receipt["child_argv"], artifacts["child_argv"]), HISTORY)
    seed_raw = raw("attempt-reserved.json", base=attempt)
    seed = live.strict_json(seed_raw)
    _require(seed_raw == live.canonical(seed) + b"\n" and seed["run_id"] == run)
    approval = public["manual_restart_1d6a"]
    import btc5m_startup_equity as equity
    _require(approval["schema_version"] in equity.FINAL_SCHEMAS[1:]
             and approval["verified_evidence_sha256"] == _sha(seed_raw)
             and approval["declared_orders"] == artifacts["declared_orders"])
    equity.validate_final(public)  # Strict historical A3/A4, not merely a version check.
    _require(raw("public-config.json", base=attempt, limit=1048576)
             == raw("public-config.json", limit=1048576))
    exit_facts = dict(launcher_exit=1, child_returncode=1, child_signal=None,
                      forced_cleanup=False, stop_reason="PROCESS_FAILED")
    _require(_equal(receipt["exit_facts"], exit_facts), HISTORY)
    _require(_equal(ended, dict(schema_version=live.SCHEMA_VERSION, run_id=run,
        audit_complete=False, cash_complete=False, execution_complete=False, takeover_required=True,
        final_accounting=None, final_event_seq=None, incomplete_detail=None,
        incomplete_reason="AUDIT_UNAVAILABLE", exit_facts=exit_facts)), HISTORY)
    for name, count, digest in (("stdout", 0, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
            ("stderr", 40, "d35cce7ddc631ae3164b823d1b59046b56ebed41650c51f9ecef06922a2619ad")):
        _require(_equal(receipt[name], dict(bytes=count, sha256=digest, eof=True, overflow=False)), HISTORY)
    _require(raw("events.jsonl") == b"" and raw("run-log.txt")
             == b"[stderr] Error: CONTROLLED_MODE: CONTROL_CHANNEL\n\n", HISTORY)
    return {"kind": "PRE_NATIVE_CONTROL_CHANNEL_EXIT", "predecessor": dict(predecessor),
            "source_sha256": {name: _sha(value) for name, value in evidence.items()}}


def qualify(evidence: dict[str, bytes], artifacts: dict[str, tuple[str, int]], *,
            existing: dict, old_bytes: bytes, now: dt.datetime, max_age: int) -> dict:
    """Return the internal anchored-read basis or refuse without any external I/O."""
    try:
        hashes = _bound_digests(evidence, artifacts)
        return _qualify_bound(evidence, hashes, existing, old_bytes, now, max_age)
    except (live.LiveInvalid, LookupError, TypeError, ValueError, AttributeError, OverflowError):
        raise Rejected(IDENTITY) from None


def _qualify_bound(evidence, hashes, existing, old_bytes, now, max_age):
    def load(path: str) -> dict:
        return live.strict_json(evidence[path])

    started, ended, public, context = (load(f"{R}/{name}") for name in METADATA)
    live.check_metadata(started, public, context)
    new_binding = load(NEW_BINDING)
    _causal_binding(started, load(OLD_BINDING), new_binding)
    seed, dispatch, wrapper = load(f"{A}/attempt-reserved.json"), load(f"{A}/launch-dispatch.json"), load(WRAPPER)
    orders = seed["declared_orders"]
    _require(type(orders) is list and len(orders) == 25
             and all(type(order) is str and ORDER.fullmatch(order) for order in orders)
             and len({order.lower() for order in orders}) == 25, HISTORY)
    dispatched = _invocation(dispatch, wrapper, seed, started["account_identity"], orders, _time(START))
    _window(started, context, ended, existing, old_bytes, live.strict_json(old_bytes), new_binding,
            load(f"{A}/superseded-activation.json"), now, dispatched)
    # Exact stderr is only admissible after the old binary/source, wrapper and
    # controller path have been bound. In that source, read_live_context's path
    # error returns through main's `?` before pipe/activation/config/bot::run.
    _require(evidence[f"{R}/events.jsonl"] == b"" and evidence[f"{R}/run-log.txt"]
             == b"[stderr] Error: CONTROLLED_MODE: LIVE_CONTEXT_PATH\n\n")
    rotation, old_guard = load(f"{A}/barrier-rotation.json"), load(f"{A}/barrier-before-rotation.json")
    _require(_equal(rotation, dict(previous_run_id=PRIOR, new_run_id=RUN,
                      deleted_count=1, readback_absent=True))
             and old_guard["_id"] == existing["_id"] and old_guard["state"] == "ARMED"
             and old_guard["run_id"] == PRIOR and old_guard["schema_version"] == existing["schema_version"]
             and all(old_guard["scope"][key] == value for key, value in started["account_identity"].items()))
    proof = load(f"{A}/account-read-recovery.json")
    prior_seed = load(f"{E}/launch-attempts/{PRIOR}/attempt-reserved.json")
    _require(prior_seed["run_id"] == PRIOR and orders[:17] == prior_seed["declared_orders"]
             and orders[17:] == proof["window_order_hashes"]
             and public["controlled_run"]["budget_usdt"] == "80.760100000000000001"
             and all(evidence[f"{A}/{name}"] == evidence[f"{R}/public-config.json"]
                     for name in ("account-read-config.json", "public-config.json"))
             and _equal(seed, dict(run_id=RUN, reserved_utc=seed["reserved_utc"],
                    committed_budget_atoms=C0, declared_orders=orders, maximum_controller_invocations=1,
                    automatic_retry=False, reconciliation_sha256=hashes[f"{A}/reconciliation.json"])), HISTORY)
    basis = _old_reads(load(f"{A}/reconciliation-pass-1.json"), load(f"{A}/reconciliation-pass-2.json"),
        load(f"{A}/reconciliation.json"), proof, orders, started["account_identity"], hashes,
        _time(seed["reserved_utc"]), _time(wrapper["dispatched_at"]), max_age)
    return {"kind": KIND, "orders": orders, "budget_atoms": C0, "unresolved": [], "recovery": {
        "history": basis, "old_run_id": RUN, "old_risk_window_id": RUN, "old_authorization_ref": AUTH,
        "old_candidate_digest": DIGEST, "budget_atoms": str(C0), "declared_orders": orders,
        "source_sha256": hashes, "old_activation_sha256": ACTIVATION_SHA,
        "old_read_sha256": proof["fresh_read_sha256"], "old_audit_status": "INCOMPLETE"}}
