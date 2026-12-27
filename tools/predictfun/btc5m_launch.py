"""One public launcher for a parameterized BTC5m live run.

This is the operational entry point that used to be a single-run scratch
script: every checkable precondition first, then the activation write, exactly
one stale ARMED rotation, and exactly one controller invocation. It carries no
amount of its own: the budget, the caps and the duration come from the public
configuration, and the run identity and history declarations are explicit
inputs.

Importing this module does nothing: no file, no network, no secret, no child.
``preflight`` is read-only, and only ``launch`` performs the three durable
actions, in that order, at most once. Every collaborator is injected so that a
test can prove the ordering with fakes and no real storage or funds.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any, Callable, NoReturn

BOT = Path(__file__).resolve().parents[2]
# The project root is four levels above the bot directory. It is not four
# levels above this file: that would be `auto-trading`, which has neither
# `skills/.env` nor `data/reports`.
ROOT = BOT.parents[4]
TOOLS = Path(__file__).resolve().parent
MAX_RECONCILIATION_AGE_SECONDS = 900
MIN_GAS_ATOMS = 2_000_000_000_000_000
# The operator's own limits. The launcher may only narrow them, never widen
# them: an order or a market cap above these values is refused, not accepted.
MAX_ORDER_ATOMS = 1 * 10 ** 18
MAX_MARKET_ATOMS = 1 * 10 ** 18
MAX_TOTAL_ATOMS = 10 * 10 ** 18
MAX_LOSS_ATOMS = 20 * 10 ** 18
ORDER_HASH = re.compile(r"0x[0-9a-fA-F]{64}", re.ASCII)


class Refused(Exception):
    """A fixed public refusal: a code and a reason, never a value."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise Refused("BAD_ARGUMENTS")


def build_parser() -> argparse.ArgumentParser:
    """The fixed public interface: where the inputs are, never what they are."""
    parser = _Parser(prog="btc5m_launch", allow_abbrev=False)
    parser.add_argument("--config", default=str(TOOLS / "btc5m-controlled-paper.json"))
    parser.add_argument("--auto-prepare", action="store_true",
                        help="Refresh account facts and prepare a new window using the fixed reader")
    parser.add_argument("--reconciliation")
    parser.add_argument("--run-id")
    parser.add_argument("--authorization-ref", required=True)
    parser.add_argument("--risk-window-id")
    parser.add_argument("--operations-mode", choices=("supervised", "unattended"),
                        default=None)
    parser.add_argument("--declared-order", action="append", default=None, metavar="HASH")
    parser.add_argument("--rpc-url", default="https://bsc-dataseed.bnbchain.org")
    parser.add_argument("--evidence-root")
    parser.add_argument("--old-run")
    parser.add_argument("--old-risk-window")
    parser.add_argument("--old-authorization-ref")
    parser.add_argument("--old-digest")
    parser.add_argument("--deployment-id")
    parser.add_argument("--collection", default="07_trading_btc5m_live_guard")
    parser.add_argument("--takeover-ref")
    return parser


def _parse_time(value: Any) -> dt.datetime:
    if type(value) is not str:
        raise Refused("RECONCILIATION_FACTS")
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise Refused("RECONCILIATION_FACTS") from None
    if parsed.tzinfo is None:
        raise Refused("RECONCILIATION_FACTS")
    return parsed


def _atoms(value: Any) -> int:
    if type(value) is not str or re.fullmatch(r"[0-9]+", value) is None:
        raise Refused("RECONCILIATION_FACTS")
    return int(value)


def _budget_atoms(value: Any) -> int:
    """The committed budget in atoms, whether the audit states it as text or a number."""
    if type(value) is str:
        return _atoms(value)
    if type(value) is int and value > 0:
        return value
    raise Refused("RECONCILIATION_FACTS")


def _atoms_text(atoms: int) -> str:
    """One budget's exact decimal USDT text, so a public config states it to the atom."""
    whole, fraction = divmod(atoms, 10 ** 18)
    return f"{whole}.{fraction:018d}".rstrip("0").rstrip(".")


def _anchor_budget_atoms(public_config: Any) -> int | None:
    """The stopped window's own declared C0, read through the canonical public parser.

    The window's public configuration is covered by its candidate digest, so its
    budget is an anchor the operator cannot change alone. A window that declares
    no budget (a legacy fixture) has no anchor and keeps its old behaviour.
    """
    import btc5m_control as control
    control._require_signer()
    if not isinstance(public_config, dict):
        raise Refused("HISTORY_IDENTITY")
    if not isinstance(public_config.get("controlled_run"), dict):
        return None
    try:
        params = control.parameters(public_config)
    except control.Refused:
        raise Refused("HISTORY_IDENTITY") from None
    if params is None:
        return None
    return params["budget"]


RESTART_OLD_RUN = "btc5m-live-1d6a37813fbe4b7e"
RESTART_BUDGET = 66872000000000000002
RESTART_KEY = "manual_restart_1d6a"


def _restart_approval(data: dict, now: dt.datetime) -> dict | None:
    """Validate the one finite approval inside the original public config.

    Its config digest covers the config excluding this section (no self hash).
    This is an operator assertion under the existing deployment boundary, not a
    signature service or an inference from account cash or historical net loss.
    """
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    if RESTART_KEY not in data:
        return None
    import btc5m_startup_equity as equity
    if equity.classify_public_run(data) == "FINAL":
        try:
            equity.validate_final(data, now)
        except (ValueError, KeyError, TypeError):
            raise Refused("RESTART_APPROVAL_DRIFT") from None
        return data[RESTART_KEY]
    approval = data[RESTART_KEY]
    fields = ("old_run_id old_risk_window_id old_authorization_ref old_candidate_digest "
              "old_activation_sha256 account_identity deployment_id asset candidate_identity "
              "public_config_sha256 declared_orders run_id risk_window_id authorization_ref "
              "attempt_id not_before expires_at known_entrances_not_concurrent old_loss_latched "
              "other_hard_stop occupancy_known_clear verified_evidence_sha256 cash_atoms "
              "old_risk_atoms remaining_loss_atoms").split()
    if type(approval) is not dict or set(approval) != set(fields):
        raise Refused("RESTART_APPROVAL_REQUIRED")
    for key in ("old_run_id", "old_risk_window_id", "old_authorization_ref", "deployment_id",
                "run_id", "risk_window_id", "authorization_ref", "attempt_id"):
        if type(approval[key]) is not str or control.RUN_ID_PATTERN.fullmatch(approval[key]) is None:
            raise Refused("RESTART_APPROVAL_DRIFT")
    if (approval["old_run_id"] != RESTART_OLD_RUN
            or approval["attempt_id"] != approval["run_id"]
            or approval["run_id"] == approval["old_run_id"]
            or approval["risk_window_id"] == approval["old_risk_window_id"]
            or approval["authorization_ref"] == approval["old_authorization_ref"]):
        raise Refused("RESTART_APPROVAL_REPLAYED")
    candidate = approval["candidate_identity"]
    if type(candidate) is not dict or set(candidate) != {"binary_sha256"}:
        raise Refused("RESTART_APPROVAL_DRIFT")
    for digest in [candidate["binary_sha256"], *(approval[key] for key in (
            "old_candidate_digest", "old_activation_sha256", "public_config_sha256",
            "verified_evidence_sha256"))]:
        if type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise Refused("RESTART_APPROVAL_DRIFT")
    if approval["asset"] != {"collateral_symbol": "USDT", "collateral_decimals": 18, "chain_id": 56}:
        raise Refused("RESTART_APPROVAL_DRIFT")
    account = approval["account_identity"]
    if (type(account) is not dict or set(account) != set(live.ACCOUNT_ID_KEYS.split())
            or account["venue"] != "PREDICT_FUN" or type(account["chain_id"]) is not int
            or account["chain_id"] != 56 or account["account_mode"] != "predict-account"
            or any(type(account[key]) is not str or live.ADDRESS.fullmatch(account[key]) is None
                   for key in ("trading_address", "signer_address"))):
        raise Refused("RESTART_APPROVAL_DRIFT")
    orders = approval["declared_orders"]
    if (type(orders) is not list or not orders or len(set(orders)) != len(orders)
            or any(type(order) is not str or ORDER_HASH.fullmatch(order) is None for order in orders)):
        raise Refused("DECLARED_ORDERS_MISMATCH")
    if (approval["known_entrances_not_concurrent"] is not True
            or approval["occupancy_known_clear"] is not True
            or approval["old_loss_latched"] is not False or approval["other_hard_stop"] is not False):
        raise Refused("RESTART_OCCUPANCY_UNKNOWN")
    begins, expires = _parse_time(approval["not_before"]), _parse_time(approval["expires_at"])
    if not begins <= now < expires:
        raise Refused("RESTART_APPROVAL_EXPIRED")
    public = {key: value for key, value in data.items() if key != RESTART_KEY}
    if hashlib.sha256(_canonical(public)).hexdigest() != approval["public_config_sha256"]:
        raise Refused("RESTART_APPROVAL_DRIFT")
    cash, old_risk, remaining = (_atoms(approval[key]) for key in
                                ("cash_atoms", "old_risk_atoms", "remaining_loss_atoms"))
    params = control.parameters(data)
    if (params is None or params["budget"] != RESTART_BUDGET or cash < RESTART_BUDGET
            or cash >= 2 ** 256 or not 0 < old_risk < MAX_LOSS_ATOMS
            or remaining != (MAX_LOSS_ATOMS - old_risk) // 10 ** 12 * 10 ** 12
            or remaining <= 0 or remaining != params["loss"]):
        raise Refused("RESTART_RISK_NOT_EXPRESSIBLE")
    return approval


def _restart_binding(approval: dict | None, args: argparse.Namespace, account: dict,
                     identity: dict) -> None:
    """Bind the launch to its old guard and exactly one new attempt before writes."""
    if approval is None:
        if args.old_run == RESTART_OLD_RUN:
            raise Refused("RESTART_APPROVAL_REQUIRED")
        return
    expected = {"old_run_id": args.old_run, "old_risk_window_id": args.old_risk_window,
                "old_authorization_ref": args.old_authorization_ref,
                "old_candidate_digest": args.old_digest, "run_id": args.run_id,
                "risk_window_id": args.risk_window_id, "authorization_ref": args.authorization_ref,
                "attempt_id": args.run_id, "deployment_id": args.deployment_id,
                "account_identity": account, "declared_orders": list(args.declared_order or ())}
    if (any(approval[key] != value for key, value in expected.items())
            or approval["candidate_identity"]["binary_sha256"] != identity["binary_sha256"]):
        raise Refused("RESTART_APPROVAL_DRIFT")


def preflight(config_path: Path, reconciliation_path: Path, *,
              now: dt.datetime,
              declared_orders: list[str] | None = None) -> dict[str, Any]:
    """Read-only: the configuration and one fresh reconciliation must agree.

    The controlled window's C0 is exactly the cash it accounts for: the observed
    collateral must equal the configured budget atom-for-atom. A different
    balance is never an automatic budget change; it is refused before any order
    so the window cannot trade into an identity it can never close.

    The reconciliation is the account's own read, so it also carries the
    operator's declared history. The launcher's declaration must be that same
    list, verbatim and in order: a reconciliation that explained a different
    history, or none at all, is refused instead of being papered over.
    """
    import btc5m_control as control
    control._require_signer()

    data = control.read_public_config(Path(config_path))
    control.check_fixed_values(data, control.MODE_SIGNED_FUTURE_LIVE)
    params = control.parameters(data)
    if params is None:
        raise Refused("PARAMETERIZED_CONFIG_REQUIRED")
    # The operator's own limits are a ceiling, not a suggestion: a window that
    # asks for more is refused, never quietly narrowed.
    if (params["order"] > MAX_ORDER_ATOMS or params["market"] > MAX_MARKET_ATOMS
            or params["total"] > MAX_TOTAL_ATOMS
            or (data.get("controlled_run", {}).get("loss_policy") is None and params["loss"] > MAX_LOSS_ATOMS)):
        raise Refused("LIMITS_EXCEEDED")
    try:
        reconciliation = json.loads(Path(reconciliation_path).read_text(encoding="utf-8"))
        observed = _parse_time(reconciliation["finished_at"])
        account = reconciliation["account"]
        if reconciliation["read_only"] is not True:
            raise Refused("RECONCILIATION_NOT_READ_ONLY")
        if reconciliation["reconciliation"]["complete"] is not True:
            raise Refused("RECONCILIATION_NOT_COMPLETE")
        if reconciliation["reconciliation"]["positions_match_history"] is not True:
            raise Refused("RECONCILIATION_POSITIONS")
        if account["pagination_complete"] is not True or account["positions_explained"] is not True:
            raise Refused("RECONCILIATION_FACTS")
        if account["open_orders"] != []:
            raise Refused("OPEN_ORDERS_PRESENT")
        if account.get("positions", []) != []:
            raise Refused("OPEN_POSITIONS_PRESENT")
        cash = _atoms(account["collateral_atoms"])
        gas = _atoms(account["gas_atoms"])
        # A claimed payout is explained by the reconciler against the declared
        # pre-claim budget; the launcher only re-adds the verified evidence.
        claims = account.get("claimed_win", [])
        if not isinstance(claims, list):
            raise Refused("RECONCILIATION_FACTS")
        claimed = sum(_atoms(claim["claim_atoms"]) for claim in claims)
        explained = reconciliation["reconciliation"]["declared_orders"]
        if not isinstance(explained, list) or any(type(value) is not str for value in explained):
            raise Refused("RECONCILIATION_FACTS")
    except (OSError, ValueError, KeyError, TypeError):
        raise Refused("RECONCILIATION_FACTS") from None
    age = (now - observed).total_seconds()
    if not 0 <= age <= MAX_RECONCILIATION_AGE_SECONDS:
        raise Refused("STALE_RECONCILIATION")
    approval = _restart_approval(data, now)
    if approval is not None:
        if approval.get("schema_version") in ("btc5m-manual-restart/2", "btc5m-manual-restart/3", "btc5m-manual-restart/4", "btc5m-manual-restart/5"):
            import btc5m_startup_equity as equity
            try:
                verified = equity.verify_preparation(reconciliation.get("restart_preparation"), "FINAL", approval=approval)
                if approval['schema_version']==equity.FINAL_SCHEMAS[3]:
                    _bind_zero(reconciliation,verified)
            except (ValueError, KeyError, TypeError):
                raise Refused("RESTART_APPROVAL_DRIFT") from None
        observed_identity = reconciliation.get("account_identity")
        expected_identity = {key: value for key, value in approval["account_identity"].items()
                             if key != "venue"}
        if (not _restart_identity_matches(observed_identity, expected_identity)
                or explained != approval["declared_orders"]):
            raise Refused("RESTART_APPROVAL_DRIFT")
        expected_cash = _atoms(approval["cash_atoms"])
    else:
        expected_cash = params["budget"] + claimed
    if cash != expected_cash:
        raise Refused("CASH_BUDGET_MISMATCH")
    if gas < MIN_GAS_ATOMS:
        raise Refused("GAS_BELOW_MINIMUM")
    # One explicit history, in one order, for the reconciliation and the child.
    if list(declared_orders or ()) != explained:
        raise Refused("DECLARED_ORDERS_MISMATCH")
    return {"data": data, "params": params, "declared_orders": explained,
            "reconciliation_sha256": hashlib.sha256(
                Path(reconciliation_path).read_bytes()).hexdigest()}


def identity_windows(args: argparse.Namespace, started: dt.datetime) -> dict[str, Any]:
    """The run's public identity; the duration is the configuration's own."""
    deadline = started + dt.timedelta(seconds=args.params["duration"])
    approval = getattr(args, "startup_equity_approval", None)
    if approval is not None:
        started, deadline = (_parse_time(approval[key]) for key in ("started_at", "deadline_at"))
    return {"run_id": args.run_id, "authorization_ref": args.authorization_ref,
            "risk_window_id": args.risk_window_id,
            "operations_mode": args.operations_mode,
            "started_at": started.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "deadline_at": deadline.isoformat(timespec="milliseconds").replace("+00:00", "Z")}


def public_config_identity(data: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
    """The same public identity the controller writes, from the same values."""
    limits = data["strategies"]["limits"]
    return {"sha256": hashlib.sha256(_canonical(data)).hexdigest(),
            "initial_cash": data["controlled_run"]["budget_usdt"],
            "max_order_usd": limits["max_order_usd"],
            "max_market_usd": limits["max_market_usd"],
            "max_total_usd": limits["max_total_usd"],
            "max_loss_usd": limits["max_loss_usd"]}


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("utf-8")


def controller_arguments(args: argparse.Namespace, config_path: Path,
                         windows: dict[str, Any], account: dict[str, Any]) -> list[str]:
    """The one controller invocation; declarations travel in their own order."""
    command = ["--mode", "signed-future-live", "--config", str(config_path),
               "--run-id", windows["run_id"],
               "--predict-budget-confirmation", f"56:{account['trading_address']}:predict-account",
               "--predict-rpc-url", args.rpc_url,
               "--live-contract", "phase1_net_shares",
               "--operations-mode", windows["operations_mode"],
               "--risk-window-id", windows["risk_window_id"],
               "--authorization-ref", windows["authorization_ref"],
               "--deadline-at", windows["deadline_at"]]
    for value in args.declared_order or ():
        command += ["--predict-reconciled-order", value]
    return command


def _candidate_digest(identity: dict[str, Any], public: dict[str, Any]) -> str:
    """The digest the controller itself recomputes from the same two parts."""
    import btc5m_live_events as live
    return live.candidate_digest({"candidate_identity": identity,
                                  "public_config_identity": public})


def launch(args: argparse.Namespace, *, now: dt.datetime | None = None,
           fetch_account: Callable[[], dict[str, Any]],
           read_barrier: Callable[[str], dict[str, Any] | None],
           rotate_barrier: Callable[[dict[str, Any]], None],
           write_activation: Callable[[dict[str, Any]], None],
           write_evidence: Callable[[str, Any], None],
           controller: Callable[..., dict[str, Any]],
           read_secret: Callable[[], dict[str, str]],
           candidate_identity: Callable[[], dict[str, Any]],
           validate: Callable[[dict[str, Any], dict[str, Any], dt.datetime], Any],
           bind_final_root: Callable[[Path], None] | None = None) -> dict[str, Any]:
    """Preflight, then the three durable actions, in order, at most once.

    Every precondition is checked before the activation is written, the old
    ARMED record is rotated, the trading secret is read or a child is
    dispatched. A failure anywhere leaves the following steps untouched.
    """
    import btc5m_live_events as live
    now = dt.datetime.now(dt.timezone.utc) if now is None else now
    checked = preflight(Path(args.config), Path(args.reconciliation), now=now,
                        declared_orders=args.declared_order)
    params = checked["params"]
    args.params = params
    if checked["data"].get(RESTART_KEY, {}).get("schema_version") in ("btc5m-manual-restart/2", "btc5m-manual-restart/3", "btc5m-manual-restart/4", "btc5m-manual-restart/5"):
        args.startup_equity_approval = checked["data"][RESTART_KEY]
        if args.startup_equity_approval['schema_version']=='btc5m-manual-restart/5' and not hasattr(args,'incident_recheck'):
            raise Refused('RESTART_APPROVAL_REQUIRED')
    if args.operations_mode != params["operations_mode"]:
        raise Refused("LIVE_CONTEXT")
    account = fetch_account()
    if account.get("account_mode") != "predict-account":
        raise Refused("ACCOUNT")
    started = now
    windows = identity_windows(args, started)
    data = checked["data"]
    identity = candidate_identity()
    _restart_binding(_restart_approval(data, now), args, account, identity)
    activation = {"schema_version": "btc5m-live-activation/1",
                  "authorization_ref": windows["authorization_ref"],
                  "risk_window_id": windows["risk_window_id"],
                  "operations_mode": windows["operations_mode"],
                  "account_identity": account,
                  "not_before": windows["started_at"], "deadline_at": windows["deadline_at"],
                  "candidate_digest": _candidate_digest(identity,
                                                        public_config_identity(data, params)),
                  "storage_binding": {"deployment_id": args.deployment_id,
                                      "database": "tradingagents", "collection": args.collection,
                                      "credential_env": "YQUANT_BTC5M_GUARD_MONGO_URI",
                                      "endpoint_id": {"scheme": "mongodb",
                                                      "hosts": ["172.25.240.1:27017"],
                                                      "replica_set": None, "tls": False}},
                  "gas_policy": {"payer_address": account["signer_address"],
                                 "minimum_balance_atoms": str(MIN_GAS_ATOMS),
                                 "maximum_consumption_atoms": str(MIN_GAS_ATOMS)},
                  "takeover_ref": args.takeover_ref}
    context = {"schema_version": "btc5m-live-context/1", "run_id": windows["run_id"],
               "risk_window_id": windows["risk_window_id"],
               "authorization_ref": windows["authorization_ref"],
               "operations_mode": windows["operations_mode"], "account_identity": account,
               "started_at": windows["started_at"], "deadline_at": windows["deadline_at"],
               "candidate_digest": activation["candidate_digest"],
               "asset_units": {"collateral_symbol": "USDT", "collateral_decimals": 18,
                               "share_decimals": 18, "gas_symbol": "BNB", "gas_decimals": 18},
               "gas_policy": activation["gas_policy"], "recovery_policy": "COLD_START_REFUSE",
               "cash_recovery_policy": "MANUAL_PAUSE"}
    target = {"state": "ARMED", "run_id": args.old_run,
              "risk_window_id": args.old_risk_window,
              "authorization_ref": args.old_authorization_ref,
              "candidate_digest": args.old_digest}
    if not all(value is not None for value in (args.old_run, args.old_risk_window,
                                               args.old_authorization_ref, args.old_digest)):
        raise Refused("STALE_BARRIER_INPUT")
    existing = read_barrier(account["trading_address"])
    if existing is None or {key: existing.get(key) for key in target} != target:
        raise Refused("UNEXPECTED_BARRIER")
    validate(activation, context, now)
    import btc5m_control as control
    command = controller_arguments(args, Path(args.config), windows, account)
    controller_args = control.build_parser().parse_args(command)
    child = control.live_child_arguments(controller_args, Path(args.evidence_root) if getattr(args, "evidence_root", None)
                                         else None, windows["started_at"], windows["deadline_at"])
    final_root = Path(child[child.index("--controlled-live-manifest") + 1]).parent.parent
    if bind_final_root is not None:
        bind_final_root(final_root)
    control.validate_live_start(controller_args, data,
                                entry_utc=dt.datetime.now(dt.timezone.utc),
                                entry_boot=control.boottime(), identity=identity)
    if getattr(args, "startup_equity_approval", None) is not None:
        reserved = live._read_file(Path(args.config).parent / "attempt-reserved.json", 65536)
        if hashlib.sha256(reserved).hexdigest() != args.startup_equity_approval["verified_evidence_sha256"]:
            raise Refused("RESTART_APPROVAL_DRIFT")
    else:
        write_evidence("attempt-reserved.json", {
            "reserved_utc": now.isoformat(), "run_id": args.run_id,
            "committed_budget_atoms": params["budget"], "declared_orders": list(args.declared_order or ()),
            "reconciliation_sha256": checked["reconciliation_sha256"],
            "maximum_controller_invocations": 1, "automatic_retry": False})
    write_activation(activation)
    rotate_barrier(existing)
    audit_command = command.copy()
    audit_command[audit_command.index("--predict-rpc-url") + 1] = "[REDACTED]"
    write_evidence("launch-dispatch.json", {
        "dispatched_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "launcher_pid": os.getpid(), "controller_argv": audit_command,
        "binary_sha256": identity["binary_sha256"],
        "run_id": windows["run_id"], "deadline_at": windows["deadline_at"],
        "operations_mode": windows["operations_mode"],
        "controller_invocations": 1, "automatic_retry": False})
    environment = read_secret()
    facts = controller(command, environment=environment)
    return {"status": "ORIGINAL_CONTROLLER_RETURNED_INSPECT_FINAL", "facts": facts,
            "windows": windows}


def _barrier_collection():
    """The one barrier collection, read through the project's own loader."""
    import io
    import os
    from urllib.parse import quote

    import btc5m_live_guard as guard
    import pymongo
    from dotenv import dotenv_values
    import sys
    sys.path.insert(0, str(ROOT / "skills/data/data-pipeline/scripts"))
    from loaders.mongodb_loader import PortfolioMongoLoader
    from pymongo.read_concern import ReadConcern
    from pymongo.write_concern import WriteConcern

    keys = ("MONGODB_HOST", "MONGODB_PORT", "MONGODB_USERNAME", "MONGODB_PASSWORD",
            "MONGODB_DATABASE")
    selected = []
    with (ROOT / "skills/.env").open() as stream:
        for line in stream:
            line = line.lstrip()
            if line.startswith("export "):
                line = line[7:]
            if line.split("=", 1)[0].strip() in keys:
                selected.append(line)
    values = dict(dotenv_values(stream=io.StringIO("".join(selected)), interpolate=False))
    values = {key: os.environ.get(key) or values.get(key) for key in keys}
    if not all(values.values()):
        raise Refused("STORAGE_ENV")
    loader = PortfolioMongoLoader(config={"host": values["MONGODB_HOST"],
                                         "port": int(values["MONGODB_PORT"]),
                                         "username": values["MONGODB_USERNAME"],
                                         "password": values["MONGODB_PASSWORD"],
                                         "database": values["MONGODB_DATABASE"]})
    if loader.database != "tradingagents":
        raise Refused("STORAGE_ENV")
    uri = ("mongodb://" + quote(loader.username, safe="") + ":"
           + quote(loader.password, safe="")
           + "@" + loader.host + ":" + str(loader.port)
           + "/tradingagents?authSource=admin&tls=false")
    # Rotation is a single, potentially ambiguous write, not the shared loader's
    # retryable data-ingestion client. Keep that loader's other consumers unchanged.
    return _rotation_client(uri)


def _rotation_client(uri: str):
    """Construct the one non-retrying rotation client, without loading configuration."""
    import btc5m_live_guard as guard
    import pymongo
    from pymongo.read_concern import ReadConcern
    from pymongo.write_concern import WriteConcern

    client = pymongo.MongoClient(uri, retryWrites=False, connect=False,
                                serverSelectionTimeoutMS=5000, connectTimeoutMS=5000,
                                socketTimeoutMS=5000)
    database = client.get_database("tradingagents", read_concern=ReadConcern("majority"))
    return client, uri, database, guard, pymongo, WriteConcern


def account_identity() -> dict[str, Any]:
    """Return the one enrolled Predict Account, not an arbitrary CLI account."""
    import local_signer
    return {"venue": "PREDICT_FUN", "chain_id": 56, "account_mode": "predict-account",
            "trading_address": local_signer.TRADING_ADDRESS.lower(),
            "signer_address": local_signer.SIGNER.lower()}


def _old_activation(path: Path, existing: dict, account: dict) -> bytes:
    """Match the exact stopped window before touching activation or its barrier."""
    import btc5m_live_events as live
    raw = live._read_file(path, live.MAX_LINE_BYTES)
    value = live.strict_json(raw)
    if (existing.get("state") != "ARMED" or value.get("account_identity") != account
            or any(value.get(key) != existing.get(key) for key in
                   ("authorization_ref", "risk_window_id", "candidate_digest"))):
        raise Refused("UNEXPECTED_ACTIVATION")
    return raw


def _check_old_guard(existing: dict, account: dict, now: dt.datetime) -> None:
    """Accept only the existing guard schema and the exact enrolled account scope."""
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    live.exact(existing, "_id schema_version scope state run_id risk_window_id "
                        "authorization_ref candidate_digest armed_at")
    scope = existing["scope"]
    live.exact(scope, live.ACCOUNT_ID_KEYS + " host")
    live._scalar(scope["host"], "public")
    live.require({key: value for key, value in scope.items() if key != "host"} == account)
    live.require(existing["_id"] == guard.scope_id(account)
                 and existing["schema_version"] == guard.GUARD_SCHEMA
                 and existing["state"] == "ARMED")
    for key in ("run_id", "risk_window_id", "authorization_ref"):
        live._scalar(existing[key], "public")
    live.require(type(existing["candidate_digest"]) is str
                 and live.DIGEST.fullmatch(existing["candidate_digest"]) is not None)
    live.require(live.timestamp(existing["armed_at"]) <= now)


def _stopped_window_kind(ended: dict, final: dict, accounting: dict,
                         exit_facts: dict) -> str:
    """Classify a stopped window before a new window may take it over.

    Healthy, pending-payout and unresolved-order paths retain their admission.
    The specific filled-inventory stop may only qualify for two new complete
    zero-payout proofs; no qualification rewrites the old incomplete final.
    """
    if (accounting["loss_latched"] or not final["audit_complete"]
            or exit_facts["launcher_exit"] != 0 or exit_facts["child_returncode"] != 0
            or exit_facts["child_signal"] is not None or exit_facts["forced_cleanup"]):
        return "REFUSE"
    settled = accounting["reserved"] == "0" and final["unresolved"] == []
    if (settled and ended["incomplete_reason"] is None
            and not final["takeover_required"] and final["execution_complete"]
            and final["cash_complete"] and accounting["status"] == "COMPLETE"
            and accounting["reason"] == "NONE"):
        return "HEALTHY"
    # A fresh reconciliation may close an audited pending payout, not disguise
    # another exit fault, unresolved submission, loss latch or missing final.
    if (settled and final["stop_reason"] == "CASH_PENDING" and final["stop_detail"] is None
            and final["takeover_required"] and not final["cash_complete"]
            and ended["incomplete_reason"] == "FACT_INCOMPLETE"
            and ended["incomplete_detail"] is None
            and ((accounting["status"] == "INCOMPLETE"
                  and accounting["reason"] == "FACT_INCOMPLETE")
                 or (accounting["status"] == "COMPLETE" and accounting["reason"] == "NONE"
                     and final["execution_complete"]))
            and _atoms(accounting["pending_claim_value"]) > 0):
        return "CASH_PENDING"
    if (settled and final["stop_reason"] == "RECONCILIATION_REQUIRED"
            and final["stop_detail"] == "INVENTORY_MISMATCH" and final["takeover_required"]
            and not final["execution_complete"] and not final["cash_complete"]
            and ended["incomplete_reason"] == "FACT_INCOMPLETE"
            and ended["incomplete_detail"] == "INVENTORY_MISMATCH"
            and accounting["status"] == "INCOMPLETE" and accounting["reason"] == "FACT_INCOMPLETE"
            and accounting["pending_claim_value"] is None and len(final["positions"]) == 1):
        return "FILLED_INVENTORY"
    # Terminal facts are incomplete for one known accepted order. Only a fresh,
    # complete read may prove it final; this audit does not prove zero fills.
    if (accounting["reserved"] != "0" and final["unresolved"] != []
            and final["stop_reason"] == "FACT_INCOMPLETE" and final["stop_detail"] is None
            and final["takeover_required"] and not final["execution_complete"]
            and not final["cash_complete"]
            and ended["incomplete_reason"] == "FACT_INCOMPLETE"
            and ended["incomplete_detail"] is None
            and accounting["status"] == "INCOMPLETE"
            and accounting["reason"] == "FACT_INCOMPLETE"):
        unresolved = final["unresolved"]
        # Exactly one unresolved hash; no inference of zero fills from inventory.
        if (len(unresolved) != 1 or unresolved[0].get("closure") != "UNPROVEN"
                or unresolved[0].get("reason") != "FACT_INCOMPLETE"
                or type(unresolved[0].get("signed_hash")) is not str
                or ORDER_HASH.fullmatch(unresolved[0]["signed_hash"]) is None):
            return "REFUSE"
        return "UNFILLED_ORDER"
    return "REFUSE"


UNSENT_EDGE_DETAIL = "EDGE_BELOW_MIN"
UNSENT_EDGE_STAGE = "FACTS"


def _unsent_edge_kind(ended: dict, final: dict, accounting: dict, exit_facts: dict,
                       order_events: list[dict], event_kinds: set[str]) -> str | None:
    """Classify a window whose only attempt is proven never to have been sent.

    The stop must be the economic edge refusal itself, not a generic
    incomplete-fact stop. Every order event in the window must have closed at
    the facts stage with the edge detail, and no order may ever have left the
    pre-send states: a later ``CLOSED`` never hides an earlier send.
    """
    if (accounting["loss_latched"] or not final["audit_complete"]
            or exit_facts["launcher_exit"] != 0 or exit_facts["child_returncode"] != 0
            or exit_facts["child_signal"] is not None or exit_facts["forced_cleanup"]):
        return None
    if (final["unresolved"] != [] or final["positions"] != []
            or final["stop_reason"] != "FACT_INCOMPLETE" or final["stop_detail"] is not None
            or not final["takeover_required"] or not final["execution_complete"]
            or final["cash_complete"] or final["run_status"] != "STOPPED"):
        return None
    if (ended["incomplete_reason"] != "FACT_INCOMPLETE" or ended["incomplete_detail"] is not None
            or accounting["status"] != "INCOMPLETE" or accounting["reason"] != "FACT_INCOMPLETE"
            or accounting["reserved"] != "0" or accounting["cost"] != "0"
            or accounting["pending_claim_value"] is not None):
        return None
    if not order_events or "execution" in event_kinds or "payout" in event_kinds:
        return None
    # No attempt may ever have been handed to the broker: a later CLOSED never
    # hides an earlier send.
    if any(event.get("attempt_phase") not in {"PREPARED", "CLOSED"}
           or event.get("submission") != "NOT_SUBMITTED"
           or event.get("venue_order_id") is not None
           for event in order_events):
        return None
    # Every attempt must close as never sent, at the edge refusal itself.
    closing = {}
    for event in order_events:
        closing[event.get("attempt_id")] = event
    for event in closing.values():
        diagnostic = event.get("diagnostic")
        if (event.get("attempt_phase") != "CLOSED" or event.get("submission") != "NOT_SUBMITTED"
                or type(diagnostic) is not dict
                or diagnostic.get("stage") != UNSENT_EDGE_STAGE
                or diagnostic.get("detail") != UNSENT_EDGE_DETAIL):
            return None
    return "UNSENT_EDGE"


def _unsent_edge_basis(relations: Any, final: dict, accounting: dict, started: dict,
                        previous: Path, seed: dict, seed_directory: Path,
                        initial: dict | None, order_events: list[dict]) -> dict[str, Any]:
    """Bind one proven-unsent edge stop to its old cash anchor, not a balance.

    The new window keeps the old C0: this stop created no inventory and no
    cost, so the committed cash is unchanged and is read from the old public
    configuration, the launch seed and the old native reconciliation, never
    fitted to a fresh balance.
    """
    import btc5m_live_events as live
    attempts = list(relations.attempts.values())
    if not attempts:
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    # No candidate may have reached the final-send phase: that phase exists
    # only for an order the broker was asked to send.
    if any(candidate.get("phase") == "FINAL_SEND"
           for candidate in relations.candidates.values()):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    hashes = set()
    for attempt in attempts:
        if (not relations._closed(attempt) or attempt["remaining"] != 0
                or attempt["submission"] != "NOT_SUBMITTED"
                or attempt["venue"] is not None or attempt["execution"] is not None
                or type(attempt["hash"]) is not str
                or ORDER_HASH.fullmatch(attempt["hash"]) is None):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        hashes.add(attempt["hash"])
    if len({event.get("attempt_id") for event in order_events}) != len(attempts):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    # The window's own signed hash was proven never to have been sent, so it
    # is not venue history. If it collides with the old history it is refused.
    if hashes & set(seed["declared_orders"]):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    public_path = previous / "public-config.json"
    native_path = seed_directory / "reconciliation.json"
    raw = live._read_file(native_path, 1024 * 1024)
    if hashlib.sha256(raw).hexdigest() != seed.get("reconciliation_sha256"):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    old_native = live.strict_json(raw)
    checked = preflight(public_path, native_path, now=_parse_time(started["started_at"]),
                        declared_orders=seed["declared_orders"])
    if checked["reconciliation_sha256"] != hashlib.sha256(raw).hexdigest():
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    old_account = old_native["account"]
    if old_account.get("positions") != []:
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    old_params = checked["params"]
    if (not _reconciled_identity_matches(old_native.get("account_identity"))
            or old_params["budget"] <= 0
            or initial is None or not initial["payload"]["complete"]
            or initial["payload"]["foreign_risk"]
            or initial["payload"]["collateral_atoms"] != old_account["collateral_atoms"]
            or initial["payload"]["open_hashes"] != [] or initial["payload"]["positions"] != []
            or not all(type(old_account.get(key)) is list for key in ("claimed_win", "settled_zero"))):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    return {"old_run_id": started["run_id"], "prior_budget_atoms": str(old_params["budget"]),
            "next_budget_atoms": str(old_params["budget"]), "net_loss_atoms": "0",
            "unsent_hashes": sorted(hashes),
            "old_claimed_win": old_account["claimed_win"], "old_settled_zero": old_account["settled_zero"],
            "old_reconciliation_sha256": hashlib.sha256(raw).hexdigest()}


def _history_preserved(basis: dict, projection: dict) -> bool:
    """Match the complete historical multisets; no send justifies no extra record."""
    account = projection["account"]
    if account.get("positions") != []:
        return False
    if not all(type(account.get(key)) is list for key in ("claimed_win", "settled_zero")):
        return False
    expected = {key: basis["old_" + key] for key in ("claimed_win", "settled_zero")}
    actual = {key: account[key] for key in expected}
    return _account_facts(actual) == _account_facts(expected)


def _filled_inventory_basis(relations: Any, final: dict, accounting: dict, started: dict,
                            previous: Path, seed: dict, seed_directory: Path,
                            initial: dict | None) -> dict[str, Any]:
    """Bind one buy-only live-v1 Final to its old cash anchor, not a fresh balance."""
    import btc5m_live_events as live
    attempts = list(relations.attempts.values())
    owners = [item for item in attempts if item["submission"] == "ACCEPTED"]
    if (len(owners) != 1 or any(not relations._closed(item) or item["remaining"] != 0
            or item["submission"] not in {"ACCEPTED", "NOT_SUBMITTED", "REJECTED_FINAL"}
            for item in attempts)):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    owner = owners[0]
    execution = owner["execution"]
    position = final["positions"][0]
    applied = owner["applied"]
    if (not owner["hash"] or owner["venue"] is None or execution is None
            or not relations._execution_closed(execution)
            or execution["signed_hash"] != owner["hash"] or execution["venue_order_id"] != owner["venue"]
            or (position["market_id"], position["token"]) != owner["identity"]
            or _atoms(position["cost_atoms"]) != applied["net_cash_atoms"]
            or _atoms(position["net_shares_atoms"]) != applied["net_inventory_atoms"]
            or _atoms(accounting["cost"]) != applied["net_cash_atoms"]
            or applied["net_cash_atoms"] <= 0 or applied["net_inventory_atoms"] <= 0
            or any(_atoms(execution["facts"][name]["atoms"]) != applied[name + "_atoms"]
                   for name in ("gross_cash", "collateral_fee", "share_fee", "net_cash", "net_inventory"))):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    public_path = previous / "public-config.json"
    native_path = seed_directory / "reconciliation.json"
    raw = live._read_file(native_path, 1024 * 1024)
    if hashlib.sha256(raw).hexdigest() != seed.get("reconciliation_sha256"):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    old_native = live.strict_json(raw)
    checked = preflight(public_path, native_path, now=_parse_time(started["started_at"]),
                        declared_orders=seed["declared_orders"])
    if checked["reconciliation_sha256"] != hashlib.sha256(raw).hexdigest():
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    old_account = old_native["account"]
    if old_account.get("positions") != []:
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    old_params = checked["params"]
    cost = applied["net_cash_atoms"]
    if (not _reconciled_identity_matches(old_native.get("account_identity"))
            or owner["hash"] in seed["declared_orders"]
            or cost >= old_params["loss"] or old_params["budget"] <= cost
            or initial is None or not initial["payload"]["complete"]
            or initial["payload"]["foreign_risk"]
            or initial["payload"]["collateral_atoms"] != old_account["collateral_atoms"]
            or initial["payload"]["open_hashes"] != [] or initial["payload"]["positions"] != []
            or not all(type(old_account.get(key)) is list for key in ("claimed_win", "settled_zero"))):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    zero = {"market_id": int(position["market_id"]), "token": position["token"],
            "oracle_status": "RESOLVED", "trading_status": "CLOSED",
            "outcome_status": "LOST", "payout_millionths": 0}
    if any(item.get("token") == zero["token"] for key in ("claimed_win", "settled_zero")
           for item in old_account[key]):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    return {"old_run_id": started["run_id"], "prior_budget_atoms": str(old_params["budget"]),
            "next_budget_atoms": str(old_params["budget"] - cost), "net_loss_atoms": str(cost),
            "order_hash": owner["hash"], "venue_order_id": owner["venue"],
            "generation": execution["generation"], "net_inventory_atoms": str(applied["net_inventory_atoms"]),
            "old_claimed_win": old_account["claimed_win"], "old_settled_zero": old_account["settled_zero"],
            "expected_zero": zero, "old_reconciliation_sha256": hashlib.sha256(raw).hexdigest()}


def _fresh_zero_closes_inventory(basis: dict, projection: dict) -> bool:
    """Allow only the one proven zero payout, preserving every historical record."""
    account = projection["account"]
    if account.get("positions") != []:
        return False
    if not all(type(account.get(key)) is list for key in ("claimed_win", "settled_zero")):
        return False
    expected = {"claimed_win": basis["old_claimed_win"],
                "settled_zero": basis["old_settled_zero"] + [basis["expected_zero"]]}
    actual = {key: account[key] for key in expected}
    return _account_facts(actual) == _account_facts(expected)


def _check_incomplete_order(relations: Any, entry: dict, accounting: dict) -> None:
    """Qualify exactly one known accepted attempt using the existing audit index."""
    open_attempts = {key: value for key, value in relations.attempts.items()
                     if not relations._closed(value)}
    attempt = open_attempts.get(entry.get("attempt_id"))
    if (len(open_attempts) != 1 or attempt is None
            or attempt["submission"] != "ACCEPTED" or attempt["venue"] is None
            or attempt["hash"] != entry.get("signed_hash")
            or entry.get("reserved_atoms") != accounting["reserved"]
            or _atoms(entry["reserved_atoms"]) != attempt["remaining"]):
        raise Refused("HISTORY_REQUIRES_TAKEOVER")


def _fresh_read_closes_window(window: dict[str, Any], fresh: dict[str, Any]) -> bool:
    """Say whether a fresh complete read closes the stopped window's one order.

    The read must prove the order final with no inventory, no open order and no
    position, and it must return the stopped window's committed cash to the
    atom. Anything else stays a takeover refusal.
    """
    # Public helper inputs use the same positive atoms contract as audit seeds:
    # an integer or ASCII integer text, never decimal USDT or a boolean.
    try:
        budget = _budget_atoms(window.get("budget_atoms"))
    except Refused:
        return False
    if budget <= 0:
        return False
    account = fresh.get("account") or {}
    reconciliation = fresh.get("reconciliation") or {}
    if (fresh.get("read_only") is not True
            or reconciliation.get("complete") is not True
            or reconciliation.get("positions_match_history") is not True
            or account.get("pagination_complete") is not True
            or account.get("positions_explained") is not True
            or account.get("open_orders") != []
            or account.get("positions", []) != []):
        return False
    proven = set(reconciliation.get("declared_orders") or ())
    unresolved = window["unresolved"]
    if not unresolved or any(entry.get("signed_hash") not in proven for entry in unresolved):
        return False
    cash = _atoms(account["collateral_atoms"])
    claims = sum(_atoms(claim["claim_atoms"]) for claim in account.get("claimed_win", []))
    return cash - claims == budget


def history_for_window(existing: dict, account: dict) -> list[str]:
    """Carry only the stopped run's declared history and system-accepted orders.

    Remote unknown orders are never added automatically. An unresolved submission
    or incomplete local audit requires takeover, even if no process remains.
    """
    return _stopped_window(existing, account)["orders"]


def _pre_send_window(previous: Path, reports: Path, existing: dict, old_bytes: bytes,
                     now: dt.datetime) -> dict[str, Any]:
    """Read only the exact frozen sources once, under the caller's original lock."""
    import stat
    import btc5m_pre_send_exit_recovery as recovery

    seeds = list(reports.glob(f"*/evidence/launch-attempts/{recovery.RUN}/attempt-reserved.json"))
    if ([previous] != [ROOT / recovery.R]
            or seeds != [ROOT / recovery.A / "attempt-reserved.json"]):
        raise Refused("HISTORY_MISSING_OR_AMBIGUOUS")
    files, artifacts = {}, {}
    try:
        for name in sorted(recovery.BYTE_PATHS | recovery.ARTIFACTS.keys()):
            path = ROOT / name
            if path.resolve(strict=True) != path.absolute():
                raise Refused("HISTORY_IDENTITY")
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(stream.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise Refused("HISTORY_IDENTITY")
                if name in recovery.ARTIFACTS:
                    if info.st_size > 256 * 1024 * 1024:
                        raise Refused("HISTORY_IDENTITY")
                    artifacts[name] = hashlib.file_digest(stream, "sha256").hexdigest(), stat.S_IMODE(info.st_mode)
                else:
                    limit = 64 * 1024 if path.name == "live-context.json" else 1024 * 1024
                    raw = stream.read(limit + 1)
                    if len(raw) > limit:
                        raise Refused("HISTORY_IDENTITY")
                    files[name] = raw
        return recovery.qualify(files, artifacts, existing=existing, old_bytes=old_bytes,
                                now=now, max_age=MAX_RECONCILIATION_AGE_SECONDS)
    except OSError:
        raise Refused("HISTORY_IDENTITY") from None
    except recovery.Rejected as error:
        raise Refused(error.reason) from None


def _current_history_record(public: dict, started: dict, seed: dict, seed_raw: bytes,
                            directory: Path) -> tuple[list[str], dict[str, bytes]]:
    """Decode the actual Current record through strict historical A3/A4 and native Q1."""
    import btc5m_live_events as live
    import btc5m_startup_equity as equity
    try:
        equity.validate_final(public)  # Validate at historical T, not today's clock.
        approval = public[RESTART_KEY]
        if (seed_raw != equity.canonical(seed) + b"\n"
                or hashlib.sha256(seed_raw).hexdigest() != approval["verified_evidence_sha256"]
                or seed["run_id"] != approval["run_id"]
                or approval["candidate_identity"] != {"binary_sha256":started["candidate_identity"]["binary_sha256"]}
                or any(approval[key] != started[key] for key in
                       ("run_id", "risk_window_id", "authorization_ref", "started_at", "deadline_at", "operations_mode"))):
            raise Refused("HISTORY_IDENTITY")
        sources = {name: live._read_file(directory / name, limit) for name, limit in (
            ("account-read-config.json", 131072), ("reconciliation-pass-1.json", 1048576),
            ("launch-dispatch.json", 65536), ("barrier-before-rotation.json", 65536),
            ("superseded-activation.json", 65536), ("barrier-rotation.json", 65536))}
        intent = live.strict_json(sources["account-read-config.json"])
        first = live.strict_json(sources["reconciliation-pass-1.json"])
        prepared = first["restart_preparation"]
        safety = approval["current_takeover_evidence"]
        binding = {key: approval[key] for key in equity.BIND_KEYS}
        frame = equity.bind_observation(intent, safety, binding, sources["account-read-config.json"],
            _parse_time(approval["started_at"]), recovery_input=approval.get("recovery_input")).frame
        equity.verify_preparation(prepared, "OBSERVATION", frame=frame)
        record = seed["restart_preparation"]
        expected = {key: prepared[key] for key in ("intent_sha256", "context_sha256", "safety_facts_sha256",
                                                  "current_takeover_facts_sha256")}
        expected.update(source_evidence_sha256=safety["source_evidence_sha256"],
            first_read_sha256=hashlib.sha256(sources["reconciliation-pass-1.json"]).hexdigest(),
            candidate_identity=binding["candidate_identity"], old_activation_sha256=safety["old_activation_sha256"],
            old_guard_sha256=hashlib.sha256(live.canonical(live.strict_json(sources["barrier-before-rotation.json"]))).hexdigest())
        if approval["schema_version"] == "btc5m-manual-restart/4":
            expected.update(schema_version=prepared["schema_version"],
                recovery_input_sha256=prepared["recovery_result"]["input_sha256"],
                recovery_facts_sha256=prepared["recovery_result"]["business_facts_sha256"],
                recovery_result_sha256=prepared["recovery_result_sha256"])
            if expected["recovery_facts_sha256"] != approval["recovery_facts_sha256"]:
                raise Refused("HISTORY_IDENTITY")
        old_guard = live.strict_json(sources["barrier-before-rotation.json"])
        if (hashlib.sha256(sources["superseded-activation.json"]).hexdigest() != safety["old_activation_sha256"]
                or any(old_guard[key] != safety["old_" + key] for key in
                       ("run_id", "risk_window_id", "authorization_ref", "candidate_digest"))):
            raise Refused("HISTORY_IDENTITY")
        if (any(record.get(key) != value for key, value in expected.items())
                or prepared["current_takeover_facts_sha256"] != approval["current_takeover_facts_sha256"]):
            raise Refused("HISTORY_IDENTITY")
        rotation = live.strict_json(sources["barrier-rotation.json"])
        if (type(rotation) is not dict or set(rotation) != {
                "previous_run_id", "new_run_id", "deleted_count", "readback_absent"}
                or type(rotation["previous_run_id"]) is not str
                or rotation["previous_run_id"] != approval["old_run_id"]
                or rotation["previous_run_id"] != old_guard["run_id"]
                or type(rotation["new_run_id"]) is not str
                or rotation["new_run_id"] != approval["run_id"]
                or type(rotation["deleted_count"]) is not int or rotation["deleted_count"] != 1
                or type(rotation["readback_absent"]) is not bool
                or rotation["readback_absent"] is not True):
            raise Refused("HISTORY_IDENTITY")
        dispatch = live.strict_json(sources["launch-dispatch.json"])
        orders = approval["declared_orders"]
        argv = dispatch["controller_argv"]
        if (dispatch["run_id"] != approval["run_id"] or dispatch["binary_sha256"] != binding["candidate_identity"]["binary_sha256"]
                or [argv[index + 1] for index, value in enumerate(argv) if value == "--predict-reconciled-order"] != orders
                or argv[argv.index("--config") + 1] != str(directory / "public-config.json")
                or any(argv[argv.index(option) + 1] != approval[key] for option, key in (
                    ("--run-id", "run_id"), ("--risk-window-id", "risk_window_id"),
                    ("--authorization-ref", "authorization_ref"), ("--deadline-at", "deadline_at")))):
            raise Refused("HISTORY_IDENTITY")
        return list(orders), sources
    except (OSError, ValueError, LookupError, TypeError, live.LiveInvalid):
        raise Refused("HISTORY_IDENTITY") from None


def _read_direct_source(path: Path, limit: int) -> tuple[bytes, tuple]:
    """Read one owned, single-link direct source through the same stable fd."""
    import stat
    if any(part.is_symlink() for part in (path, *path.parents)):
        raise Refused("HISTORY_IDENTITY")
    attributes = ("st_uid", "st_dev", "st_ino", "st_nlink", "st_size", "st_mtime_ns", "st_ctime_ns")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        identity = tuple(getattr(before, key) for key in attributes)
        if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.getuid()
                or before.st_nlink != 1 or before.st_size > limit):
            raise Refused("HISTORY_IDENTITY")
        raw = stream.read(limit + 1)
        if (len(raw) > limit or any(tuple(getattr(info, key) for key in attributes) != identity
                for info in (os.fstat(stream.fileno()), path.lstat()))):
            raise Refused("HISTORY_IDENTITY")
    return raw, identity


def _freeze_direct_sources(qualification: dict) -> tuple:
    """Bind the already-qualified finite source bytes and file identities."""
    sources, total, frozen = qualification["source_sha256"], 0, []
    if not 0 < len(sources) <= 16:
        raise Refused("HISTORY_IDENTITY")
    for name, digest in sorted(sources.items()):
        path = Path(name)
        if path.is_absolute() or ".." in path.parts:
            raise Refused("HISTORY_IDENTITY")
        raw, identity = _read_direct_source(ROOT / path, min(1048576, 4194304 - total))
        total += len(raw)
        if hashlib.sha256(raw).hexdigest() != digest:
            raise Refused("HISTORY_IDENTITY")
        frozen.append((name, raw, identity))
    return tuple(frozen)


def _reusable_exit_window(previous: Path, metadata: dict[str, bytes], existing: dict,
                          old_bytes: bytes, now: dt.datetime) -> dict:
    """Read a bounded direct-run E bundle and measure its fixed release inputs."""
    import stat
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    import btc5m_pre_send_exit_recovery as reusable
    try:
        run = existing["run_id"]
        matches = list((ROOT / "data/reports").glob(f"*/evidence/launch-attempts/{run}/attempt-reserved.json"))
        if len(matches) != 1 or matches[0].parent.parent.parent != previous.parent:
            raise Refused("HISTORY_MISSING_OR_AMBIGUOUS")
        directory = matches[0].parent
        seed_raw = live._read_file(matches[0], 65536)
        started, public = (live.strict_json(metadata[name]) for name in ("started.json", "public-config.json"))
        orders, sources = _current_history_record(public, started, live.strict_json(seed_raw), seed_raw, directory)
        expected = controller_arguments(argparse.Namespace(rpc_url="[REDACTED]", declared_order=orders),
                                        directory / "public-config.json", started, started["account_identity"])
        if expected != live.strict_json(sources["launch-dispatch.json"])["controller_argv"]:
            raise Refused("HISTORY_IDENTITY")
        controller_args = control.build_parser().parse_args(expected)
        argv = control.live_child_arguments(controller_args, previous.parent, started["started_at"], started["deadline_at"])
        files = {**{previous / name: raw for name, raw in metadata.items()}, matches[0]: seed_raw,
                 **{directory / name: raw for name, raw in sources.items()}}
        for name in ("events.jsonl", "run-log.txt", "child-exit-evidence.json"):
            files[previous / name] = (_read_direct_source(previous / name, 65536)[0]
                if name == "run-log.txt" else live._read_file(previous / name, 65536))
        files[directory / "public-config.json"] = live._read_file(directory / "public-config.json", 1048576)
        digest = started["candidate_identity"]["binary_sha256"]
        release_path, release_sha = reusable._release_selector(digest)
        manifest_raw = live._read_file(ROOT / release_path, 131072)
        if hashlib.sha256(manifest_raw).hexdigest() != release_sha:
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        files[ROOT / release_path] = manifest_raw
        manifest = live.strict_json(manifest_raw)["polymarket-toolkits"]
        inputs = manifest["depfile_inputs"]
        historical_binary = Path(manifest["path"])
        if not 0 < len(inputs) <= 128 or not historical_binary.is_absolute():
            raise Refused("HISTORY_IDENTITY")
        argv[0] = str(historical_binary)  # Only the authenticated historical executable differs.
        measured, total = {}, 0
        for name in inputs:
            path = Path(name)
            if path.is_absolute() or ".." in path.parts:
                raise Refused("HISTORY_IDENTITY")
            raw = live._read_file(control.BOT / path, 4194304 - total)
            total += len(raw)
            measured[name] = hashlib.sha256(raw).hexdigest()
        if digest == reusable._R28_PAIR:
            if (reusable._r28_pair_inputs()["polymarket-toolkits"] != measured
                    or measured != inputs
                    or reusable._release_selector(digest) != (release_path, release_sha)):
                raise Refused("HISTORY_IDENTITY")
        if digest == reusable._V6_PAIR:
            if (reusable._v6_pair_inputs(reusable._v6_group())["polymarket-toolkits"] != measured
                    or measured != inputs
                    or reusable._release_selector(digest) != (release_path, release_sha)):
                raise Refused("HISTORY_IDENTITY")
        binary = live._read_file(historical_binary, 268435456)
        info = historical_binary.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise Refused("HISTORY_IDENTITY")
        mode = stat.S_IMODE(info.st_mode)
        facts = {"binary": (str(historical_binary), hashlib.sha256(binary).hexdigest(), mode),
                 "sources": measured, "source_bytes": total, "child_argv": argv, "declared_orders": orders,
                 "producer_sources": {name: hashlib.sha256(live._read_file(control.BOT / name, 1048576)).hexdigest()
                    for name in ("tools/predictfun/btc5m_control.py", "tools/predictfun/btc5m_pre_send_exit_recovery.py")}}
        predecessor = {"old_" + key: existing[key] for key in ("run_id", "risk_window_id", "authorization_ref", "candidate_digest")}
        predecessor["old_activation_sha256"] = hashlib.sha256(old_bytes).hexdigest()
        projection = reusable.qualify_reusable_pre_send(
            {str(path.relative_to(ROOT)): raw for path, raw in files.items()}, facts,
            predecessor=predecessor, activation_bytes=old_bytes, now=now)
        return {"kind": projection["kind"], "orders": orders, "qualification": projection}
    except reusable.Rejected as error:
        raise Refused(error.reason) from None
    except (OSError, ValueError, LookupError, TypeError, live.LiveInvalid):
        raise Refused("HISTORY_REQUIRES_TAKEOVER") from None


def _stopped_window(existing: dict, account: dict, *, old_bytes: bytes | None = None,
                    now: dt.datetime | None = None) -> dict[str, Any]:
    """Read the stopped window's own audit and say what kind of stop it was.

    The returned facts are the window's committed cash, its unresolved orders
    and the declarations the next window must carry. A known accepted order
    with incomplete terminal facts only qualifies for fresh read-only proof;
    the old audit neither proves zero fills nor becomes COMPLETE.
    """
    import btc5m_live_events as live
    import btc5m_payout_recovery as payout_recovery
    import btc5m_account_recovery as account_recovery
    run = existing["run_id"]
    partial_release = run == payout_recovery.PARTIAL_RELEASE_RUN
    if not isinstance(run, str) or re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", run) is None:
        raise Refused("HISTORY_IDENTITY")
    reports = ROOT / "data/reports"
    paths = list(reports.glob(f"*/evidence/{run}/started.json"))
    if len(paths) != 1:
        raise Refused("HISTORY_MISSING_OR_AMBIGUOUS")
    previous = paths[0].parent
    if run == "btc5m-live-4d0577d73dee4106" and old_bytes is not None and now is not None:
        return _pre_send_window(previous, reports, existing, old_bytes, now)
    metadata = {name: live._read_file(previous / name, limit) for name, limit in (
        ("started.json", 1024 * 1024), ("ended.json", 1024 * 1024),
        ("public-config.json", 1024 * 1024), ("live-context.json", live.MAX_LINE_BYTES))}
    started, ended, public, context = map(live.strict_json, metadata.values())
    live.check_metadata(started, public, context)
    if old_bytes is not None:
        import btc5m_live_guard as guard
        try:
            guard.validate_activation(live.strict_json(old_bytes), context, _parse_time(started["started_at"]))
        except guard.GuardRefused:
            raise Refused("HISTORY_IDENTITY") from None
    if not isinstance(ended, dict):
        raise Refused("RESTART_OCCUPANCY_UNKNOWN")
    if (started.get("run_id") != run or ended.get("run_id") != run
            or started.get("account_identity") != account
            or any(started.get(key) != existing.get(key) for key in
                   ("risk_window_id", "authorization_ref"))
            or live.candidate_digest(started) != existing["candidate_digest"]):
        raise Refused("HISTORY_IDENTITY")
    if ended.get("audit_complete") is not True and public.get(RESTART_KEY, {}).get("schema_version") in ("btc5m-manual-restart/3", "btc5m-manual-restart/4"):
        if old_bytes is None or now is None:
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        return _reusable_exit_window(previous, metadata, existing, old_bytes, now)
    if ((partial_release or ended.get("audit_complete") is not True)
            and not payout_recovery.known_ended(ended)):
        raise Refused("HISTORY_IDENTITY")

    seeds = list(reports.glob(f"*/evidence/launch-attempts/{run}/attempt-reserved.json"))
    budget = None
    seed_budget = None
    seed = seed_raw = None
    current_sources = {}
    current = public.get(RESTART_KEY, {}).get("schema_version") in ("btc5m-manual-restart/3", "btc5m-manual-restart/4")
    if len(seeds) == 1:
        seed_raw = live._read_file(seeds[0], 1024 * 1024)
        seed = live.strict_json(seed_raw)
        if seed.get("run_id") != run:
            raise Refused("HISTORY_IDENTITY")
        if current:
            orders, current_sources = _current_history_record(public, started, seed, seed_raw, seeds[0].parent)
        else:
            orders = seed["declared_orders"]
            seed_budget = seed.get("committed_budget_atoms")
    elif not seeds and not current:
        # Read-only compatibility with the previous approved scratch launch's
        # public dispatch evidence. Never execute or modify that scratch script.
        declarations = []
        for path in reports.glob("*/evidence/unattended-prefly/launch-*/launch-dispatch.json"):
            value = live.strict_json(live._read_file(path, 1024 * 1024))
            argv = value.get("controller_argv", [])
            if "--run-id" in argv and argv[argv.index("--run-id") + 1] == run:
                declarations.append([argv[index + 1] for index, name in enumerate(argv)
                                     if name == "--predict-reconciled-order"])
        if len(declarations) != 1:
            raise Refused("HISTORY_MISSING_OR_AMBIGUOUS")
        orders = declarations[0]
    else:
        raise Refused("HISTORY_MISSING_OR_AMBIGUOUS")
    if (not isinstance(orders, list) or any(type(value) is not str
            or ORDER_HASH.fullmatch(value) is None for value in orders)):
        raise Refused("HISTORY_HASH")
    orders = list(dict.fromkeys(orders))
    # The stopped window's own public configuration is covered by its candidate
    # digest, so its declared C0 is an anchor. The launch attempt's seed is a
    # writable record: it may corroborate the anchor, never replace it.
    anchor = _anchor_budget_atoms(public)
    if seed_budget is not None:
        try:
            seed_budget = _budget_atoms(seed_budget)
        except Refused:
            raise Refused("HISTORY_REQUIRES_TAKEOVER") from None
    if anchor is not None and seed_budget is not None and anchor != seed_budget:
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    budget = anchor if anchor is not None else seed_budget
    latest = {}
    first_reconciliation = None
    order_events = []
    event_kinds = set()
    relations = live.LiveRelations(run, existing["risk_window_id"], started["public_config_identity"])
    event_path = previous / "events.jsonl"
    if event_path.resolve(strict=True) != event_path.absolute():
        raise Refused("HISTORY_IDENTITY")
    prefix_hash = hashlib.sha256()
    prefix_canonical = True
    checkpoint = checkpoint_event = None
    tail = []
    read_unavailable = account_recovery.known_read_unavailable(ended)
    recovery_prefix = []
    event = None
    with event_path.open("rb") as stream:
        while line := stream.readline(64 * 1024 + 1):
            prefix_hash.update(line)
            if len(line) > 64 * 1024:
                raise Refused("HISTORY_AUDIT")
            event = live.validate_live_event(
                live.EVENT_PREFIX + line, started["public_config_identity"])
            prefix_canonical &= line == live.canonical(event) + b"\n"
            relations = relations.stage(event)
            if read_unavailable or partial_release:
                recovery_prefix.append(event)
            if (event["event_kind"] == "reconciliation" and event["payload"]["scope"] == "RUNTIME"
                    and event["payload"]["complete"]):
                checkpoint, checkpoint_event, tail = relations, event, []
            elif checkpoint is not None:
                tail.append(event)
            event_kinds.add(event.get("event_kind"))
            if event.get("event_kind") == "reconciliation" and first_reconciliation is None:
                first_reconciliation = event
            if event.get("event_kind") == "order":
                value = event["payload"]
                order_events.append(value)
                order = value.get("signed_hash")
                if order is not None:
                    if type(order) is not str or ORDER_HASH.fullmatch(order) is None:
                        raise Refused("HISTORY_HASH")
                    state = value.get("submission")
                    if state not in {"NOT_SUBMITTED", "REJECTED_FINAL", "ACCEPTED", "UNKNOWN"}:
                        raise Refused("HISTORY_AUDIT")
                    latest[order] = state
    if payout_recovery.known_ended(ended):
        if seed is None or anchor is None or budget != seed_budget or not prefix_canonical:
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        native_path = seeds[0].parent / "reconciliation.json"
        raw = live._read_file(native_path, 1024 * 1024)
        if hashlib.sha256(raw).hexdigest() != seed.get("reconciliation_sha256"):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        old_native = live.strict_json(raw)
        checked = preflight(previous / "public-config.json", native_path,
                            now=_parse_time(started["started_at"]),
                            declared_orders=seed["declared_orders"])
        if (checked["reconciliation_sha256"] != hashlib.sha256(raw).hexdigest()
                or not _reconciled_identity_matches(old_native.get("account_identity"))):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        stop_raw = live._read_file(previous / "stop-output.json", 1024 * 1024)
        source_sha256 = {name: hashlib.sha256(value).hexdigest() for name, value in {
            **metadata, "stop-output.json": stop_raw, "seed": seed_raw, "native": raw}.items()}
        source_sha256["events.jsonl"] = prefix_hash.hexdigest()
        execution = run == payout_recovery.EXECUTION_RUN or partial_release
        if execution and live.canonical(checked["data"]) != live.canonical(public):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        try:
            common = dict(started=started, ended=ended, relations=relations, last=event,
                record=live.strict_json(stop_raw), old_native=old_native,
                old_params=checked["params"], seed=seed, initial=first_reconciliation)
            if partial_release:
                recovery = payout_recovery.qualify_partial_release(**common, source_sha256=source_sha256,
                    root=ROOT, previous=previous, seed_path=seeds[0], prefix=recovery_prefix)
            elif execution:
                recovery = payout_recovery.qualify_execution(**common, order_events=order_events,
                    source_sha256=source_sha256, root=ROOT)
            else:
                recovery = payout_recovery.qualify(**common)
        except (live.LiveInvalid, OSError):
            raise Refused("HISTORY_REQUIRES_TAKEOVER") from None
        recovery["source_sha256"] = source_sha256
        for owner in recovery["economic_orders"]:
            if owner["signed_hash"] not in orders:
                orders.append(owner["signed_hash"])
        return {"kind": "EXECUTION_AUDIT" if execution else "PAYOUT_AUDIT", "orders": orders,
                "budget_atoms": int(recovery["next_budget_atoms"]),
                "unresolved": [], "recovery": recovery}
    live.check_ended(ended, started, relations)
    if relations.final is None:
        raise Refused("HISTORY_AUDIT")
    final = relations.final["payload"]
    accounting = ended["final_accounting"]
    exit_facts = ended["exit_facts"]
    kind = _stopped_window_kind(ended, final, accounting, exit_facts)
    if kind == "REFUSE":
        # A window whose stop was the economic edge refusal itself may still
        # qualify, but only on its own complete evidence.
        kind = _unsent_edge_kind(ended, final, accounting, exit_facts,
                                  order_events, event_kinds) or "REFUSE"
    r20_stop = account_recovery.known_r20_fact_incomplete(ended)
    r3_settled = run == account_recovery.R3_SETTLED_RUN
    settled_data = run == account_recovery.SETTLED_DATA_RUN
    if r3_settled or settled_data or (kind == "REFUSE" and (account_recovery.known_ended(ended) or read_unavailable or r20_stop)):
        if seed is None or seed_raw is None or anchor is None or budget != seed_budget or not prefix_canonical:
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        native_path = seeds[0].parent / "reconciliation.json"
        raw = live._read_file(native_path, 1024 * 1024)
        if hashlib.sha256(raw).hexdigest() != seed.get("reconciliation_sha256"):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        old_native = live.strict_json(raw)
        checked = preflight(previous / "public-config.json", native_path,
                            now=_parse_time(started["started_at"]), declared_orders=seed["declared_orders"])
        if (checked["reconciliation_sha256"] != hashlib.sha256(raw).hexdigest()
                or not _reconciled_identity_matches(old_native.get("account_identity"))
                or ((r20_stop or settled_data or r3_settled)
                    and live.canonical(checked["data"]) != live.canonical(public))):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        try:
            common: dict[str, Any] = dict(started=started, ended=ended, relations=relations,
                checkpoint_event=checkpoint_event, old_native=old_native, old_params=checked["params"],
                seed=seed, initial=first_reconciliation)
            if settled_data or r3_settled:
                sources = {name: hashlib.sha256(payload).hexdigest() for name, payload in metadata.items()}
                sources.update({"events.jsonl": prefix_hash.hexdigest(),
                    "attempt-reserved.json": hashlib.sha256(seed_raw).hexdigest(),
                    "reconciliation.json": hashlib.sha256(raw).hexdigest()})
                if r3_settled:
                    recovery = account_recovery.qualify_r3(**common, root=ROOT, sources=sources)
                else:
                    gas_raw = live._read_file(ROOT / account_recovery.SETTLED_DATA_GAS, 64 * 1024)
                    recovery = account_recovery.qualify_settled_data(**common, gas_raw=gas_raw, sources=sources)
            else:
                qualifier = (account_recovery.qualify_read_unavailable if read_unavailable else
                             account_recovery.qualify_r20 if r20_stop else account_recovery.qualify)
                if read_unavailable:
                    common["prefix"] = recovery_prefix
                recovery = qualifier(checkpoint=checkpoint, tail=tail, **common)
        except (live.LiveInvalid, OSError):
            raise Refused("HISTORY_REQUIRES_TAKEOVER") from None
        recovery["source_sha256"] = {name: hashlib.sha256(value).hexdigest()
                                     for name, value in metadata.items()}
        recovery["source_sha256"].update(events=prefix_hash.hexdigest(), native=hashlib.sha256(raw).hexdigest(),
            seed=hashlib.sha256(seed_raw).hexdigest())
        window_orders = recovery.get("window_order_hashes",
                                     [owner["signed_hash"] for owner in recovery["economic_orders"]])
        for order in window_orders:
            if order not in orders:
                orders.append(order)
        return {"kind": "ACCOUNT_READ", "orders": orders,
                "budget_atoms": int(recovery["next_budget_atoms"]), "unresolved": [], "recovery": recovery}
    if kind == "REFUSE":
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    unresolved = final["unresolved"]
    recovery = None
    if kind in {"UNFILLED_ORDER", "FILLED_INVENTORY", "UNSENT_EDGE"}:
        # This restricted class requires both the verified public C0 and its
        # launch seed; legacy healthy/payout windows retain its old path.
        if anchor is None or seed_budget is None or budget is None or budget <= 0:
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        if kind == "UNFILLED_ORDER":
            _check_incomplete_order(relations, unresolved[0], accounting)
        elif kind == "FILLED_INVENTORY":
            if seed is None:
                raise Refused("HISTORY_REQUIRES_TAKEOVER")
            recovery = _filled_inventory_basis(relations, final, accounting, started,
                                               previous, seed, seeds[0].parent, first_reconciliation)
            budget = int(recovery["next_budget_atoms"])
        else:
            if seed is None:
                raise Refused("HISTORY_REQUIRES_TAKEOVER")
            recovery = _unsent_edge_basis(relations, final, accounting, started,
                                          previous, seed, seeds[0].parent, first_reconciliation,
                                          order_events)
            budget = int(recovery["next_budget_atoms"])
    if any(state == "UNKNOWN" for state in latest.values()):
        raise Refused("HISTORY_SUBMISSION_UNKNOWN")
    for order, state in latest.items():
        if state == "ACCEPTED" and order not in orders:
            orders.append(order)
    for entry in unresolved:
        signed = entry.get("signed_hash")
        if signed is not None and signed not in orders:
            orders.append(signed)
    result = {"kind": kind, "orders": orders, "budget_atoms": budget,
              "unresolved": unresolved, "recovery": recovery}
    if kind == "HEALTHY" and seed_raw is not None and (current or old_bytes is not None):
        if not current:
            if seed is None:
                raise Refused("HISTORY_IDENTITY")
            dispatch_raw = live._read_file(seeds[0].parent / "launch-dispatch.json", 65536)
            dispatch = live.strict_json(dispatch_raw)
            argv = dispatch["controller_argv"]
            if (dispatch["run_id"] != run or dispatch["binary_sha256"] != started["candidate_identity"]["binary_sha256"]
                    or [argv[i + 1] for i, value in enumerate(argv) if value == "--predict-reconciled-order"] != seed["declared_orders"]):
                raise Refused("HISTORY_IDENTITY")
            current_sources["launch-dispatch.json"] = dispatch_raw
        sources = {**{previous / name: raw for name, raw in metadata.items()},
                   seeds[0]: seed_raw,
                   **{seeds[0].parent / name: raw for name, raw in current_sources.items()}}
        result["source_sha256"] = {str(path.relative_to(ROOT)): hashlib.sha256(raw).hexdigest()
                                   for path, raw in sources.items()}
        result["source_sha256"][str(event_path.relative_to(ROOT))] = prefix_hash.hexdigest()
    return result


def _qualify_predecessor(existing: dict, account: dict, old_bytes: bytes, now: dt.datetime) -> dict:
    """Project only the lock-read direct predecessor and its actual N/E sources."""
    predecessor = {"old_" + key: existing[key] for key in
                   ("run_id", "risk_window_id", "authorization_ref", "candidate_digest")}
    predecessor["old_activation_sha256"] = hashlib.sha256(old_bytes).hexdigest()
    stopped = _stopped_window(existing, account, old_bytes=old_bytes, now=now)
    if stopped["kind"] == "HEALTHY" and stopped.get("source_sha256"):
        qualification = {"kind": "NORMAL_COMPLETE", "predecessor": predecessor,
                         "source_sha256": stopped["source_sha256"]}
    elif stopped["kind"] == "PRE_NATIVE_CONTROL_CHANNEL_EXIT":
        qualification = stopped["qualification"]
    else:
        raise Refused("HISTORY_REQUIRES_TAKEOVER")
    if qualification["predecessor"] != predecessor or len(qualification["source_sha256"]) > 16:
        raise Refused("HISTORY_IDENTITY")
    return {"orders": stopped["orders"], "qualification": qualification}


def _reconciled_identity_matches(value: Any) -> bool:
    """Use the canonical fixed-account rules without rewriting native address spelling."""
    import btc5m_live_events as live
    try:
        live.exact(value, "chain_id account_mode trading_address signer_address")
        live.check_account_identity({"venue": "PREDICT_FUN", **value})
    except live.LiveInvalid:
        return False
    return True


def _restart_identity_matches(observed: Any, expected: dict) -> bool:
    """Compare validated fixed identities without changing native checksum spelling."""
    import btc5m_live_events as live
    try:
        live.exact(observed, "chain_id account_mode trading_address signer_address")
        live.require(type(observed['chain_id']) is int)
        live.require(all(type(observed[key]) is str and live.ADDRESS.fullmatch(observed[key])
                         for key in ('trading_address', 'signer_address')))
    except live.LiveInvalid:
        return False
    normalized = lambda item: {key: value.lower() if key.endswith('_address') else value
                               for key, value in item.items()}
    return normalized(observed) == normalized(expected)


def _cash_snapshot(value: dict, orders: list[str], *, require_complete: bool, phase: str = "LEGACY") -> tuple[int, int]:
    """Validate native read facts before deriving the exact new accounting C0."""
    if (value.get("read_only") is not True
            or not _reconciled_identity_matches(value.get("account_identity"))
            or value["account"]["pagination_complete"] is not True
            or value["account"]["open_orders"] != []
            or value["account"].get("positions", []) != []
            or value["reconciliation"]["declared_orders"] != orders):
        raise Refused("RECONCILIATION_FACTS")
    if require_complete and (value["reconciliation"]["complete"] is not True
                            or value["reconciliation"]["positions_match_history"] is not True
                            or value["account"]["positions_explained"] is not True):
        raise Refused("RECONCILIATION_NOT_COMPLETE")
    observed = _parse_time(value["observation"]["finished_at"])
    if not 0 <= (dt.datetime.now(dt.timezone.utc) - observed).total_seconds() <= MAX_RECONCILIATION_AGE_SECONDS:
        raise Refused("STALE_RECONCILIATION")
    account = value["account"]
    cash = _atoms(account["collateral_atoms"])
    claims = sum(_atoms(claim["claim_atoms"]) for claim in account.get("claimed_win", []))
    if cash <= (claims if phase == "LEGACY" else 0) or _atoms(account["gas_atoms"]) < MIN_GAS_ATOMS:
        raise Refused("CASH_OR_GAS_UNAVAILABLE")
    return cash, claims


def _account_facts(account: dict) -> dict[str, Any]:
    """Compare complete settled records without ordering them or losing duplicates."""
    facts = {key: value for key, value in account.items() if key != "positions_explained"}
    for key in ("claimed_win", "settled_zero"):
        if key in facts:
            records = facts[key]
            if type(records) is not list or any(type(record) is not dict for record in records):
                raise Refused("RECONCILIATION_FACTS")
            facts[key] = sorted(_canonical(record) for record in records)
    return facts


def _pre_send_fresh(result: dict, output: Path, orders: list[str], stopped: dict,
                    earliest: dt.datetime) -> tuple[str, dict]:
    """Bind the account facts to this particular complete native sample."""
    import btc5m_live_events as live
    import btc5m_pre_send_exit_recovery as recovery
    import btc5m_payout_recovery as payout_recovery

    if type(result['exit_code']) is not int or result['exit_code'] != 0:
        raise Refused('RECONCILIATION_NOT_COMPLETE')
    try:
        raw = live._read_file(output, 1024 * 1024)
        value = live.strict_json(raw)
        if live.canonical(value) != live.canonical(result['projection']):
            raise Refused('RECONCILIATION_FACTS')
        recovery.sample(value, earliest=earliest, now=dt.datetime.now(dt.timezone.utc),
                        max_age=MAX_RECONCILIATION_AGE_SECONDS)
        basis = stopped['recovery']
        matches = (recovery.fresh_history_matches(basis, value) if stopped['kind'] == 'PRE_SEND_EXIT'
                   else payout_recovery.fresh_history_matches(basis, value))
        cash, claims = _cash_snapshot(value, orders, require_complete=True)
        if not matches:
            raise Refused('HISTORY_REQUIRES_TAKEOVER')
        if cash - claims != stopped['budget_atoms']:
            raise Refused('CASH_BUDGET_MISMATCH')
        return hashlib.sha256(raw).hexdigest(), value
    except recovery.Rejected as error:
        raise Refused(error.reason) from None
    except (live.LiveInvalid, KeyError, TypeError, ValueError):
        raise Refused('RECONCILIATION_FACTS') from None


def _restart_fresh(result: dict, output: Path, config: Path, orders: list[str],
                   earliest: dt.datetime | None = None, observation_intent=None) -> dict:
    """Require one complete, independent native sample of approved K, not CLI cash."""
    import btc5m_live_events as live
    if type(result.get("exit_code")) is not int or result["exit_code"] != 0:
        raise Refused("RECONCILIATION_NOT_COMPLETE")
    value = live.strict_json(live._read_file(output, 1024 * 1024))
    if _canonical(value) != _canonical(result["projection"]):
        raise Refused("RECONCILIATION_DRIFT")
    observation = value["observation"]
    started, finished = (_parse_time(observation[key]) for key in ("started_at", "finished_at"))
    now = dt.datetime.now(dt.timezone.utc)
    if not (earliest or started) <= started <= finished <= now:
        raise Refused("STALE_RECONCILIATION")
    # Preserve the native original read's time limit and preflight freshness.
    if (finished - started).total_seconds() > 300:
        raise Refused("STALE_RECONCILIATION")
    import btc5m_control as control
    control._require_signer()
    import btc5m_startup_equity as equity
    data = control.read_public_config(config)
    phase = equity.classify_public_run(data)
    cash, _claims = _cash_snapshot(value, orders, require_complete=True, phase=phase)
    if phase == "INTENT":
        if type(observation_intent) is not equity.RestartObservationIntent:
            raise Refused("RESTART_APPROVAL_REQUIRED")
        _verify_observation(value, observation_intent.frame)
        return value
    approval = _restart_approval(data, now)
    if approval is None or cash != _atoms(approval["cash_atoms"]):
        raise Refused("CASH_BUDGET_MISMATCH")
    expected = {key: item for key, item in approval["account_identity"].items() if key != "venue"}
    if not _restart_identity_matches(value.get("account_identity"), expected):
        raise Refused("RESTART_APPROVAL_DRIFT")
    return value


def _read_startup_safety(root: Path, args, existing: dict, old_bytes: bytes,
                         account: dict, now: dt.datetime) -> dict:
    """Read only the fixed operator record and its finite, jointly bounded sources."""
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    import btc5m_startup_equity as equity
    import stat
    source_root = root / args.takeover_ref
    if (not source_root.is_dir() or source_root.is_symlink()
            or source_root.stat().st_uid != os.getuid()
            or not source_root.absolute().is_relative_to(ROOT / "data/reports")):
        raise Refused("RESTART_OCCUPANCY_UNKNOWN")
    raw = live._read_file(source_root / "attempt-reserved.json", 49152)
    safety = live.strict_json(raw)
    try:
        equity.validate_safety(safety, now)
    except ValueError as error:
        if safety.get("schema_version") not in ("btc5m-restart-safety-facts/3", equity.INCIDENT_SAFETY):
            raise
        reason = str(error)
        raise Refused(reason if reason in ("RESTART_APPROVAL_EXPIRED", "RESTART_OCCUPANCY_UNKNOWN",
            "DECLARED_ORDERS_MISMATCH") else "RESTART_APPROVAL_DRIFT") from None
    if raw != equity.canonical(safety) + b"\n":
        raise Refused("RESTART_APPROVAL_DRIFT")
    expected = {"old_run_id":args.old_run, "old_risk_window_id":args.old_risk_window,
        "old_authorization_ref":args.old_authorization_ref, "old_candidate_digest":args.old_digest,
        "old_activation_sha256":hashlib.sha256(old_bytes).hexdigest(), "account_identity":account,
        "deployment_id":args.deployment_id, "takeover_ref":args.takeover_ref}
    if any(safety[key] != value for key, value in expected.items()):
        raise Refused("RESTART_APPROVAL_DRIFT")
    if args.declared_order is not None and args.declared_order != safety["declared_orders"]:
        raise Refused("DECLARED_ORDERS_MISMATCH")
    sources = safety["source_evidence_sha256"] + (safety["startup_settlement_evidence"]["sources"]
        if safety["schema_version"] == "btc5m-restart-safety-facts/2" else [])
    unique, total = {}, 0
    for source in sources:
        path, digest = source["path"], source["sha256"]
        if path in unique:
            if unique[path] != digest:
                raise Refused("RESTART_APPROVAL_DRIFT")
            continue
        unique[path] = digest
        if len(unique) > 16:
            raise Refused("RESTART_APPROVAL_DRIFT")
        target = source_root / path
        if safety['schema_version'] == equity.INCIDENT_SAFETY and not target.is_file():
            raise Refused('RESTART_APPROVAL_DRIFT')
        data = live._read_file(target, 1048576)
        metadata = target.stat(follow_symlinks=False)
        if metadata.st_uid != os.getuid() or not stat.S_ISREG(metadata.st_mode):
            raise Refused("RESTART_APPROVAL_DRIFT")
        total += len(data)
        if total > 4194304 or hashlib.sha256(data).hexdigest() != digest:
            raise Refused("RESTART_APPROVAL_DRIFT")
    if (source_root / "attempt-reserved.json").stat().st_uid != os.getuid():
        raise Refused("RESTART_APPROVAL_DRIFT")
    args.startup_old_bytes, args.startup_old_guard = old_bytes, dict(existing)
    args.startup_candidate_identity = control.public_identity({}, live=True)
    args.startup_source_root = root
    return safety


def _incident_terminal() -> tuple[int, int]:
    """Only the original foreground terminal may continue the supervised intake."""
    import sys
    if not (sys.stdin.isatty() and sys.stdout.isatty() and os.ttyname(0) == os.ttyname(1)
            and os.tcgetpgrp(0) == os.getpgrp()):
        raise Refused('RESTART_APPROVAL_REQUIRED')
    info = os.fstat(0)
    return info.st_dev, info.st_ino


def _incident_delivery(stage: str, count: int, presentation: dict | None = None) -> tuple[str, ...]:
    """Accept only foreground, in-session out-of-band approval fingerprints."""
    _incident_terminal()
    if presentation is not None:
        print(json.dumps(presentation,ensure_ascii=True,allow_nan=False,indent=2),flush=True)
    values = tuple(input(f'{stage}: enter {count} independently approved SHA256 values: ').split())
    if len(values) != count or any(not re.fullmatch('[0-9a-f]{64}', value) for value in values):
        raise Refused('RESTART_APPROVAL_DRIFT')
    return values


def _incident_snapshot(path: Path, limit: int) -> tuple[bytes, tuple]:
    """Freeze bytes and object identity together; never follow links or reopen to pin."""
    import stat
    def identity(info):
        return (info.st_dev, info.st_ino, info.st_uid, info.st_mode, info.st_nlink,
                info.st_size, info.st_mtime_ns, info.st_ctime_ns)
    try:
        if any(parent.is_symlink() for parent in path.parents):
            raise Refused('RESTART_APPROVAL_DRIFT')
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
            before = os.fstat(stream.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_uid != os.getuid()
                    or before.st_nlink != 1 or before.st_size > limit):
                raise Refused('RESTART_APPROVAL_DRIFT')
            raw = stream.read(limit + 1)
            if (len(raw) != before.st_size or identity(before) != identity(os.fstat(stream.fileno()))
                    or identity(before) != identity(path.lstat())):
                raise Refused('RESTART_APPROVAL_DRIFT')
            return raw, identity(before)
    except OSError:
        raise Refused('RESTART_APPROVAL_DRIFT') from None


class _IncidentControl:
    """One foreground attempt. Only the launching thread performs transitions."""

    def __init__(self, lock, source):
        self.lock, self.source = lock, source
        self.fd = lock.descriptor
        self.identity = os.fstat(self.fd)
        self.handlers = {}
        self.requested = None
        self.taken = False
        self.recheck: Any = None
        self.pin = None
        self.files = ()
        self.terminal = None

    def start(self):
        import signal
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            self.handlers[sig] = signal.signal(sig, self.request)
        self.terminal = _incident_terminal()
        self.check()

    def request(self, signum, _frame):
        if self.requested is None:
            self.requested = signum

    def bind(self, approved, confirmation, permission):
        self.files = tuple(approved)
        self.expiry = min(_parse_time(item['expires_at']) for item in (confirmation, permission))
        self.check()
        try:
            self.pin = os.open(self.source/'confirmation.json', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            info = os.fstat(self.pin)
        except OSError as exc:
            raise Refused('RESTART_APPROVAL_DRIFT') from exc
        if (info.st_dev, info.st_ino) != self.files[0][2][:2]:
            raise Refused('RESTART_APPROVAL_DRIFT')
        self.check()

    def check(self):
        import btc5m_live_guard as guard
        import btc5m_live_events as live
        path = guard.LOCK_DIRECTORY / f'predict_fun-56-{live.TRADING_ADDRESS}-predict-account.lock'
        if (self.requested or self.lock.descriptor != self.fd or self.lock.unsigned
                or not os.path.samestat(self.identity, os.fstat(self.fd))
                or not os.path.samestat(self.identity, path.lstat())
                or os.fstat(self.fd).st_nlink != 1 or self.terminal != _incident_terminal()):
            raise Refused('RESTART_APPROVAL_DRIFT')
        # fdinfo proves this open description still holds the original lock;
        # attempting another flock could silently reacquire a lost lock.
        info = Path(f'/proc/self/fdinfo/{self.fd}').read_text()
        if not re.search(r'^lock:\s+\d+: FLOCK\s+ADVISORY\s+WRITE\s+', info, re.M):
            raise Refused('RESTART_APPROVAL_DRIFT')
        for name, raw, identity in self.files:
            if _incident_snapshot(name, 1048576) != (raw, identity):
                raise Refused('RESTART_APPROVAL_DRIFT')
        if self.files and dt.datetime.now(dt.timezone.utc) >= self.expiry:
            raise Refused('RESTART_APPROVAL_EXPIRED')
        if self.requested:
            raise Refused('RESTART_APPROVAL_DRIFT')

    def __call__(self, expected=None, store_files=None):
        self.check()
        self.recheck(expected, store_files)
        self.check()

    def finish(self):
        import signal
        if self.pin is not None:
            os.close(self.pin)
        for sig, old in self.handlers.items():
            signal.signal(sig, old)


def _incident_unused(source: Path, safety: dict, own_context=None) -> None:
    """Reject competing U or previously used identifiers, even on another Shanghai date."""
    import btc5m_live_events as live
    binding = safety['read_approval']['binding']
    reports = ROOT/'data/reports'
    for name in ('attempt-reserved.json', 'live-context.json'):
        # Only direct input containers and run contexts; do not open old launch-attempts.
        for index, path in enumerate(reports.glob(f'*/evidence/*/{name}')):
            if index >= 4096:
                raise Refused('RESTART_OCCUPANCY_UNKNOWN')
            if path.parent == source:
                continue
            snapshot = _incident_snapshot(path, 65536)
            if own_context == (path, snapshot):
                continue
            item = live.strict_json(snapshot[0])
            if name == 'attempt-reserved.json':
                if item.get('old_run_id') == safety['old_run_id']:
                    raise Refused('RESTART_APPROVAL_REPLAYED')
                item = item.get('read_approval', {}).get('binding', item)
            if any(item.get(key) == binding[key] for key in ('run_id','risk_window_id','authorization_ref')):
                raise Refused('RESTART_APPROVAL_REPLAYED')


def _incident_read_gate(args, frozen, now) -> tuple:
    """Recheck the independent intake against the physical reader and original INTENT."""
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    import btc5m_startup_equity as equity
    safety = frozen['safety']
    read = safety['read_approval']
    request = frozen['recovery_request']
    source = request['source_root']
    reader = control.local_signer.RECONCILE_BINARY
    intent_path = frozen['intent_path']
    raw, intent_id = _incident_snapshot(intent_path, 131072)
    if reader.resolve(strict=True) != reader or not reader.is_file():
        raise Refused('RESTART_APPROVAL_DRIFT')
    reader_sha = hashlib.sha256(reader.read_bytes()).hexdigest()
    container = source/'attempt-reserved.json'
    content, container_id = _incident_snapshot(container, 49152)
    if (args.operations_mode != 'supervised' or _incident_terminal() != frozen['terminal']
            or content != equity.canonical(safety)+b'\n'
            or not os.access(reader, os.X_OK) or reader_sha != control.local_signer.RECONCILE_SHA256
            or read['reader_sha256'] != reader_sha or read['intent_sha256'] != hashlib.sha256(raw).hexdigest()
            or frozen['read_pins'] != (equity._sha(safety), hashlib.sha256(live._read_file(
                source/'operator.json',1048576)).hexdigest(),read['batch_sha256'])):
        raise Refused('RESTART_APPROVAL_DRIFT')
    protection = _read_predecessor_protection(frozen['guard'], frozen['activation'], safety, now, recovery=request)
    if protection[1] is None:
        raise Refused('RESTART_OCCUPANCY_UNKNOWN')
    try:
        equity.bind_observation(control.read_public_config(intent_path), safety, request['binding'],
                                raw, dt.datetime.now(dt.timezone.utc), recovery_input=protection[1])
    except ValueError as error:
        if str(error) == 'RESTART_APPROVAL_EXPIRED':
            raise Refused('RESTART_APPROVAL_EXPIRED') from None
        raise Refused('RESTART_APPROVAL_DRIFT') from None
    return (*protection, intent_id, container_id)


def _incident_route() -> dict:
    """Match MAINNET.exchange and account::assets, including the route order."""
    rows = [
        (False, False, '8bc070bedab741406f4b1eb65a72bee27894b689', '22da1810b194ca018378464a58f6ac2b10c9d244', None),
        (True, False, '365fb81bd4a24d6303cd2f19c349de6894d8d58a', '22da1810b194ca018378464a58f6ac2b10c9d244', '0xc3cf7c252f65e0d8d88537df96569ae94a7f1a6e'),
        (False, True, '6beb5a40c032afc305961162d8204cda16decfa5', '9400f8ad57e9e0f352345935d6d3175975eb1d9f', None),
        (True, True, '8a289d458f5a134ba40015085a8f50ffb681b41d', 'f64b0b318aaf83bd9071110af24d24445719a07f', '0x41dce1a4b8fb5e6327701750af6231b7cd0b2a40'),
    ]
    return dict(chain_id=56, api_base='https://api.predict.fun/v1', routes=[
        dict(neg_risk=neg, yield_bearing=yielding, exchange='0x'+exchange, ctf='0x'+ctf,
             collateral='0x55d398326f99059ff775485246999027b3197955', adapter=adapter)
        for neg, yielding, exchange, ctf, adapter in rows])


def _check_incident_batch(batch, safety, request, started, public, events, snapshots) -> None:
    """Check the reviewed manifest against the direct originals, never open roles 09–19."""
    import btc5m_live_events as live
    import btc5m_startup_equity as equity
    live.exact(batch, 'old_target producer account_identity deployment_id asset route sources reads H contributions cut D A')
    live.require(batch['old_target'] == {k:safety[k] for k in equity.OLD_KEYS if k != 'old_activation_sha256'})
    live.require(all(equity.canonical(batch[k]) == equity.canonical(safety[k]) for k in ('asset','deployment_id','account_identity')))
    live.require(equity.canonical(batch['route']) == equity.canonical(_incident_route()))
    live.require(batch['H'] == public[equity.APPROVAL]['declared_orders'] == safety['declared_orders'][:-1]
                 and batch['D'] == safety['declared_orders'] and len(set(h.lower() for h in batch['D'])) == 51
                 and equity.canonical([batch['A']]) == equity.canonical(request['unresolved'])
                 and batch['A']['send_permit_seq'] == 87 and batch['A']['known_execution'] == [])
    sources = batch['sources']
    live.require(type(sources) is list and len(sources) == 18)
    for row in sources:
        live.exact(row, 'role path bytes sha256')
        equity._digest(row['sha256'])
        equity._reports_path(row['path'])
        equity._integer(row['bytes'], 1, 1048576)
    # Fixed direct originals (Design 481–487), independent of the reviewer's batch.
    pins = {
        'started':'53f50322cfd9872e553419f268d1bd5d4a76c92bd0ebb2e47fcefe616274b76b',
        'live_context':'2c1141a02376940584b118a3a1649cb2e9805577118672bbd3e0f931a773d9aa',
        'public_config':'87f6fc727b63ea622b00106d922d7551122812c6a80a1bc9e1c6ad6b2af58a89',
        'ended':'1fe065e0db2d3565029a43a8376cdc5d0c9e1c0f31b9ea89247b4cfea310381b',
        'events':'d730e7f254462826f0099d7044ac6ca09df99fc027528b49e70f773e8ee7ddde',
        'stop_output':'0e47ad4795d2c0924c41aff4a03b557ea92e5546ee509eda4bab50bea740f8ff',
        'source_pins':'b46296c8f1745b0528fb00eb3b9a24de32fff98f0705a1e7dd4428cf4c0bffe6',
    }
    for row, source, snapshot in zip(sources[:7], request['sources'][:7], snapshots[:7], strict=True):
        live.require(row == dict(source, bytes=len(snapshot[1])) and row['sha256'] == pins[row['role']])
    base = '2026-12-08-btc5m-controlled-paper/evidence'
    run = equity.INCIDENT_RUN
    names = ('account-read-config.json','reconciliation-pass-1.json','attempt-reserved.json',
             'reconciliation-pass-2.json','reconciliation.json','monitor','artifacts','launch-dispatch.json',
             'barrier-before-rotation.json','superseded-activation.json','barrier-rotation.json')
    lengths = (2415,49501,1155,49416,38107,4253,18720,5835,628,1068,130)
    for row, name, length in zip(sources[7:], names, lengths):
        path = f'{base}/launch-attempts/{run}/{name}'
        if name == 'monitor':
            path = f'{base}/{run}-takeover/monitor-153204624408.json'
            live.require(row['sha256'] == '586d46d31b8a1eb20940d6cbb2f528a403c9ba0cd667a2281e1a12736fedbe9d')
        if name == 'artifacts':
            path = '2026-12-08-btc5m-reusable-restart/evidence/artifacts.json'
            live.require(row['sha256'] == 'd37bcc7890cf362becd47b45bf11685ce802a3afce96e77a9515b6d0e963ef5d')
        live.require((row['role'],row['path'],row['bytes']) == (name,path,length))
    live.require(sum(r['bytes'] for r in sources)+sum(len(r[1]) for r in snapshots[7:]) <= 4194304)
    producer = batch['producer']
    live.exact(producer, 'candidate_identity reader_sha256 artifacts_sha256')
    equity._digest(producer['reader_sha256'])
    live.require(producer['candidate_identity'] == started['candidate_identity'] and producer['artifacts_sha256'] == sources[13]['sha256'])
    groups = batch['contributions']
    live.exact(groups, 'settled_zero retired_history_claims')
    equity._validate_contributions(groups, 50)
    live.require(len(groups['settled_zero']) == 27 and len(groups['retired_history_claims']) == 13)
    reads = batch['reads']
    live.require(type(reads) is list and len(reads) == 2)
    for row, index, start, end in zip(reads, (8,10), ('15:28:29.295','15:30:02.747'), ('15:30:02.080','15:31:21.810')):
        live.exact(row, 'started_at finished_at raw_sha256 business_facts_sha256 contributions_sha256')
        equity._digest(row['business_facts_sha256'])
        live.require(row['started_at'] == f'2026-12-08T{start}Z' and row['finished_at'] == f'2026-12-08T{end}Z'
                     and row['raw_sha256'] == sources[index]['sha256'] and row['contributions_sha256'] == equity._sha(groups))
    live.require(reads[0]['business_facts_sha256'] == reads[1]['business_facts_sha256'])
    live.require(equity.canonical(batch['cut']) == equity.canonical(dict(accepted_seq=82,
        event_time=events[81]['event_time'], accounting=events[81]['accounting'], read_finished_at=reads[1]['finished_at'])))


def _read_predecessor_protection(existing: dict, old_bytes: bytes, safety: dict,
                                 now: dt.datetime, *, recovery: dict | None = None) -> tuple:
    """Read bounded direct-predecessor facts, not historical recovery qualification."""
    import stat
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    try:
        run = existing["run_id"]
        live.require(type(run) is str and live.PUBLIC_ID.fullmatch(run) is not None)
        reports = ROOT / "data/reports"
        matches, count = [], 0
        with os.scandir(reports) as entries:
            for entry in entries:
                count += 1
                live.require(count <= 4096)
                directory = Path(entry.path) / "evidence" / run
                if directory.exists() or directory.is_symlink():
                    matches.append(directory)
        live.require(len(matches) == 1)
        directory = matches[0]
        files, snapshots, total = {}, [], 0
        attributes = ("st_uid", "st_dev", "st_ino", "st_nlink", "st_size", "st_mtime_ns", "st_ctime_ns")
        def read_source(path: Path, limit: int) -> bytes:
            nonlocal total
            live.require(not any(part.is_symlink() for part in (path, *path.parents)))
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(descriptor, "rb") as stream:
                before = os.fstat(stream.fileno())
                live.require(stat.S_ISREG(before.st_mode) and before.st_uid == os.getuid()
                             and before.st_nlink == 1 and before.st_size <= limit)
                raw = stream.read(limit + 1)
                identity = tuple(getattr(before, key) for key in attributes)
                after, current_path = os.fstat(stream.fileno()), path.lstat()
                live.require(len(raw) <= limit and identity == tuple(getattr(after, key) for key in attributes))
                live.require(identity == tuple(getattr(current_path, key) for key in attributes))
            total += len(raw)
            live.require(total <= 4194304)
            snapshots.append((str(path), raw, hashlib.sha256(raw).hexdigest(), identity))
            return raw
        for name, limit in (("started.json", 1048576), ("public-config.json", 1048576),
                            ("live-context.json", 65536), ("ended.json", 65536), ("events.jsonl", 1048576)):
            files[name] = read_source(directory / name, limit)
        started, public, context, ended = (live.strict_json(files[name]) for name in
            ("started.json", "public-config.json", "live-context.json", "ended.json"))
        live.check_metadata(started, public, context)
        live.require(started["account_identity"] == safety["account_identity"]
                     and started["asset_units"]["collateral_symbol"] == safety["asset"]["collateral_symbol"]
                     and started["asset_units"]["collateral_decimals"] == safety["asset"]["collateral_decimals"])
        for key in ("run_id", "risk_window_id", "authorization_ref"):
            live.require(started[key] == existing[key] == safety["old_" + key])
        live.require(live.candidate_digest(started) == existing["candidate_digest"] == safety["old_candidate_digest"])
        activation = live.strict_json(old_bytes)
        guard.validate_activation(activation, context, live.timestamp(started["started_at"]))
        live.require(activation["storage_binding"]["deployment_id"] == safety["deployment_id"])
        live.require(type(ended) is dict)
        ended.setdefault("incomplete_detail", None)
        live.exact(ended, live.ENDED_KEYS)
        live.require(ended["schema_version"] == live.SCHEMA_VERSION and ended["run_id"] == run)
        exit_facts = ended["exit_facts"]
        live.exact(exit_facts, "launcher_exit child_returncode child_signal forced_cleanup stop_reason")
        for key in ("launcher_exit", "child_returncode"):
            live.require(exit_facts[key] is None or (type(exit_facts[key]) is int and -255 <= exit_facts[key] <= 255))
        for value, kind in ((exit_facts["child_signal"], "positive?"), (exit_facts["forced_cleanup"], "bool"),
                            (exit_facts["stop_reason"], "reason"), (ended["incomplete_reason"], "reason?"),
                            (ended["final_event_seq"], "positive?")):
            live._scalar(value, kind)
        detail = ended["incomplete_detail"]
        live.require(detail is None or (type(detail) is str and live.DETAIL.fullmatch(detail) is not None))
        flags = ("execution_complete", "cash_complete", "audit_complete", "takeover_required")
        for key in flags:
            live._scalar(ended[key], "bool")
        reasons, accounts, final = [(exit_facts["stop_reason"], detail)], [], None
        lines, events = files["events.jsonl"].splitlines(keepends=True), []
        live.require(len(lines) <= 16384)
        for sequence, line in enumerate(lines, 1):
            live.require(line.endswith(b"\n") and len(live.EVENT_PREFIX + line) <= 65536 and final is None)
            event = live.validate_live_event(live.EVENT_PREFIX + line, started["public_config_identity"])
            events.append(event)
            live.require(event["run_id"] == run and event["risk_window_id"] == existing["risk_window_id"]
                         and event["event_seq"] == sequence
                         and live.timestamp(started["started_at"]) <= live.timestamp(event["event_time"]) <= now)
            accounts.append(event["accounting"])
            kind, payload = event["event_kind"], event["payload"]
            if kind == "loss_latch":
                reasons.append(("LOSS_LATCH", None))
            if kind in ("stop", "final"):
                reasons.append((payload["reason" if kind == "stop" else "stop_reason"], payload["stop_detail"]))
            if kind == "final":
                final = event
        if ended["final_accounting"] is not None:
            live.check_accounting(ended["final_accounting"], *live.frozen_window(started["public_config_identity"]))
            accounts.append(ended["final_accounting"])
        if final is None:
            live.require(ended["final_event_seq"] is None and ended["final_accounting"] is None
                         and ended["audit_complete"] is False and ended["incomplete_reason"] not in (None, "NONE"))
        else:
            live.require(ended["final_event_seq"] == final["event_seq"] and ended["final_accounting"] == final["accounting"]
                         and exit_facts["stop_reason"] == final["payload"]["stop_reason"]
                         and detail == final["payload"]["stop_detail"]
                         and all(ended[key] == final["payload"][key] for key in flags))
        unhealthy = (final is None or exit_facts["forced_cleanup"] or exit_facts["launcher_exit"] != 0
            or exit_facts["child_returncode"] != 0 or exit_facts["child_signal"] is not None
            or not all(ended[key] for key in ("execution_complete", "cash_complete", "audit_complete")))
        live.require(not unhealthy or ended["incomplete_reason"] not in (None, "NONE"))
        if any(reason == "LOSS_LATCH" for reason, _ in reasons) or any(value["loss_latched"] for value in accounts):
            raise Refused("LOSS_LATCH")
        if any(value["status"] == "CONFLICT" or value["reason"] == "FACT_CONFLICT" for value in accounts):
            raise Refused("RESTART_OCCUPANCY_UNKNOWN")
        if recovery is not None and exit_facts["stop_reason"] == "OUTPUT_INVALID":
            import btc5m_startup_equity as equity
            import btc5m_control as control
            control._require_signer()
            incident = safety["schema_version"] == equity.INCIDENT_SAFETY
            live.require(incident or safety["schema_version"] == "btc5m-restart-safety-facts/3")
            params = control.parameters(public)
            if params is None:
                raise Refused("RESTART_OCCUPANCY_UNKNOWN")
            live.require(public_config_identity(public, params) == started["public_config_identity"])
            stop = live.strict_json(read_source(directory / "stop-output.json", 1048576))
            pins_path = directory.parent / "232827-root-cause-reviewed-source-pins.json"
            pins = live.strict_json(read_source(pins_path, 1048576))
            equity.recognize_old_producer(started, pins)
            unresolved = live.archived_unknown_constraints(events, stop, ended, started["public_config_identity"])
            live.require(equity.recovery_declaration(public, events) == safety["declared_orders"])
            source_root = recovery["source_root"]
            old_path = source_root / "old-activation.json"
            live.require(read_source(old_path, 65536) == old_bytes)
            # Joint source budget and immutable identities, deduplicated by path.
            for source in safety["source_evidence_sha256"]:
                path = source_root / source["path"]
                previous = next((row for row in snapshots if row[0] == str(path)), None)
                raw = previous[1] if previous is not None else read_source(path, 1048576)
                live.require(hashlib.sha256(raw).hexdigest() == source["sha256"] and len(snapshots) <= 16)
            roles: dict[str, Path] = dict(zip(("started", "public_config", "live_context", "ended", "events"),
                             (directory / name for name in ("started.json", "public-config.json", "live-context.json", "ended.json", "events.jsonl"))))
            roles.update(stop_output=directory / "stop-output.json", source_pins=pins_path, old_activation=old_path)
            recovery_input = {"schema_version":"btc5m-unknown-recovery-input/1", "safety_facts_sha256":equity._sha(safety),
                "binding":recovery["binding"], "candidate_identity":recovery["candidate_identity"],
                "predecessor":{**{key:safety[key] for key in equity.OLD_KEYS}, "old_guard_sha256":hashlib.sha256(_canonical(existing)).hexdigest()},
                "source_root":str(source_root.relative_to(reports)), "sources":[{"role":role, "path":str(path.relative_to(reports)),
                    "sha256":next(row[2] for row in snapshots if row[0] == str(path))} for role, path in roles.items()],
                "accepted_seq":len(events), "unresolved":unresolved}
            if incident:
                recovery_input['schema_version'] = equity.INCIDENT_INPUT
                operator_raw = next(row[1] for row in snapshots if row[0] == str(source_root/'operator.json'))
                operator = live.strict_json(operator_raw)
                live.exact(operator, 'read_approval batch')
                live.require(operator_raw == equity.canonical(operator)+b'\n'
                             and equity.canonical(operator['read_approval']) == equity.canonical(safety['read_approval'])
                             and equity._sha(operator['batch']) == safety['read_approval']['batch_sha256'])
                equity.validate_recovery_input(recovery_input, safety, recovery['binding'])
                _check_incident_batch(operator['batch'], safety, recovery_input, started, public, events, snapshots)
            else:
                equity.validate_recovery_input(recovery_input, safety, recovery["binding"])
            return tuple(snapshots), recovery_input
        allowed = {"NONE", "DEADLINE", "MANUAL_STOP", "PROCESS_FAILED", "CASH_PENDING", "NOT_APPLICABLE"}
        if (any(reason not in allowed or (reason == "MANUAL_STOP" and detail is not None) for reason, detail in reasons)
                or any(value["status"] == "CONFLICT" or value["reason"] == "FACT_CONFLICT" for value in accounts)):
            raise Refused("RESTART_OCCUPANCY_UNKNOWN")
        return (tuple(snapshots), None) if recovery is not None else tuple(snapshots)
    except (OSError, ValueError, LookupError, TypeError, live.LiveInvalid, guard.GuardRefused):
        raise Refused("RESTART_OCCUPANCY_UNKNOWN") from None


def _recheck_manual_inputs(args, frozen: dict, read_guard, expected_guard: dict | None,
                           expected_activation: bytes) -> None:
    """Compare actual stage inputs with the immutable first-check values."""
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    if read_guard() != expected_guard:
        raise Refused("BARRIER_DRIFT")
    now = dt.datetime.now(dt.timezone.utc)
    safety = _read_startup_safety(args.startup_source_root, args, frozen["guard"],
        frozen["activation"], frozen["safety"]["account_identity"], now)
    if safety != frozen["safety"] or control.public_identity({}, live=True) != frozen["candidate"]:
        raise Refused("RESTART_APPROVAL_DRIFT")
    if live._read_file(guard.ACTIVATION_PATH, live.MAX_LINE_BYTES) != expected_activation:
        raise Refused("ACTIVATION_DRIFT")
    protection = (_incident_read_gate(args, frozen, now) if 'read_pins' in frozen else
                  _read_predecessor_protection(frozen["guard"], frozen["activation"], frozen["safety"], now,
                                               recovery=frozen.get("recovery_request")))
    if protection != frozen["protection"]:
        raise Refused("RESTART_APPROVAL_DRIFT")
    if 'read_pins' in frozen:
        own = frozen.get('own_context')
        _incident_unused(frozen['recovery_request']['source_root'], safety, own)
        reports = ROOT/'data/reports'
        if (any(not own or path != own[0].parent for path in reports.glob(f'*/evidence/{args.run_id}'))
                or any(path != getattr(args, 'incident_attempt', None)
                       for path in reports.glob(f'*/evidence/launch-attempts/{args.run_id}'))):
            raise Refused('DUPLICATE_RUN')
        if (args.startup_recovery_input != protection[1] or args.startup_safety != safety
                or args.startup_candidate_identity != frozen['candidate']):
            raise Refused('RESTART_APPROVAL_DRIFT')
        for path, limit, snapshot in getattr(args, 'incident_files', ()):
            if _incident_snapshot(path, limit) != snapshot:
                raise Refused('RESTART_APPROVAL_DRIFT')
        if hasattr(args,'incident_recheck'):
            args.incident_recheck()
        if hasattr(args, 'incident_deadline') and dt.datetime.now(dt.timezone.utc) >= args.incident_deadline:
            raise Refused('RESTART_APPROVAL_EXPIRED')
        args.incident_control.check()

    if "direct" in frozen:
        direct = _qualify_predecessor(frozen["guard"], frozen["safety"]["account_identity"],
                                     frozen["activation"], now)
        if (direct != frozen["direct"]
                or _freeze_direct_sources(direct["qualification"]) != frozen["direct_sources"]):
            raise Refused("RESTART_APPROVAL_DRIFT")
    for path, limit, original in getattr(args, "startup_verified_files", ()):
        if live._read_file(path, limit) != original:
            raise Refused("RESTART_APPROVAL_DRIFT")


def _incident_confirm(args, source, first, raw, safety, record) -> tuple:
    """Keep the account lock; receive 21 then 22 from the independent foreground handoff."""
    import btc5m_live_events as live
    import btc5m_startup_equity as equity
    prep=first['restart_preparation']
    business=prep['business_facts']
    batch=live.strict_json(live._read_file(source/'operator.json',1048576))['batch']
    live.require(equity._sha(batch)==safety['read_approval']['batch_sha256']
                 and equity._sha(batch['contributions'])==business['contributions_sha256']
                 and _canonical(batch['route'])==_canonical(business['coverage']['scope']['deployment']))
    original = ROOT/'data/reports'
    public = live.strict_json(live._read_file(original/batch['sources'][1]['path'],1048576))
    incoming = _atoms(public[RESTART_KEY]['cash_atoms'])
    outgoing = _atoms(first['account']['collateral_atoms'])
    for change in business['changes']:
        if change['direction']=='IN':
            incoming+=_atoms(change['amount'])
        else:
            outgoing+=_atoms(change['amount'])
    if not incoming == outgoing < 2**256:
        raise Refused('RECONCILIATION_FACTS')
    first_sha=hashlib.sha256(raw).hexdigest()
    finished=_parse_time(first['observation']['finished_at'])
    confirmation=source/'confirmation.json'
    permission=source/'launch-permission.json'
    approved=[]
    def receive(path, presentation=None):
        if os.path.lexists(path) or os.path.lexists(permission):
            raise Refused('RESTART_APPROVAL_REPLAYED')
        expected, = _incident_delivery(path.name,1,presentation)
        content, info = _incident_snapshot(path,1048576)
        try:
            value = live.strict_json(content)
        except ValueError:
            raise Refused('RESTART_APPROVAL_DRIFT') from None
        if (type(value) is not dict or content != equity.canonical(value)+b'\n'
                or hashlib.sha256(content).hexdigest() != expected):
            raise Refused('RESTART_APPROVAL_DRIFT')
        approved.append((path,content,info))
        return value
    confirmed=receive(confirmation,dict(first_read_sha256=first_sha,account=first['account'],
        facts=business,evidence=prep['observation_evidence'],input_sha256=prep['recovery_result']['input_sha256'],
        budget_atoms=safety['read_approval']['budget_atoms'],max_loss_bps=2000))
    def permissions(items):
        try:
            return equity._incident_permissions(safety,prep,items,dt.datetime.now(dt.timezone.utc))
        except (ValueError, KeyError, TypeError):
            raise Refused('RESTART_APPROVAL_DRIFT') from None
    permissions((confirmed,None,first_sha,finished))
    args.recheck_manual()
    if _incident_snapshot(confirmation,1048576) != approved[0][1:]:
        raise Refused('RESTART_APPROVAL_DRIFT')
    permitted=receive(permission)
    deliveries=(confirmed,permitted,first_sha,finished)
    def recheck():
        now=dt.datetime.now(dt.timezone.utc)
        if not 0 <= (now-finished).total_seconds() <= MAX_RECONCILIATION_AGE_SECONDS:
            raise Refused('STALE_RECONCILIATION')
        for path,content,info in approved:
            if _incident_snapshot(path,1048576) != (content,info):
                raise Refused('RESTART_APPROVAL_DRIFT')
        return permissions(deliveries)
    args.incident_control.bind(approved, confirmed, permitted)
    args.incident_recheck=recheck
    args.recheck_manual()
    info=approved[0][2]
    record.update(recheck(),confirmation_file=dict(dev=info[0],ino=info[1]))
    live.require(sum(row['bytes'] for row in batch['sources'])+sum(len(item[1]) for item in approved)
                 +sum((source/name).stat().st_size for name in ('operator.json','old-activation.json'))<=4194304)
    return deliveries


def _prepare_startup_equity(args, directory: Path, environment: dict, data: dict) -> None:
    """Original two slots; only proof-qualified first facts can materialize final."""
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    import btc5m_startup_equity as equity
    import copy
    safety = args.startup_safety
    frozen_identity = copy.deepcopy(args.startup_candidate_identity)
    data["bot"].update(enable_trading=True, mock_trading=False)
    data.pop("controlled_paper", None)
    control.check_startup_intent(data)
    binding = {"run_id":args.run_id, "risk_window_id":args.risk_window_id,
        "authorization_ref":args.authorization_ref, "attempt_id":args.run_id,
        "candidate_identity":{"binary_sha256":args.startup_candidate_identity["binary_sha256"]}}
    intent_bytes = equity.canonical(data) + b"\n"
    request = equity.bind_observation(data, safety, binding, intent_bytes, dt.datetime.now(dt.timezone.utc),
                                     recovery_input=getattr(args, "startup_recovery_input", None))
    first_directory = args.startup_source_root / args.takeover_ref
    first_config, first_path = first_directory / "account-read-config.json", first_directory / "reconciliation-pass-1.json"
    incident = safety['schema_version'] == equity.INCIDENT_SAFETY
    def freeze(path, limit, raw):
        snapshot = _incident_snapshot(path, limit)
        if snapshot[0] != raw:
            raise Refused('RESTART_APPROVAL_DRIFT')
        args.incident_files.append((path, limit, snapshot))
    if incident:
        args.incident_files = []
        args.recheck_manual()
        if {p.name for p in first_directory.iterdir()} != {'old-activation.json','operator.json','attempt-reserved.json'}:
            raise Refused('RESTART_APPROVAL_REPLAYED')
    live._create_file(first_config, intent_bytes)
    if incident:
        freeze(first_config, 131072, intent_bytes)
        args.recheck_manual()
    first_start = dt.datetime.now(dt.timezone.utc)
    first = control.local_signer.reconcile_account(first_config, args.rpc_url, args.declared_order,
        first_path, environment=environment, observation_intent=request)
    first_value = _restart_fresh(first, first_path, first_config, args.declared_order, first_start, request)
    first_bytes = live._read_file(first_path, 1048576)
    if incident:
        if _canonical(live.strict_json(first_bytes)) != _canonical(first_value):
            raise Refused('RECONCILIATION_DRIFT')
        freeze(first_path, 1048576, first_bytes)
    if hasattr(args, "recheck_manual"):
        args.recheck_manual()
    elif equity.canonical(_read_startup_safety(args.startup_source_root, args, args.startup_old_guard,
            args.startup_old_bytes, safety["account_identity"], dt.datetime.now(dt.timezone.utc))) != equity.canonical(safety):
        raise Refused("RESTART_APPROVAL_DRIFT")
    if live._read_file(first_path, 1048576) != first_bytes:
        raise Refused("RESTART_APPROVAL_DRIFT")
    if frozen_identity != args.startup_candidate_identity:
        raise Refused("RESTART_APPROVAL_DRIFT")
    prepared = first_value["restart_preparation"]
    record = {"reserved_utc":dt.datetime.now(dt.timezone.utc).isoformat(),"run_id":args.run_id,
        "maximum_controller_invocations":1,"automatic_retry":False,
        "restart_preparation":{"intent_sha256":prepared["intent_sha256"],"context_sha256":prepared["context_sha256"],
            "safety_facts_sha256":prepared["safety_facts_sha256"],"source_evidence_sha256":safety["source_evidence_sha256"],
            "first_read_sha256":hashlib.sha256(first_bytes).hexdigest(),
            **({"current_takeover_facts_sha256":prepared["current_takeover_facts_sha256"]} if "current_takeover_facts_sha256" in prepared else
               {"settlement_set_sha256":prepared["settlement_set_sha256"],"settlement_facts_sha256":prepared["settlement_facts_sha256"]}),
            "candidate_identity":binding["candidate_identity"],"old_guard_sha256":hashlib.sha256(_canonical(args.startup_old_guard)).hexdigest(),
            "old_activation_sha256":safety["old_activation_sha256"]}}
    if hasattr(args, "predecessor_qualification"):
        record["predecessor_qualification"] = args.predecessor_qualification
    recovery_input = getattr(args, "startup_recovery_input", None)
    if recovery_input is not None:
        record["restart_preparation"].update(schema_version=prepared["schema_version"],
            recovery_input_sha256=prepared["recovery_result"]["input_sha256"],
            recovery_facts_sha256=prepared["recovery_result"]["business_facts_sha256"],
            recovery_result_sha256=prepared["recovery_result_sha256"])
    cash = _atoms(first_value['account']['collateral_atoms'])
    deliveries=None
    if incident:
        if cash < equity.parse_intent(data)['budget']:
            raise Refused('CASH_BUDGET_MISMATCH')
        deliveries=_incident_confirm(args,first_directory,first_value,first_bytes,safety,record['restart_preparation'])
        # FINAL timestamps are milliseconds; never round a later permission into this slot.
        record['reserved_utc']=dt.datetime.now(dt.timezone.utc).isoformat(timespec='milliseconds')
        if _parse_time(record['reserved_utc']) < _parse_time(deliveries[1]['not_before']):
            raise Refused('RESTART_APPROVAL_DRIFT')
    reserved = equity.canonical(record) + b"\n"
    if len(reserved)>65536:
        raise Refused('RESTART_APPROVAL_DRIFT')
    frozen = dt.datetime.now(dt.timezone.utc)
    final = equity.materialize_final(data, safety, binding, cash,
        prepared, hashlib.sha256(reserved).hexdigest(), frozen, recovery_input=recovery_input, deliveries=deliveries)
    import btc5m_pre_send_exit_recovery as reusable
    approval = final[RESTART_KEY]
    if incident:
        args.incident_deadline = _parse_time(approval['deadline_at'])
    try:
        _, final_root, _ = reusable.live_paths(ROOT, _parse_time(approval["started_at"]),
            args.run_id, Path(args.evidence_root) if args.evidence_root else None)
    except reusable.Rejected:
        raise Refused("LIVE_CONTEXT_PATH") from None
    directory = final_root / "launch-attempts" / args.run_id
    config, second_path = directory / "public-config.json", directory / "reconciliation-pass-2.json"
    controller_args = control.build_parser().parse_args(controller_arguments(
        args, config, approval, safety["account_identity"]))
    control.live_child_arguments(controller_args, final_root, approval["started_at"], approval["deadline_at"])
    if any(path.is_symlink() for path in (directory, *directory.parents)):
        raise Refused("LIVE_CONTEXT_PATH")
    if live._read_file(first_path, 1048576) != first_bytes:
        raise Refused("RESTART_APPROVAL_DRIFT")
    if deliveries is not None:
        args.recheck_manual()
    descriptor = guard._directory(directory.parent)
    os.close(descriptor)
    if deliveries is not None:
        args.recheck_manual()
    directory.mkdir(mode=0o700, exist_ok=False)
    if incident:
        args.incident_attempt = directory
    args.final_evidence_root = final_root
    for name, content in (("attempt-reserved.json", reserved), ("account-read-config.json", intent_bytes),
                          ("reconciliation-pass-1.json", first_bytes)):
        if deliveries is not None:
            args.recheck_manual()
        live._create_file(directory / name, content)
        if incident:
            freeze(directory / name, len(content), content)
    final_bytes = equity.canonical(final) + b"\n"
    if deliveries is not None:
        args.incident_digest=_candidate_digest(frozen_identity,public_config_identity(final,equity.validate_final(final)))
        args.recheck_manual()
    live._create_file(config, final_bytes)
    if incident:
        freeze(config, 131072, final_bytes)
    if live._read_file(config, 131072) != final_bytes or live._read_file(directory / "attempt-reserved.json", 65536) != reserved:
        raise Refused("RESTART_APPROVAL_DRIFT")
    if deliveries is not None:
        args.recheck_manual()
    second_start = dt.datetime.now(dt.timezone.utc)
    second = control.local_signer.reconcile_account(config, args.rpc_url, args.declared_order, second_path, environment=environment)
    if deliveries is not None:
        args.recheck_manual()
    second_value = _restart_fresh(second, second_path, config, args.declared_order,
        max(second_start, _parse_time(first_value["observation"]["finished_at"]), _parse_time(final[RESTART_KEY]["started_at"])))
    facts = equity.verify_preparation(second_value["restart_preparation"], "FINAL", approval=final[RESTART_KEY])
    facts_key = _bind_zero(second_value, facts)
    if (_account_facts(first_value["account"]) != _account_facts(second_value["account"])
            or first_value["restart_preparation"][facts_key] != second_value["restart_preparation"][facts_key]):
        raise Refused("RECONCILIATION_DRIFT")
    if recovery_input is not None:
        second_bytes = live._read_file(second_path, 1048576)
        if live.strict_json(second_bytes) != second_value:
            raise Refused("RECONCILIATION_DRIFT")
        if incident:
            if _canonical(live.strict_json(second_bytes)) != _canonical(second_value):
                raise Refused('RECONCILIATION_DRIFT')
            freeze(second_path, 1048576, second_bytes)
        args.startup_verified_files = ((first_config, 131072, intent_bytes), (first_path, 1048576, first_bytes),
            (directory / "account-read-config.json", 131072, intent_bytes),
            (directory / "reconciliation-pass-1.json", 1048576, first_bytes), (second_path, 1048576, second_bytes),
            (directory / "attempt-reserved.json", 65536, reserved), (config, 131072, final_bytes))
    elif safety["schema_version"] == "btc5m-restart-safety-facts/3":
        args.startup_verified_files = ((first_path, 1048576, first_bytes),)
    # Revalidate the same frozen local evidence after the second cold read,
    # before preflight can lead to activation/CAS/controller handoff.
    if hasattr(args, "recheck_manual"):
        args.recheck_manual()
    elif (equity.canonical(_read_startup_safety(args.startup_source_root, args, args.startup_old_guard,
            args.startup_old_bytes, safety["account_identity"], dt.datetime.now(dt.timezone.utc))) != equity.canonical(safety)
            or args.startup_candidate_identity != frozen_identity):
        raise Refused("RESTART_APPROVAL_DRIFT")
    record_path = directory / "reconciliation.json"
    reconciliation_bytes = _canonical({**second_value,"finished_at":second_value["observation"]["finished_at"]}) + b"\n"
    live._create_file(record_path, reconciliation_bytes)
    if incident:
        freeze(record_path, 1048576, reconciliation_bytes)
    if recovery_input is not None:
        args.startup_verified_files += ((record_path, 1048576, reconciliation_bytes),)
    args.config, args.reconciliation = str(config), str(record_path)
    preflight(config, record_path, now=dt.datetime.now(dt.timezone.utc), declared_orders=args.declared_order)


def prepare_account(args: argparse.Namespace, directory: Path, environment: dict,
                   stopped: dict[str, Any] | None = None) -> None:
    """Two fixed native reads, exact C0 and one declaration list; no order calls."""
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    import btc5m_payout_recovery as payout_recovery
    data = control.read_public_config(Path(args.config))
    import btc5m_startup_equity as equity
    if equity.classify_public_run(data) == "INTENT":
        return _prepare_startup_equity(args, directory, environment, data)
    restart = _restart_approval(data, dt.datetime.now(dt.timezone.utc))
    if (getattr(args, "old_run", None) == RESTART_OLD_RUN
            or (stopped is not None and stopped["kind"] == "MANUAL_RESTART")) and restart is None:
        raise Refused("RESTART_APPROVAL_REQUIRED")
    original_settings = data.get("controlled_run")
    data["bot"].update(enable_trading=True, mock_trading=False)
    data.pop("controlled_paper", None)
    settings = data.pop("controlled_run", {})
    if settings and settings.get("operations_mode") != args.operations_mode:
        raise Refused("LIVE_CONTEXT")
    control.check_fixed_values(data, control.MODE_SIGNED_FUTURE_LIVE)
    descriptor = guard._directory(directory.parent)
    os.close(descriptor)
    directory.mkdir(mode=0o700, exist_ok=False)
    # A qualified stopped window anchors both reads before touching account authority.
    # Unfilled orders retain old C0; a filled zero-payout candidate deducts only
    # its audited cost. Healthy/pending-payout preparation retains its old path.
    # A fresh balance never supplies the anchor for either restricted recovery.
    presend = stopped if stopped is not None and stopped["kind"] == "PRE_SEND_EXIT" else None
    anchored = presend
    if stopped is not None and payout_recovery.is_partial_release(stopped.get("recovery")):
        anchored = stopped
    anchor = None
    if stopped is not None and stopped["kind"] in {"UNFILLED_ORDER", "FILLED_INVENTORY",
            "UNSENT_EDGE", "PAYOUT_AUDIT", "ACCOUNT_READ", "EXECUTION_AUDIT", "PRE_SEND_EXIT"}:
        anchor = stopped["budget_atoms"]
    if anchor is not None:
        data["controlled_run"] = {"budget_usdt": _atoms_text(anchor),
                                  "duration_seconds": settings.get("duration_seconds", 86400),
                                  "operations_mode": args.operations_mode}
        control.check_fixed_values(data, control.MODE_SIGNED_FUTURE_LIVE)
        if (stopped["kind"] in {"FILLED_INVENTORY", "PAYOUT_AUDIT", "ACCOUNT_READ", "EXECUTION_AUDIT"}
                and int(stopped["recovery"]["net_loss_atoms"]) >= control.parameters(data)["loss"]):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
    if restart is not None:
        data["controlled_run"] = original_settings
        _restart_approval(data, dt.datetime.now(dt.timezone.utc))
    first_config = directory / "account-read-config.json"
    live._create_file(first_config, live.canonical(data) + b"\n")
    first_path = directory / "reconciliation-pass-1.json"
    first_started = dt.datetime.now(dt.timezone.utc) if anchored or restart else None
    fresh_digests: list[str] = []
    first = control.local_signer.reconcile_account(
        first_config, args.rpc_url, args.declared_order, first_path, environment=environment)
    first_value = first["projection"]
    if restart is not None:
        first_value = _restart_fresh(first, first_path, first_config, args.declared_order, first_started)
        budget = settings["budget_usdt"]
    elif anchored is not None and first_started is not None:
        first_digest, first_value = _pre_send_fresh(first, first_path, args.declared_order,
                                                    anchored, first_started)
        fresh_digests.append(first_digest)
        budget = _atoms_text(anchored["budget_atoms"])
    elif anchor is not None:
        # An anchored first read is a complete reconciliation like the second:
        # a partial read may not open a new window.
        if first["exit_code"] != 0:
            raise Refused("RECONCILIATION_NOT_COMPLETE")
        cash, claims = _cash_snapshot(first_value, args.declared_order, require_complete=True)
        if cash - claims != anchor:
            raise Refused("CASH_BUDGET_MISMATCH")
        budget = _atoms_text(anchor)
        if (stopped["kind"] == "FILLED_INVENTORY"
                and not _fresh_zero_closes_inventory(stopped["recovery"], first_value)):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        if (stopped["kind"] == "UNSENT_EDGE"
                and not _history_preserved(stopped["recovery"], first_value)):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        if (stopped["kind"] in {"PAYOUT_AUDIT", "ACCOUNT_READ", "EXECUTION_AUDIT"}
                and not payout_recovery.fresh_history_matches(stopped["recovery"], first_value)):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
    else:
        if first["exit_code"] not in (0, 4):
            raise Refused("RECONCILIATION_NOT_COMPLETE")
        cash, claims = _cash_snapshot(first_value, args.declared_order, require_complete=False)
        budget = _atoms_text(cash - claims)
    data["controlled_run"] = {"budget_usdt": budget,
        "duration_seconds": settings.get("duration_seconds", 86400),
        "operations_mode": args.operations_mode}
    config = directory / "public-config.json"
    live._create_file(config, live.canonical(data) + b"\n")
    second_path = directory / "reconciliation-pass-2.json"
    second_started = dt.datetime.now(dt.timezone.utc) if anchored or restart else None
    second = control.local_signer.reconcile_account(
        config, args.rpc_url, args.declared_order, second_path, environment=environment)
    value = second["projection"]
    if restart is not None:
        value = _restart_fresh(second, second_path, config, args.declared_order,
                               max(second_started, _parse_time(first_value["observation"]["finished_at"])))
        if first_path.read_bytes() == second_path.read_bytes():
            raise Refused("STALE_RECONCILIATION")
    elif anchored is not None and second_started is not None:
        second_digest, value = _pre_send_fresh(second, second_path, args.declared_order, anchored,
            max(second_started, _parse_time(first_value["observation"]["finished_at"])))
        if second_digest in fresh_digests:
            raise Refused("STALE_RECONCILIATION")
        fresh_digests.append(second_digest)
    else:
        if second["exit_code"] != 0:
            raise Refused("RECONCILIATION_NOT_COMPLETE")
        _cash_snapshot(value, args.declared_order, require_complete=True)
    # Explanation can change from false to true when C0 is supplied, but the
    # account facts themselves must not change between the two reads.
    if _account_facts(first_value["account"]) != _account_facts(value["account"]):
        raise Refused("RECONCILIATION_DRIFT")
    if presend is not None:
        if len(fresh_digests) != 2:
            raise Refused("RECONCILIATION_NOT_COMPLETE")
        proof = {key: item for key, item in presend["recovery"].items() if key != "history"}
        proof["fresh_read_sha256"] = fresh_digests
        live._create_file(directory / "pre-send-exit-recovery.json", live.canonical(proof) + b"\n")
    if stopped is not None and stopped["kind"] == "UNFILLED_ORDER":
        # The stopped window's order may only be closed by this fresh read.
        if not _fresh_read_closes_window(stopped, value):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
    if stopped is not None and stopped["kind"] == "FILLED_INVENTORY":
        if not _fresh_zero_closes_inventory(stopped["recovery"], value):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        proof = {key: entry for key, entry in stopped["recovery"].items()
                 if key not in {"old_claimed_win", "old_settled_zero"}}
        proof["fresh_read_sha256"] = [hashlib.sha256(
            (directory / f"reconciliation-pass-{index}.json").read_bytes()).hexdigest() for index in (1, 2)]
        live._create_file(directory / "settled-loss-recovery.json", live.canonical(proof) + b"\n")
    if stopped is not None and stopped["kind"] == "UNSENT_EDGE":
        # The proven-unsent window keeps its old C0 and its full history: the
        # fresh read must carry both old claim and settled-zero records, and
        # the window's own signed hash must not appear in venue history.
        if not _history_preserved(stopped["recovery"], value):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        proof = {key: entry for key, entry in stopped["recovery"].items()
                 if key not in {"old_claimed_win", "old_settled_zero"}}
        proof["fresh_read_sha256"] = [hashlib.sha256(
            (directory / f"reconciliation-pass-{index}.json").read_bytes()).hexdigest() for index in (1, 2)]
        live._create_file(directory / "unsent-edge-recovery.json", live.canonical(proof) + b"\n")
    if stopped is not None and stopped["kind"] in {"PAYOUT_AUDIT", "ACCOUNT_READ", "EXECUTION_AUDIT"}:
        if not payout_recovery.fresh_history_matches(stopped["recovery"], value):
            raise Refused("HISTORY_REQUIRES_TAKEOVER")
        proof = dict(stopped["recovery"])
        proof["fresh_read_sha256"] = [hashlib.sha256(live._read_file(
            directory / f"reconciliation-pass-{index}.json", 1024 * 1024)).hexdigest() for index in (1, 2)]
        proof_name = {"PAYOUT_AUDIT": "payout-audit-recovery.json",
                      "ACCOUNT_READ": "account-read-recovery.json",
                      "EXECUTION_AUDIT": "execution-audit-recovery.json"}[stopped["kind"]]
        live._create_file(directory / proof_name, live.canonical(proof) + b"\n")
    value = {**value, "finished_at": value["observation"]["finished_at"]}
    record = directory / "reconciliation.json"
    live._create_file(record, live.canonical(value) + b"\n")
    args.config, args.reconciliation = str(config), str(record)
    preflight(config, record, now=dt.datetime.now(dt.timezone.utc), declared_orders=args.declared_order)


def _main(args: argparse.Namespace) -> dict[str, Any]:
    """Compose the real services once; release no lock until handoff is ready."""
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    import btc5m_live_guard as guard

    source_data = control.read_public_config(Path(args.config))
    import btc5m_startup_equity as equity
    source_phase = equity.classify_public_run(source_data)
    public_mode = source_data.get("controlled_run", {}).get("operations_mode")
    if args.operations_mode is None:
        args.operations_mode = public_mode or "unattended"
    if source_phase != "LEGACY" and args.operations_mode != public_mode:
        raise Refused("LIVE_CONTEXT")
    if source_phase == "FINAL" and args.auto_prepare:
        raise Refused("RESTART_APPROVAL_REPLAYED")
    if (args.old_run == RESTART_OLD_RUN or RESTART_KEY in source_data) and not args.auto_prepare:
        raise Refused("RESTART_TWO_NATIVE_READS_REQUIRED")
    if args.auto_prepare:
        import uuid
        args.run_id = args.run_id or "btc5m-live-" + uuid.uuid4().hex[:16]
        args.risk_window_id = args.risk_window_id or args.run_id
        args.takeover_ref = args.takeover_ref or args.authorization_ref
        if args.reconciliation is not None:
            raise Refused("CONFLICTING_PREPARATION")
    for value in (args.run_id, args.authorization_ref, args.risk_window_id, args.takeover_ref):
        if not isinstance(value, str) or control.RUN_ID_PATTERN.fullmatch(value) is None:
            raise Refused("BAD_ARGUMENTS")
    if args.collection != "07_trading_btc5m_live_guard":
        raise Refused("STORAGE_BINDING")
    for value in args.declared_order or ():
        if ORDER_HASH.fullmatch(value) is None:
            raise Refused("BAD_ARGUMENTS")
    if not args.auto_prepare:
        if args.reconciliation is None:
            raise Refused("RECONCILIATION_REQUIRED")
        checked = preflight(Path(args.config), Path(args.reconciliation),
                            now=dt.datetime.now(dt.timezone.utc), declared_orders=args.declared_order)
        args.params = checked["params"]
    else:
        template = control.read_public_config(Path(args.config))
        template["bot"].update(enable_trading=True, mock_trading=False)
        template.pop("controlled_paper", None)
        if source_phase == "INTENT":
            control.check_startup_intent(template)
        else:
            control.check_fixed_values(template, control.MODE_SIGNED_FUTURE_LIVE)
    import btc5m_pre_send_exit_recovery as reusable
    if args.evidence_root is not None and not Path(args.evidence_root).is_absolute():
        raise Refused("LIVE_CONTEXT_PATH")
    input_root = (Path(args.evidence_root) if args.evidence_root else
                  reusable.live_paths(ROOT, dt.datetime.now(dt.timezone.utc), args.run_id, None)[1])
    try:
        reusable.live_paths(ROOT, None, args.run_id, input_root)
        if any(path.is_symlink() for path in (input_root, *input_root.parents)):
            raise reusable.Rejected("LIVE_CONTEXT_PATH")
    except reusable.Rejected:
        raise Refused("LIVE_CONTEXT_PATH") from None
    root = input_root
    directory = root / "launch-attempts" / args.run_id
    if (directory.exists() or directory.is_symlink() or (root / args.run_id).exists()
            or (root / args.run_id).is_symlink()
            or any((ROOT / "data/reports").glob(f"*/evidence/{args.run_id}"))
            or any((ROOT / "data/reports").glob(f"*/evidence/launch-attempts/{args.run_id}"))):
        raise Refused("DUPLICATE_RUN")
    control.local_signer._check_environment(os.environ)
    control.public_identity({}, live=True)  # Fail before account credentials on a bad deployment.
    account = account_identity()
    if not args.auto_prepare:
        projection = live.strict_json(live._read_file(Path(args.reconciliation), 1024 * 1024))
        if not _reconciled_identity_matches(projection.get("account_identity")):
            raise Refused("RECONCILIATION_ACCOUNT")
    now = dt.datetime.now(dt.timezone.utc)
    client = None
    lock = guard.AccountLock(account, control.MODE_SIGNED_FUTURE_LIVE).acquire()
    previous_uri = os.environ.get(guard.CREDENTIAL_ENV)
    session = None
    try:
        client, uri, database, _, pymongo, WriteConcern = _barrier_collection()
        collection = database[args.collection].with_options(
            write_concern=WriteConcern(w="majority", j=True))
        scope = guard.scope_id(account)
        with pymongo.timeout(20):
            existing = collection.find_one({"_id": scope})
        if existing is None:
            raise Refused("UNEXPECTED_BARRIER")
        _check_old_guard(existing, account, now)
        if (args.run_id == existing.get("run_id")
                or args.authorization_ref == existing.get("authorization_ref")
                or args.risk_window_id == existing.get("risk_window_id")):
            raise Refused("DUPLICATE_WINDOW")
        if args.auto_prepare:
            for field, key in (("old_run", "run_id"), ("old_risk_window", "risk_window_id"),
                               ("old_authorization_ref", "authorization_ref"),
                               ("old_digest", "candidate_digest")):
                supplied = getattr(args, field)
                if supplied is not None and supplied != existing.get(key):
                    raise Refused("UNEXPECTED_BARRIER")
                setattr(args, field, existing[key])
        expected = {"run_id": args.old_run, "risk_window_id": args.old_risk_window,
                    "authorization_ref": args.old_authorization_ref,
                    "candidate_digest": args.old_digest}
        if any(existing.get(key) != value for key, value in expected.items()):
            raise Refused("UNEXPECTED_BARRIER")
        old_bytes = _old_activation(guard.ACTIVATION_PATH, existing, account)
        binding = live.strict_json(old_bytes)["storage_binding"]
        guard._uri_matches(uri, binding)
        if args.deployment_id is not None and args.deployment_id != binding["deployment_id"]:
            raise Refused("STORAGE_BINDING")
        stopped, frozen_manual = None, None
        if args.auto_prepare:
            if source_phase == "INTENT":
                args.deployment_id = args.deployment_id or binding["deployment_id"]
                args.startup_safety = _read_startup_safety(root, args, existing, old_bytes, account, now)
                import btc5m_startup_equity as equity
                incident = args.startup_safety['schema_version'] == equity.INCIDENT_SAFETY
                if existing['run_id']==equity.INCIDENT_RUN and not incident:
                    raise Refused('RESTART_APPROVAL_REQUIRED')
                direct, pins, terminal = {}, (), None
                if incident:
                    source = root / args.takeover_ref
                    session = args.incident_control = _IncidentControl(lock, source)
                    session.start()
                    if {p.name for p in source.iterdir()} != {'old-activation.json','operator.json','attempt-reserved.json'}:
                        raise Refused('RESTART_APPROVAL_REPLAYED')
                    _incident_unused(source, args.startup_safety)
                    terminal = _incident_terminal()
                    pins = _incident_delivery('READ: container operator batch', 3)
                    now = dt.datetime.now(dt.timezone.utc)
                else:
                    direct = _qualify_predecessor(existing, account, old_bytes, now)
                predecessor = {"old_" + key: existing[key] for key in
                    ("run_id", "risk_window_id", "authorization_ref", "candidate_digest")}
                predecessor["old_activation_sha256"] = hashlib.sha256(old_bytes).hexdigest()
                if (not incident and direct["qualification"]["predecessor"] != predecessor
                        or any(args.startup_safety[key] != value for key, value in predecessor.items())):
                    raise Refused("HISTORY_IDENTITY")
                if not incident and (direct["orders"] != args.startup_safety["declared_orders"]
                        or args.declared_order is not None and args.declared_order != direct["orders"]):
                    raise Refused("DECLARED_ORDERS_MISMATCH")
                if not incident:
                    args.predecessor_qualification = direct["qualification"]
                if incident or args.startup_safety["schema_version"] == "btc5m-restart-safety-facts/3":
                    import copy
                    frozen_manual = copy.deepcopy({"safety":args.startup_safety, "guard":existing,
                        "activation":old_bytes, "candidate":args.startup_candidate_identity})
                    if not incident:
                        frozen_manual["direct"] = copy.deepcopy(direct)
                        frozen_manual["direct_sources"] = _freeze_direct_sources(direct["qualification"])
                    frozen_manual["recovery_request"] = {"binding":{"run_id":args.run_id,
                        "risk_window_id":args.risk_window_id, "authorization_ref":args.authorization_ref,
                        "attempt_id":args.run_id, "candidate_identity":{"binary_sha256":args.startup_candidate_identity["binary_sha256"]}},
                        "candidate_identity":copy.deepcopy(args.startup_candidate_identity),
                        "source_root":args.startup_source_root / args.takeover_ref}
                    if incident:
                        frozen_manual['terminal'] = terminal
                        frozen_manual['read_pins'] = pins
                        frozen_manual['intent_path'] = Path(args.config)
                        frozen_manual['protection'] = _incident_read_gate(args, frozen_manual, now)
                    else:
                        frozen_manual["protection"] = _read_predecessor_protection(existing, old_bytes,
                            frozen_manual["safety"], now, recovery=frozen_manual["recovery_request"])
                    args.startup_recovery_input = copy.deepcopy(frozen_manual["protection"][1])
                    args.recheck_manual = lambda frozen=frozen_manual: _recheck_manual_inputs(args, frozen,
                        lambda: read_barrier(account["trading_address"]), existing, old_bytes)
                stopped = {"kind":"MANUAL_RESTART", "orders":args.startup_safety["declared_orders"]}
            restart = _restart_approval(source_data, now)
            if source_phase == "INTENT":
                pass  # The fixed operator material above, not the old U recovery classifier.
            elif existing["run_id"] == RESTART_OLD_RUN or restart is not None:
                if restart is None:
                    raise Refused("RESTART_APPROVAL_REQUIRED")
                args.deployment_id = args.deployment_id or binding["deployment_id"]
                if args.declared_order is None:
                    args.declared_order = list(restart["declared_orders"])
                _restart_binding(restart, args, account, control.public_identity({}, live=True))
                if hashlib.sha256(old_bytes).hexdigest() != restart["old_activation_sha256"]:
                    raise Refused("RESTART_APPROVAL_DRIFT")
                # This one manually checked takeover is not an old automated
                # recovery qualification. Native readers still prove all old
                # orders final, settled and paid before any activation or CAS.
                stopped = {"kind": "MANUAL_RESTART", "orders": list(restart["declared_orders"]),
                           "budget_atoms": RESTART_BUDGET}
            elif existing["run_id"] == "btc5m-live-4d0577d73dee4106":
                stopped = _stopped_window(existing, account, old_bytes=old_bytes, now=now)
            else:
                stopped = _stopped_window(existing, account)
            orders = stopped["orders"]
            if args.declared_order is not None and args.declared_order != orders:
                raise Refused("DECLARED_ORDERS_MISMATCH")
            args.declared_order = orders
            binding = live.strict_json(old_bytes)["storage_binding"]
            args.deployment_id = args.deployment_id or binding["deployment_id"]
        environment = {key: os.environ[key] for key in (*control.local_signer.INHERIT_ENV,
                       "DBUS_SESSION_BUS_ADDRESS", "XDG_RUNTIME_DIR") if key in os.environ}
        api_source = ({control.API_SOURCE_ENV: os.environ[control.API_SOURCE_ENV]}
                      if control.API_SOURCE_ENV in os.environ else {})
        environment.update(PATH="/usr/bin:/bin",
                           YQUANT_PREDICT_FUN_TOKEN=control.check_environment(api_source))
        os.environ[guard.CREDENTIAL_ENV] = uri

        def evidence(name: str, value: Any) -> None:
            if name=='launch-dispatch.json' and hasattr(args,'incident_digest'):
                recheck_written(None)
            if not directory.exists():
                descriptor = guard._directory(directory.parent)
                os.close(descriptor)
                directory.mkdir(mode=0o700, exist_ok=False)
            live._create_file(directory / name, live.canonical(value) + b"\n")

        new_activation_bytes = old_bytes
        def activate(value: dict) -> None:
            nonlocal new_activation_bytes
            guard._uri_matches(uri, value["storage_binding"])
            if hasattr(args, "recheck_manual"):
                args.recheck_manual()
            if live._read_file(guard.ACTIVATION_PATH, live.MAX_LINE_BYTES) != old_bytes:
                raise Refused("ACTIVATION_DRIFT")
            if hasattr(args,'incident_digest') and value['candidate_digest'] != args.incident_digest:
                raise Refused('RESTART_APPROVAL_DRIFT')
            live._create_file(directory / "superseded-activation.json", old_bytes)
            pending = directory / "next-activation.json"
            raw = live.canonical(value) + b"\n"
            if hasattr(args,'incident_digest'):
                if value['candidate_digest']!=args.incident_digest:
                    raise Refused('RESTART_APPROVAL_DRIFT')
                args.recheck_manual()
            live._create_file(pending, raw)
            if live._read_file(pending, live.MAX_LINE_BYTES) != raw:
                raise Refused("ACTIVATION_WRITE")
            # The old bytes are durable before atomic publication; no unlink gap.
            if hasattr(args,'incident_digest'):
                args.recheck_manual()
                if live._read_file(pending,live.MAX_LINE_BYTES)!=raw:
                    raise Refused('ACTIVATION_WRITE')
                args.incident_control.check()
            os.replace(pending, guard.ACTIVATION_PATH)
            live._sync_directory(guard.ACTIVATION_PATH.parent)
            live._sync_directory(directory)
            if live._read_file(guard.ACTIVATION_PATH, live.MAX_LINE_BYTES) != raw:
                raise Refused("ACTIVATION_WRITE")
            new_activation_bytes = raw
            if hasattr(args,'incident_digest'):
                recheck_written(existing)

        def recheck_written(expected_guard: dict | None, store_files=None) -> None:
            if frozen_manual is not None:
                if store_files is not None:
                    if 'own_context' in frozen_manual or expected_guard is None:
                        raise Refused('RESTART_APPROVAL_REPLAYED')
                    for name, value in store_files.items():
                        path = root / args.run_id / name
                        snapshot = _incident_snapshot(path, 131072)
                        if snapshot[0] != live.canonical(value) + b'\n':
                            raise Refused('RESTART_APPROVAL_DRIFT')
                        args.incident_files.append((path, 131072, snapshot))
                        if name == 'live-context.json':
                            frozen_manual['own_context'] = (path, snapshot)
                with pymongo.timeout(20):
                    _recheck_manual_inputs(args, frozen_manual, lambda: collection.find_one({"_id":scope}),
                        expected_guard, new_activation_bytes)

        def rotate(record: dict) -> None:
            recheck_written(existing)
            evidence("barrier-before-rotation.json", record)
            if hasattr(args,'incident_digest'):
                recheck_written(existing)
                if record!=existing:
                    raise Refused('BARRIER_DRIFT')
            with pymongo.timeout(20):
                if session is not None:
                    session.check()
                deleted = collection.delete_one(record)
                if session is not None:
                    # A stop during CAS still requires a readback; never retry the write.
                    observed = collection.find_one({"_id": scope})
                    count = getattr(deleted, 'deleted_count', None)
                    if type(count) is not int or count != 1 or observed is not None:
                        raise Refused('BARRIER_ROTATION')
                    session.check()
                elif deleted.deleted_count != 1 or collection.find_one({"_id": scope}) is not None:
                    raise Refused("BARRIER_ROTATION")
            if hasattr(args,'incident_digest'):
                recheck_written(None)
            evidence("barrier-rotation.json", {"previous_run_id": record["run_id"],
                     "new_run_id": args.run_id, "deleted_count": 1, "readback_absent": True})

        def dispatch(command: list[str], *, environment: dict) -> dict:
            recheck_written(None)
            if hasattr(args,'incident_digest'):
                session.recheck = recheck_written
                handoff = control._incident_handoff.set((lock,args.incident_digest,session))
                try:
                    return control.run(command, environment=environment, evidence_root=root)
                finally:
                    control._incident_handoff.reset(handoff)
            # The controller owns the same cooperative account lock thereafter.
            # During this handoff, no other launcher can rotate an absent barrier.
            lock.close()
            return control.run(command, environment=environment, evidence_root=root)

        def read_barrier(_address: str) -> dict:
            with pymongo.timeout(20):
                observed = collection.find_one({"_id": scope})
            if observed != existing:
                raise Refused("BARRIER_DRIFT")
            return observed

        def bind_final_root(final_root: Path) -> None:
            nonlocal root, directory
            root = final_root
            directory = root / "launch-attempts" / args.run_id

        if args.auto_prepare:
            prepare_account(args, directory, environment, stopped)
            bind_final_root(getattr(args, "final_evidence_root", root))
        return launch(args, fetch_account=lambda: account,
                      read_barrier=read_barrier,
                      rotate_barrier=rotate, write_activation=activate, write_evidence=evidence,
                      controller=dispatch, read_secret=lambda: environment,
                      candidate_identity=lambda: control.public_identity({}, live=True),
                      validate=guard.validate_activation, bind_final_root=bind_final_root)
    finally:
        if session is not None:
            session.finish()
        if session is None or not session.taken:
            lock.close()
        if previous_uri is None:
            os.environ.pop(guard.CREDENTIAL_ENV, None)
        else:
            os.environ[guard.CREDENTIAL_ENV] = previous_uri
        if client is not None:
            client.close()


def main(argv: list[str] | None = None) -> int:
    """Public error boundary; never print raw driver, child or credential errors."""
    import btc5m_control as control
    control._require_signer()
    import btc5m_live_events as live
    import btc5m_live_guard as guard
    try:
        result = _main(build_parser().parse_args(argv))
    except (Refused, control.Refused, guard.GuardRefused) as error:
        result = {"status": "REFUSED_NO_RETRY", "reason": error.reason}
    except control.local_signer.Failure as error:
        result = {"status": "REFUSED_NO_RETRY", "reason": error.result["reason"]}
    except Exception:
        # Driver exceptions can contain URIs or HTTP bodies. They must never
        # escape the public CLI boundary, and failure never triggers a retry.
        result = {"status": "STOPPED_NO_RETRY", "reason": "LAUNCH_PREPARATION_FAILED"}
    print(json.dumps(result, ensure_ascii=False)[:2000])
    return 0 if result.get("facts", {}).get("launcher_exit") == 0 else 1


def _bind_zero(value: dict, facts: dict) -> str:
    import btc5m_startup_equity as equity
    if facts["schema_version"] == "btc5m-startup-settlement-facts/1":
        return "settlement_facts"
    if value['restart_preparation'].get('schema_version')=='btc5m-unknown-recovery-preparation/2':
        account=facts['account_facts']
        projected=value['account']
        for key in ('collateral_atoms','gas_atoms','positions','open_orders','positions_explained'):
            if _canonical(account[key])!=_canonical(projected[key]):
                raise Refused('RECONCILIATION_FACTS')
        fields='token market_id oracle_status trading_status outcome_status payout_millionths'.split()
        for key,source in [('settled_zero','settled_zero'),('claimed_win','retired_history_claims')]:
            if key=='claimed_win':
                fields+=['inventory_atoms','claim_atoms']
            if _canonical(projected[key])!=_canonical([{k:r[k] for k in fields} for r in account[source]]):
                raise Refused('RECONCILIATION_FACTS')
        evidence=value['restart_preparation']['observation_evidence']
        outer=value['observation']
        anchor=evidence['block']
        before,after=outer['block_before'],outer['block_after']
        if not (outer['chain_id']==56 and outer['anchor_semantics']=='NATIVE_FIXED_BLOCK_WITHIN_OBSERVED_RANGE'
                and before['number']<=anchor['number']<=after['number']
                and _parse_time(before['time_utc']).timestamp()<=anchor['timestamp']<=_parse_time(after['time_utc']).timestamp()
                and all(h['number']!=anchor['number'] or (h['hash']==anchor['hash'] and
                    _parse_time(h['time_utc']).timestamp()==anchor['timestamp']) for h in (before,after))
                and int(_parse_time(outer['started_at']).timestamp()*1000)<=evidence['interval']['start_ms']
                and evidence['interval']['end_ms']<=int(_parse_time(outer['finished_at']).timestamp()*1000)):
            raise Refused('RECONCILIATION_FACTS')
    reason = equity.zero_projection_error(value["account"], facts["account_facts"]["settled_zero"])
    if reason is not None:
        raise Refused(reason)
    return "current_takeover_facts"


def _verify_observation(value: dict, frame: bytes) -> None:
    import btc5m_startup_equity as equity
    preparation: Any = value.get("restart_preparation")
    facts = equity.verify_preparation(preparation, "OBSERVATION", frame=frame)
    _bind_zero(value, facts)


if __name__ == "__main__":
    raise SystemExit(main())
