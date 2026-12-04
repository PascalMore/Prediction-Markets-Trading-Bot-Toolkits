use super::*;

const R25_INTENT: &str = r#"{
    "controlled_run": {"budget_usdt": "66.872000000000000002",
        "duration_seconds": 21600, "operations_mode": "supervised",
        "loss_policy": "startup_equity_percent_v1", "max_loss_bps": 2000},
    "strategies": {"btc_arb": {"order_usd": 1},
        "limits": {"max_order_usd": 1, "max_market_usd": 1, "max_total_usd": 10}}
}"#;

#[test]
fn r25_raw_integer_tokens_and_phase() {
    assert_eq!(public_run_phase(R25_INTENT).unwrap(), PublicRunPhase::StartupEquityIntent);
    let intent = StartupEquityIntent::from_raw(R25_INTENT).unwrap();
    assert_eq!(intent.budget, U256::from(66_872_000_000_000_000_002u128));
    assert_eq!(intent.bps, 2000);
    assert!(RunParameters::from_raw(R25_INTENT).is_err());
    for token in ["1", "10000"] {
        assert!(StartupEquityIntent::from_raw(&R25_INTENT.replace("\"max_loss_bps\": 2000", &format!("\"max_loss_bps\": {token}"))).is_ok());
    }
    for token in ["0", "10001", "-1", "true", "2000.0", "2e3", "\"2000\"", "null"] {
        assert!(public_run_phase(&R25_INTENT.replace("\"max_loss_bps\": 2000", &format!("\"max_loss_bps\": {token}"))).is_err(), "{token}");
    }
    for token in ["0", "21601", "true", "21600.0", "2.16e4", "\"21600\""] {
        assert!(public_run_phase(&R25_INTENT.replace("21600", token)).is_err(), "{token}");
    }
    for seconds in ["1", "21600"] {
        assert!(StartupEquityIntent::from_raw(&R25_INTENT.replace("21600", seconds)).is_ok());
    }
    let unattended = R25_INTENT.replace("supervised", "unattended");
    for seconds in ["1", "86400"] {
        assert!(StartupEquityIntent::from_raw(&unattended.replace("21600", seconds)).is_ok());
    }
    assert!(StartupEquityIntent::from_raw(&unattended.replace("21600", "86401")).is_err());
    for raw in [
        R25_INTENT.replace(", \"max_loss_bps\": 2000", ""),
        R25_INTENT.replace("\"max_loss_bps\": 2000", "\"max_loss_bps\": 2000, \"max_loss_bps\": 2000"),
        R25_INTENT.replace("\"max_loss_bps\": 2000", "\"max_loss_bps\": 2000, \"unknown\": 1"),
        R25_INTENT.replace("\"max_total_usd\": 10", "\"max_total_usd\": 10, \"max_loss_usd\": 20"),
        R25_INTENT.replace("\"controlled_run\":", "\"manual_restart_1d6a\": null, \"controlled_run\":"),
    ] { assert!(public_run_phase(&raw).is_err(), "{raw}"); }
}

#[test]
fn r25_final_money_mirrors_use_original_tokens() {
    let raw = R25_INTENT.replace("\"max_total_usd\": 10", "\"max_total_usd\": 10, \"max_loss_usd\": 17.528902")
        .replacen('{', r#"{"manual_restart_1d6a": {
            "schema_version":"btc5m-manual-restart/2", "loss_policy":"startup_equity_percent_v1",
            "max_loss_bps":2000, "duration_seconds":21600, "operations_mode":"supervised",
            "cash_atoms":"87644512986227323800", "budget_atoms":"66872000000000000002",
            "remaining_loss_atoms":"17528902000000000000"},"#, 1);
    // This exercises only the money layer; it does not claim a full v2 approval.
    let params = RunParameters::from_raw(&raw).unwrap();
    assert_eq!(params.loss, U256::from(17_528_902_000_000_000_000u128));
    assert_eq!(public_run_phase(&raw).unwrap(), PublicRunPhase::StartupEquityFinal);
    assert!(StartupEquityIntent::from_raw(&raw).is_err());
    for changed in [
        raw.replace("17528902000000000000", "17528901999999999999"),
        raw.replace("17528902000000000000", "17528902000000000001"),
        raw.replace("17.528902", "17.528903"),
        raw.replace("\"max_loss_bps\":2000", "\"max_loss_bps\":2e3"),
        raw.replace("\"schema_version\":", "\"old_risk_atoms\":null,\"schema_version\":"),
        raw.replace("\"loss_policy\": \"startup_equity_percent_v1\", \"max_loss_bps\": 2000", "\"other\": 1"),
    ] { assert!(RunParameters::from_raw(&changed).is_err(), "{changed}"); }
}

#[test]
fn r25_checked_floor_and_final_loss() {
    let cash = U256::from(87_644_512_986_227_323_800u128);
    assert_eq!(startup_equity_loss(cash, 2000).unwrap(),
               U256::from(17_528_902_000_000_000_000u128));
    assert!(startup_equity_loss(U256::from(1), 1).is_err());
    assert!(startup_equity_loss(U256::MAX, 2000).is_err());
    assert!(startup_equity_loss(cash, 0).is_err());
    assert!(startup_equity_loss(cash, 10001).is_err());
    let unit = U256::from(1_000_000_000_000_000_000u128);
    assert_eq!(startup_equity_loss(unit * U256::from(100), 1).unwrap(), unit / U256::from(100));
    assert_eq!(startup_equity_loss(unit * U256::from(100), 10000).unwrap(), unit * U256::from(100));
    assert_eq!(startup_equity_loss(unit * U256::from(200), 2000).unwrap(), unit * U256::from(40));
    assert!(startup_equity_loss(U256::from(10).pow(U256::from(28)), 10000).is_err());
}

#[test]
fn original_tokens_are_exact_and_bad_precision_is_refused() {
    assert_eq!(money_atoms("97.422").unwrap(), U256::from(97_422_000_000_000_000_000u128));
    assert_eq!(money_atoms("1e-6").unwrap(), U256::from(1_000_000_000_000u64));
    for token in ["true", "0", "-1", "NaN", "1e99", "1e-7", "1.0000001", "1000000001"] {
        assert!(money_atoms(token).is_err(), "{token}");
    }
}

#[test]
fn a_budget_string_is_exact_to_the_atom() {
    // The claimed-payout balance the operator gave: eighteen decimals, exact.
    assert_eq!(
        budget_atoms_text("98.148096491228070176").unwrap(),
        U256::from(98_148_096_491_228_070_176u128)
    );
    // The observed collateral of run-013: four decimals, exact.
    assert_eq!(
        budget_atoms_text("96.4245").unwrap(),
        U256::from(96_424_500_000_000_000_000u128)
    );
    // An integer budget is one whole asset.
    assert_eq!(budget_atoms_text("97").unwrap(), U256::from(97u64) * U256::from(1_000_000_000_000_000_000u128));
    // Sub-atom precision, a sign, an exponent or grouping is refused, never
    // truncated or rounded.
    for text in ["98.1480964912280701761", "-1", "1e3", "9,8", "0", "1.", ""] {
        assert!(budget_atoms_text(text).is_err(), "{text}");
    }
}

#[test]
fn a_string_budget_reaches_from_raw_unchanged() {
    let raw = r#"{
        "controlled_run": {"budget_usdt": "98.148096491228070176",
            "duration_seconds": 86400, "operations_mode": "unattended"},
        "strategies": {"btc_arb": {"order_usd": 1},
            "limits": {"max_order_usd": 1, "max_market_usd": 1,
                "max_total_usd": 10, "max_loss_usd": 20}}
    }"#;
    let params = RunParameters::from_raw(raw).unwrap();
    assert_eq!(params.budget, U256::from(98_148_096_491_228_070_176u128));
    assert!(params.ordered());
}
