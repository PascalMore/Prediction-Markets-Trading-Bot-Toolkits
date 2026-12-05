//! Original history/account/reader consumers, plus bounded DTO checks.
use super::*;
use super::history_diagnostics::*;
use crate::service::predict_fun::fills::{self, BoundOrder};
use crate::service::predict_fun::fills::history_diagnostics_tests as raw;
use crate::service::venue::{Closure, ExecutionSnapshot, Field, OrderVenue, Quantity, QuantityClass};
use serde_json::json;

#[path = "../../../bin/btc5m_reconcile.rs"]
mod native_reader;

pub(in crate::service::predict_fun) async fn read_fixture()
    -> (PredictFunTrader, Arc<fills::tests::Scenario>, String, BoundOrder)
{
    super::startup_history_tests::r20_fixture("history_r20").await
}

#[tokio::test]
async fn hc02_check_combinations() {
    let (trader, _, hash, bound) = read_fixture().await;
    let healthy = trader.read_order_execution(&hash, &bound).await.unwrap();
    assert!(CheckTriple::snapshot(&healthy).complete());
    for mask in 0..8 {
        let mut snapshot = healthy.clone();
        snapshot.pages_complete = mask & 1 != 0;
        if mask & 2 == 0 { snapshot.accounting.net_cash = Field::Unknown("FACT_INCOMPLETE".into()); }
        if mask & 4 == 0 { snapshot.closure = Closure::Unproven; }
        let diagnostic = DiagnosticV1::new(&hash, Some(&snapshot), &OrderReadNotes::default());
        if mask == 7 { assert!(diagnostic.is_none()); continue; }
        let value = diagnostic.unwrap().to_public_value(&[hash.clone()]).unwrap();
        let expected = json!({"pages_complete":mask & 1 != 0,"accounting_complete":mask & 2 != 0,"closure_final":mask & 4 != 0});
        assert_eq!(value["gate_checks"], expected);
        assert_eq!(value["observed_checks"], expected);
        let mut reasons = vec![];
        if mask & 1 == 0 { reasons.push("PAGES_NOT_COMPLETE"); }
        if mask & 2 == 0 { reasons.push("ACCOUNTING_NOT_COMPLETE"); }
        if mask & 4 == 0 { reasons.push("CLOSURE_NOT_FINAL"); }
        reasons.sort();
        assert_eq!(value["reasons"], json!(reasons));
    }
    let mut zero = healthy;
    zero.quantity = Quantity::Known { gross_q_atoms: U256::ZERO, class: QuantityClass::Zero };
    zero.accounting = fills::accounting(crate::models::Side::Buy, U256::ZERO, U256::ZERO, Some(U256::ZERO), Some(U256::ZERO));
    assert!(zero.accounting.vwap.value().is_none());
    assert!(zero.accounting_complete(), "original verified-zero VWAP exception");
    assert!(DiagnosticV1::new(&hash, Some(&zero), &OrderReadNotes::default()).is_none());
}

#[tokio::test]
async fn hc02_raw_history_controls() {
    let (good, _, _, _) = super::startup_history_tests::r20_fixture("history_r20").await;
    good.reconcile_account_history().await.unwrap();
    let (bad, _, hash, _) = super::startup_history_tests::r20_fixture("history_r20_open").await;
    let error = bad.reconcile_account_history().await.err().unwrap();
    assert_eq!(error.to_string(), "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED");
    let declared = bad.run_context.read().as_ref().unwrap().reconciled_orders.clone();
    let value = from_error(&error).unwrap().to_public_value(&declared).unwrap();
    assert_eq!(value["order_fingerprint"], fingerprint(&hash).unwrap());
    assert_eq!(value["snapshot_state"], "RETURNED");
    assert_eq!(value["gate_checks"]["closure_final"], false);
    assert_eq!(native_reader::hc_failure(&error, &declared).1, 4);
}

#[tokio::test]
async fn hc04_unavailable_and_global_failure() {
    let (mut trader, base, hashes) = fills::tests::historical_trader("history_settled_zero").await;
    let overlay = raw::install(&mut trader, base, &hashes[1], "unavailable");
    let checkpoint = raw::actions(&overlay);
    let error = trader.account_snapshot().await.unwrap_err();
    assert_eq!(raw::actions(&overlay), checkpoint);
    let venue = error.downcast_ref::<VenueError>().unwrap();
    assert_eq!(venue.code, VenueErrorCode::ReadUnavailable);
    assert_eq!(venue.step, "HISTORY_ORDER");
    assert_eq!(venue.reason, "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502");
    let diagnostic = from_error(&error).unwrap().clone();
    let value = diagnostic.to_public_value(&hashes).unwrap();
    assert_eq!(value["snapshot_state"], "UNAVAILABLE");
    for checks in ["gate_checks", "observed_checks"] {
        assert_eq!(value[checks], json!({"pages_complete":null,"accounting_complete":null,"closure_final":null}));
    }
    assert_eq!(value["reasons"], json!(["VENUE_READ_UNAVAILABLE"]));
    let before = error.to_string();
    let projected = crate::service::predict_fun::request::account_read_error(error, "ACCOUNT");
    assert_eq!(projected.to_string(), before);
    assert_eq!(from_error(&projected), Some(&diagnostic));
    let (global, _, _) = fills::tests::historical_trader("history_undeclared").await;
    let error = global.account_snapshot().await.unwrap_err();
    assert!(from_error(&error).is_none());
    assert_eq!(native_reader::hc_failure(&error, &hashes).0.as_object().unwrap().len(), 3);
}

#[test]
fn hc04_typed_context_projection_preserves_original_error() {
    let hash = format!("0x{}", "a".repeat(64));
    let mut notes = OrderReadNotes::default();
    notes.error(&anyhow::anyhow!("unknown"), false);
    let diagnostic = DiagnosticV1::new(&hash, None, &notes).unwrap();
    let raw = crate::service::predict_fun::ApiError { status: reqwest::StatusCode::BAD_GATEWAY,
        body: raw::SENTINEL.into() };
    let original: anyhow::Error = raw.into();
    let display = original.to_string();
    let attached = attach(original, Some(diagnostic.clone()));
    assert_eq!(attached.to_string(), display);
    assert!(attached.is::<crate::service::predict_fun::ApiError>());
    let safe = crate::service::predict_fun::request::account_read_error(attached, "HISTORY_ORDER");
    assert_eq!(from_error(&safe), Some(&diagnostic));
    let venue = safe.downcast_ref::<VenueError>().unwrap();
    assert_eq!(venue.reason, "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502");
    assert!(!format!("{safe:?}").contains("SENSITIVE_BODY"));
    for cause in safe.chain() { assert!(!cause.to_string().contains("SENSITIVE_BODY")); }
    let unknown = attach(anyhow::anyhow!("opaque"), Some(diagnostic));
    let safe = crate::service::predict_fun::request::account_read_error(unknown, "ACCOUNT");
    assert_eq!(safe.chain().count(), 2);
    assert_eq!(safe.to_string(), "opaque");
    assert!(from_error(&safe).is_some());
}

#[test]
fn hc05_domain_fingerprint_and_ambiguity() {
    let first = format!("0x{}", "a".repeat(64));
    let second = format!("0x{}", "b".repeat(64));
    assert_eq!(fingerprint(&first).unwrap(), "db1f5b9be10038e4b83a0afe69cb6ded90bd6209f7a9fc297b5d8991bc26b9a9");
    assert_eq!(fingerprint(&format!("0x{}", "A".repeat(64))), fingerprint(&first));
    assert_ne!(fingerprint(&first), fingerprint(&second));
    assert!(fingerprint("0XABC").is_none());
    let declared: Vec<_> = (1..=50).map(|index| format!("0x{index:064x}")).collect();
    let diagnostic = DiagnosticV1::new(&declared[37], None, &OrderReadNotes::default()).unwrap();
    assert!(diagnostic.to_public_value(&declared).is_some());
    assert!(diagnostic.to_public_value(&declared[..37]).is_none());
    assert!(uniquely_declared("collision", &[first.clone(), first.clone()], |_| Some("collision".into())));
    assert!(!uniquely_declared("collision", &[first, second], |_| Some("collision".into())));
}

#[tokio::test]
async fn hc05_first_actual_failure_keeps_complete_declaration() {
    let (trader, base, hashes) = fills::tests::historical_trader("history_settled_zero").await;
    for hash in &hashes {
        let mut record = fills::tests::history_record(&base, hash);
        record["order"]["status"] = json!("OPEN");
        fills::tests::record_history(&base, hash, record);
    }
    let declared = trader.run_context.read().as_ref().unwrap().reconciled_orders.clone();
    let checkpoint = base.paths.lock().len();
    let error = trader.account_snapshot().await.unwrap_err();
    let diagnostic = from_error(&error).unwrap().to_public_value(&declared).unwrap();
    let paths = base.paths.lock()[checkpoint..].to_vec();
    let visited: Vec<_> = hashes.iter().filter(|hash| paths.iter().any(|path| path == &format!("/orders/{hash}"))).collect();
    assert_eq!(visited.len(), 1, "fail-fast, no stable HashSet first assumed");
    assert_eq!(diagnostic["order_fingerprint"], fingerprint(visited[0]).unwrap());
    assert_eq!(trader.run_context.read().as_ref().unwrap().reconciled_orders, declared);
}

#[tokio::test]
async fn hc06_original_account_to_reader_safe_output() {
    for fault in ["loop", "unavailable", "serde", "unknown"] {
        let (trader, overlay, hashes) = raw::history_fault(fault).await;
        let checkpoint = raw::actions(&overlay);
        let error = trader.account_snapshot().await.unwrap_err();
        assert_eq!(raw::actions(&overlay), checkpoint);
        let (wire, exit) = native_reader::hc_failure(&error, &hashes);
        assert!(matches!(exit, 3 | 4));
        assert_eq!(wire.get("history_closure_diagnostic").is_some(), fault != "unavailable");
        let text = wire.to_string();
        for marker in ["SENSITIVE_BODY", "https://", "SECRET", "JWT", "signature", "CUSTOM_UPPER_TOKEN"] {
            assert!(!text.contains(marker), "public leak: {fault}");
        }
    }
}

#[tokio::test]
async fn hc01_success_compatibility() {
    for incomplete in [false, true] {
        let (trader, base, hashes) = fills::tests::historical_trader("history_settled_zero").await;
        let checkpoint = (base.base.posts.load(std::sync::atomic::Ordering::SeqCst),
            base.base.signs.load(std::sync::atomic::Ordering::SeqCst));
        let mut snapshot = trader.account_snapshot().await.unwrap();
        assert!(snapshot.complete && snapshot.positions_explained);
        if incomplete { snapshot.positions_explained = false; }
        let path = std::env::temp_dir().join(format!("hc01-{}-{incomplete}.json", std::process::id()));
        let (bytes, status, exit) = native_reader::hc_projection(&snapshot, &hashes, &path);
        assert_eq!(exit, if incomplete {4} else {0});
        assert_eq!(status["complete"], !incomplete);
        let projection: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(projection["reconciliation"]["declared_orders"], json!(hashes));
        assert!(!String::from_utf8(bytes).unwrap().contains("history_closure_diagnostic"));
        assert_eq!(checkpoint, (base.base.posts.load(std::sync::atomic::Ordering::SeqCst),
            base.base.signs.load(std::sync::atomic::Ordering::SeqCst)));
        std::fs::remove_file(path).unwrap();
    }
}

async fn failure_probe(fault: &'static str) -> ! {
    let (trader, overlay, hashes) = raw::history_fault(fault).await;
    let checkpoint = raw::actions(&overlay);
    let error = trader.account_snapshot().await.unwrap_err();
    assert_eq!(raw::actions(&overlay), checkpoint);
    let (wire, exit) = native_reader::hc_failure(&error, &hashes);
    assert_eq!(exit, 4);
    assert_eq!(wire["reason"], "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED");
    assert_eq!(wire["history_closure_diagnostic"]["snapshot_state"], if fault == "returned" { "RETURNED" } else { "DEGRADED" });
    eprintln!("{wire}");
    std::process::exit(i32::from(exit));
}

#[tokio::test]
#[ignore = "invoked only as a real child by the original Python wrapper"]
async fn hc08_native_failure_probe_returned() { failure_probe("returned").await; }
#[tokio::test]
#[ignore = "invoked only as a real child by the original Python wrapper"]
async fn hc08_native_failure_probe_degraded() { failure_probe("loop").await; }

async fn projection_probe(incomplete: bool) -> ! {
    let (trader, _, hashes) = fills::tests::historical_trader("history_settled_zero").await;
    let mut snapshot = trader.account_snapshot().await.unwrap();
    if incomplete { snapshot.positions_explained = false; }
    // Test-only subprocess contract: the original wrapper's output stays the only write target.
    let path = std::path::PathBuf::from(std::env::var("HC_PROJECTION_OUTPUT").unwrap());
    let (_, status, exit) = native_reader::hc_projection(&snapshot, &hashes, &path);
    eprintln!("{status}");
    std::process::exit(i32::from(exit));
}
#[tokio::test]
#[ignore = "real child projection consumer, no production injection"]
async fn hc01_native_projection_probe_complete() { projection_probe(false).await; }
#[tokio::test]
#[ignore = "real child original legal incomplete projection"]
async fn hc01_native_projection_probe_incomplete() { projection_probe(true).await; }
