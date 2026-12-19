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
        // The unavailable fault no longer stops at a three-key projection: the
        // same-run HISTORY_ORDER attachment is published with its own reason.
        assert!(wire.get("history_closure_diagnostic").is_some(), "{fault}");
        if fault == "unavailable" {
            assert_eq!(exit, 3);
            assert_eq!(wire["code"], "READ_UNAVAILABLE");
            assert_eq!(wire["step"], "account_snapshot");
            assert_eq!(wire["reason"], "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502");
            assert_eq!(wire["history_closure_diagnostic"]["snapshot_state"], "UNAVAILABLE");
            assert_eq!(wire["history_closure_diagnostic"]["reasons"], json!(["VENUE_READ_UNAVAILABLE"]));
            assert_eq!(wire["history_closure_diagnostic"]["order_fingerprint"],
                fingerprint(&hashes[1]).unwrap());
        }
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

/// The synthetic unavailable fault through the original reader seam, as a real child.
async fn unavailable_probe() -> ! {
    let (trader, overlay, hashes) = raw::history_fault("unavailable").await;
    let checkpoint = raw::actions(&overlay);
    let error = trader.account_snapshot().await.unwrap_err();
    assert_eq!(raw::actions(&overlay), checkpoint);
    let (wire, exit) = native_reader::hc_failure(&error, &hashes);
    assert_eq!(exit, 3);
    let trace = overlay.trace.lock();
    let target = format!("rest:GET:/orders/{}", hashes[1]);
    assert_eq!(trace.iter().filter(|call| **call == target).count(), 1);
    let index = trace.iter().position(|call| call == &target).unwrap();
    assert!(!trace[index + 1..].iter().any(|call| call.starts_with("rest:GET:/orders/0x")
        || call.contains("orderHashes=")));
    assert_eq!(wire.as_object().unwrap().len(), 4);
    assert!(!hashes.iter().any(|hash| wire.to_string().contains(hash)));
    eprintln!("{wire}");
    std::process::exit(i32::from(exit));
}

#[tokio::test]
#[ignore = "invoked only as a real child by the original Python wrapper"]
async fn hc08_native_failure_probe_unavailable() { unavailable_probe().await; }

#[test]
fn hc06_request_errors_keep_caller_and_status_without_body() {
    use crate::service::predict_fun::{request::account_read_error, ApiError};
    let hash = format!("0x{}", "a".repeat(64));
    for operation in ["ACCOUNT", "RUNTIME_ACCOUNT", "OPEN_ORDERS", "POSITIONS", "MATCHES",
                      "HISTORY_ORDER", "SETTLEMENT_MARKET", "SETTLEMENT_CATEGORY"] {
        for status in [Some(100), Some(199), Some(300), Some(401), Some(429), Some(503), Some(599), None] {
            let (cause, suffix): (anyhow::Error, String) = match status {
                Some(number) => (ApiError {
                    status: reqwest::StatusCode::from_u16(number).unwrap(),
                    body: raw::SENTINEL.into(),
                }.into(), format!("_HTTP_{number}")),
                // URL builder error, no transport or timeout.
                None => (reqwest::Client::new().get(":invalid").build().unwrap_err().into(),
                         String::new()),
            };
            let mut notes = OrderReadNotes::default();
            notes.error(&cause, false);
            let error = account_read_error(attach(cause, DiagnosticV1::new(&hash, None, &notes)), operation);
            let (wire, exit) = native_reader::hc_failure(&error, std::slice::from_ref(&hash));
            assert_eq!(exit, 3);
            assert_eq!(wire["reason"], format!("{operation}_READ_UNAVAILABLE{suffix}"));
            assert_eq!(wire.get("history_closure_diagnostic").is_some(), operation == "HISTORY_ORDER");
            assert!(!wire.to_string().contains("SENSITIVE_BODY"));
        }
    }
    let forged = anyhow::anyhow!("HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502");
    assert_eq!(native_reader::hc_failure(&forged, &[]).0["reason"], "UNCLASSIFIED");
}

#[test]
fn hc06_account_read_projection_publishes_only_the_history_order_attachment() {
    let hash = format!("0x{}", "a".repeat(64));
    let mut notes = OrderReadNotes::default();
    let api: anyhow::Error = crate::service::predict_fun::ApiError {
        status: reqwest::StatusCode::BAD_GATEWAY, body: raw::SENTINEL.into() }.into();
    notes.error(&api, false);
    let diagnostic = DiagnosticV1::new(&hash, None, &notes).unwrap();
    let declared = [hash.clone()];
    let projected = |reason: &str, code: VenueErrorCode| {
        let error = attach(VenueError::new(code, "HISTORY_ORDER", reason).into(),
            Some(diagnostic.clone()));
        native_reader::hc_failure(&error, &declared)
    };
    // The same-run history-order attachment is published with its own reason.
    for reason in ["HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_401",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_429",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_503",
                   "HISTORY_ORDER_READ_UNAVAILABLE"] {
        let (wire, exit) = projected(reason, VenueErrorCode::ReadUnavailable);
        assert_eq!(exit, 3, "{reason}");
        assert_eq!(wire["code"], "READ_UNAVAILABLE");
        assert_eq!(wire["step"], "account_snapshot");
        assert_eq!(wire["reason"], reason);
        assert_eq!(wire["history_closure_diagnostic"]["snapshot_state"], "UNAVAILABLE");
        assert_eq!(wire["history_closure_diagnostic"]["reasons"], json!(["VENUE_READ_UNAVAILABLE"]));
        assert_eq!(wire["history_closure_diagnostic"]["order_fingerprint"],
            fingerprint(&hash).unwrap());
        assert!(!wire.to_string().contains("SENSITIVE_BODY"));
    }
    let reason = "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502";
    let three = |reason: &str| json!({"code":"READ_UNAVAILABLE", "step":"account_snapshot", "reason":reason});
    let check = |cause: anyhow::Error, expected: &str| {
        let error = attach(cause, Some(diagnostic.clone()));
        assert_eq!(native_reader::hc_failure(&error, &declared), (three(expected), 3));
    };
    for bad in ["POSITIONS_READ_UNAVAILABLE_HTTP_５０２", " POSITIONS_READ_UNAVAILABLE",
                "POSITIONS_READ_UNAVAILABLE_HTTP_502 ", reason, "CUSTOM_UPPER_TOKEN",
                &format!("POSITIONS_READ_UNAVAILABLE_HTTP_{}", "5".repeat(100))] {
        check(VenueError::new(VenueErrorCode::ReadUnavailable, "POSITIONS", bad).into(), "UNCLASSIFIED");
    }
    check(anyhow::anyhow!(reason), "UNCLASSIFIED");
    check(anyhow::anyhow!("CUSTOM_UPPER_TOKEN"), "UNCLASSIFIED");
    check(anyhow::anyhow!("POSITIONS_READ_UNAVAILABLE_HTTP_５０２"), "READ_FAILED");
    check(anyhow::anyhow!("RPC_HTTP").context("POSITIONS_READ_UNAVAILABLE_HTTP_５０２"), "RPC_HTTP");
    for old in ["UNCLASSIFIED", "READ_FAILED"] {
        let mut expected = three(old);
        expected["history_closure_diagnostic"] = diagnostic.to_public_value(&declared).unwrap();
        assert_eq!(projected(old, VenueErrorCode::ReadUnavailable), (expected, 3));
    }
    let cause = || VenueError::new(VenueErrorCode::ReadUnavailable, "HISTORY_ORDER", reason);
    let unknown = DiagnosticV1::new(&hash, None, &OrderReadNotes::default());
    assert_eq!(native_reader::hc_failure(&attach(cause().into(), unknown), &declared), (three(reason), 3));
    notes.error(&anyhow::anyhow!("unknown"), false);
    let multi = DiagnosticV1::new(&hash, None, &notes).unwrap();
    let mut expected = three(reason);
    expected["history_closure_diagnostic"] = multi.to_public_value(&declared).unwrap();
    assert_eq!(native_reader::hc_failure(&attach(cause().into(), Some(multi)), &declared), (expected, 3));
    // No prefix, no free text, no success status, no other operation: three keys.
    for reason in ["HISTORY_ORDER_READ_UNAVAILABLE_HTTP_200",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_299",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_5020",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_99",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_099",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_5O2",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502X",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502_EXTRA",
                   "HISTORY_ORDER_READ_UNAVAILABLE_",
                   "HISTORY_ORDER_READ_UNAVAILABLE:TIMEOUT",
                   "history_order_read_unavailable_http_502",
                   "POSITIONS_READ_UNAVAILABLE_HTTP_502",
                   "OPEN_ORDERS_READ_UNAVAILABLE",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_600",
                   "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502_HTTP_502",
                   "LOGIN_READ_UNAVAILABLE_HTTP_502"] {
        let (wire, exit) = projected(reason, VenueErrorCode::ReadUnavailable);
        assert_eq!(exit, 3, "{reason}");
        assert_eq!(wire, three("UNCLASSIFIED"), "{reason}");
        assert!(wire.get("history_closure_diagnostic").is_none(), "{reason}");
        assert_eq!(wire.as_object().unwrap().len(), 3, "{reason}");
    }
    // A wrong code context never publishes the attachment either.
    for (code, label) in [(VenueErrorCode::FactIncomplete, "FACT_INCOMPLETE"),
                          (VenueErrorCode::AccountMismatch, "ACCOUNT_MISMATCH"),
                          (VenueErrorCode::ReconciliationRequired, "RECONCILIATION_REQUIRED")] {
        let (wire, exit) = projected(reason, code);
        assert_eq!(exit, 4);
        assert_eq!(wire, json!({"code":label,"step":"account_snapshot","reason":"UNCLASSIFIED"}));
        assert!(wire.get("history_closure_diagnostic").is_none());
        assert_eq!(wire.as_object().unwrap().len(), 3);
    }
    // No same-run diagnostic, or a declaration that does not uniquely match: three keys.
    let bare: anyhow::Error = VenueError::new(VenueErrorCode::ReadUnavailable, "HISTORY_ORDER",
        "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502").into();
    let (wire, exit) = native_reader::hc_failure(&bare, &declared);
    assert_eq!(exit, 3);
    assert_eq!(wire.as_object().unwrap().len(), 3);
    let other = format!("0x{}", "b".repeat(64));
    let error = attach(VenueError::new(VenueErrorCode::ReadUnavailable, "HISTORY_ORDER",
        "HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502").into(), Some(diagnostic));
    assert_eq!(wire, three(reason));
    assert_eq!(native_reader::hc_failure(&error, &[other]), (three(reason), 3));
}

#[tokio::test]
async fn hc06_history_request_cannot_borrow_a_snapshot() {
    let (trader, _, hash, bound) = read_fixture().await;
    let mut snapshot = trader.read_order_execution(&hash, &bound).await.unwrap();
    snapshot.pages_complete = false;
    snapshot.closure = Closure::Unproven;
    snapshot.accounting.net_cash = Field::Unknown("FACT_INCOMPLETE".into());
    let mut notes = OrderReadNotes::default();
    notes.reasons.insert(DiagnosticReason::VenueReadUnavailable);
    let reason = "HISTORY_ORDER_READ_UNAVAILABLE";
    for (degraded, state) in [(false, "RETURNED"), (true, "DEGRADED")] {
        notes.degraded = degraded;
        let diagnostic = DiagnosticV1::new(&hash, Some(&snapshot), &notes).unwrap();
        let declared = std::slice::from_ref(&hash);
        assert_eq!(diagnostic.to_public_value(declared).unwrap()["snapshot_state"], state);
        let cause = VenueError::new(VenueErrorCode::ReadUnavailable, "HISTORY_ORDER", reason);
        let error = attach(cause.into(), Some(diagnostic));
        assert_eq!(native_reader::hc_failure(&error, declared), (json!({
            "code":"READ_UNAVAILABLE", "step":"account_snapshot", "reason":reason
        }), 3));
    }
}
