//! Raw transport faults, never replacement execution/account snapshots.
use super::*;
use super::super::account::{SyntheticTransport, history_diagnostics::*};
use parking_lot::Mutex;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(in crate::service::predict_fun) const SENTINEL: &str =
    "SENSITIVE_BODY https://synthetic.invalid/?token=SECRET JWT eyJhbGci.signature CUSTOM_UPPER_TOKEN";

pub(in crate::service::predict_fun) struct Overlay {
    pub base: Arc<super::tests::Scenario>,
    pub target: String,
    pub fault: &'static str,
    pub trace: Mutex<Vec<String>>,
    page: AtomicUsize,
}
impl SyntheticTransport for Overlay {
    fn auth_token(&self) -> String { self.base.auth_token() }
    fn sign(&self, order: &Order) -> Result<(B256, String)> { self.base.sign(order) }
    fn rpc(&self, method: &str, params: &Value) -> std::result::Result<Value, VenueError> {
        self.trace.lock().push(format!("rpc:{method}:{}", params));
        if self.fault == "rpc" && method == "eth_chainId" {
            return Err(VenueError::new(VenueErrorCode::ReadUnavailable, "rpc", "RPC_HTTP"));
        }
        let mut value = self.base.rpc(method, params)?;
        if self.fault == "settlement" && method == "eth_getTransactionReceipt" {
            value["status"] = json!("0x0");
        }
        Ok(value)
    }
    fn rest(&self, method: &Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> Result<String> {
        self.trace.lock().push(format!("rest:{method}:{path}"));
        let exact = path == format!("/orders/{}", self.target);
        let filtered = path.starts_with("/orders/matches?") && path.contains(&format!("orderHashes={}", self.target));
        if exact && self.fault == "unavailable" {
            return Err(super::super::ApiError { status: reqwest::StatusCode::BAD_GATEWAY,
                body: SENTINEL.into() }.into());
        }
        if filtered {
            match self.fault {
                "loop" => return Ok(json!({"data":[],"cursor":"repeat"}).to_string()),
                "cap" => return Ok(json!({"data":[],"cursor":format!("next{}", self.page.fetch_add(1, Ordering::SeqCst))}).to_string()),
                "venue" => return Err(super::super::ApiError { status: reqwest::StatusCode::BAD_GATEWAY,
                    body: SENTINEL.into() }.into()),
                "serde" => return Ok(SENTINEL.into()),
                "unknown" => return Err(anyhow!(SENTINEL)),
                _ => (),
            }
        }
        let mut value: Value = serde_json::from_str(&self.base.rest(method, path, bearer, body)?)?;
        if exact {
            match self.fault {
                "returned" => value["data"]["status"] = json!("OPEN"),
                "mismatch" => value["data"]["amountFilled"] = json!("2630000000000000000"),
                "missing" => { value["data"].as_object_mut().unwrap().remove("order"); },
                _ => (),
            }
        }
        if filtered {
            match self.fault {
                "duplicate" => { let item = value["data"][0].clone(); value["data"].as_array_mut().unwrap().push(item); },
                "identity" => value["data"][0]["market"]["id"] = json!(2),
                "fact" => value["data"][0]["executedAt"] = json!(SENTINEL),
                _ => (),
            }
        }
        Ok(value.to_string())
    }
}

pub(in crate::service::predict_fun) fn install(
    trader: &mut PredictFunTrader, base: Arc<super::tests::Scenario>, hash: &str, fault: &'static str,
) -> Arc<Overlay> {
    let overlay = Arc::new(Overlay { base, target: hash.into(), fault,
        trace: Mutex::new(vec![]), page: AtomicUsize::new(0) });
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(overlay.clone());
    overlay
}

pub(in crate::service::predict_fun) async fn history_fault(fault: &'static str)
    -> (PredictFunTrader, Arc<Overlay>, [String; 2])
{
    let (mut trader, base, hashes) = super::tests::historical_trader("history_settled_zero").await;
    // Fail the cancelled zero order, not the account's earlier global matches page.
    let overlay = install(&mut trader, base, &hashes[1], fault);
    (trader, overlay, hashes)
}

pub(in crate::service::predict_fun) fn actions(overlay: &Overlay) -> (usize, usize) {
    (overlay.base.base.posts.load(Ordering::SeqCst), overlay.base.base.signs.load(Ordering::SeqCst))
}

#[tokio::test]
async fn hc03_raw_failures_and_migration_parity() {
    use DiagnosticReason::*;
    for (fault, reason) in [("loop", PaginationLoop), ("cap", PageCapReached),
        ("duplicate", MatchDuplicate), ("venue", VenueReadUnavailable),
        ("serde", FactInvalidOrMissing), ("fact", FactInvalidOrMissing),
        ("unknown", Unclassified), ("rpc", RpcReadUnavailable), ("identity", IdentityConflict),
        ("mismatch", CumulativeMismatch), ("settlement", SettlementUnproven), ("", ClosureNotFinal)] {
        let mut readings = Vec::new();
        for observed in [false, true] {
            let (mut trader, base, hash, bound) =
                super::super::account::history_diagnostics_tests::read_fixture().await;
            let overlay = install(&mut trader, base, &hash, fault);
            let checkpoint = actions(&overlay);
            let mut notes = OrderReadNotes::default();
            let result = if observed { trader.read_order_execution_observed(&hash, &bound, &mut notes).await }
                else { trader.read_order_execution(&hash, &bound).await };
            assert_eq!(actions(&overlay), checkpoint, "actions delta after setup: {fault}");
            let snapshot = result.unwrap();
            let value = json!({"pages":snapshot.pages_complete,"accounting":snapshot.accounting_complete(),
                "closure":format!("{:?}", snapshot.closure), "accounting_fields":format!("{:?}", snapshot.accounting),
                "quantity":format!("{:?}",snapshot.quantity),"generation":snapshot.generation,
                "q_before":snapshot.gross_q_before.to_string(),"q_after":snapshot.gross_q_after.to_string()});
            if observed && !fault.is_empty() {
                assert!(notes.reasons.contains(&reason), "{fault}: {:?}", notes.reasons);
                let diagnostic = DiagnosticV1::new(&hash, Some(&snapshot), &notes).unwrap()
                    .to_public_value(&[hash.clone()]).unwrap();
                if !matches!(fault, "mismatch" | "settlement") {
                    assert_eq!(diagnostic["snapshot_state"], "DEGRADED");
                    assert_eq!(diagnostic["observed_checks"], json!({"pages_complete":null,"accounting_complete":null,"closure_final":null}));
                }
                if fault == "mismatch" {
                    assert!(!overlay.trace.lock().iter().any(|s| s.contains("eth_getTransactionReceipt")));
                    assert!(overlay.trace.lock().iter().any(|s| s.contains("eth_chainId")));
                    assert!(!overlay.trace.lock().iter().any(|s| s.contains("eth_call")));
                }
                if fault == "settlement" {
                    assert!(matches!(snapshot.closure, Closure::Final { .. }));
                    assert!(!snapshot.accounting_complete());
                    assert!(overlay.trace.lock().iter().any(|s| s.contains("eth_getTransactionReceipt")));
                }
            }
            // Settlement rejects either of two raw synthetic receipts. HashSet iteration
            // chooses which one is first; normalize its id, never its call count/order.
            let trace = overlay.trace.lock().iter().map(|item| {
                if fault == "settlement" && item.starts_with("rpc:eth_getTransactionReceipt:") {
                    "rpc:eth_getTransactionReceipt:<EITHER_SYNTHETIC_REJECTED_RECEIPT>".into()
                } else {
                    item.replace(&hash, "<THIS_SYNTHETIC_HASH>")
                        .replace(&hash[2..], "<THIS_SYNTHETIC_HASH_BYTES>")
                }
            }).collect::<Vec<_>>();
            readings.push((value, trace));
        }
        if !fault.is_empty() {
            assert_eq!(readings[0], readings[1], "thin wrapper vs observed trace/snapshot: {fault}");
            continue;
        }

        // Only the two complete receipt/block pairs can change order (HashSet iteration).
        let receipt = |id: u64| format!(r#"rpc:eth_getTransactionReceipt:["0x{id:064x}"]"#);
        let (first, second) = (receipt(1), receipt(2));
        let block = r#"rpc:eth_getBlockByNumber:["0x123",false]"#;
        let valid = |trace: &[String]| {
            trace.len() == 12
                && trace.iter().filter(|call| call.starts_with("rpc:eth_getTransactionReceipt:")).count() == 2
                && trace[8] == block && trace[10] == block
                && ((trace[7] == first && trace[9] == second)
                    || (trace[7] == second && trace[9] == first))
        };
        let parity = |left: &[String], right: &[String]| {
            valid(left) && valid(right) && left[..7] == right[..7] && left[11] == right[11]
        };
        assert_eq!(readings[0].0, readings[1].0, "healthy snapshot");
        let thin = &readings[0].1;
        assert!(parity(thin, &readings[1].1), "healthy trace: {readings:?}");

        let mut reversed = thin.clone();
        reversed[7..11].rotate_left(2);
        for left in [thin, &reversed] {
            assert!(parity(left, thin) && parity(left, &reversed));
            let mut missing = left.clone();
            missing.remove(7);
            let mut split = left.clone();
            split.swap(8, 9);
            for bad in [missing, split] {
                assert!(!parity(&bad, &bad));
            }
            for (slot, call) in [
                (7, left[9].clone()),
                (7, left[7].replacen("0x0", "0xf", 1)),
                (8, block.replace("0x123", "0x124")),
                (10, block.replace("false", "true")),
                (11, first.clone()),
            ] {
                let mut bad = left.clone();
                bad[slot] = call;
                assert!(!parity(&bad, &bad) && !parity(left, &bad) && !parity(&bad, left));
            }
            for slot in (0..7).chain([11]) {
                let mut changed = left.clone();
                changed[slot].push('!');
                assert!(!parity(left, &changed));
            }
        }
    }
}

#[test]
fn hc03_typed_and_exact_classification() {
    use DiagnosticReason::*;
    let cases = [("READ_UNAVAILABLE:PAGE_CAP", PageCapReached),
        ("READ_UNAVAILABLE:PAGINATION_LOOP", PaginationLoop),
        ("FACT_INCOMPLETE:AMBIGUOUS_MATCH_DUPLICATE", MatchDuplicate),
        ("ACCOUNT_MISMATCH:MARKET_MISMATCH", IdentityConflict),
        ("ACCOUNT_MISMATCH:LEG_IDENTITY_MISMATCH", IdentityConflict),
        ("FACT_INCOMPLETE:MISSING_CONTRACT_ORDER", FactInvalidOrMissing),
        ("FACT_INCOMPLETE:MISSING_TOKEN", FactInvalidOrMissing), ("FACT_INCOMPLETE:SIDE", FactInvalidOrMissing),
        ("FACT_INCOMPLETE:AMOUNT", FactInvalidOrMissing), ("FACT_INCOMPLETE:EXPIRATION", FactInvalidOrMissing),
        ("FACT_INCOMPLETE:EXECUTED_AT", FactInvalidOrMissing)];
    for (text, reason) in cases {
        let mut notes = OrderReadNotes::default();
        notes.error(&anyhow!(text), true);
        assert_eq!(notes.reasons, [reason].into());
        let mut foreign = OrderReadNotes::default();
        foreign.error(&anyhow!(text), false);
        assert_eq!(foreign.reasons, [Unclassified].into());
    }
    for reason in ["RPC_HTTP", "RPC_TRANSPORT", "RPC_JSON"] {
        let mut notes = OrderReadNotes::default();
        notes.error(&VenueError::new(VenueErrorCode::ReadUnavailable, "rpc", reason).into(), false);
        assert_eq!(notes.reasons, [RpcReadUnavailable].into());
    }
    let mut notes = OrderReadNotes::default();
    notes.error(&anyhow!("RPC_HTTP"), false);
    assert_eq!(notes.reasons, [Unclassified].into());
    let error = reqwest::Client::new().get("not a valid URL").build().unwrap_err();
    let mut typed = OrderReadNotes::default(); typed.error(&error.into(), false);
    assert_eq!(typed.reasons, [VenueReadUnavailable].into());
}

#[tokio::test]
async fn hc06_raw_sensitive_error_and_independent_reasons() {
    for fault in ["venue", "serde", "unknown"] {
        let (mut trader, base, hash, bound) = super::super::account::history_diagnostics_tests::read_fixture().await;
        install(&mut trader, base, &hash, fault);
        let mut notes = OrderReadNotes::default();
        notes.reasons.insert(DiagnosticReason::CumulativeMismatch);
        let snapshot = trader.read_order_execution_observed(&hash, &bound, &mut notes).await.unwrap();
        let diagnostic = DiagnosticV1::new(&hash, Some(&snapshot), &notes).unwrap()
            .to_public_value(&[hash]).unwrap();
        assert!(diagnostic["reasons"].as_array().unwrap().contains(&json!("CUMULATIVE_MISMATCH")));
        let text = diagnostic.to_string();
        for marker in ["SENSITIVE_BODY", "https://", "SECRET", "JWT", "signature", "CUSTOM_UPPER_TOKEN"] {
            assert!(!text.contains(marker));
        }
        assert!(bound.handle.lock().last_reason.is_some());
    }
}
