use super::*;

pub(super) fn inputs() -> (Value, Value) {
    let (usdt, ctf, _) = assets(56, false, false);
    let account = json!({"venue":"PREDICT_FUN","chain_id":56,"account_mode":"predict-account",
        "trading_address":format!("0x{}", "1".repeat(40)),"signer_address":format!("0x{}", "2".repeat(40))});
    let outer = json!({"schema_version":"btc5m-restart-safety-facts/2",
        "old_run_id":super::super::super::manual_restart_1d6a::OLD_RUN_ID,
        "old_risk_window_id":"old-window","old_authorization_ref":"old-auth",
        "old_candidate_digest":"a".repeat(64),"old_activation_sha256":"b".repeat(64),
        "account_identity":account,"deployment_id":"synthetic-deployment",
        "not_before":"2020-01-01T00:00:00Z","expires_at":"2090-01-01T00:00:00Z",
        "startup_settlement_evidence":{"schema_version":"btc5m-startup-settlements/1","chain_id":56,
            "account_identity":account,"deployment_id":"synthetic-deployment",
            "collateral_contract":usdt,"ctf_contract":ctf,"sources":[],"entries":[]}});
    let binding = json!({"run_id":"new-run","risk_window_id":"new-window","authorization_ref":"new-auth",
        "attempt_id":"new-run","candidate_identity":{"binary_sha256":"c".repeat(64)}});
    (outer, binding)
}

#[test]
fn r25_cold_schema_is_closed_and_final_cannot_skip_digest() {
    let (outer, binding) = inputs();
    let request = bind_startup_settlements(&outer, &binding, None).unwrap();
    assert_eq!(request.entries.len(), 0);
    assert_eq!(request.set_sha.len(), 64);
    for name in ["schema_version", "chain_id", "account_identity", "deployment_id", "collateral_contract", "ctf_contract", "sources", "entries"] {
        let mut broken = outer.clone();
        broken["startup_settlement_evidence"].as_object_mut().unwrap().remove(name);
        assert!(bind_startup_settlements(&broken, &binding, None).is_err(), "{name}");
    }
    let mut final_outer = outer.clone();
    final_outer["schema_version"] = json!("btc5m-manual-restart/2");
    assert!(bind_startup_settlements(&final_outer, &binding, None).is_err());
    assert!(bind_startup_settlements(&outer, &binding, Some(&json!("c".repeat(64)))).is_err());
    assert!(bind_startup_settlements(&final_outer, &binding, Some(&Value::Null)).is_err());
    assert!(bind_startup_settlements(&final_outer, &binding, Some(&json!("c".repeat(64)))).is_ok());
    let mut broken = outer.clone();
    broken["startup_settlement_evidence"]["unknown"] = json!(true);
    assert!(bind_startup_settlements(&broken, &binding, None).is_err());
}

#[test]
fn r25_cold_integer_tokens_and_locators_are_not_coerced() {
    for text in ["true", "1.0", "1e0", "\"1\"", "-1", "null"] {
        let value: Value = serde_json::from_str(text).unwrap();
        assert!(integer(&value).is_err(), "{text}");
    }
    for text in ["00", "01", "-1", "+1", " 1", "1e3", "1.0", ""] {
        assert!(decimal(&json!(text)).is_err(), "{text}");
    }
    assert_eq!(integer(&json!(u64::MAX)).unwrap(), u64::MAX);
    assert_eq!(decimal(&json!(U256::MAX.to_string())).unwrap(), U256::MAX);
    assert!(hash(&json!(B256::ZERO)).is_err());
    let (outer, mut binding) = inputs();
    binding["attempt_id"] = json!("other-run");
    assert!(bind_startup_settlements(&outer, &binding, None).is_err());
}

#[test]
fn r25_cold_set_cardinality_and_scope_boundaries() {
    let (mut outer, binding) = inputs();
    outer["startup_settlement_evidence"]["sources"] = json!([{"producer":"OPERATOR_REDEMPTION_RECORD", "path":"paid.json", "sha256":"d".repeat(64)}]);
    let entries: Vec<Value> = (1u64..=17).map(|index| json!({
        "market_id":index,"condition_id":B256::repeat_byte(index as u8),
        "yes_token":(index * 2).to_string(),"no_token":(index * 2 + 1).to_string(),
        "token":(index * 2).to_string(),"inventory_atoms":"5","payout_millionths":1000000,"payout_atoms":"5",
        "payment":{"source_index":0,"tx_hash":B256::repeat_byte(index as u8),"block_number":index,
            "block_hash":B256::repeat_byte(index as u8),"transaction_index":0,"cash_log_index":index}})).collect();
    outer["startup_settlement_evidence"]["entries"] = json!(entries[..16]);
    assert_eq!(bind_startup_settlements(&outer, &binding, None).unwrap().entries.len(), 16);
    for (key, value) in [("chain_id", json!(1)), ("deployment_id", json!("other")),
        ("collateral_contract", json!(format!("0x{}", "4".repeat(40)))),
        ("ctf_contract", json!(format!("0x{}", "5".repeat(40)))),
        ("entries", json!(entries))] {
        let mut broken = outer.clone();
        broken["startup_settlement_evidence"][key] = value;
        assert!(bind_startup_settlements(&broken, &binding, None).is_err(), "{key}");
    }
    let mut replay = binding.clone(); replay["run_id"] = outer["old_run_id"].clone();
    replay["attempt_id"] = replay["run_id"].clone();
    assert!(bind_startup_settlements(&outer, &replay, None).is_err());
}

#[tokio::test]
async fn r25_cold_aggregate_budgets_fail_closed() {
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters: Counters::default(), started: Instant::now() }), async {
        for _group in 0..2 {
            for _ in 0..1200 { charge_request("eth_call", &json!([])).unwrap(); }
        }
        assert!(charge_request("eth_call", &json!([])).is_err());
        assert!(charge_request("eth_call", &json!([])).is_err());
    }).await;
    for (field, limit) in [("headers", 192), ("receipts", 4096), ("logs", 32768), ("bytes", 33554432), ("txs", 2048)] {
        let mut count = 0;
        charge(&mut count, limit / 2, limit).unwrap();
        charge(&mut count, limit - limit / 2, limit).unwrap();
        assert!(charge(&mut count, 1, limit).is_err(), "{field}");
        assert!(charge(&mut count, 0, limit).is_err(), "{field}: failed charges retained");
    }
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters: Counters::default(), started: Instant::now() }), async {
        assert!(decode_synthetic("eth_call", json!("x".repeat(RESPONSE_BYTES)), 0).is_err());
    }).await;
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters: Counters::default(),
        started: Instant::now() - Duration::from_secs(60) }), async {
        assert!(charge_request("eth_call", &json!([])).is_err());
    }).await;
    assert!(!active());
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters: Counters::default(), started: Instant::now() }), async {
        let group = json!((0..2048).map(|_| json!({"logs":[]})).collect::<Vec<_>>());
        charge_response("eth_getBlockReceipts", &group, 0).unwrap();
        charge_response("eth_getBlockReceipts", &group, 0).unwrap();
        assert!(charge_response("eth_getTransactionReceipt", &json!({"logs":[]}), 0).is_err());
        assert!(charge_response("eth_getTransactionReceipt", &json!({"logs":[]}), 0).is_err());
    }).await;
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters: Counters::default(), started: Instant::now() }), async {
        let group = json!([{"logs":vec![Value::Null; 16384]}]);
        charge_response("eth_getBlockReceipts", &group, 0).unwrap();
        charge_response("eth_getBlockReceipts", &group, 0).unwrap();
        assert!(charge_response("eth_getTransactionReceipt", &json!({"logs":[null]}), 0).is_err());
    }).await;
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters: Counters::default(), started: Instant::now() }), async {
        let chunk = vec![b' '; RESPONSE_BYTES / 2];
        let mut bytes = Vec::new();
        append_chunk(&mut bytes, &chunk).unwrap();
        append_chunk(&mut bytes, &chunk).unwrap();
        assert_eq!(bytes.len(), RESPONSE_BYTES);
        assert!(append_chunk(&mut bytes, b"x").is_err());
        assert_eq!(bytes.len(), RESPONSE_BYTES, "over-limit chunk not appended");
        assert_eq!(STARTUP_PROOF_BUDGET.with(|scope| scope.borrow().counters.bytes), RESPONSE_BYTES + 1);
    }).await;
    // Existing synthetic semantics remain untouched outside the new scope.
    assert_eq!(decode_synthetic("eth_call", Value::Null, 0).unwrap(), Value::Null);
}

// Only raw transport facts change; original history, registry, cash census and
// redemption_leg execute unchanged. No socket or signed order is used.
struct PaidTransport {
    account: Arc<dyn super::super::super::SyntheticTransport>,
    cash: Arc<dyn super::super::super::SyntheticTransport>,
    paid: U256,
}
impl super::super::super::SyntheticTransport for PaidTransport {
    fn auth_token(&self) -> String { self.account.auth_token() }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_getBlockByNumber" || method == "eth_getBlockReceipts"
            || (method == "eth_getTransactionReceipt" && params[0] == json!(B256::repeat_byte(0xa0))) {
            return self.cash.rpc(method, params);
        }
        let mut account_params = params.clone();
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if data.starts_with(&format!("0x{}", hex::encode(CtfRead::balanceOfCall::SELECTOR))) {
                return Ok(json!(format!("0x{:064x}", 0)));
            }
            if data.starts_with("0x70a08231") && ["0x124", "0x125"].contains(&params[1].as_str().unwrap()) {
                let balance = U256::from(100) * U256::from(crate::service::predict_fun::WEI)
                    + if params[1] == "0x125" { self.paid } else { U256::ZERO };
                return Ok(json!(format!("0x{balance:064x}")));
            }
            if data.starts_with(&format!("0x{}", hex::encode(RedemptionRead::getCollectionIdCall::SELECTOR)))
                || data.starts_with(&format!("0x{}", hex::encode(RedemptionRead::getPositionIdCall::SELECTOR))) {
                return self.cash.rpc(method, params);
            }
            account_params[1] = json!("0x123");
        }
        self.account.rpc(method, &account_params)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        self.account.rest(method, path, bearer, body)
    }
}

struct FaultTransport {
    inner: Arc<dyn super::super::super::SyntheticTransport>,
    fault: &'static str,
}
impl super::super::super::SyntheticTransport for FaultTransport {
    fn auth_token(&self) -> String { self.inner.auth_token() }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        let mut value = self.inner.rpc(method, params)?;
        if self.fault == "archive" && method == "eth_call" && params[1] == "0x124"
            && params[0]["data"].as_str().unwrap_or("").starts_with("0x70a08231") { return Ok(Value::Null); }
        if self.fault == "parent" && method == "eth_getBlockByNumber" && params[0] == "0x125" {
            value["parentHash"] = json!(B256::repeat_byte(0x49));
        }
        if self.fault == "batch" && method == "eth_getBlockReceipts" { return Ok(Value::Null); }
        if method == "eth_getTransactionReceipt" && params[0] == json!(B256::repeat_byte(0xa0)) {
            if self.fault == "status" { value["status"] = json!("0x0"); }
            if self.fault == "legs" { value["logs"] = json!([]); }
        }
        if self.fault == "legs" && method == "eth_getBlockReceipts" {
            for receipt in value.as_array_mut().unwrap() { receipt["logs"] = json!([]); }
        }
        Ok(value)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        self.inner.rest(method, path, bearer, body)
    }
}

#[tokio::test]
async fn r25_cold_paid_receipt_three_independent_reads() {
    use crate::service::predict_fun::account::{startup_history_tests::history_fixture,
        manual_restart_1d6a::PositionRead};
    use crate::service::predict_fun::controlled::r16_fixture::{self, RedemptionFixture, RedemptionStage};
    let mut expected = None;
    for phase in 0..3 {
        let (mut trader, _, _) = history_fixture("history_claimed_win").await;
        let history = trader.reconcile_account_history().await.unwrap();
        let explanation = trader.explain_positions_mode(&history.totals, &HashMap::new(), U256::ZERO, PositionRead::Startup).await.unwrap();
        assert_eq!(explanation.claimed_win.len(), 1);
        let claim = &explanation.claimed_win[0];
        assert_eq!(claim.payout_millionths, 1000000);
        let (cash_trader, _, _, cash_facts) = r16_fixture::trader();
        cash_facts.script_redemption(RedemptionFixture::for_target(RedemptionStage::After, 0xcc, claim.claim_atoms));
        let raw_account = trader.client.synthetic.as_ref().unwrap().clone();
        let raw_cash = cash_trader.client.synthetic.as_ref().unwrap().clone();
        Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(PaidTransport {
            account: raw_account, cash: raw_cash, paid: claim.claim_atoms,
        }));
        let (mut outer, binding) = inputs();
        let who = trader.identity();
        outer["account_identity"]["trading_address"] = json!(who.trading_address);
        outer["account_identity"]["signer_address"] = json!(who.signer_address);
        outer["startup_settlement_evidence"]["account_identity"] = outer["account_identity"].clone();
        let mut market = trader.client.market_for_token(&claim.token).unwrap();
        market.condition_id = Some(B256::repeat_byte(0xcc));
        trader.client.remember_market(&market);
        outer["startup_settlement_evidence"]["sources"] = json!([{"producer":"OPERATOR_REDEMPTION_RECORD","path":"paid.json","sha256":"d".repeat(64)}]);
        outer["startup_settlement_evidence"]["entries"] = json!([{"market_id":market.id,"condition_id":market.condition_id.unwrap(),
            "yes_token":market.outcomes[0].on_chain_id,"no_token":market.outcomes[1].on_chain_id,"token":claim.token,
            "inventory_atoms":claim.inventory_atoms.to_string(),"payout_millionths":1000000,"payout_atoms":claim.claim_atoms.to_string(),
            "payment":{"source_index":0,"tx_hash":B256::repeat_byte(0xa0),"block_number":0x125,"block_hash":B256::repeat_byte(0xa2),
                "transaction_index":0,"cash_log_index":4}}]);
        if phase > 0 { outer["schema_version"] = json!("btc5m-manual-restart/2"); }
        let expected_value = expected.as_ref().map(|digest: &String| json!(digest));
        let request = bind_startup_settlements(&outer, &binding, expected_value.as_ref()).unwrap();
        let chain = trader.chain_read().await.unwrap();
        let verified = verify_startup_settlements(&chain, &request, &history.totals, &explanation).await.unwrap();
        assert_eq!(verified.facts["paid"].as_array().unwrap().len(), 1);
        assert_eq!(verified.facts_sha, sha(&verified.facts).unwrap());
        assert_eq!(verified.set_sha, request.set_sha);
        if let Some(expected) = &expected { assert_eq!(&verified.facts_sha, expected); }
        else { expected = Some(verified.facts_sha.clone()); }
        let calls = cash_facts.rpc_calls.lock().unwrap();
        assert!(calls.iter().any(|call| call == "eth_getBlockReceipts"));
        assert!(calls.iter().any(|call| call == "eth_getTransactionReceipt"));
        drop(calls);
        // Every phase re-runs the same private proof; no observation receipt
        // authorizes a drifted final or seed request.
        for field in ["market", "condition", "yes", "no", "token", "quantity", "millionths",
            "tx", "height", "hash", "log", "facts", "identity", "expired"] {
            let mut broken = request.clone();
            let entry = &mut broken.entries[0];
            match field {
                "market" => entry.market += 1,
                "condition" => entry.condition = B256::repeat_byte(0x43),
                "yes" => entry.yes += U256::from(1),
                "no" => entry.no += U256::from(1),
                "token" => entry.target.token += U256::from(1),
                "quantity" => entry.target.quantity += U256::from(1),
                "millionths" => entry.millionths = 500000,
                "tx" => entry.tx = B256::repeat_byte(0x44),
                "height" => entry.height += 1,
                "hash" => entry.hash = B256::repeat_byte(0x45),
                "log" => entry.log_index += 1,
                "facts" => broken.phase = ProofPhase::Final("0".repeat(64)),
                "identity" => broken.account.trading_address = format!("0x{}", "9".repeat(40)),
                "expired" => broken.expires = Utc::now() - chrono::Duration::seconds(1),
                _ => unreachable!(),
            }
            assert!(verify_startup_settlements(&chain, &broken, &history.totals, &explanation).await.is_err(), "phase={phase}, {field}");
        }
        let oversized: HashMap<String,U256> = (1..=33).map(|token| (token.to_string(), U256::from(1))).collect();
        assert!(verify_startup_settlements(&chain, &request, &oversized, &explanation).await.unwrap_err().to_string().contains("STARTUP_TOKEN_BUDGET"));
        let mut nonfinal = history.totals.clone();
        *nonfinal.get_mut(&claim.token).unwrap() += U256::from(1);
        assert!(verify_startup_settlements(&chain, &request, &nonfinal, &explanation).await.is_err());
        let unofficial = ExplainedPositions::default();
        assert!(verify_startup_settlements(&chain, &request, &history.totals, &unofficial).await.is_err());
        for (path, value) in [("producer", json!("UNTRUSTED")), ("path", json!("../paid.json")), ("sha256", json!("x".repeat(64)))] {
            let mut broken = outer.clone();
            broken["startup_settlement_evidence"]["sources"][0][path] = value;
            assert!(bind_startup_settlements(&broken, &binding, expected_value.as_ref()).is_err());
        }
        let mut replay = outer.clone();
        let duplicate = replay["startup_settlement_evidence"]["entries"][0].clone();
        replay["startup_settlement_evidence"]["entries"].as_array_mut().unwrap().push(duplicate);
        assert!(bind_startup_settlements(&replay, &binding, expected_value.as_ref()).is_err());
        for fault in ["archive", "parent", "batch", "status", "legs"] {
            let mut broken_trader = super::super::super::startup_history_tests::r25_cold_entry_trader(&trader, &[]);
            broken_trader.client.remember_market(&market);
            let inner = broken_trader.client.synthetic.as_ref().unwrap().clone();
            Arc::get_mut(&mut broken_trader.client).unwrap().synthetic = Some(Arc::new(FaultTransport { inner, fault }));
            let broken_chain = broken_trader.chain_read().await.unwrap();
            assert!(verify_startup_settlements(&broken_chain, &request, &history.totals, &explanation).await.is_err(), "phase={phase}, raw={fault}");
        }
        let mut missing = request.clone(); missing.entries.clear();
        assert!(verify_startup_settlements(&chain, &missing, &history.totals, &explanation).await.is_err());
        let mut drifted = request.clone(); drifted.entries[0].target.payout += U256::from(1);
        assert!(verify_startup_settlements(&chain, &drifted, &history.totals, &explanation).await.is_err());
        let mut wrong = request.clone(); wrong.entries[0].tx_index = 1;
        assert!(verify_startup_settlements(&chain, &wrong, &history.totals, &explanation).await.is_err());
    }
}

// Independent native RPC consumer: no history/cash-proof fixture factory.
struct AdmissionTransport {
    calls: Arc<std::sync::atomic::AtomicUsize>,
    mode: &'static str,
}
impl super::super::super::SyntheticTransport for AdmissionTransport {
    fn auth_token(&self) -> String { "synthetic-offline".into() }
    fn rpc(&self, method: &str, _: &Value) -> Result<Value, VenueError> {
        use std::sync::atomic::Ordering;
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.mode == "failure" { return Err(read_error("SYNTHETIC_FAILURE")); }
        if method == "eth_getTransactionReceipt" {
            return Ok(if self.mode == "logs" && index == 0 {
                json!({"logs":vec![Value::Null;32769]})
            } else { json!({"logs":[]}) });
        }
        if method == "eth_getBlockReceipts" { return Ok(json!([])); }
        Ok(json!("0x"))
    }
    fn rest(&self, _: &reqwest::Method, _: &str, _: Option<&str>, _: Option<&Value>) -> anyhow::Result<String> {
        anyhow::bail!("offline admission probe forbids REST")
    }
}
fn admission_consumer(mode: &'static str) -> (PredictFunTrader, Arc<std::sync::atomic::AtomicUsize>) {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut client = crate::service::predict_fun::PredictFunClient::client_from_read_inputs(
        crate::config::PredictNetwork::Testnet, None).unwrap();
    Arc::get_mut(&mut client).unwrap().synthetic = Some(Arc::new(AdmissionTransport { calls: calls.clone(), mode }));
    let signer = alloy_signer_local::PrivateKeySigner::random();
    let trader = PredictFunTrader::trader_from_read_inputs(client, signer, None, None);
    *trader.run_context.write() = Some(RunContext {
        rpc_url:Some(parse_rpc_url("https://synthetic.invalid").unwrap()), ..Default::default()
    });
    (trader, calls)
}
fn assert_budget_refusal<T: std::fmt::Debug>(result: Result<T, VenueError>) {
    assert!(result.unwrap_err().to_string().contains("STARTUP_PROOF_BUDGET"));
}

#[tokio::test]
async fn r25_over_budget_closes_all_native_rpc_methods() {
    use std::sync::atomic::Ordering;
    for dimension in ["bytes", "receipts", "logs", "headers", "requests", "txs", "overflow", "single_bytes"] {
        STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget {
            counters: Counters::default(), started: Instant::now(),
        }), async {
            match dimension {
                "bytes" => {
                    for _ in 0..32 { charge_bytes(RESPONSE_BYTES).unwrap(); }
                    assert_budget_refusal(charge_bytes(1));
                }
                "receipts" => {
                    let response = json!(vec![json!({"logs":[]});2048]);
                    for _ in 0..2 { charge_response("eth_getBlockReceipts", &response, 0).unwrap(); }
                    assert_budget_refusal(charge_response("eth_getTransactionReceipt", &json!({"logs":[]}), 0));
                }
                "logs" => {
                    let response = json!([{"logs":vec![Value::Null;16384]}]);
                    for _ in 0..2 { charge_response("eth_getBlockReceipts", &response, 0).unwrap(); }
                    assert_budget_refusal(charge_response("eth_getTransactionReceipt", &json!({"logs":[null]}), 0));
                }
                "headers" => {
                    for _ in 0..192 { charge_request("eth_getBlockByNumber", &json!([])).unwrap(); }
                    assert_budget_refusal(charge_request("eth_getBlockByNumber", &json!([])));
                }
                "requests" => {
                    for _ in 0..2400 { charge_request("eth_call", &json!([])).unwrap(); }
                    assert_budget_refusal(charge_request("eth_call", &json!([])));
                }
                "txs" => { assert_budget_refusal(budget(|counts| charge(&mut counts.txs, 2049, 2048))); }
                "overflow" => {
                    STARTUP_PROOF_BUDGET.with(|scope| scope.borrow_mut().counters.bytes = usize::MAX);
                    assert_budget_refusal(charge_bytes(1));
                }
                "single_bytes" => {
                    let mut bytes = Vec::new();
                    append_chunk(&mut bytes, &vec![b' ';RESPONSE_BYTES]).unwrap();
                    assert_budget_refusal(append_chunk(&mut bytes, b"x"));
                    assert_eq!(bytes.len(), RESPONSE_BYTES);
                }
                _ => unreachable!(),
            }
            let (trader, calls) = admission_consumer("healthy");
            for method in ["eth_call", "eth_getBlockByNumber", "eth_getBlockReceipts", "eth_getTransactionReceipt"] {
                assert_budget_refusal(trader.rpc(method, json!([])).await);
            }
            assert_eq!(calls.load(Ordering::SeqCst), 0, "{dimension}");
        }).await;
    }
}

#[tokio::test]
async fn r25_buffered_receipts_stop_new_handoffs_after_limit() {
    use futures_util::StreamExt;
    use std::sync::atomic::Ordering;
    let (trader, calls) = admission_consumer("logs");
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget {
        counters: Counters::default(), started: Instant::now(),
    }), async {
        let mut reads = futures_util::stream::iter(0..8).map(|index| {
            let trader = &trader;
            async move {
                if index == 0 { tokio::time::sleep(Duration::from_millis(20)).await; }
                trader.rpc("eth_getTransactionReceipt", json!([index])).await
            }
        }).buffered(4);
        while let Some(read) = reads.next().await { if read.is_err() { break; } }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "no new admission after first log overrun");
    }).await;
}

#[tokio::test]
async fn r25_receipt_remaining_admission_exact_boundary_and_plus_one() {
    use std::sync::atomic::Ordering;
    for batch in [false, true] {
        for fits in [false, true] {
            STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget {
                counters: Counters::default(), started: Instant::now(),
            }), async {
                let count = if batch { 4 } else { 1 };
                budget(|counts| {
                    charge(&mut counts.receipts, 4096 - count + usize::from(!fits), 4096)?;
                    Ok(())
                }).unwrap();
                bind_block(1, count).unwrap();
                let (trader, calls) = admission_consumer("healthy");
                let method = if batch { "eth_getBlockReceipts" } else { "eth_getTransactionReceipt" };
                let result = trader.rpc(method, json!(["0x1"])).await;
                if fits { result.unwrap(); } else { assert_budget_refusal(result); }
                assert_eq!(calls.load(Ordering::SeqCst), usize::from(fits));
                if !fits { assert_budget_refusal(trader.rpc("eth_call", json!([])).await); }
            }).await;
        }
    }
}

#[tokio::test]
async fn r25_failed_cancelled_and_grouped_requests_never_refund() {
    use std::sync::atomic::Ordering;
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget {
        counters: Counters::default(), started: Instant::now(),
    }), async {
        let (failed, failures) = admission_consumer("failure");
        assert!(failed.rpc("eth_call", json!([])).await.unwrap_err().to_string().contains("SYNTHETIC_FAILURE"));
        // Poll an admitted future once, then cancel it. Task-local accounting
        // survives dropping the future; an already handed-off request is not recalled.
        {
            let cancelled = async { charge_request("eth_call", &json!([])).unwrap(); std::future::pending::<()>().await };
            tokio::pin!(cancelled);
            assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
        } // Drop the admitted future before subsequent groups.
        let (healthy, calls) = admission_consumer("healthy");
        for group in [1199, 1199] {
            for _ in 0..group { healthy.rpc("eth_call", json!([])).await.unwrap(); }
        }
        assert_eq!(failures.load(Ordering::SeqCst), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 2398);
        assert_eq!(STARTUP_PROOF_BUDGET.with(|scope| scope.borrow().counters.requests), 2400);
        assert_budget_refusal(healthy.rpc("eth_call", json!([])).await);
        assert_eq!(calls.load(Ordering::SeqCst), 2398);
    }).await;
    let (trader, calls) = admission_consumer("healthy");
    assert!(!active());
    assert_eq!(trader.rpc("eth_call", json!([])).await.unwrap(), json!("0x"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn r25_cold_zero_cash_delta_is_not_payment() {
    let entry = Entry { market: 1, condition: B256::repeat_byte(0x41), yes: U256::from(77), no: U256::from(88),
        target: CashTarget { condition: B256::repeat_byte(0x41), token: U256::from(77), quantity: U256::from(5), payout: U256::from(5) },
        millionths: 1000000, tx: B256::repeat_byte(0xa0), height: 0x125, hash: B256::repeat_byte(0xa2), tx_index: 0, log_index: 4 };
    assert!(check_paid(&entry, None, &[entry.tx]).is_err());
    let leg = FillCashLeg { tx: entry.tx, log_index: U256::from(4), block_number: U256::from(0x125),
        block_hash: entry.hash, incoming: true, atoms: U256::from(5) };
    check_paid(&entry, Some(&leg), &[entry.tx]).unwrap();
    let mut wrong = leg.clone(); wrong.atoms += U256::from(1);
    assert!(check_paid(&entry, Some(&wrong), &[entry.tx]).is_err());
    assert!(check_paid(&entry, Some(&leg), &[]).is_err());
}

// Port of the independent R2 counterexample: raw facts only, original cash_census.
fn census_hash(number: u64) -> B256 { B256::from(U256::from(number).to_be_bytes::<32>()) }
fn census_receipt(number: u64) -> Value {
    let height = number / 1000;
    let index = number % 1000;
    json!({"transactionHash":census_hash(number),"transactionIndex":format!("{index:#x}"),
        "blockNumber":format!("{height:#x}"),"blockHash":census_hash(10000+height),"status":"0x1","logs":[]})
}
struct CensusTransport {
    calls: Arc<std::sync::atomic::AtomicUsize>,
    sizes: Vec<usize>,
}
impl super::super::super::SyntheticTransport for CensusTransport {
    fn auth_token(&self) -> String { "offline-only".into() }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        use std::sync::atomic::Ordering;
        self.calls.fetch_add(1, Ordering::SeqCst);
        if method == "eth_getTransactionReceipt" {
            let tx: B256 = serde_json::from_value(params[0].clone()).unwrap();
            return Ok(census_receipt(U256::from_be_bytes(tx.0).to::<u64>()));
        }
        let height = u64::from_str_radix(params[0].as_str().unwrap().trim_start_matches("0x"), 16).unwrap();
        let size = if height == 0 { 512 } else { self.sizes[height as usize - 1] };
        if method == "eth_getBlockReceipts" {
            return Ok(json!((0..size).map(|index| census_receipt(height*1000+index as u64)).collect::<Vec<_>>()));
        }
        assert_eq!(method, "eth_getBlockByNumber");
        Ok(json!({"number":format!("{height:#x}"),"hash":census_hash(10000+height),
            "parentHash":census_hash(9999+height),"logsBloom":format!("0x{}", "ff".repeat(256)),
            "transactions":(0..size).map(|index| census_hash(height*1000+index as u64)).collect::<Vec<_>>()}))
    }
    fn rest(&self, _: &reqwest::Method, _: &str, _: Option<&str>, _: Option<&Value>) -> anyhow::Result<String> {
        anyhow::bail!("no REST")
    }
}
async fn census_groups(sizes: &[usize]) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let mut client = crate::service::predict_fun::PredictFunClient::client_from_read_inputs(
        crate::config::PredictNetwork::Testnet, None).unwrap();
    Arc::get_mut(&mut client).unwrap().synthetic = Some(Arc::new(CensusTransport {
        calls: calls.clone(), sizes: sizes.to_vec(),
    }));
    let trader = PredictFunTrader::trader_from_read_inputs(client, alloy_signer_local::PrivateKeySigner::random(), None, None);
    *trader.run_context.write() = Some(RunContext {
        rpc_url:Some(parse_rpc_url("https://synthetic.invalid").unwrap()), ..Default::default()
    });
    let chain = ChainRead { trader:&trader, block:"0x1000".into(), hash:census_hash(14096), timestamp:U256::from(4096) };
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters:Counters::default(), started:Instant::now() }), async {
        for (index, &size) in sizes.iter().enumerate() {
            let height = index as u64 + 1;
            // Same per-block metadata and cumulative charge as verify_inner.
            bind_block(height, size).unwrap();
            let anchor = |number| CashAnchor { number, hash:census_hash(10000+number), timestamp:U256::from(number),
                collateral:U256::from(100), identity:trader.identity() };
            let result = chain.cash_census(&anchor(height-1), &anchor(height)).await;
            println!("R25_ORIGINAL_CENSUS group={height} size={size} handoffs={} result={:?}",
                calls.load(Ordering::SeqCst), result.as_ref().map(|(transactions, short)| (transactions.len(), short)));
            let (transactions, short) = result.expect("legal span1 groups within cumulative budgets");
            assert_eq!(transactions.len(), size);
            assert!(!short);
        }
        STARTUP_PROOF_BUDGET.with(|scope| {
            let scope = scope.borrow(); let counts = &scope.counters;
            assert_eq!((counts.txs, counts.receipts, counts.requests), (2048,4096,2048+5*sizes.len()));
            assert!(counts.bytes <= 33554432 && counts.logs == 0 && counts.headers == 4*sizes.len());
        });
        // A fifth nonempty group exceeds tx total before even the first handoff.
        let before = calls.load(Ordering::SeqCst);
        assert_budget_refusal(bind_block(sizes.len() as u64 + 1, 1));
        assert_budget_refusal(trader.rpc("eth_getBlockReceipts", json!(["0x5"])).await);
        assert_eq!(calls.load(Ordering::SeqCst), before);
    }).await;
}
#[tokio::test]
async fn r25_original_census_four_legal_groups() { census_groups(&[512,512,512,512]).await; }
#[tokio::test]
async fn r25_original_census_different_legal_group_sizes() { census_groups(&[128,640,512,768]).await; }

#[tokio::test]
async fn r25_batch_block_binding_is_required_stable_and_unique() {
    use std::sync::atomic::Ordering;
    for params in [json!([]), json!([null]), json!([1]), json!(["latest"]), json!(["0xzz"]), json!(["0x2"])] {
        STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters:Counters::default(), started:Instant::now() }), async {
            bind_block(1, 4).unwrap();
            bind_block(1, 4).unwrap();
            assert_eq!(STARTUP_PROOF_BUDGET.with(|scope| scope.borrow().counters.txs), 4);
            let (trader, calls) = admission_consumer("healthy");
            assert_budget_refusal(trader.rpc("eth_getBlockReceipts", params).await);
            assert_budget_refusal(trader.rpc("eth_call", json!([])).await);
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }).await;
    }
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters:Counters::default(), started:Instant::now() }), async {
        bind_block(1, 4).unwrap();
        assert_budget_refusal(bind_block(1, 3));
        let (trader, calls) = admission_consumer("healthy");
        assert_budget_refusal(trader.rpc("eth_getBlockReceipts", json!(["0x1"])).await);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }).await;
    // Inactive calls retain the original synthetic semantics, including unknown blocks.
    let (trader, calls) = admission_consumer("healthy");
    trader.rpc("eth_getBlockReceipts", json!(["latest"])).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn r25_batch_and_single_reservations_are_nonrefundable() {
    use std::sync::atomic::Ordering;
    for method in ["eth_getBlockReceipts", "eth_getTransactionReceipt"] {
        STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters:Counters::default(), started:Instant::now() }), async {
            bind_block(1, 4).unwrap();
            let cost = if method == "eth_getBlockReceipts" { 4 } else { 1 };
            budget(|counts| charge(&mut counts.receipts, 4096-cost, 4096)).unwrap();
            let (failed, calls) = admission_consumer("failure");
            assert!(failed.rpc(method, json!(["0x1"])).await.unwrap_err().to_string().contains("SYNTHETIC_FAILURE"));
            assert_eq!(STARTUP_PROOF_BUDGET.with(|scope| scope.borrow().counters.receipts), 4096);
            assert_budget_refusal(failed.rpc(method, json!(["0x1"])).await);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }).await;
    }
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters:Counters::default(), started:Instant::now() }), async {
        bind_block(1, 4).unwrap();
        budget(|counts| charge(&mut counts.receipts, 4092, 4096)).unwrap();
        {
            let cancelled = async {
                charge_request("eth_getBlockReceipts", &json!(["0x1"])).unwrap();
                std::future::pending::<()>().await
            };
            tokio::pin!(cancelled);
            assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
        }
        let (trader, calls) = admission_consumer("healthy");
        assert_budget_refusal(trader.rpc("eth_getTransactionReceipt", json!(["0x1"])).await);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }).await;
}

#[tokio::test]
async fn r25_concurrent_batch_single_admission_reserves_remaining_once() {
    use futures_util::StreamExt;
    use std::sync::atomic::Ordering;
    for batch_first in [false, true] {
        STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters:Counters::default(), started:Instant::now() }), async {
            bind_block(1, 4).unwrap();
            budget(|counts| charge(&mut counts.receipts, 4092, 4096)).unwrap();
            let (trader, calls) = admission_consumer("healthy");
            let methods = if batch_first { vec!["eth_getBlockReceipts", "eth_getTransactionReceipt"] }
                else { vec!["eth_getTransactionReceipt", "eth_getBlockReceipts"] };
            let results: Vec<_> = futures_util::stream::iter(methods).map(|method| {
                let trader = &trader;
                async move { trader.rpc(method, json!(["0x1"])).await }
            }).buffered(2).collect().await;
            assert!(results[1].as_ref().unwrap_err().to_string().contains("STARTUP_PROOF_BUDGET"));
            // The first request may already be in flight. It cannot be recalled;
            // no second transport or later request is admitted after closure.
            assert!(calls.load(Ordering::SeqCst) <= 1);
            assert_budget_refusal(trader.rpc("eth_call", json!([])).await);
            assert!(calls.load(Ordering::SeqCst) <= 1);
        }).await;
    }
}


// Real receipt parser context only: no canonical header or cash balances claimed.
fn b25_real_case(raw: &str, row: &Value) {
    let raw: Value = serde_json::from_str(raw).unwrap();
    let tx_index = number(&raw["transactionIndex"]).unwrap() as usize;
    let mut txs = vec![B256::ZERO; tx_index + 1];
    txs[tx_index] = field(&raw["transactionHash"], "TEST_TX").unwrap();
    let header = CashHeader { number:number(&raw["blockNumber"]).unwrap(), hash:field(&raw["blockHash"], "TEST_BLOCK").unwrap(), parent:B256::ZERO, bloom:Default::default(), txs };
    let receipt = parse_receipt(&raw, &header, tx_index).unwrap();
    assert_eq!(receipt.logs.len(), row["full_log_count"].as_u64().unwrap() as usize);
    let tx = CashTransaction { block_number:header.number, block_hash:header.hash, tx:header.txs[tx_index], receipt };
    let target = CashTarget { condition:row["condition_id"].as_str().unwrap().parse().unwrap(), token:row["token"].as_str().unwrap().parse().unwrap(), quantity:row["quantity_atoms"].as_str().unwrap().parse().unwrap(), payout:row["payout_atoms"].as_str().unwrap().parse().unwrap() };
    let owner = "0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2".parse().unwrap();
    let (usdt,ctf,_) = assets(56,false,false);
    let result = batch_redemption::parse(&tx,&[&target],owner,usdt,ctf).map(|result| result.leg(0));
    println!("B25_REAL market={} logs={} result={:?}",row["market_id"],tx.receipt.logs.len(),result);
    assert_eq!(result,Ok(Some((row["cash_log_index"].as_u64().unwrap(), U256::from(row["index_set"].as_u64().unwrap())))));
}
#[test] fn b25_real_full_receipts_4770752() { let binding: Value=serde_json::from_str(include_str!("fixtures/batch_redemption/binding.json")).unwrap(); b25_real_case(include_str!("fixtures/batch_redemption/receipt-4770752.json"), &binding["inputs"][0]); }
#[test] fn b25_real_full_receipts_4772289() { let binding: Value=serde_json::from_str(include_str!("fixtures/batch_redemption/binding.json")).unwrap(); b25_real_case(include_str!("fixtures/batch_redemption/receipt-4772289.json"), &binding["inputs"][1]); }
#[test] fn b25_real_full_receipts_4822176() { let binding: Value=serde_json::from_str(include_str!("fixtures/batch_redemption/binding.json")).unwrap(); b25_real_case(include_str!("fixtures/batch_redemption/receipt-4822176.json"), &binding["inputs"][2]); }
#[test] fn b25_real_full_receipts_4846323() { let binding: Value=serde_json::from_str(include_str!("fixtures/batch_redemption/binding.json")).unwrap(); b25_real_case(include_str!("fixtures/batch_redemption/receipt-4846323.json"), &binding["inputs"][3]); }
#[test] fn b25_real_full_receipts_4869652() { let binding: Value=serde_json::from_str(include_str!("fixtures/batch_redemption/binding.json")).unwrap(); b25_real_case(include_str!("fixtures/batch_redemption/receipt-4869652.json"), &binding["inputs"][4]); }
#[test] fn b25_real_full_receipts_4870190() { let binding: Value=serde_json::from_str(include_str!("fixtures/batch_redemption/binding.json")).unwrap(); b25_real_case(include_str!("fixtures/batch_redemption/receipt-4870190.json"), &binding["inputs"][5]); }
#[test] fn b25_real_full_receipts_4876308() { let binding: Value=serde_json::from_str(include_str!("fixtures/batch_redemption/binding.json")).unwrap(); b25_real_case(include_str!("fixtures/batch_redemption/receipt-4876308.json"), &binding["inputs"][6]); }
