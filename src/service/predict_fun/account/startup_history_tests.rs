//! Startup history regressions through the original account consumer.
use super::*;
use crate::service::predict_fun::fills::tests::{
    historical_trader, history_record, record_history, Scenario,
};
use crate::service::venue::OrderVenue;
use parking_lot::Mutex as Lock;
use reqwest::Method;
use crate::service::predict_fun::fills::{self, BoundOrder};
use crate::service::venue::{AttemptRecord, Closure, Field, OrderIdentity, Submission};

/// Historical economic inputs with synthetic account/hash/receipt identities.
pub(super) async fn r20_fixture(mode: &'static str) -> (PredictFunTrader, Arc<Scenario>, String, BoundOrder) {
    let (trader, transport, [hash, _]) = historical_trader(mode).await;
    let mut record = history_record(&transport, &hash);
    record["order"]["status"] = json!(if mode == "history_r20_open" { "OPEN" } else { "CANCELLED" });
    record["order"]["amountFilled"] = json!("2629999999999999999");
    record["order"]["order"]["makerAmount"] = json!("999400000000000000");
    record["order"]["order"]["takerAmount"] = json!("2630000000000000000");
    for (index, (quantity, fee)) in [
        ("349533875338742820", "6990677506774856"),
        ("2280466124661257179", "45609322493225143"),
    ].into_iter().enumerate() {
        let leg = &mut record["matches"][index]["taker"];
        leg["amount"] = json!(quantity);
        leg["price"] = json!("380000000000000000");
        leg["fee"] = json!({"amount":fee,"type":"SHARES"});
    }
    let requested = U256::from(2630000000000000000u128);
    let maker = U256::from(999400000000000000u128);
    let bound = BoundOrder {
        handle: Arc::new(Lock::new(AttemptRecord {
            identity: OrderIdentity {
                local_attempt_id: 0,
                signed_hash: Some(hash.clone()),
                venue_order_id: Some(record["order"]["id"].as_str().unwrap().into()),
                market_id: 1,
                token_id: "77".into(),
                side: crate::models::Side::Buy,
                account: trader.identity(),
            },
            request_gross_atoms: requested,
            r0: maker,
            reserved_sell: U256::ZERO,
            phase: AttemptPhase::Submitted,
            submission: Submission::Unknown,
            last_reason: None,
        })),
        market: trader.client.market_for_token("77").unwrap(),
        requested,
        maker_amount: maker,
        taker_amount: requested,
        expiration: record["order"]["order"]["expiration"].as_i64().unwrap(),
    };
    record_history(&transport, &hash, record);
    // This case declares only the economic order, not the unrelated zero-fill fixture.
    trader.run_context.write().as_mut().unwrap().reconciled_orders = vec![hash.clone()];
    assert!(trader.bound_orders.read().is_empty());
    assert!(trader.history_proven.read().is_empty());
    transport.paths.lock().clear();
    (trader, transport, hash, bound)
}

#[tokio::test]
async fn r20_non_atomic_cash_original_consumers() {
    for mode in ["history_r20", "history_r20_open"] {
        let (trader, transport, hash, bound) = r20_fixture(mode).await;
        let record = history_record(&transport, &hash);
        let matches = serde_json::from_value::<Vec<super::super::ApiMatch>>(record["matches"].clone()).unwrap();
        let legs = fills::own_legs(&matches, &hash, &trader.identity().trading_address).unwrap();
        let facts = fills::cumulative(&legs, U256::from(2629999999999999999u128));
        let execution = trader.read_order_execution(&hash, &bound).await.unwrap();
        let reason = bound.handle.lock().last_reason.clone();
        // No successful execution is inserted into history_proven before this cold read.
        let history = trader.reconcile_account_history().await;
        println!("D20-01 mode={mode} cumulative={facts:?} pages={} accounting={} closure={:?} reason={reason:?} history_error={:?}",
            execution.pages_complete, execution.accounting_complete(), execution.closure,
            history.as_ref().err().map(ToString::to_string));
        let facts = facts.unwrap();
        assert_eq!(facts.gross_cash_atoms, U256::from(999399999999999999u128));
        assert!(execution.pages_complete && execution.accounting_complete());
        assert_eq!(execution.accounting.net_cash.value(), Some(&U256::from(999399999999999999u128)));
        assert_eq!(execution.accounting.share_fee.value(), Some(&U256::from(52599999999999999u128)));
        assert_eq!(execution.accounting.net_inventory.value(), Some(&U256::from(2577400000000000000u128)));
        for tx in 1..=2 {
            assert_eq!(transport.paths.lock().iter().filter(|p| **p == format!("receipt:0x{tx:064x}")).count(), 2);
        }
        if mode == "history_r20_open" {
            assert_eq!(execution.closure, Closure::Open);
            assert_eq!(history.err().unwrap().to_string(), "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED");
        } else {
            assert!(matches!(execution.closure, Closure::Final { final_gross_q, .. } if final_gross_q == bound.requested - U256::from(1)));
            assert_eq!(history.unwrap().totals["77"], U256::from(2577400000000000000u128));
        }
        let mut atomic = legs[..1].to_vec();
        atomic[0].q_atoms = U256::from(super::super::WEI);
        assert_eq!(fills::cumulative(&atomic, atomic[0].q_atoms).unwrap().gross_cash_atoms,
            U256::from(380000000000000000u128));
        // Prove per-leg floor, not floor after summing the products.
        let mut tiny = legs.clone();
        for leg in &mut tiny { leg.q_atoms = U256::from(2); }
        assert_eq!(fills::cumulative(&tiny, U256::from(4)).unwrap().gross_cash_atoms, U256::ZERO);
    }
}

#[tokio::test]
async fn r20_non_atomic_cash_mismatch_stays_unproven() {
    for mode in [
        "history_r20_event_cash_minus", "history_r20_event_cash_plus",
        "history_r20_transfer_cash_minus", "history_r20_transfer_cash_plus",
        "history_r20_offset", "history_r20_event_fee_minus", "history_r20_event_fee_plus",
        "history_r20_inventory_minus", "history_r20_inventory_plus",
    ] {
        let (trader, transport, hash, bound) = r20_fixture(mode).await;
        let execution = trader.read_order_execution(&hash, &bound).await.unwrap();
        assert!(execution.pages_complete, "{mode}");
        assert!(matches!(execution.closure, Closure::Final { .. }), "{mode}");
        assert!(!execution.accounting_complete(), "{mode}");
        assert_eq!(execution.accounting.net_cash, Field::Unknown("SETTLEMENT_UNPROVEN".into()));
        assert_eq!(execution.accounting.net_inventory, Field::Unknown("SETTLEMENT_UNPROVEN".into()));
        let before = transport.paths.lock().iter().filter(|p| p.starts_with("receipt:")).count();
        assert!(before > 0, "{mode} must read actual receipt");
        let error = trader.reconcile_account_history().await.err().unwrap();
        assert_eq!(error.to_string(), "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED", "{mode}");
        let after = transport.paths.lock().iter().filter(|p| p.starts_with("receipt:")).count();
        assert!(after > before, "{mode} cold history must reread receipt");
        assert!(trader.history_proven.read().is_empty());
        println!("D20-02 mode={mode} receipt_reads={before}->{after} error={error}");
    }
}

/// Raw-DTO overlay and route counter; never a second account/settlement model.
pub(crate) struct HistoryTransport {
    inner: Arc<Scenario>,
    pub(crate) calls: Lock<Vec<String>>,
    pub(crate) fault: Lock<&'static str>,
    cash: Lock<Option<U256>>,
    gas: Lock<Option<U256>>,
    positions: std::sync::atomic::AtomicUsize,
    hashes: Vec<String>,
}
impl HistoryTransport {
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let calls = self.calls.lock();
        (
            calls
                .iter()
                .filter(|p| p.starts_with("/markets/") || p.starts_with("/categories/"))
                .count(),
            calls
                .iter()
                .filter(|p| p.starts_with("/orders/") && !p.starts_with("/orders/matches?"))
                .count(),
            calls
                .iter()
                .filter(|p| p.starts_with("/orders/matches?") && !p.contains("orderHashes="))
                .count(),
        )
    }
}
impl SyntheticTransport for HistoryTransport {
    fn auth_token(&self) -> String {
        self.inner.auth_token()
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_getBalance" {
            if let Some(gas) = *self.gas.lock() {
                return Ok(json!(format!("0x{gas:x}")));
            }
        }
        if method == "eth_call"
            && params[0]["data"]
                .as_str()
                .unwrap()
                .starts_with("0x70a08231")
        {
            if let Some(cash) = *self.cash.lock() {
                return Ok(json!(format!("0x{cash:064x}")));
            }
        }
        self.inner.rpc(method, params)
    }
    fn rest(
        &self,
        method: &Method,
        path: &str,
        bearer: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<String> {
        assert_eq!(*method, Method::GET, "history-only reads cannot POST");
        self.calls.lock().push(path.into());
        let fault = *self.fault.lock();
        if (fault == "page_failure" && path.contains("signerAddress=") && path.contains("after="))
            || (fault == "account_failure" && path == "/account")
        {
            return Err(VenueError::new(
                VenueErrorCode::ReadUnavailable,
                "synthetic",
                "READ_FAILED",
            )
            .into());
        }
        if path.starts_with("/markets/") && fault == "http503" {
            return Err(crate::service::predict_fun::ApiError {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                body: "synthetic".into(),
            }
            .into());
        }
        if path == "/markets/1" && fault == "schema" {
            return Ok(json!({"data":{"id":"invalid"}}).to_string());
        }
        if path == "/markets/1" && fault == "transport" {
            return Err(reqwest::Client::new()
                .get("http://[synthetic")
                .build()
                .unwrap_err()
                .into());
        }
        if path == "/categories/sports" && fault == "category_http503" {
            return Err(crate::service::predict_fun::ApiError {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                body: "synthetic".into(),
            }
            .into());
        }
        if path == "/categories/sports" && fault == "category_schema" {
            return Ok(json!({"data":{"variantData":{"endPrice":"invalid"}}}).to_string());
        }
        let mut raw: Value = serde_json::from_str(&self.inner.rest(method, path, bearer, body)?)?;
        // The old Scenario only supports two pages. This overlay has a real
        // numeric cursor so additional economic legs reach the original reader.
        if let Some(query) = path.strip_prefix("/orders/matches?") {
            if !matches!(
                *self.inner.mode.lock(),
                "history_missing_page" | "history_loop" | "history_missing_fee"
            ) {
                let params: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
                let filtered = params.get("orderHashes").map(|v| v.as_ref());
                let page: usize = params.get("after").map(|v| v.parse().unwrap()).unwrap_or(0);
                let events: Vec<_> = self
                    .hashes
                    .iter()
                    .filter(|hash| filtered.is_none_or(|wanted| wanted == hash.as_str()))
                    .flat_map(|hash| {
                        history_record(&self.inner, hash)["matches"]
                            .as_array()
                            .unwrap()
                            .clone()
                    })
                    .collect();
                raw = json!({"data": events.get(page).cloned().into_iter().collect::<Vec<_>>(),
                    "cursor": (page + 1 < events.len()).then(|| (page + 1).to_string())});
            }
        }
        if path == "/markets/1" {
            raw["data"]["decimalPrecision"] = json!(2);
            match fault {
                "variant" => raw["data"]["marketVariant"] = json!("SPORTS"),
                "unpublished" => raw["data"]["status"] = json!("REGISTERED"),
                "contested" => raw["data"]["status"] = json!("PRICE_DISPUTED"),
                "pair" => raw["data"]["outcomes"][1]["onChainId"] = json!("99"),
                _ => {}
            }
        }
        if path == "/categories/sports" {
            raw["data"]["startsAt"] = json!("2026-01-01T00:00:00Z");
            raw["data"]["endsAt"] = json!("2026-01-01T00:05:00Z");
            match fault {
                "legacy" => {
                    raw["data"].as_object_mut().unwrap().remove("startsAt");
                    raw["data"].as_object_mut().unwrap().remove("endsAt");
                }
                "start" => {
                    raw["data"].as_object_mut().unwrap().remove("startsAt");
                }
                "end" => {
                    raw["data"].as_object_mut().unwrap().remove("endsAt");
                }
                "duration" => raw["data"]["endsAt"] = json!("2026-01-01T00:06:00Z"),
                "feed" => raw["data"]["variantData"]["priceFeedSymbol"] = json!("ETHUSDT"),
                "provider" => raw["data"]["variantData"]["priceFeedProvider"] = json!("OTHER"),
                "round" => raw["data"]["variantData"] = Value::Null,
                "remote_revision" => raw["data"]["variantData"]["endPrice"] = json!(110),
                _ => {}
            }
        }
        if path.starts_with("/positions?") {
            let n = self
                .positions
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if fault == "position" || (fault == "second_position" && n > 0) {
                raw = serde_json::from_str(&self.inner.base.rest(method, path, bearer, body)?)?;
                raw["data"][0]["amount"] = json!("1");
            }
        }
        if path.contains("signerAddress=") {
            match fault {
                "route" => {
                    for event in raw["data"].as_array_mut().unwrap() {
                        event["market"]["isYieldBearing"] = json!(true);
                    }
                }
                "observed_result" => {
                    for event in raw["data"].as_array_mut().unwrap() {
                        event["market"]["outcomes"][0]["status"] = json!("WON");
                    }
                }
                "description" => {
                    for event in raw["data"].as_array_mut().unwrap() {
                        event["market"]["question"] = json!("unrelated description changed");
                    }
                }
                _ => {}
            }
        }
        Ok(raw.to_string())
    }
}

// SyntheticRpc's /account is a literal. Bind just this input before the original
// account checks; all faults, synthetic signing and receipt generation stay delegated.
struct RestartOwner(Arc<dyn SyntheticTransport>, Address);
impl SyntheticTransport for RestartOwner {
    fn auth_token(&self) -> String { self.0.auth_token() }
    fn pending_post(&self) -> bool { self.0.pending_post() }
    fn sign(&self, order: &super::super::Order) -> anyhow::Result<(B256, String)> {
        self.0.sign(order)
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        self.0.rpc(method, params)
    }
    fn rest(&self, method: &Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        let raw = self.0.rest(method, path, bearer, body)?;
        if path != "/account" || method != Method::GET { return Ok(raw); }
        let mut dto: Value = serde_json::from_str(&raw)?;
        assert_eq!(dto["data"]["address"], "0x1234567890123456789012345678901234567890");
        dto["data"]["address"] = json!(self.1);
        Ok(dto.to_string())
    }
}

impl PredictFunTrader {
    pub(crate) fn rr_public_owner(&mut self) {
        self.account = Some(address!("fc9eb66e6f22f96608058c0a711ed048eed8c2e2"));
        self.gate.confirm_budget(&self.identity());
    }

    pub(crate) fn rr_owner_transport(&mut self) {
        let inner = self.client.synthetic.as_ref().unwrap().clone();
        let transport = RestartOwner(inner, self.trading_address());
        Arc::get_mut(&mut self.client).unwrap().synthetic = Some(Arc::new(transport));
    }

    pub(crate) fn rr_cold_owner(mut self, source: &Self) -> Self {
        assert!(self.bound_orders.read().is_empty() && self.history_proven.read().is_empty());
        self.account = source.account;
        self.gate.confirm_budget(&self.identity());
        assert_eq!(self.identity(), source.identity());
        self
    }
}

// Same two inputs as fills::tests::historical_trader. Its private planned/handle
// helpers bind the default account before submission; here bind the RR owner first
// so the synthetic venue itself produces matching orders, legs and receipt topics.
pub(crate) async fn rr_history_fixture() -> (PredictFunTrader, Arc<HistoryTransport>, [String; 2]) {
    use crate::models::{OrderType, PlannedOrder, Side, VenueId};
    let (mut trader, inner) = fills::tests::scenario("fills", "");
    trader.rr_public_owner();
    trader.rr_owner_transport();
    inner.base.stage.store(1, std::sync::atomic::Ordering::SeqCst);
    let plan = PlannedOrder { venue: VenueId::PredictFun, token_id: "77".into(), side: Side::Buy,
        shares: 10.0, limit_price: 0.5, usd_notional: 5.0, order_type: OrderType::Fak, source_trade_hash: None };
    let attempt = Arc::new(Lock::new(AttemptRecord {
        identity: OrderIdentity { local_attempt_id: 1, signed_hash: None, venue_order_id: None,
            market_id: 0, token_id: String::new(), side: Side::Buy, account: trader.identity() },
        request_gross_atoms: U256::ZERO, r0: trader.reservation_atoms(&plan).unwrap(),
        reserved_sell: U256::ZERO, phase: AttemptPhase::Prepared,
        submission: Submission::NotSubmitted, last_reason: None,
    }));
    let ticket = trader.place_tracked(&plan, 0, true, attempt).await.unwrap();
    assert!(ticket.execution.unwrap().accounting_complete());
    let hash = trader.bound_orders.read().keys().next().unwrap().clone();
    let get = |path: &str| -> Value {
        let raw = inner.base.rest(&Method::GET, path, None, None).unwrap();
        serde_json::from_str::<Value>(&raw).unwrap()["data"].take()
    };
    let order = get(&format!("/orders/{hash}"));
    let matches = get(&format!("/orders/matches?orderHashes={hash}"));
    record_history(&inner, &hash, json!({"order":order,"matches":matches}));
    let zero_hash = format!("0x{}", "d".repeat(64));
    let mut zero = order;
    zero["id"] = json!("historical-zero");
    zero["order"]["hash"] = json!(zero_hash);
    zero["amountFilled"] = json!("0");
    zero["status"] = json!("CANCELLED");
    record_history(&inner, &zero_hash, json!({"order":zero,"matches":[]}));
    trader.bound_orders.write().clear();
    trader.gate.resolve(&trader.identity(), 1, AttemptPhase::Closed);
    let hashes = [hash, zero_hash];
    trader.run_context.write().as_mut().unwrap().reconciled_orders = hashes.to_vec();
    trader.run_context.write().as_mut().unwrap().budget_atoms = Some(U256::from(85_480_000_000_000_000_000u128));
    *inner.mode.lock() = "history_claimed_win";
    let (mut trader, history, hashes) = history_transport(trader, inner, hashes);
    trader.rr_owner_transport();
    (trader, history, hashes)
}

pub(crate) async fn history_fixture(
    mode: &'static str,
) -> (PredictFunTrader, Arc<HistoryTransport>, [String; 2]) {
    let (trader, inner, hashes) = historical_trader(mode).await;
    history_transport(trader, inner, hashes)
}

fn history_transport(mut trader: PredictFunTrader, inner: Arc<Scenario>, hashes: [String; 2])
    -> (PredictFunTrader, Arc<HistoryTransport>, [String; 2]) {
    let transport = Arc::new(HistoryTransport {
        inner,
        calls: Lock::new(vec![]),
        fault: Lock::new(""),
        cash: Lock::new(None),
        gas: Lock::new(None),
        positions: Default::default(),
        hashes: hashes.to_vec(),
    });
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport.clone());
    (trader, transport, hashes)
}

pub(crate) fn restart_entry_trader(
    transport: Arc<HistoryTransport>, orders: &[String],
) -> PredictFunTrader {
    let (mut trader, _) = super::tests::synthetic_trader("fills");
    *transport.gas.lock() = Some(U256::from(3_000_000_000_000_000u128));
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport);
    trader.run_context.write().as_mut().unwrap().reconciled_orders = orders.to_vec();
    trader
}

/// Test-only explicit installation from the Python entry's prepared public bytes.
pub(crate) fn install_restart_entry_context(
    trader: &PredictFunTrader, budget: U256,
    approval: super::manual_restart_1d6a::RestartApproval, orders: &[String],
) {
    let mut context = trader.run_context.write();
    let context = context.as_mut().unwrap();
    assert_eq!(context.reconciled_orders, orders);
    context.budget_atoms = Some(budget);
    context.restart_approval = Some(approval);
}

/// Bind only the synthetic R24 fixture through the same raw-config consumer.
pub(crate) async fn restart_1d6a_fixture() -> (
    PredictFunTrader, Arc<HistoryTransport>,
    super::manual_restart_1d6a::RestartApproval, crate::config::RunParameters,
) {
    use super::manual_restart_1d6a as restart;
    let (trader, transport, hashes) = history_fixture("history_claimed_win").await;
    let mut wire = restart::tests::approval();
    let identity = trader.identity();
    wire["account_identity"] = json!({
        "venue": "PREDICT_FUN", "chain_id": identity.chain_id,
        "account_mode": "predict-account", "trading_address": identity.trading_address,
        "signer_address": identity.signer_address,
    });
    wire["declared_orders"] = json!(hashes);
    wire["run_id"] = json!("risk-test");
    wire["attempt_id"] = json!("risk-test");
    wire["risk_window_id"] = json!("risk-window");
    wire["authorization_ref"] = json!("offline-only");
    wire["cash_atoms"] = json!("95380000000000000000");
    wire["not_before"] = json!((chrono::Utc::now() - chrono::Duration::minutes(1)).to_rfc3339());
    wire["expires_at"] = json!((chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339());
    let raw = restart::tests::public_raw(Some(wire), "66.872000000000000002", 13.0618);
    let params = crate::config::RunParameters::from_raw(&raw).unwrap();
    let approval = restart::for_live(&raw, &hashes, "risk-test", "risk-window", "offline-only")
        .unwrap().unwrap();
    {
        let mut context = trader.run_context.write();
        let context = context.as_mut().unwrap();
        context.budget_atoms = Some(params.budget);
        context.restart_approval = Some(approval.clone());
    }
    (trader, transport, approval, params)
}

#[tokio::test]
async fn cold_reads_require_commit_and_hot_reads_skip_cleared_history() {
    for mode in [
        "history_settled_zero",
        "history_claimed_win",
        "history_claimed_tie",
    ] {
        let (trader, transport, _) = history_fixture(mode).await;
        trader.begin_startup_history("run", "window").unwrap();
        let first = trader.account_snapshot().await.unwrap();
        assert!(first.positions_explained);
        let cold = transport.counts();
        let uncommitted = trader.account_snapshot().await.unwrap();
        assert_eq!(first, uncommitted);
        let before = transport.counts();
        assert!(before.0 > cold.0, "pending is not active");
        trader
            .commit_startup_history("run", "window", &uncommitted)
            .unwrap();
        for _ in 0..2 {
            let next = trader.account_snapshot().await.unwrap();
            assert_eq!(next, first);
        }
        let after = transport.counts();
        assert_eq!((after.0, after.1), (before.0, before.1));
        assert!(after.2 > before.2, "full account matches still read");
        assert!(
            transport
                .calls
                .lock()
                .iter()
                .filter(|p| p.as_str() == "/account")
                .count()
                >= 4
        );
        println!("R18_COUNTS mode={mode} cold={cold:?} pending={before:?} hot2={after:?}");
    }
}

#[tokio::test]
async fn only_complete_final_official_and_exact_cash_can_commit() {
    for fault in [
        "legacy", "provider", "feed", "variant", "start", "end", "duration",
    ] {
        let (trader, transport, _) = history_fixture("history_claimed_win").await;
        trader.begin_history("run", "window").unwrap();
        *transport.fault.lock() = fault;
        let snapshot = trader.account_snapshot().await.unwrap();
        assert!(
            snapshot.positions_explained,
            "metadata cannot strengthen admission: {fault}"
        );
        trader.commit_history("run", "window", &snapshot).unwrap();
        let before = transport.counts();
        assert_eq!(trader.account_snapshot().await.unwrap(), snapshot);
        assert!(
            transport.counts().0 > before.0,
            "noneligible target must still GET: {fault}"
        );
    }
    for fault in [
        "unpublished",
        "contested",
        "pair",
        "round",
        "http503",
        "page_failure",
    ] {
        let (trader, transport, _) = history_fixture("history_claimed_win").await;
        trader.begin_history("run", "window").unwrap();
        *transport.fault.lock() = fault;
        let result = trader.account_snapshot().await;
        match result {
            Ok(snapshot) => {
                assert!(!snapshot.positions_explained, "{fault}");
                assert!(
                    trader.commit_history("run", "window", &snapshot).is_err(),
                    "{fault}"
                );
            }
            Err(_) => {}
        }
        *transport.fault.lock() = "";
        let valid = trader.account_snapshot().await.unwrap();
        assert!(valid.positions_explained, "{fault}");
        let mut altered = valid.clone();
        altered.collateral_atoms = altered.collateral_atoms.map(|v| v + U256::from(1));
        assert!(trader.commit_history("run", "window", &altered).is_err());
        assert!(trader
            .commit_history("other-run", "window", &valid)
            .is_err());
        trader.commit_history("run", "window", &valid).unwrap();
        trader.commit_history("run", "window", &valid).unwrap();
    }
    for drift in [-1i128, 1] {
        let (trader, transport, _) = history_fixture("history_claimed_tie").await;
        trader.begin_history("run", "window").unwrap();
        let cash = U256::from(95_380_000_000_000_000_000u128);
        *transport.cash.lock() = Some(if drift < 0 {
            cash - U256::from(1)
        } else {
            cash + U256::from(1)
        });
        let snapshot = trader.account_snapshot().await.unwrap();
        assert!(!snapshot.positions_explained);
        assert!(trader.commit_history("run", "window", &snapshot).is_err());
    }
    for mode in [
        "history_open",
        "history_missing_fee",
        "history_missing_page",
        "history_loop",
    ] {
        let (trader, _, _) = history_fixture(mode).await;
        trader.begin_history("run", "window").unwrap();
        assert!(trader.account_snapshot().await.is_err(), "{mode}");
    }
}

#[tokio::test]
async fn unpolled_revision_is_not_claimed_detected_but_observed_conflicts_stop() {
    for fault in [
        "remote_revision",
        "route",
        "observed_result",
        "description",
        "position",
    ] {
        let (trader, transport, _) = history_fixture("history_settled_zero").await;
        trader.begin_history("run", "window").unwrap();
        let snapshot = trader.account_snapshot().await.unwrap();
        trader.commit_history("run", "window", &snapshot).unwrap();
        let before = transport.counts();
        *transport.fault.lock() = fault;
        let result = trader.account_snapshot().await;
        if matches!(fault, "remote_revision" | "description") {
            assert_eq!(result.unwrap(), snapshot);
            assert_eq!(transport.counts().0, before.0);
        } else {
            assert_eq!(
                result
                    .unwrap_err()
                    .downcast_ref::<VenueError>()
                    .unwrap()
                    .code,
                VenueErrorCode::ReconciliationRequired,
                "{fault}"
            );
            *transport.fault.lock() = "";
            assert!(
                trader.account_snapshot().await.is_err(),
                "conflict remains sticky"
            );
            assert!(trader.commit_history("run", "window", &snapshot).is_err());
        }
    }
}

#[tokio::test]
async fn complete_matches_detect_new_or_changed_history() {
    for fault in [
        "new_hash",
        "missing",
        "amount",
        "fee",
        "unknown_fee",
        "more",
        "reverse",
    ] {
        let (trader, transport, [hash, _]) = history_fixture("history_settled_zero").await;
        trader.begin_history("run", "window").unwrap();
        let snapshot = trader.account_snapshot().await.unwrap();
        trader.commit_history("run", "window", &snapshot).unwrap();
        let mut record = history_record(&transport.inner, &hash);
        let events = record["matches"].as_array_mut().unwrap();
        match fault {
            "new_hash" => events[1]["taker"]["hash"] = json!(format!("0x{}", "e".repeat(64))),
            "missing" => {
                events.pop();
            }
            "amount" => events[0]["taker"]["amount"] = json!("1"),
            "fee" => events[0]["taker"]["fee"]["amount"] = json!("1"),
            "unknown_fee" => {
                events[0]["taker"].as_object_mut().unwrap().remove("fee");
            }
            "more" => {
                let mut event = events[0].clone();
                event["executedAt"] = json!("2030-01-01T00:00:00Z");
                events.push(event);
            }
            "reverse" => events.reverse(),
            _ => unreachable!(),
        }
        record_history(&transport.inner, &hash, record);
        let result = trader.account_snapshot().await;
        if fault == "reverse" {
            assert_eq!(result.unwrap(), snapshot);
        } else if fault == "new_hash" {
            assert_eq!(
                result.unwrap_err().to_string(),
                "RECONCILIATION_REQUIRED:UNEXPLAINED_HISTORY"
            );
        } else {
            assert_eq!(
                result
                    .unwrap_err()
                    .downcast_ref::<VenueError>()
                    .unwrap()
                    .code,
                VenueErrorCode::ReconciliationRequired,
                "{fault}"
            );
        }
    }
    let (trader, transport, _) = history_fixture("history_settled_zero").await;
    trader.begin_history("run", "window").unwrap();
    let snapshot = trader.account_snapshot().await.unwrap();
    trader.commit_history("run", "window", &snapshot).unwrap();
    *transport.fault.lock() = "page_failure";
    assert!(trader.account_snapshot().await.is_err());
    *transport.fault.lock() = "";
    let reads = transport.counts();
    assert_eq!(trader.account_snapshot().await.unwrap(), snapshot);
    assert_eq!(
        transport.counts().0,
        reads.0,
        "transient failure must not discard committed members"
    );
}

/// Eleven independent declared markets, raw order/match DTOs and corresponding
/// receipt/registry ABI facts. Optional current-run transport is the original R16 one.
pub(crate) struct GroupTransport {
    source: Arc<HistoryTransport>,
    original: [String; 2],
    live: Option<Arc<dyn SyntheticTransport>>,
    pub(crate) calls: Lock<Vec<String>>,
    pub(crate) fault: Lock<&'static str>,
}
impl GroupTransport {
    fn hash(index: usize, zero: bool) -> String {
        format!("0x{:064x}", 10_000 + index * 2 + usize::from(zero))
    }
    fn token(index: usize, no: bool) -> u64 {
        10_000 + index as u64 * 100 + if no { 88 } else { 77 }
    }
    pub(crate) fn opening_cash(&self) -> U256 {
        U256::from(49_500_000_000_000_000_000u128)
    }
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let calls = self.calls.lock();
        (
            calls
                .iter()
                .filter(|p| {
                    p.strip_prefix("/markets/")
                        .and_then(|id| id.parse::<u64>().ok())
                        .is_some_and(|id| (1000..1011).contains(&id))
                        || p.starts_with("/categories/old-")
                })
                .count(),
            calls
                .iter()
                .filter(|p| {
                    (0..11).any(|i| {
                        p.as_str() == format!("/orders/{}", Self::hash(i, false))
                            || p.as_str() == format!("/orders/{}", Self::hash(i, true))
                    })
                })
                .count(),
            calls
                .iter()
                .filter(|p| p.starts_with("/orders/matches?") && !p.contains("orderHashes="))
                .count(),
        )
    }
    fn raw(&self, value: &mut Value, index: usize) {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields.iter_mut() {
                    match key.as_str() {
                        "marketId" => *value = json!(1000 + index),
                        "id" if value == &json!(1) => *value = json!(1000 + index),
                        "onChainId" | "tokenId" if value == "77" => {
                            *value = json!(Self::token(index, false).to_string())
                        }
                        "onChainId" | "tokenId" if value == "88" => {
                            *value = json!(Self::token(index, true).to_string())
                        }
                        "hash" if value == &json!(self.original[0]) => {
                            *value = json!(Self::hash(index, false))
                        }
                        "hash" if value == &json!(self.original[1]) => {
                            *value = json!(Self::hash(index, true))
                        }
                        "transactionHash" => {
                            let original = U256::from_str_radix(
                                value.as_str().unwrap().trim_start_matches("0x"),
                                16,
                            )
                            .unwrap()
                            .to::<usize>();
                            *value = json!(format!("0x{:064x}", 100_000 + index * 10 + original));
                        }
                        "categorySlug" => *value = json!(format!("old-{index}")),
                        _ => self.raw(value, index),
                    }
                }
            }
            Value::Array(values) => {
                for value in values {
                    self.raw(value, index);
                }
            }
            _ => {}
        }
    }
    fn receipt(&self, value: &mut Value, index: usize, tx: &str) {
        // Replace complete ABI words only; quantities and unrelated topics stay exact.
        for log in value["logs"].as_array_mut().unwrap() {
            for field in ["data", "topics"] {
                let encoded = serde_json::to_string(&log[field])
                    .unwrap()
                    .replace(
                        self.original[0].trim_start_matches("0x"),
                        Self::hash(index, false).trim_start_matches("0x"),
                    )
                    .replace(
                        &format!("{:064x}", 77),
                        &format!("{:064x}", Self::token(index, false)),
                    )
                    .replace(
                        &format!("{:064x}", 88),
                        &format!("{:064x}", Self::token(index, true)),
                    );
                log[field] = serde_json::from_str(&encoded).unwrap();
            }
            log["transactionHash"] = json!(tx);
        }
        value["transactionHash"] = json!(tx);
    }
}
impl SyntheticTransport for GroupTransport {
    fn auth_token(&self) -> String {
        self.source.auth_token()
    }
    fn sign(&self, order: &crate::service::predict_fun::Order) -> anyhow::Result<(B256, String)> {
        self.live
            .as_ref()
            .expect("history-only fixture cannot sign")
            .sign(order)
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        use alloy_sol_types::SolCall;
        if method == "eth_getTransactionReceipt" {
            let tx = params[0].as_str().unwrap();
            let number = U256::from_str_radix(tx.trim_start_matches("0x"), 16).unwrap();
            if number >= U256::from(100_000) && number < U256::from(100_110) {
                let number = number.to::<usize>() - 100_000;
                let mut receipt = self
                    .source
                    .rpc(method, &json!([format!("0x{:064x}", number % 10)]))?;
                self.receipt(&mut receipt, number / 10, tx);
                return Ok(receipt);
            }
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if data.starts_with(&format!(
                "0x{}",
                hex::encode(ExchangeRead::registryCall::SELECTOR)
            )) {
                let token = U256::from_str_radix(&data[data.len() - 64..], 16)
                    .unwrap()
                    .to::<u64>();
                for index in 0..11 {
                    for no in [false, true] {
                        if token == Self::token(index, no) {
                            return Ok(json!(format!(
                                "0x{:064x}{}",
                                Self::token(index, !no),
                                hex::encode(B256::repeat_byte(0xcc))
                            )));
                        }
                    }
                }
            }
            if data.starts_with("0x70a08231") {
                let cash = if let Some(live) = &self.live {
                    let value = live.rpc(method, params)?;
                    U256::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16)
                        .unwrap()
                } else {
                    U256::from(98) * U256::from(super::super::WEI)
                };
                return Ok(json!(format!("0x{:064x}", cash + self.opening_cash())));
            }
        }
        match &self.live {
            Some(live) => live.rpc(method, params),
            None => self.source.rpc(method, params),
        }
    }
    fn rest(
        &self,
        method: &Method,
        path: &str,
        bearer: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<String> {
        self.calls.lock().push(path.into());
        let fault = *self.fault.lock();
        if let Some(index) = path
            .strip_prefix("/markets/")
            .and_then(|id| id.parse::<usize>().ok())
            .and_then(|id| id.checked_sub(1000))
            .filter(|i| *i < 11)
        {
            let mut raw: Value =
                serde_json::from_str(&self.source.rest(method, "/markets/1", bearer, body)?)?;
            if index >= 5 {
                raw["data"]["outcomes"][0]["status"] = json!("LOST");
                raw["data"]["outcomes"][1]["status"] = json!("WON");
            }
            self.raw(&mut raw, index);
            return Ok(raw.to_string());
        }
        if let Some(index) = path
            .strip_prefix("/categories/old-")
            .and_then(|id| id.parse::<usize>().ok())
        {
            let mut raw: Value = serde_json::from_str(&self.source.rest(
                method,
                "/categories/sports",
                bearer,
                body,
            )?)?;
            if index >= 5 {
                raw["data"]["variantData"]["endPrice"] = json!(90);
            }
            if fault == "partial" && index == 10 {
                raw["data"]["variantData"]["priceFeedProvider"] = json!("OTHER");
            }
            return Ok(raw.to_string());
        }
        for index in 0..11 {
            for zero in [false, true] {
                if path == format!("/orders/{}", Self::hash(index, zero)) {
                    let mut raw: Value = serde_json::from_str(&self.source.rest(
                        method,
                        &format!("/orders/{}", self.original[usize::from(zero)]),
                        bearer,
                        body,
                    )?)?;
                    self.raw(&mut raw, index);
                    return Ok(raw.to_string());
                }
            }
        }
        if let Some(query) = path.strip_prefix("/orders/matches?") {
            let params: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
            let wanted = params.get("orderHashes").map(|v| v.as_ref());
            let mut events = Vec::new();
            for index in 0..11 {
                if wanted.is_some_and(|hash| hash != Self::hash(index, false)) {
                    continue;
                }
                for mut event in history_record(&self.source.inner, &self.original[0])["matches"]
                    .as_array()
                    .unwrap()
                    .clone()
                {
                    self.raw(&mut event, index);
                    events.push(event);
                }
            }
            if let Some(live) = &self.live {
                let raw: Value = serde_json::from_str(&live.rest(method, path, bearer, body)?)?;
                events.extend(raw["data"].as_array().unwrap().iter().cloned());
            }
            let page: usize = params.get("after").map(|v| v.parse().unwrap()).unwrap_or(0);
            let start = page * 2;
            return Ok(
                json!({"data": events.iter().skip(start).take(2).cloned().collect::<Vec<_>>(),
                "cursor": (start + 2 < events.len()).then(|| (page + 1).to_string())})
                .to_string(),
            );
        }
        match &self.live {
            Some(live) => live.rest(method, path, bearer, body),
            None => self.source.rest(method, path, bearer, body),
        }
    }
}

pub(crate) async fn group_fixture(
    current: bool,
) -> (
    PredictFunTrader,
    Arc<GroupTransport>,
    Option<Arc<crate::service::predict_fun::controlled::r16_fixture::Facts>>,
) {
    let (mut trader, source, original) = history_fixture("history_claimed_win").await;
    let (live, facts) = if current {
        let (new_trader, _, _, facts) =
            crate::service::predict_fun::controlled::r16_fixture::trader();
        trader = new_trader;
        (trader.client.synthetic.clone(), Some(facts))
    } else {
        (None, None)
    };
    let transport = Arc::new(GroupTransport {
        source,
        original,
        live,
        calls: Lock::new(vec![]),
        fault: Lock::new(""),
    });
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport.clone());
    {
        let mut context = trader.run_context.write();
        let context = context.as_mut().unwrap();
        context.budget_atoms = Some(U256::from(98) * U256::from(super::super::WEI));
        context.reconciled_orders = (0..11)
            .flat_map(|index| {
                [
                    GroupTransport::hash(index, false),
                    GroupTransport::hash(index, true),
                ]
            })
            .collect();
    }
    (trader, transport, facts)
}

fn canonical(mut snapshot: AccountSnapshot) -> AccountSnapshot {
    snapshot
        .settled_zero
        .sort_by(|left, right| left.token.cmp(&right.token));
    snapshot
        .claimed_win
        .sort_by(|left, right| left.token.cmp(&right.token));
    snapshot
}

#[tokio::test]
async fn eleven_targets_and_partial_eligibility_keep_strict_fallback() {
    for partial in [false, true] {
        let (trader, transport, _) = group_fixture(false).await;
        if partial {
            *transport.fault.lock() = "partial";
        }
        trader.begin_startup_history("run", "window").unwrap();
        let first = trader.account_snapshot().await.unwrap();
        assert!(first.positions_explained);
        assert_eq!((first.claimed_win.len(), first.settled_zero.len()), (5, 6));
        let cold = transport.counts();
        let pending = trader.account_snapshot().await.unwrap();
        assert_eq!(canonical(pending.clone()), canonical(first.clone()));
        let strict = transport.counts();
        assert_eq!(strict.0 - cold.0, 22);
        assert_eq!(
            strict.1, cold.1,
            "existing history_proven already saved details"
        );
        trader
            .commit_startup_history("run", "window", &pending)
            .unwrap();
        let mut intervals = Vec::new();
        for _ in 0..2 {
            let before = transport.counts();
            let start = transport.calls.lock().len();
            assert_eq!(
                canonical(trader.account_snapshot().await.unwrap()),
                canonical(first.clone())
            );
            let after = transport.counts();
            assert_eq!(after.0 - before.0, if partial { 2 } else { 0 });
            assert_eq!(after.1, before.1);
            assert_eq!(after.2 - before.2, 11);
            let routes = transport.calls.lock()[start..].iter().fold(
                std::collections::BTreeMap::<String, usize>::new(),
                |mut counts, path| {
                    *counts.entry(format!("GET {path}")).or_default() += 1;
                    counts
                },
            );
            intervals.push(routes);
        }
        for index in 0..11 {
            println!(
                "R18_TARGET market={} token={} payout={} eligible={}",
                1000 + index,
                GroupTransport::token(index, false),
                if index < 5 { 1 } else { 0 },
                !partial || index != 10
            );
        }
        println!(
            "R18_SCALE partial={partial} cold={cold:?} strict2={strict:?} hot2={:?} intervals={}",
            transport.counts(),
            serde_json::to_string(&intervals).unwrap()
        );
    }
}

#[tokio::test]
async fn observed_known_bindings_and_deployment_cannot_be_overwritten_by_hot_rows() {
    for fault in ["known_pair", "known_result", "deployment"] {
        let (mut trader, _, _) = history_fixture("history_settled_zero").await;
        trader.begin_startup_history("run", "window").unwrap();
        let snapshot = trader.account_snapshot().await.unwrap();
        trader
            .commit_startup_history("run", "window", &snapshot)
            .unwrap();
        if fault == "deployment" {
            Arc::get_mut(&mut trader.client).unwrap().deployment = &super::super::TESTNET;
        } else {
            let mut market = trader.client.market_for_token("77").unwrap();
            if fault == "known_pair" {
                market.outcomes[1].on_chain_id = "99".into();
            } else {
                market.outcomes[0].status = Some("WON".into());
            }
            trader.client.remember_market(&market);
        }
        let error = trader.account_snapshot().await.unwrap_err();
        let code = error.downcast_ref::<VenueError>().unwrap().code;
        assert_eq!(
            code,
            if fault == "deployment" {
                VenueErrorCode::AccountMismatch
            } else {
                VenueErrorCode::ReconciliationRequired
            },
            "{fault}"
        );
        assert!(trader
            .commit_startup_history("run", "window", &snapshot)
            .is_err());
    }
}

// R25 raw-response extension. Account/history remain the original parser.
struct R25PaidTransport {
    account: Arc<dyn SyntheticTransport>, cash: Arc<dyn SyntheticTransport>, paid: U256,
}
impl SyntheticTransport for R25PaidTransport {
    fn auth_token(&self) -> String { self.account.auth_token() }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_getBalance" { return Ok(json!(format!("0x{:x}", 3_000_000_000_000_000u64))); }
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
            if data.starts_with(&format!("0x{}", hex::encode(&alloy_primitives::keccak256("getCollectionId(bytes32,bytes32,uint256)")[..4])))
                || data.starts_with(&format!("0x{}", hex::encode(&alloy_primitives::keccak256("getPositionId(address,bytes32)")[..4]))) {
                return self.cash.rpc(method, params);
            }
            account_params[1] = json!("0x123");
        }
        self.account.rpc(method, &account_params)
    }
    fn rest(&self, method: &Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        let raw = self.account.rest(method, path, bearer, body)?;
        // Original historical DTO omitted this optional registry-proved condition.
        let mut value: Value = serde_json::from_str(&raw)?;
        fn bind_condition(value: &mut Value) {
            if let Some(object) = value.as_object_mut() {
                if object.contains_key("outcomes") && object.get("id") == Some(&json!(1)) {
                    object.insert("conditionId".into(), json!(B256::repeat_byte(0xcc)));
                }
                for child in object.values_mut() { bind_condition(child); }
            } else if let Some(array) = value.as_array_mut() {
                for child in array { bind_condition(child); }
            }
        }
        bind_condition(&mut value);
        Ok(value.to_string())
    }
}

pub(crate) async fn r25_paid_entry_fixture() -> (PredictFunTrader, Value,
    Arc<crate::service::predict_fun::controlled::r16_fixture::Facts>, [String; 2]) {
    paid_entry_for_restart(false).await
}

pub(crate) async fn paid_entry_for_restart(reusable: bool) -> (PredictFunTrader, Value,
    Arc<crate::service::predict_fun::controlled::r16_fixture::Facts>, [String; 2]) {
    use crate::service::predict_fun::controlled::r16_fixture::{self, RedemptionFixture, RedemptionStage};
    let (mut trader, _, hashes) = if reusable { rr_history_fixture().await }
        else { history_fixture("history_claimed_win").await };
    let history = trader.reconcile_account_history().await.unwrap();
    let explained = trader.explain_positions_mode(&history.totals, &HashMap::new(), U256::ZERO,
        manual_restart_1d6a::PositionRead::Startup).await.unwrap();
    let claim = &explained.claimed_win[0];
    let (cash_trader, _, _, cash_facts) = if reusable { r16_fixture::rr_trader() }
        else { r16_fixture::trader() };
    if reusable { assert_eq!(cash_trader.identity(), trader.identity()); }
    cash_facts.script_redemption(RedemptionFixture::for_target(RedemptionStage::After, 0xcc, claim.claim_atoms));
    let raw_account = trader.client.synthetic.as_ref().unwrap().clone();
    let raw_cash = cash_trader.client.synthetic.as_ref().unwrap().clone();
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(R25PaidTransport {
        account: raw_account, cash: raw_cash, paid: claim.claim_atoms,
    }));
    let mut market = trader.client.market_for_token(&claim.token).unwrap();
    market.condition_id = Some(B256::repeat_byte(0xcc));
    trader.client.remember_market(&market);
    let entry = json!({"market_id":market.id,"condition_id":market.condition_id.unwrap(),
        "yes_token":market.outcomes[0].on_chain_id,"no_token":market.outcomes[1].on_chain_id,"token":claim.token,
        "inventory_atoms":claim.inventory_atoms.to_string(),"payout_millionths":1000000,"payout_atoms":claim.claim_atoms.to_string(),
        "payment":{"source_index":0,"tx_hash":B256::repeat_byte(0xa0),"block_number":0x125,"block_hash":B256::repeat_byte(0xa2),
            "transaction_index":0,"cash_log_index":4}});
    trader.history_proven.write().clear();
    (trader, entry, cash_facts, hashes)
}

pub(crate) fn r25_cold_entry_trader(source: &PredictFunTrader, orders: &[String]) -> PredictFunTrader {
    let (mut trader, _) = super::tests::synthetic_trader("fills");
    Arc::get_mut(&mut trader.client).unwrap().synthetic = source.client.synthetic.clone();
    trader.run_context.write().as_mut().unwrap().reconciled_orders = orders.to_vec();
    trader
}

struct R25CashDriftTransport { inner: Arc<dyn SyntheticTransport>, delta: i8 }
impl SyntheticTransport for R25CashDriftTransport {
    fn auth_token(&self) -> String { self.inner.auth_token() }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if self.delta == 0 && method == "eth_getBlockReceipts" { return Ok(Value::Null); }
        let value = self.inner.rpc(method, params)?;
        if self.delta != 0 && method == "eth_call" && !["0x124", "0x125"].contains(&params[1].as_str().unwrap_or(""))
            && params[0]["data"].as_str().unwrap_or("").starts_with("0x70a08231") {
            let cash = U256::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap();
            let cash = if self.delta > 0 { cash + U256::from(1) } else { cash - U256::from(1) };
            return Ok(json!(format!("0x{cash:064x}")));
        }
        Ok(value)
    }
    fn rest(&self, method: &Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        self.inner.rest(method, path, bearer, body)
    }
}
pub(crate) fn r25_cash_drift_trader(source: &PredictFunTrader, orders: &[String], delta: i8) -> PredictFunTrader {
    let mut trader = r25_cold_entry_trader(source, orders);
    let inner = trader.client.synthetic.as_ref().unwrap().clone();
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(R25CashDriftTransport { inner, delta }));
    trader
}

#[tokio::test]
async fn ineligible_history_keeps_original_typed_official_failures() {
    for fault in [
        "http503",
        "transport",
        "schema",
        "category_http503",
        "category_schema",
    ] {
        let (trader, transport, _) = history_fixture("history_settled_zero").await;
        trader.begin_startup_history("run", "window").unwrap();
        *transport.fault.lock() = "legacy";
        let snapshot = trader.account_snapshot().await.unwrap();
        trader
            .commit_startup_history("run", "window", &snapshot)
            .unwrap();
        *transport.fault.lock() = fault;
        let before = transport.counts();
        let error = trader.account_snapshot().await.unwrap_err();
        assert!(transport.counts().0 > before.0);
        assert_eq!(
            error.downcast_ref::<VenueError>().unwrap().code,
            if fault.contains("schema") {
                VenueErrorCode::FactIncomplete
            } else {
                VenueErrorCode::ReadUnavailable
            },
            "{fault}"
        );
    }
}
