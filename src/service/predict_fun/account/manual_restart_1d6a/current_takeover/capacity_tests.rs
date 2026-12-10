//! CAP25 raw synthetic transport: no qualification/accounting implementation.
#[path = "capacity_tests/rr27_cash_pending.rs"]
mod rr27_cash_pending;
use super::*;
use crate::service::venue::OrderVenue;
use crate::service::predict_fun::account::RunContext;
use alloy_sol_types::SolCall;
tokio::task_local! { static CAP25_COUNTS: std::cell::Cell<(usize, usize)>; }

impl PredictFunTrader {
    pub(crate) async fn cap25_measure<T>(read: impl std::future::Future<Output = T>) -> (T, Option<Value>, Value) {
        CAP25_COUNTS.scope(std::cell::Cell::new((0, 0)), async {
            let started = std::time::Instant::now();
            let (result, receipt) = super::super::super::super::runtime_claims::current_takeover::capture(true, read, json!({})).await;
            let (rpc, rest) = CAP25_COUNTS.with(|counts| counts.get());
            (result, receipt, json!({"rpc":rpc,"rest":rest,"elapsed_ms":started.elapsed().as_millis(),"POST":0}))
        }).await
    }
}

struct CapacityTransport {
    history: Arc<dyn SyntheticTransport>,
    live: Arc<dyn SyntheticTransport>,
    originals: [String; 2],
    declared: usize,
    tokens: usize,
    class: String,
    fault: String,
    calls: parking_lot::Mutex<Vec<String>>,
}
impl CapacityTransport {
    fn hash(index: usize) -> String { format!("0x{:064x}", 30000 + index) }
    fn token(index: usize, no: bool) -> u64 { 1000 + index as u64 * 2 + u64::from(no) }
    fn net_case(&self) -> bool { ["equal", "oversold", "overflow"].contains(&self.fault.as_str()) }
    fn market_index(&self, index: usize) -> usize {
        if self.net_case() { 0 } else if self.fault == "shared_token" { index / 2 } else { index }
    }
    fn quantity(&self, index: usize) -> U256 {
        if self.fault == "overflow" { U256::MAX / U256::from(2) + U256::from(1) }
        else { U256::from(1_000_000_000_000_000_000u64) + U256::from(u64::from(self.fault == "oversold" && index == 1)) }
    }
    fn sell(&self, index: usize) -> bool { self.net_case() && self.fault != "overflow" && index == 1 }
    fn words(values: &[U256]) -> Value {
        json!(format!("0x{}", values.iter().map(|value| format!("{value:064x}")).collect::<String>()))
    }
    fn raw(&self, value: &mut Value, index: usize) {
        let market_index = self.market_index(index);
        match value {
            Value::Object(fields) => for (key, value) in fields.iter_mut() {
                match key.as_str() {
                    "marketId" => *value = json!(2000 + market_index),
                    "id" if value == &json!(1) => *value = json!(2000 + market_index),
                    "onChainId" | "tokenId" if value == "77" => *value = json!(Self::token(market_index, false).to_string()),
                    "onChainId" | "tokenId" if value == "88" => *value = json!(Self::token(market_index, true).to_string()),
                    "hash" if self.originals.iter().any(|hash| value == &json!(hash)) => *value = json!(Self::hash(index)),
                    "transactionHash" => {
                        let original = U256::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap().to::<usize>();
                        *value = json!(format!("0x{:064x}", 200000 + index * 10 + original));
                    }
                    "categorySlug" => *value = json!(format!("capacity-{index}")),
                    _ => self.raw(value, index),
                }
            },
            Value::Array(values) => for value in values { self.raw(value, index); },
            _ => {}
        }
    }
    fn zero(&self, index: usize) -> bool {
        self.class == "zero" || (self.class == "mixed" && index % 2 == 0)
    }
}
impl SyntheticTransport for CapacityTransport {
    fn auth_token(&self) -> String { self.live.auth_token() }
    fn sign(&self, _: &crate::service::predict_fun::Order) -> anyhow::Result<(B256, String)> {
        panic!("CAP25 history-only fixture must not sign")
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        let _ = CAP25_COUNTS.try_with(|counts| { let (rpc, rest) = counts.get(); counts.set((rpc + 1, rest)); });
        println!("CAP25_RAW_RPC {method}");
        if method == "eth_getBalance" { return Ok(json!(format!("0x{:x}", 4_984_148_700_000_000u64))); }
        if method == "eth_getTransactionReceipt" {
            let tx = params[0].as_str().unwrap();
            let number = U256::from_str_radix(tx.trim_start_matches("0x"), 16).unwrap().to::<usize>();
            if (200000..200000 + self.declared * 10).contains(&number) {
                let index = (number - 200000) / 10;
                let market_index = self.market_index(index);
                let mut receipt = self.history.rpc(method, &json!([format!("0x{:064x}", number % 10)]))?;
                for log in receipt["logs"].as_array_mut().unwrap() {
                    for field in ["data", "topics"] {
                        let encoded = serde_json::to_string(&log[field]).unwrap()
                            .replace(self.originals[0].trim_start_matches("0x"), Self::hash(index).trim_start_matches("0x"))
                            .replace(&format!("{:064x}", 77), &format!("{:064x}", Self::token(market_index, false)))
                            .replace(&format!("{:064x}", 88), &format!("{:064x}", Self::token(market_index, true)));
                        log[field] = serde_json::from_str(&encoded).unwrap();
                    }
                    log["transactionHash"] = json!(tx);
                }
                receipt["transactionHash"] = json!(tx);
                if self.net_case() {
                    let quantity = self.quantity(index);
                    let token = U256::from(Self::token(0, false));
                    let logs = receipt["logs"].as_array_mut().unwrap();
                    logs[0]["data"] = if self.sell(index) {
                        Self::words(&[token, U256::ZERO, quantity, quantity, U256::ZERO])
                    } else { Self::words(&[U256::ZERO, token, quantity, quantity, U256::ZERO]) };
                    logs[1]["data"] = Self::words(&[quantity]);
                    logs[2]["data"] = Self::words(&[token, quantity]);
                    if self.sell(index) {
                        logs[1]["topics"].as_array_mut().unwrap().swap(1, 2);
                        logs[2]["topics"].as_array_mut().unwrap().swap(2, 3);
                    }
                }
                return Ok(receipt);
            }
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if data.starts_with(&format!("0x{}", hex::encode(crate::service::predict_fun::account::ExchangeRead::registryCall::SELECTOR))) {
                let token = U256::from_str_radix(&data[data.len()-64..], 16).unwrap().to::<u64>();
                for index in 0..self.declared {
                    for no in [false, true] {
                        if token == Self::token(index, no) {
                            return Ok(json!(format!("0x{:064x}{}", Self::token(index, !no), hex::encode(B256::repeat_byte(0xcc)))));
                        }
                    }
                }
            }
            if data.starts_with("0x70a08231") {
                let cash = self.live.rpc(method, params)?;
                let cash = U256::from_str_radix(cash.as_str().unwrap().trim_start_matches("0x"), 16).unwrap();
                return Ok(json!(format!("0x{:064x}", cash + U256::from(49_500_000_000_000_000_000u128))));
            }
        }
        self.live.rpc(method, params)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        let _ = CAP25_COUNTS.try_with(|counts| { let (rpc, rest) = counts.get(); counts.set((rpc, rest + 1)); });
        assert_eq!(*method, reqwest::Method::GET, "CAP25 must not POST");
        self.calls.lock().push(path.into());
        println!("CAP25_RAW_REST {path}");
        if let Some(index) = path.strip_prefix("/markets/").and_then(|id| id.parse::<usize>().ok()).and_then(|id| id.checked_sub(2000)).filter(|index| *index < self.declared) {
            let mut value: Value = serde_json::from_str(&self.history.rest(method, "/markets/1", bearer, body)?)?;
            value["data"]["conditionId"] = json!(B256::repeat_byte(0xcc));
            if self.zero(index) {
                value["data"]["outcomes"][0]["status"] = json!("LOST");
                value["data"]["outcomes"][1]["status"] = json!("WON");
            }
            self.raw(&mut value, if self.fault == "shared_token" { index * 2 } else { index });
            return Ok(value.to_string());
        }
        if let Some(index) = path.strip_prefix("/categories/capacity-").and_then(|id| id.parse::<usize>().ok()) {
            let mut value: Value = serde_json::from_str(&self.history.rest(method, "/categories/sports", bearer, body)?)?;
            if self.zero(index) { value["data"]["variantData"]["endPrice"] = json!(90); }
            return Ok(value.to_string());
        }
        for index in 0..self.declared {
            if path == format!("/orders/{}", Self::hash(index)) {
                let original = &self.originals[usize::from(index >= self.tokens)];
                let mut value: Value = serde_json::from_str(&self.history.rest(method, &format!("/orders/{original}"), bearer, body)?)?;
                self.raw(&mut value, index);
                if self.net_case() {
                    let quantity = self.quantity(index).to_string();
                    value["data"]["amountFilled"] = json!(if index < self.tokens { quantity.clone() } else { "0".into() });
                    for field in ["makerAmount", "takerAmount"] { value["data"]["order"][field] = json!(quantity); }
                    value["data"]["order"]["side"] = json!(u8::from(self.sell(index)));
                }
                if index == 0 {
                    match self.fault.as_str() {
                        "owner" => value["data"]["order"]["maker"] = json!(alloy_primitives::Address::ZERO),
                        "hash" => value["data"]["order"]["hash"] = json!(format!("0x{:064x}", 999999)),
                        "token" => value["data"]["order"]["tokenId"] = json!("999999"),
                        "market" => value["data"]["marketId"] = json!(999999),
                        "open" => value["data"]["status"] = json!("OPEN"),
                        _ => {}
                    }
                }
                return Ok(value.to_string());
            }
        }
        if let Some(query) = path.strip_prefix("/orders/matches?") {
            let params: std::collections::HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
            let wanted = params.get("orderHashes").map(|v| v.as_ref());
            let mut events = Vec::new();
            for index in 0..self.tokens {
                if wanted.is_some_and(|hash| hash != Self::hash(index)) { continue; }
                for suffix in ["", "&after=1"] {
                    let raw: Value = serde_json::from_str(&self.history.rest(method, &format!("/orders/matches?orderHashes={}{}", self.originals[0], suffix), bearer, body)?)?;
                    for mut event in raw["data"].as_array().unwrap().clone() {
                        self.raw(&mut event, index);
                        match self.fault.as_str() {
                            "condition" => event["market"]["conditionId"] = json!(B256::repeat_byte(0xdd)),
                            "route" => event["market"]["isNegRisk"] = json!(true),
                            "side" => event["taker"]["quoteType"] = json!("Ask"),
                            "multi_token" if suffix != "" => event["taker"]["outcome"]["onChainId"] = json!(Self::token(index, true).to_string()),
                            "foreign" if index == 0 => event["taker"]["hash"] = json!(Self::hash(self.declared)),
                            _ => {}
                        }
                        if self.net_case() {
                            if suffix != "" { continue; }
                            let leg = &mut event["taker"];
                            leg["amount"] = json!(self.quantity(index).to_string());
                            leg["price"] = json!("1000000000000000000");
                            leg["fee"] = json!({"amount":"0","type":"SHARES"});
                            leg["quoteType"] = json!(if self.sell(index) { "Ask" } else { "Bid" });
                        }
                        events.push(event);
                    }
                }
            }
            // Raw pages stay below the existing reader cap; no budget is changed.
            let start = params.get("after").map(|cursor| cursor.parse::<usize>().unwrap()).unwrap_or(0);
            let end = (start + 8).min(events.len());
            if self.fault == "page" { return Ok(json!({"data":[],"cursor":"0"}).to_string()); }
            return Ok(json!({"data":events[start..end],"cursor":if end < events.len() {Some(end.to_string())} else {None}}).to_string());
        }
        self.live.rest(method, path, bearer, body)
    }
}

pub(crate) async fn capacity_fixture(declared_count: usize, token_count: usize, class: &str) -> (
    PredictFunTrader, Arc<crate::service::predict_fun::controlled::r16_fixture::Facts>, Vec<String>,
) {
    capacity_fault_fixture(declared_count, token_count, class, "").await
}

async fn capacity_fault_fixture(declared_count: usize, token_count: usize, class: &str, fault: &str) -> (
    PredictFunTrader, Arc<crate::service::predict_fun::controlled::r16_fixture::Facts>, Vec<String>,
) {
    assert!(token_count <= declared_count && ["zero", "retired", "mixed"].contains(&class));
    let (_, history, originals) = crate::service::predict_fun::account::startup_history_tests::history_fixture("history_claimed_win").await;
    let (mut trader, _, _, facts) = crate::service::predict_fun::controlled::r16_fixture::trader();
    let live = trader.client.synthetic.as_ref().unwrap().clone();
    let transport = Arc::new(CapacityTransport { history, live, originals, declared:declared_count, tokens:token_count, class:class.into(), fault:fault.into(), calls:Default::default() });
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport);
    let orders = (0..declared_count).map(CapacityTransport::hash).collect::<Vec<_>>();
    trader.run_context.write().as_mut().unwrap().reconciled_orders = orders.clone();
    (trader, facts, orders)
}

pub(crate) async fn capacity_context(declared: usize, tokens: usize, class: &str) -> anyhow::Result<(PredictFunTrader, RunContext, String)> {
    let (trader, _, orders) = capacity_fixture(declared, tokens, class).await;
    let (mut safety, binding, raw, _) = inputs();
    let identity = trader.identity();
    safety["account_identity"]["trading_address"] = json!(identity.trading_address);
    safety["account_identity"]["signer_address"] = json!(identity.signer_address);
    safety["declared_orders"] = json!(orders);
    let frame = json!({"kind":"btc5m-startup-observation/2", "intent_sha256":sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":sha256_hex(&canonical_lf(&safety)?), "safety_facts":safety, "binding":binding});
    let observation = RestartObservation::from_frame(&raw, &canonical_lf(&frame)?, &orders,
        Path::new("synthetic/account-read-config.json"), Path::new("synthetic/reconciliation-pass-1.json"), Utc::now())?;
    let budget = crate::config::run_parameters::StartupEquityIntent::from_raw(&raw)?.budget;
    let context = RunContext {
        confirmation:None, reconciled_orders:orders, rpc_url:Some(crate::service::predict_fun::account::parse_rpc_url("https://synthetic.invalid")?),
        budget_atoms:Some(budget), restart_approval:None, restart_observation:Some(observation),
    };
    Ok((trader, context, raw))
}

async fn observe_capacity(declared: usize, tokens: usize, class: &str) -> anyhow::Result<super::super::RestartReconcileRead> {
    let (trader, context, raw) = capacity_context(declared, tokens, class).await?;
    let settings = crate::config::startup_observation::RestartReadSettings::from_raw(&raw)?;
    let reader = ReadOnlyRestartReader::from_fixture(settings, context.restart_observation.clone().unwrap(), trader, context)?;
    reader.observe().await
}

#[tokio::test]
async fn cap25_raw_classes_and_boundaries() {
    for class in ["zero", "retired", "mixed"] {
        for count in [32, 40, 41, 50] {
            let read = observe_capacity(50, count, class).await.unwrap();
            let facts = &read.preparation()["current_takeover_facts"];
            let account = &facts["account_facts"];
            assert_eq!(account["settled_zero"].as_array().unwrap().len() + account["retired_history_claims"].as_array().unwrap().len(), count);
            if class == "zero" { assert!(account["retired_history_claims"].as_array().unwrap().is_empty()); }
            if class == "retired" { assert!(account["settled_zero"].as_array().unwrap().is_empty()); }
            println!("CAP25_RAW D=50 H={count} class={class} Q1_bytes={} SHA={}", canonical_lf(facts).unwrap().len(), sha256_hex(&canonical_lf(facts).unwrap()));
        }
    }
}

#[tokio::test]
async fn cap25_raw_member_rejections_and_shared_token_fills() {
    for (fault, expected) in [
        ("owner", "AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH"),
        ("hash", "AccountMismatch at reconcile_order: ORDER_IDENTITY_MISMATCH"),
        ("token", "AccountMismatch at rpc: TOKEN_MISMATCH"),
        ("market", "AccountMismatch at rpc: TOKEN_MISMATCH"),
        ("condition", "AccountMismatch at rpc: CONDITION_TOKEN_MISMATCH"),
        ("route", "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED"),
        ("side", "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED"),
        ("multi_token", "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED"),
        ("foreign", "RECONCILIATION_REQUIRED:UNEXPLAINED_HISTORY"),
        ("open", "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED"),
        ("page", "READ_UNAVAILABLE:PAGINATION_LOOP"),
        ("shared_token", ""),
    ] {
        let (source, _, orders) = capacity_fault_fixture(50, 40, "retired", fault).await;
        let (_, context, raw) = capacity_context(50, 40, "retired").await.unwrap();
        let settings = crate::config::startup_observation::RestartReadSettings::from_raw(&raw).unwrap();
        assert_eq!(orders, context.reconciled_orders);
        let reader = ReadOnlyRestartReader::from_fixture(settings, context.restart_observation.clone().unwrap(), source, context).unwrap();
        let result = reader.observe().await;
        if fault == "shared_token" {
            let read = result.unwrap();
            let rows = read.preparation()["current_takeover_facts"]["account_facts"]["retired_history_claims"].as_array().unwrap().clone();
            assert_eq!(rows.len(), 20, "two fully read orders per token, each with two fills");
            assert!(rows.iter().all(|row| row["inventory_atoms"] == "19800000000000000000"));
        } else {
            assert_eq!(result.err().unwrap().to_string(), expected, "fault={fault}");
        }
        println!("CAP25_MEMBER fault={fault} expected={expected}");
    }
}

#[test]
fn cap25_s3_byte_boundary_and_observation_raw_limit() {
    let (mut safety, binding, raw, declared) = inputs();
    let frame = json!({"kind":"btc5m-startup-observation/2", "intent_sha256":sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":sha256_hex(&canonical_lf(&safety).unwrap()), "safety_facts":safety, "binding":binding});
    assert!(bind(&safety, &binding, None, Utc::now()).is_ok());
    let mut orders = safety["declared_orders"].as_array().unwrap().clone();
    loop {
        let next = json!(format!("0x{:064x}", 50000 + orders.len()));
        orders.push(next);
        safety["declared_orders"] = json!(orders);
        if canonical_lf(&safety).unwrap().len() > 49152 {
            orders.pop();
            safety["declared_orders"] = json!(orders);
            break;
        }
    }
    let shortfall = 49152 - canonical_lf(&safety).unwrap().len();
    let original = safety["operator_confirmation"]["subject"].as_str().unwrap().to_string();
    let first = shortfall.min(64 - original.len());
    safety["operator_confirmation"]["subject"] = json!(format!("{original}{}", "a".repeat(first)));
    let original = safety["takeover_ref"].as_str().unwrap().to_string();
    safety["takeover_ref"] = json!(format!("{original}{}", "a".repeat(shortfall-first)));
    assert_eq!(canonical_lf(&safety).unwrap().len(), 49152);
    assert!(bind(&safety, &binding, None, Utc::now()).is_ok(), "same legal shape at S3 limit");
    safety["takeover_ref"] = json!(format!("{}a", safety["takeover_ref"].as_str().unwrap()));
    assert_eq!(canonical_lf(&safety).unwrap().len(), 49153);
    assert_eq!(bind(&safety, &binding, None, Utc::now()).err(), Some(Refusal::ApprovalDrift));
    let config = Path::new("synthetic/account-read-config.json");
    let output = Path::new("synthetic/reconciliation-pass-1.json");
    let bytes = canonical_lf(&frame).unwrap();
    assert!(RestartObservation::from_frame(&raw, &bytes, &declared, config, output, Utc::now()).is_ok());
    let mut oversized = bytes.clone();
    oversized.resize(65537, b' ');
    assert_eq!(oversized.len(), 65537);
    assert!(serde_json::from_slice::<Value>(&oversized).is_ok(), "same complete JSON shape; length is checked before canonicality");
    assert_eq!(RestartObservation::from_frame(&raw, &oversized, &declared, config, output, Utc::now()).err(), Some(Refusal::ApprovalDrift));
    println!("CAP25_BYTES S3=49152/49153 F2_small={} F2_oversize=65537", bytes.len());
}

#[tokio::test]
async fn cap25_declared_capacity_raw_40() {
    let read = observe_capacity(50, 40, "mixed").await;
    assert!(read.is_ok(), "legal D50/H40 must qualify: {:?}", read.err());
}

#[tokio::test]
async fn cap25_raw_net_equal_oversold_overflow() {
    for (fault, expected) in [("equal", ""), ("oversold", "HISTORICAL_INVENTORY_CONFLICT"),
        ("overflow", "HISTORICAL_INVENTORY_OVERFLOW")] {
        let (trader, _, orders) = capacity_fault_fixture(50, 2, "retired", fault).await;
        assert!(trader.history_proven.read().is_empty());
        let result = trader.reconcile_account_history().await;
        if fault == "equal" {
            assert!(result.unwrap().totals.is_empty(), "buy and sell cancel; zero-fill declarations add no row");
            let proven = trader.history_proven.read();
            assert_eq!(proven.len(), orders.len(), "all 50 declared orders really read, including 48 zero fills");
            assert_eq!(proven[&orders[0]].net_inventory, U256::from(1_000_000_000_000_000_000u64));
            assert_eq!(proven[&orders[1]].net_inventory, proven[&orders[0]].net_inventory);
            assert_eq!(proven[&orders[0]].side, crate::models::Side::Buy);
            assert_eq!(proven[&orders[1]].side, crate::models::Side::Sell);
        } else { assert_eq!(result.err().unwrap().to_string(), expected, "fault={fault}"); }
        println!("CAP25_NET fault={fault} expected={expected} proven_orders={} POST=0", trader.history_proven.read().len());
    }
}

#[test]
fn cap25_s3_duplicate_declaration_rejected() {
    let (mut safety, binding, _, _) = inputs();
    let duplicate = safety["declared_orders"][0].clone();
    safety["declared_orders"].as_array_mut().unwrap().push(duplicate);
    assert_eq!(bind(&safety, &binding, None, Utc::now()).err(), Some(Refusal::ApprovalDrift));
}
