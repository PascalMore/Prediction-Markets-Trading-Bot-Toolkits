use super::*;
#[path = "capacity_tests.rs"]
pub(crate) mod capacity_tests;
pub(crate) use capacity_tests::capacity_fixture;
use std::path::Path;
use alloy_primitives::B256;
use crate::service::predict_fun::account::SyntheticTransport;
use std::sync::Arc;
use crate::service::predict_fun::PredictFunTrader;
use crate::service::venue::{VenueError, VenueErrorCode};

/// Raw DTO/RPC faults; the original reader still computes the qualification.
struct N25FaultTransport {
    inner: Arc<dyn SyntheticTransport>, fault: String,
    on_block: Option<Arc<dyn Fn() + Send + Sync>>,
    signs: Option<Arc<std::sync::atomic::AtomicUsize>>,
}
impl SyntheticTransport for N25FaultTransport {
    fn auth_token(&self) -> String { self.inner.auth_token() }
    fn sign(&self, order: &crate::service::predict_fun::Order) -> anyhow::Result<(B256, String)> {
        if let Some(signs) = &self.signs { signs.fetch_add(1, std::sync::atomic::Ordering::SeqCst); }
        self.inner.sign(order)
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_getBlockByNumber" {
            if let Some(on_block) = &self.on_block { on_block(); }
        }
        if self.fault == "machine_unknown" && method == "eth_getBlockByNumber" {
            return Err(VenueError::new(VenueErrorCode::ReadUnavailable, method, "UNKNOWN_BLOCK"));
        }
        let value = self.inner.rpc(method, params)?;
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if self.fault == "redeemable" && data.starts_with("0x00fdd58e") {
                return Ok(json!(format!("0x{:064x}", 1)));
            }
            if ["cash_plus", "cash_minus"].contains(&self.fault.as_str()) && data.starts_with("0x70a08231") {
                let cash = U256::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap();
                let cash = if self.fault == "cash_plus" { cash + U256::from(1) } else { cash - U256::from(1) };
                return Ok(json!(format!("0x{cash:064x}")));
            }
        }
        if self.fault == "gas_q1" && method == "eth_getBalance" {
            let gas = U256::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16).unwrap() + U256::from(1);
            return Ok(json!(format!("0x{gas:x}")));
        }
        Ok(value)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        let raw = self.inner.rest(method, path, bearer, body)?;
        let mut value: Value = serde_json::from_str(&raw)?;
        if self.fault == "pagination" && path.starts_with("/positions?") { value["cursor"] = json!("repeat"); }
        if path.starts_with("/orders/") && !path.starts_with("/orders/matches?") {
            if self.fault == "terminal_owner" { value["data"]["order"]["maker"] = json!(alloy_primitives::Address::ZERO); }
            if self.fault == "inflight" { value["data"]["status"] = json!("OPEN"); }
        }
        Ok(value.to_string())
    }
}

pub(crate) fn n25_fault_trader(source: &PredictFunTrader, orders: &[String], fault: &str) -> PredictFunTrader {
    let mut trader = crate::service::predict_fun::account::startup_history_tests::r25_cold_entry_trader(source, orders);
    let inner = trader.client.synthetic.as_ref().unwrap().clone();
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(N25FaultTransport { inner, fault: fault.into(), on_block: None, signs: None }));
    trader
}

pub(crate) fn n25_on_block(mut trader: PredictFunTrader, on_block: Arc<dyn Fn() + Send + Sync>, signs: Arc<std::sync::atomic::AtomicUsize>) -> PredictFunTrader {
    let inner = trader.client.synthetic.as_ref().unwrap().clone();
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(N25FaultTransport { inner, fault: String::new(), on_block: Some(on_block), signs: Some(signs) }));
    trader
}

/// Supply the condition binding omitted by the older economic-history fixture.
/// This changes raw DTO facts, not qualification or its success result.
struct CurrentGroupTransport(Arc<crate::service::predict_fun::account::startup_history_tests::GroupTransport>);
impl SyntheticTransport for CurrentGroupTransport {
    fn auth_token(&self) -> String { self.0.auth_token() }
    fn sign(&self, order: &crate::service::predict_fun::Order) -> anyhow::Result<(B256, String)> {
        self.0.sign(order)
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, crate::service::venue::VenueError> {
        if method == "eth_getBalance" {
            return Ok(json!(format!("0x{:x}", 4_984_148_700_000_000u64))); // Synthetic gas atoms.
        }
        self.0.rpc(method, params)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        let raw = self.0.rest(method, path, bearer, body)?;
        if path.strip_prefix("/markets/").and_then(|id| id.parse::<u64>().ok()).is_some_and(|id| (1000..1011).contains(&id)) {
            let mut value: Value = serde_json::from_str(&raw)?;
            value["data"]["conditionId"] = json!(B256::repeat_byte(0xcc));
            return Ok(value.to_string());
        }
        Ok(raw)
    }
}

pub(crate) async fn current_group_fixture() -> (
    crate::service::predict_fun::PredictFunTrader,
    Arc<crate::service::predict_fun::account::startup_history_tests::GroupTransport>,
    Arc<crate::service::predict_fun::controlled::r16_fixture::Facts>,
) {
    let (mut trader, transport, facts) = crate::service::predict_fun::account::startup_history_tests::group_fixture(true).await;
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(CurrentGroupTransport(transport.clone())));
    (trader, transport, facts.unwrap())
}

fn inputs() -> (Value, Value, String, Vec<String>) {
    let raw = super::super::tests::r25_raw();
    let mut value: Value = serde_json::from_str(&raw).unwrap();
    let approval = value[APPROVAL_KEY].clone();
    let now = Utc::now();
    let mut safety = json!({});
    for key in SAFETY {
        if let Some(value) = approval.get(*key) { safety[*key] = value.clone(); }
    }
    safety["schema_version"] = json!("btc5m-restart-safety-facts/3");
    safety["takeover_ref"] = json!("n25-takeover");
    safety["funds_ownership_confirmed"] = json!(true);
    safety["not_before"] = json!((now - chrono::Duration::minutes(1)).to_rfc3339());
    safety["expires_at"] = json!((now + chrono::Duration::minutes(5)).to_rfc3339());
    safety["source_evidence_sha256"] = json!([{"path":"operator.json", "sha256":"c".repeat(64)}]);
    safety["operator_confirmation"] = json!({"subject":"operator-1", "confirmed_at":now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        "scope":"CURRENT_FUNDS_KNOWN_ENTRANCES_TERMINAL_OBLIGATIONS"});
    let mut binding = json!({});
    for key in BINDING { binding[*key] = approval[*key].clone(); }
    let declared = serde_json::from_value(safety["declared_orders"].clone()).unwrap();
    value.as_object_mut().unwrap().remove(APPROVAL_KEY);
    value["strategies"]["limits"].as_object_mut().unwrap().remove("max_loss_usd");
    let mut full: Value = serde_json::from_str(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/tools/predictfun/btc5m-controlled-paper.json"))).unwrap();
    full.as_object_mut().unwrap().remove("controlled_paper");
    full["bot"]["enable_trading"] = json!(true);
    full["bot"]["mock_trading"] = json!(false);
    full["controlled_run"] = value["controlled_run"].clone();
    full["strategies"]["limits"] = value["strategies"]["limits"].clone();
    value = full;
    (safety, binding, String::from_utf8(canonical_lf(&value).unwrap()).unwrap(), declared)
}

#[test]
fn n25_schema_current_frame_and_closed_safety() {
    let (safety, binding, raw, declared) = inputs();
    let frame = json!({"kind":"btc5m-startup-observation/2", "intent_sha256":sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":sha256_hex(&canonical_lf(&safety).unwrap()), "safety_facts":safety, "binding":binding});
    let parse = |frame: &Value| RestartObservation::from_frame(&raw, &canonical_lf(frame).unwrap(), &declared,
        Path::new("synthetic/account-read-config.json"), Path::new("synthetic/reconciliation-pass-1.json"), Utc::now());
    assert!(bind(&safety, &binding, None, Utc::now()).is_ok(), "current safety");
    crate::config::startup_observation::RestartReadSettings::from_raw(&raw).expect("intent settings");
    assert!(parse(&frame).is_ok(), "new frame must not be rejected as legacy: {:?}", parse(&frame));
    for key in SAFETY {
        let mut broken = frame.clone();
        broken["safety_facts"].as_object_mut().unwrap().remove(*key);
        broken["safety_facts_sha256"] = json!(sha256_hex(&canonical_lf(&broken["safety_facts"]).unwrap()));
        assert!(parse(&broken).is_err(), "missing {key}");
    }
    for (key, value) in [("subject", json!("")), ("scope", json!("PAID")),
        ("confirmed_at", json!("2099-01-01T00:00:00.000Z"))] {
        let mut broken = frame.clone();
        broken["safety_facts"]["operator_confirmation"][key] = value;
        broken["safety_facts_sha256"] = json!(sha256_hex(&canonical_lf(&broken["safety_facts"]).unwrap()));
        assert!(parse(&broken).is_err());
    }
    for extra in ["startup_settlement_evidence", "unknown", "paid"] {
        let mut broken = safety.clone(); broken[extra] = json!(true);
        assert!(bind(&broken, &binding, None, Utc::now()).is_err());
    }
    for key in ["known_entrances_not_concurrent", "occupancy_known_clear", "funds_ownership_confirmed", "old_loss_latched", "other_hard_stop"] {
        for value in [Value::Null, json!("Unknown"), json!(!safety[key].as_bool().unwrap())] {
            let mut broken = safety.clone(); broken[key] = value;
            assert_eq!(bind(&broken, &binding, None, Utc::now()).unwrap_err(), Refusal::UnknownOccupancy);
        }
    }
    let mut broken = binding.clone(); broken["attempt_id"] = json!("other");
    assert!(bind(&safety, &broken, None, Utc::now()).is_err());
}
