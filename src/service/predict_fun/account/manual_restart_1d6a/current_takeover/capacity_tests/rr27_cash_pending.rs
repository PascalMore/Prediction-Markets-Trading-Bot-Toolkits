//! Public S2 zero-history and the same R16 live transport, test-only.
use super::*;
use crate::service::predict_fun::controlled::{r16_fixture, ControlledSyntheticTrace};
use crate::service::predict_fun::controlled::r16_fixture::Facts;

struct PublicCashTransport {
    history: Arc<CapacityTransport>,
    live: Arc<dyn SyntheticTransport>,
    response_dropped: std::sync::atomic::AtomicBool,
}

impl PredictFunTrader {
    pub(crate) async fn rr27_public_cash_fixture() -> (
        PredictFunTrader, Arc<Facts>, Arc<ControlledSyntheticTrace>, Vec<String>,
    ) {
        let fault = std::env::var("RR27_PUBLIC_RAW_FAULT").unwrap_or_default();
        Self::rr27_public_cash_fixture_for_fault(&fault).await
    }

    pub(crate) async fn rr27_public_cash_unknown_fixture() -> (Self, Arc<Facts>, Arc<ControlledSyntheticTrace>, Vec<String>) {
        Self::rr27_public_cash_fixture_for_fault("post-response-lost").await
    }

    async fn rr27_public_cash_fixture_for_fault(fault: &str) -> (Self, Arc<Facts>, Arc<ControlledSyntheticTrace>, Vec<String>) {
        assert!(["", "owner", "page", "receipt", "gas", "post-response-lost"].contains(&fault));
        let (_, history, originals) = crate::service::predict_fun::account::startup_history_tests::history_fixture("history_claimed_win").await;
        let (mut trader, _rpc, trace, facts) = r16_fixture::trader();
        let live = trader.client.synthetic.as_ref().unwrap().clone();
        let history = Arc::new(CapacityTransport {
            history, live: live.clone(), originals, declared: 2, tokens: 2,
            class: "zero".into(), fault: fault.into(), calls: Default::default(),
        });
        assert!(Arc::ptr_eq(&history.live, &live));
        let transport = Arc::new(PublicCashTransport { history, live, response_dropped: Default::default() });
        let orders = (0..2).map(CapacityTransport::hash).collect::<Vec<_>>();
        trader.run_context.write().as_mut().unwrap().reconciled_orders = orders.clone();
        Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport);
        (trader, facts, trace, orders)
    }
}

impl PublicCashTransport {
    fn pages(&self, transport: &dyn SyntheticTransport, query: &str,
             bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<Vec<Value>> {
        let mut rows = Vec::new();
        let mut cursor = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let path = format!("/orders/matches?{query}{}", cursor.as_ref().map(|c| format!("&after={c}")).unwrap_or_default());
            let raw: Value = serde_json::from_str(&transport.rest(&reqwest::Method::GET, &path, bearer, body)?)?;
            rows.extend(raw["data"].as_array().ok_or_else(|| anyhow::anyhow!("raw matches array"))?.iter().cloned());
            cursor = raw["cursor"].as_str().map(str::to_owned);
            let Some(next) = &cursor else { break };
            anyhow::ensure!(seen.insert(next.clone()) && seen.len() <= 128, "raw matches pagination");
        }
        Ok(rows)
    }
}

impl SyntheticTransport for PublicCashTransport {
    fn auth_token(&self) -> String { self.live.auth_token() }
    fn pending_post(&self) -> bool { self.live.pending_post() }
    fn sign(&self, order: &crate::service::predict_fun::Order) -> anyhow::Result<(B256, String)> {
        self.live.sign(order)
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_getTransactionReceipt" {
            let tx = params[0].as_str().unwrap();
            if let Ok(number) = U256::from_str_radix(tx.trim_start_matches("0x"), 16) {
                if number >= U256::from(200000) && number < U256::from(200020) {
                    if self.history.fault == "receipt" { return Ok(Value::Null); }
                    return self.history.rpc(method, params);
                }
            }
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            let registry = format!("0x{}", hex::encode(crate::service::predict_fun::account::ExchangeRead::registryCall::SELECTOR));
            if data.starts_with(&registry) && data.len() >= 64 {
                let token = U256::from_str_radix(&data[data.len()-64..],16).unwrap();
                if token >= U256::from(1000) && token <= U256::from(1003) {
                    return self.history.rpc(method,params);
                }
            }
        }
        // Delegate first to retain the original request checks and errors.
        let value = self.live.rpc(method, params)?;
        if method == "eth_getBalance" {
            if self.history.fault == "gas" { return Ok(json!("0x0")); }
            return Ok(json!(format!("0x{:x}", 3_000_000_000_000_000u64)));
        }
        // Every collateral/current-share read retains the same R16 cash anchor.
        Ok(value)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        if *method != reqwest::Method::GET {
            let response = self.live.rest(method, path, bearer, body)?;
            if self.history.fault == "post-response-lost" && *method == reqwest::Method::POST
                && path == "/orders"
                && !self.response_dropped.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                eprintln!("RR27_SYNTHETIC_POST_RESPONSE_LOST delegated_success=true response_bytes={}", response.len());
                anyhow::bail!("RR27 synthetic POST succeeded; response deliberately lost");
            }
            return Ok(response);
        }
        if let Some(query) = path.strip_prefix("/orders/matches?") {
            let params: Vec<_> = url::form_urlencoded::parse(query.as_bytes()).collect();
            let wanted = params.iter().find(|(key,_)| key == "orderHashes").map(|(_,value)| value.as_ref());
            let clean = url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(params.iter().filter(|(k,_)| k.as_ref() != "after").map(|(k,v)| (k.as_ref(),v.as_ref()))).finish();
            let mut rows = Vec::new();
            if wanted.is_none() || (0..2).any(|i| wanted == Some(CapacityTransport::hash(i).as_str())) {
                rows.extend(self.pages(self.history.as_ref(), &clean, bearer, body)?);
            }
            if wanted.is_none() || !(0..2).any(|i| wanted == Some(CapacityTransport::hash(i).as_str())) {
                rows.extend(self.pages(self.live.as_ref(), &clean, bearer, body)?);
            }
            let start = params.iter().find(|(key,_)| key == "after").map(|(_,value)| value.parse::<usize>()).transpose()?.unwrap_or(0);
            anyhow::ensure!(start <= rows.len() && start % 8 == 0, "unknown public cursor");
            let end = (start+8).min(rows.len());
            return Ok(json!({"data":rows[start..end],"cursor":if end<rows.len(){Some(end.to_string())}else{None}}).to_string());
        }
        let historical = (0..2).any(|i| path == format!("/orders/{}",CapacityTransport::hash(i))
            || path == format!("/markets/{}",2000+i) || path == format!("/categories/capacity-{i}"));
        if historical { self.history.rest(method,path,bearer,body) }
        else { self.live.rest(method,path,bearer,body) }
    }
}
