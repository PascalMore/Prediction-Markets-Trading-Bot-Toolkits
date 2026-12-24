//! Public S2 zero-history and the same R16 live transport, test-only.
use super::*;
use crate::service::predict_fun::controlled::{r16_fixture, ControlledSyntheticTrace};
use crate::service::predict_fun::controlled::r16_fixture::Facts;

struct PublicCashTransport {
    history: Arc<CapacityTransport>,
    live: Arc<dyn SyntheticTransport>,
    response_dropped: std::sync::atomic::AtomicBool,
    unavailable_matches: Option<std::sync::OnceLock<String>>,
}

tokio::task_local! {
    static RR27_COUNTS: std::cell::RefCell<std::collections::BTreeMap<String, usize>>;
    static RR27_HISTORY_FAULT: &'static str;
}

fn rr27_count(key: String) {
    let _ = RR27_COUNTS.try_with(|counts| *counts.borrow_mut().entry(key).or_default() += 1);
}

impl PredictFunTrader {
    /// Snapshot the actual consumer without clearing either cache.
    pub(crate) fn rr27_history_cache(&self) -> Value {
        let mut bound = self.bound_orders.read().keys().cloned().collect::<Vec<_>>();
        let mut proven = self.history_proven.read().keys().cloned().collect::<Vec<_>>();
        bound.sort(); proven.sort();
        json!({"bound_orders":bound,"history_proven":proven})
    }

    pub(crate) async fn rr27_transport_measure<T>(read: impl std::future::Future<Output = T>) -> (T, Value) {
        RR27_COUNTS.scope(std::cell::RefCell::new(Default::default()), async {
            let result = read.await;
            (result, RR27_COUNTS.with(|counts| json!(*counts.borrow())))
        }).await
    }

    pub(crate) async fn rr27_history_fault<T>(fault: &'static str, read: impl std::future::Future<Output = T>) -> T {
        RR27_HISTORY_FAULT.scope(fault, read).await
    }

    pub(crate) fn rr27_final_facts_control(&self, facts: &Value) {
        let approval = self.run_context.read().as_ref().unwrap().restart_approval.clone().unwrap();
        let current = approval.current_takeover().unwrap();
        assert!(current.facts(facts["account_facts"].clone()).is_ok());
        for fault in ["missing", "extra", "duplicate"] {
            let mut changed = facts.clone();
            let rows = changed["account_facts"]["settled_zero"].as_array_mut().unwrap();
            assert_eq!(rows.len(), 2);
            if fault == "missing" { rows.pop(); }
            else {
                let mut row = rows[0].clone();
                if fault == "extra" { row["token"] = json!("999999"); }
                rows.push(row);
            }
            assert_eq!(current.facts(changed["account_facts"].clone()).unwrap_err(), Refusal::ApprovalDrift);
        }
    }

    /// Read only the installed seed consumer's non-secret input, never fixture expectations.
    pub(crate) fn rr27_seed_consumer_context(&self) -> Value {
        let context = self.run_context.read();
        let context = context.as_ref().unwrap();
        json!({"reconciled_orders":context.reconciled_orders,
            "budget_atoms":context.budget_atoms.map(|amount|amount.to_string())})
    }

    pub(crate) async fn rr27_public_cash_fixture() -> (
        PredictFunTrader, Arc<Facts>, Arc<ControlledSyntheticTrace>, Vec<String>,
    ) {
        let fault = std::env::var("RR27_PUBLIC_RAW_FAULT").unwrap_or_default();
        Self::rr27_public_cash_fixture_for_fault(&fault, false).await
    }

    pub(crate) async fn rr27_public_cash_unknown_fixture(unproven: bool) -> (Self, Arc<Facts>, Arc<ControlledSyntheticTrace>, Vec<String>) {
        Self::rr27_public_cash_fixture_for_fault("post-response-lost", unproven).await
    }

    async fn rr27_public_cash_fixture_for_fault(fault: &str, unproven: bool) -> (Self, Arc<Facts>, Arc<ControlledSyntheticTrace>, Vec<String>) {
        let (declared, class) = if fault == "mixed" {
            assert!(!unproven);
            (4, "mixed")
        } else {
            assert!(["", "owner", "page", "receipt", "gas", "post-response-lost"].contains(&fault));
            (2, "zero")
        };
        let (prior, history, originals) = crate::service::predict_fun::account::startup_history_tests::rr_history_fixture().await;
        let (mut trader, _rpc, trace, facts) = r16_fixture::rr_trader();
        assert_eq!(prior.identity(), trader.identity());
        let live = trader.client.synthetic.as_ref().unwrap().clone();
        let history = Arc::new(CapacityTransport {
            history, live: live.clone(), originals, declared, tokens: declared,
            class: class.into(), fault: fault.into(), calls: Default::default(),
        });
        assert!(Arc::ptr_eq(&history.live, &live));
        let transport = Arc::new(PublicCashTransport {
            history, live, response_dropped: Default::default(),
            unavailable_matches: unproven.then(std::sync::OnceLock::new),
        });
        let orders = (0..declared).map(CapacityTransport::hash).collect::<Vec<_>>();
        trader.run_context.write().as_mut().unwrap().reconciled_orders = orders.clone();
        Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport);
        (trader, facts, trace, orders)
    }
}

impl PublicCashTransport {
    fn pages(&self, source: &str, transport: &dyn SyntheticTransport, query: &str,
             bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<Vec<Value>> {
        let mut rows = Vec::new();
        let mut cursor = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let path = format!("/orders/matches?{query}{}", cursor.as_ref().map(|c| format!("&after={c}")).unwrap_or_default());
            let raw: Value = serde_json::from_str(&transport.rest(&reqwest::Method::GET, &path, bearer, body)?)?;
            rr27_count(format!("delegate_matches:{}:{}", source,
                url::form_urlencoded::parse(query.as_bytes()).find(|(key,_)| key == "orderHashes").map(|(_,value)|value.into_owned()).unwrap_or_else(||"global".into())));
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
        rr27_count(format!("rpc_request:{method}"));
        let result = self.rpc_inner(method, params);
        if result.is_ok() { rr27_count(format!("rpc_success:{method}")); }
        result
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        let key = if let Some(query) = path.strip_prefix("/orders/matches?") {
            format!("matches:{}", url::form_urlencoded::parse(query.as_bytes())
                .find(|(key,_)|key=="orderHashes").map(|(_,value)|value.into_owned()).unwrap_or_else(||"global".into()))
        } else { path.to_owned() };
        rr27_count(format!("rest_request:{method}:{key}"));
        let result = self.rest_inner(method, path, bearer, body);
        if result.is_ok() { rr27_count(format!("rest_success:{method}:{key}")); }
        result
    }
}

impl PublicCashTransport {
    fn rpc_inner(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_getTransactionReceipt" {
            let tx = params[0].as_str().unwrap();
            if let Ok(number) = U256::from_str_radix(tx.trim_start_matches("0x"), 16) {
                let end = 200000 + self.history.declared * 10;
                if number >= U256::from(200000) && number < U256::from(end) {
                    if self.history.fault == "receipt" { return Ok(Value::Null); }
                    let receipt = self.history.rpc(method, params)?;
                    if self.history.class == "mixed" {
                        assert!(!receipt.is_null());
                        let index = (number.to::<usize>() - 200000) / 10;
                        rr27_count(format!("mixed_receipt:{index}"));
                    }
                    return Ok(receipt);
                }
            }
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            let registry = format!("0x{}", hex::encode(crate::service::predict_fun::account::ExchangeRead::registryCall::SELECTOR));
            if data.starts_with(&registry) && data.len() >= 64 {
                let token = U256::from_str_radix(&data[data.len()-64..],16).unwrap();
                let end = CapacityTransport::token(self.history.tokens, false);
                if token >= U256::from(1000) && token < U256::from(end) {
                    return self.history.rpc(method,params);
                }
            }
        }
        // Delegate first to retain the original request checks and errors.
        let value = self.live.rpc(method, params)?;
        if method == "eth_getBalance" {
            if self.history.fault == "gas" { return Ok(json!("0x0")); }
            let fault = RR27_HISTORY_FAULT.try_with(|fault| *fault).unwrap_or("");
            if matches!(fault, "r27-low-gas" | "r27-gas-drift") {
                let atoms = if fault == "r27-low-gas" {
                    1_999_999_999_999_999u64
                } else {
                    3_000_000_000_000_001u64
                };
                rr27_count(fault.into());
                return Ok(json!(format!("0x{atoms:x}")));
            }
            return Ok(json!(format!("0x{:x}", 3_000_000_000_000_000u64)));
        }
        // Every collateral/current-share read retains the same R16 cash anchor.
        Ok(value)
    }
    fn rest_inner(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        if *method != reqwest::Method::GET {
            let response = self.live.rest(method, path, bearer, body)?;
            if self.history.fault == "post-response-lost" && *method == reqwest::Method::POST
                && path == "/orders"
                && !self.response_dropped.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                if let Some(target) = &self.unavailable_matches {
                    let hash = body.unwrap()["data"]["order"]["hash"].as_str().unwrap();
                    assert!(!(0..self.history.declared).any(|i| CapacityTransport::hash(i) == hash));
                    target.set(hash.to_owned()).unwrap();
                }
                eprintln!("RR27_SYNTHETIC_POST_RESPONSE_LOST delegated_success=true response_bytes={}", response.len());
                anyhow::bail!("RR27 synthetic POST succeeded; response deliberately lost");
            }
            return Ok(response);
        }
        if let Some(query) = path.strip_prefix("/orders/matches?") {
            let params: Vec<_> = url::form_urlencoded::parse(query.as_bytes()).collect();
            let wanted = params.iter().find(|(key,_)| key == "orderHashes").map(|(_,value)| value.as_ref());
            // Lose only this hash's match proof, never its cumulative order or account facts.
            if let Some(hash) = self.unavailable_matches.as_ref().and_then(|slot| slot.get()) {
                if wanted == Some(hash.as_str()) {
                    rr27_count(format!("unavailable_matches:{hash}"));
                    anyhow::bail!("RR27 synthetic match page unavailable");
                }
            }
            let clean = url::form_urlencoded::Serializer::new(String::new())
                .extend_pairs(params.iter().filter(|(k,_)| k.as_ref() != "after").map(|(k,v)| (k.as_ref(),v.as_ref()))).finish();
            let mut rows = Vec::new();
            let historical = (0..self.history.declared)
                .any(|i| wanted == Some(CapacityTransport::hash(i).as_str()));
            let fault = RR27_HISTORY_FAULT.try_with(|fault| *fault).unwrap_or("");
            if wanted.is_none() || historical {
                rows.extend(self.pages("history", self.history.as_ref(), &clean, bearer, body)?);
                if wanted.is_none() && self.history.class == "mixed" {
                    // Permute whole order groups, never legs within a hash, D or Q1.
                    assert_eq!(rows.len(), 8);
                    for (i, row) in rows.iter().enumerate() {
                        assert_eq!(row["taker"]["hash"], CapacityTransport::hash(i / 2));
                    }
                    if fault == "mixed-order" {
                        rows.rotate_left(4);
                        assert_eq!(rows[0]["taker"]["hash"], CapacityTransport::hash(2));
                        rr27_count("mixed_global_permuted".into());
                    } else {
                        rr27_count("mixed_global_original".into());
                    }
                }
            }
            if wanted.is_none() || !historical {
                rows.extend(self.pages("live", self.live.as_ref(), &clean, bearer, body)?);
            }
            // Negative controls change delegated matches, never the successful fixture.
            if fault == "missing-leg" && wanted == Some(CapacityTransport::hash(0).as_str()) { rows.pop(); }
            if wanted.is_none() && matches!(fault, "extra-hash" | "duplicate-event") {
                let mut row = rows[0].clone();
                if fault == "extra-hash" {
                    row["taker"]["hash"] = json!(CapacityTransport::hash(2));
                    row["transactionHash"] = json!(format!("0x{:064x}", 999999));
                }
                rows.push(row);
            }
            let start = params.iter().find(|(key,_)| key == "after").map(|(_,value)| value.parse::<usize>()).transpose()?.unwrap_or(0);
            anyhow::ensure!(start <= rows.len() && start % 8 == 0, "unknown public cursor");
            let end = (start+8).min(rows.len());
            return Ok(json!({"data":rows[start..end],"cursor":if end<rows.len(){Some(end.to_string())}else{None}}).to_string());
        }
        let historical = (0..self.history.declared).any(|i| path == format!("/orders/{}",CapacityTransport::hash(i))
            || path == format!("/markets/{}",2000+i) || path == format!("/categories/capacity-{i}"));
        if historical { self.history.rest(method,path,bearer,body) }
        else { self.live.rest(method,path,bearer,body) }
    }
}
