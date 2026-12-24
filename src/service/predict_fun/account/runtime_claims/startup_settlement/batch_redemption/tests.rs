//! Portable real receipt regressions and explicitly synthetic full-proof contexts.
mod direct;
pub(crate) use direct::{d25_entry_fixture, d25_fault_trader};
use super::*;
use crate::service::predict_fun::account::{startup_history_tests, SyntheticTransport};
use crate::service::predict_fun::controlled::r16_fixture;

fn binding() -> Value {
    serde_json::from_str(include_str!("../fixtures/batch_redemption/binding.json")).unwrap()
}
fn target(row: &Value) -> CashTarget {
    CashTarget {
        condition: row["condition_id"].as_str().unwrap().parse().unwrap(),
        token: row["token"].as_str().unwrap().parse().unwrap(),
        quantity: row["quantity_atoms"].as_str().unwrap().parse().unwrap(),
        payout: row["payout_atoms"].as_str().unwrap().parse().unwrap(),
    }
}
fn transaction(raw: &Value) -> CashTransaction {
    let index = number(&raw["transactionIndex"]).unwrap() as usize;
    let mut txs = vec![B256::ZERO; index + 1];
    txs[index] = field(&raw["transactionHash"], "TX").unwrap();
    let header = CashHeader {
        number: number(&raw["blockNumber"]).unwrap(),
        hash: field(&raw["blockHash"], "BLOCK").unwrap(),
        parent: B256::ZERO,
        bloom: Default::default(),
        txs,
    };
    CashTransaction {
        block_number: header.number,
        block_hash: header.hash,
        tx: header.txs[index],
        receipt: parse_receipt(raw, &header, index).unwrap(),
    }
}
const REAL: [&str; 7] = [
    include_str!("../fixtures/batch_redemption/receipt-4770752.json"),
    include_str!("../fixtures/batch_redemption/receipt-4772289.json"),
    include_str!("../fixtures/batch_redemption/receipt-4822176.json"),
    include_str!("../fixtures/batch_redemption/receipt-4846323.json"),
    include_str!("../fixtures/batch_redemption/receipt-4869652.json"),
    include_str!("../fixtures/batch_redemption/receipt-4870190.json"),
    include_str!("../fixtures/batch_redemption/receipt-4876308.json"),
];

struct Codes {
    calls: Arc<parking_lot::Mutex<Vec<Value>>>,
}
impl SyntheticTransport for Codes {
    fn auth_token(&self) -> String {
        "synthetic".into()
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        assert_eq!(method, "eth_getCode");
        self.calls.lock().push(params.clone());
        Ok(binding()[if params[0] == json!(HELPER) {
            "helper"
        } else {
            "ctf"
        }]["runtime"]
            .clone())
    }
    fn rest(
        &self,
        _: &reqwest::Method,
        _: &str,
        _: Option<&str>,
        _: Option<&Value>,
    ) -> anyhow::Result<String> {
        anyhow::bail!("no REST")
    }
}
fn code_trader() -> (PredictFunTrader, Arc<parking_lot::Mutex<Vec<Value>>>) {
    let (mut trader, _) = crate::service::predict_fun::account::tests::synthetic_trader("fills");
    let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(Codes {
        calls: calls.clone(),
    }));
    (trader, calls)
}
#[tokio::test]
async fn b25_real_full_receipts_cold_code_path() {
    let owner = "0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2"
        .parse()
        .unwrap();
    let (usdt, ctf, _) = assets(56, false, false);
    let fixtures = binding();
    for (ordinal, text) in REAL.iter().enumerate() {
        let row = &fixtures["inputs"][ordinal];
        assert_eq!(
            super::super::super::super::manual_restart_1d6a::sha256_hex(text.as_bytes()),
            row["extracted_receipt_sha256"].as_str().unwrap()
        );
        let raw: Value = serde_json::from_str(text).unwrap();
        let (trader, calls) = code_trader();
        STARTUP_PROOF_BUDGET
            .scope(
                RefCell::new(Budget {
                    counters: Counters::default(),
                    started: Instant::now(),
                }),
                async {
                    let tx = transaction(&raw);
                    let target = target(row);
                    bind_block(
                        tx.block_number,
                        raw["transactionIndex"].as_str().map(|_| 1).unwrap(),
                    )
                    .unwrap();
                    let chain = ChainRead {
                        trader: &trader,
                        block: format!("{:#x}", tx.block_number),
                        hash: tx.block_hash,
                        timestamp: U256::ZERO,
                    };
                    let result = cold_redemption_legs(&chain, &tx, &[&target], owner, usdt, ctf)
                        .await
                        .unwrap();
                    assert_eq!(
                        result.leg(0),
                        Some((
                            row["cash_log_index"].as_u64().unwrap(),
                            U256::from(row["index_set"].as_u64().unwrap())
                        ))
                    );
                    assert_eq!(calls.lock().len(), 2);
                    assert!(calls
                        .lock()
                        .iter()
                        .all(|params| params[1] == format!("{:#x}", tx.block_number)));
                    println!(
                        "B25_REAL_COLD market={} logs={} code=2 F={:?}",
                        row["market_id"],
                        tx.receipt.logs.len(),
                        result.leg(0)
                    );
                },
            )
            .await;
    }
}

fn log<E: SolEvent>(receipt: &Value, index: u64, address: Address, event: E) -> Value {
    let data = event.encode_log_data();
    json!({"address":address,"topics":data.topics(),"data":data.data,"logIndex":format!("{index:#x}"),"removed":false,
        "blockNumber":receipt["blockNumber"],"blockHash":receipt["blockHash"],"transactionHash":receipt["transactionHash"],"transactionIndex":receipt["transactionIndex"]})
}
fn request(
    receipt: &Value,
    logs: &mut Vec<Value>,
    user: Address,
    conditions: Vec<B256>,
    ids: Vec<U256>,
    amounts: Vec<U256>,
    payouts: Vec<U256>,
) -> u64 {
    let (usdt, ctf, _) = assets(56, false, false);
    let mut push = |address, event: alloy_primitives::LogData| {
        let index = logs.len() as u64;
        logs.push(json!({"address":address,"topics":event.topics(),"data":event.data,"logIndex":format!("{index:#x}"),"removed":false,
            "blockNumber":receipt["blockNumber"],"blockHash":receipt["blockHash"],"transactionHash":receipt["transactionHash"],"transactionIndex":receipt["transactionIndex"]}));
        index
    };
    if ids.len() == 1 {
        push(
            ctf,
            TransferSingle {
                operator: HELPER,
                from: user,
                to: HELPER,
                id: ids[0],
                value: amounts[0],
            }
            .encode_log_data(),
        );
    } else {
        push(
            ctf,
            TransferBatch {
                operator: HELPER,
                from: user,
                to: HELPER,
                ids: ids.clone(),
                values: amounts.clone(),
            }
            .encode_log_data(),
        );
    }
    for j in 0..ids.len() {
        if !amounts[j].is_zero() {
            push(
                ctf,
                TransferSingle {
                    operator: HELPER,
                    from: HELPER,
                    to: Address::ZERO,
                    id: ids[j],
                    value: amounts[j],
                }
                .encode_log_data(),
            );
        }
        if !payouts[j].is_zero() {
            push(
                usdt,
                Transfer {
                    from: ctf,
                    to: HELPER,
                    value: payouts[j],
                }
                .encode_log_data(),
            );
        }
        push(
            ctf,
            PayoutRedemption {
                redeemer: HELPER,
                collateralToken: usdt,
                parentCollectionId: B256::ZERO,
                conditionId: conditions[j],
                indexSets: vec![U256::from(1)],
                payout: payouts[j],
            }
            .encode_log_data(),
        );
    }
    let total = payouts
        .iter()
        .copied()
        .fold(U256::ZERO, |sum, p| sum.checked_add(p).unwrap());
    let index = if total.is_zero() {
        u64::MAX
    } else {
        push(
            usdt,
            Transfer {
                from: HELPER,
                to: user,
                value: total,
            }
            .encode_log_data(),
        )
    };
    push(
        HELPER,
        Terminal {
            user,
            isYieldBearing: false,
            isNegRisk: false,
            conditionIds: conditions,
            indexSets: vec![U256::from(1); ids.len()],
            amounts,
            payouts,
        }
        .encode_log_data(),
    );
    index
}
fn synthetic_receipt(
    receipt: &Value,
    owner: Address,
    token: U256,
    quantity: U256,
    payout: U256,
) -> (Value, u64) {
    let other = Address::repeat_byte(0x45);
    let condition = B256::repeat_byte(0xcc);
    let mut logs = Vec::new();
    request(
        receipt,
        &mut logs,
        other,
        vec![condition, B256::repeat_byte(0xdd)],
        vec![token, U256::from(888)],
        vec![quantity, quantity],
        vec![payout, payout],
    );
    let target_index = request(
        receipt,
        &mut logs,
        owner,
        vec![condition],
        vec![token],
        vec![quantity],
        vec![payout],
    );
    request(
        receipt,
        &mut logs,
        Address::repeat_byte(0x46),
        vec![condition],
        vec![token],
        vec![quantity],
        vec![payout],
    );
    // Unrelated event physically interleaved; it does not rewrite chain identities.
    let unrelated = log(
        receipt,
        3,
        Address::repeat_byte(0x47),
        Transfer {
            from: other,
            to: Address::repeat_byte(0x48),
            value: U256::from(1),
        },
    );
    for event in &mut logs[3..] {
        event["logIndex"] = json!(format!("{:#x}", number(&event["logIndex"]).unwrap() + 1));
    }
    logs.insert(3, unrelated);
    let mut result = receipt.clone();
    result["logs"] = json!(logs);
    (result, target_index + 1)
}
struct BatchTransport {
    inner: Arc<dyn SyntheticTransport>,
    facts: Arc<r16_fixture::Facts>,
    owner: Address,
    token: U256,
    quantity: U256,
    payout: U256,
    fault: &'static str,
}
impl SyntheticTransport for BatchTransport {
    fn auth_token(&self) -> String {
        self.inner.auth_token()
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_getCode" {
            self.facts.rpc_calls.lock().unwrap().push(method.into());
            if self.fault == "code" {
                return Ok(json!("0x00"));
            }
            return Ok(binding()[if params[0] == json!(HELPER) {
                "helper"
            } else {
                "ctf"
            }]["runtime"]
                .clone());
        }
        let mut result = self.inner.rpc(method, params)?;
        let mutate = |receipt: &mut Value| {
            let (mut raw, _) =
                synthetic_receipt(receipt, self.owner, self.token, self.quantity, self.payout);
            if self.fault == "H" {
                raw["logs"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|log| log["address"] != json!(HELPER));
            }
            if self.fault == "unattributed" {
                let (usdt, _, _) = assets(56, false, false);
                let index = raw["logs"].as_array().unwrap().len() as u64;
                raw["logs"].as_array_mut().unwrap().push(log(
                    receipt,
                    index,
                    usdt,
                    Transfer {
                        from: Address::repeat_byte(0x49),
                        to: self.owner,
                        value: U256::from(1),
                    },
                ));
            }
            *receipt = raw;
        };
        if method == "eth_getBlockReceipts" {
            for receipt in result.as_array_mut().unwrap() {
                mutate(receipt);
            }
        }
        if method == "eth_getTransactionReceipt" && params[0] == json!(B256::repeat_byte(0xa0)) {
            mutate(&mut result);
        }
        Ok(result)
    }
    fn rest(
        &self,
        method: &reqwest::Method,
        path: &str,
        bearer: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<String> {
        self.inner.rest(method, path, bearer, body)
    }
}

/// Synthetic full chain context. Real fixtures above never get invented headers/balances.
pub(crate) async fn b25_entry_fixture() -> (
    PredictFunTrader,
    Value,
    Arc<r16_fixture::Facts>,
    [String; 2],
) {
    entry_fixture("").await
}
struct EntryFault {
    inner: Arc<dyn SyntheticTransport>,
    fault: &'static str,
}
impl SyntheticTransport for EntryFault {
    fn auth_token(&self) -> String {
        self.inner.auth_token()
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        let mut value = self.inner.rpc(method, params)?;
        if self.fault == "code" && method == "eth_getCode" {
            return Ok(json!("0x00"));
        }
        let damage = |receipt: &mut Value| {
            receipt["logs"]
                .as_array_mut()
                .unwrap()
                .retain(|log| log["address"] != json!(HELPER));
        };
        if self.fault == "H" {
            if method == "eth_getBlockReceipts" {
                for receipt in value.as_array_mut().unwrap() {
                    damage(receipt);
                }
            }
            if method == "eth_getTransactionReceipt" && params[0] == json!(B256::repeat_byte(0xa0))
            {
                damage(&mut value);
            }
        }
        Ok(value)
    }
    fn rest(
        &self,
        method: &reqwest::Method,
        path: &str,
        bearer: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<String> {
        self.inner.rest(method, path, bearer, body)
    }
}
pub(crate) fn b25_fault_trader(
    source: &PredictFunTrader,
    orders: &[String],
    fault: &'static str,
) -> PredictFunTrader {
    let mut trader = startup_history_tests::r25_cold_entry_trader(source, orders);
    let inner = trader.client.synthetic.as_ref().unwrap().clone();
    Arc::get_mut(&mut trader.client).unwrap().synthetic =
        Some(Arc::new(EntryFault { inner, fault }));
    trader
}
async fn entry_fixture(
    fault: &'static str,
) -> (
    PredictFunTrader,
    Value,
    Arc<r16_fixture::Facts>,
    [String; 2],
) {
    batch_entry(fault, false).await
}

impl PredictFunTrader {
    pub(crate) async fn rr26_batch_entry() -> (Self, Value, Arc<r16_fixture::Facts>, [String; 2]) {
        batch_entry("", true).await
    }
}

async fn batch_entry(fault: &'static str, reusable: bool)
    -> (PredictFunTrader, Value, Arc<r16_fixture::Facts>, [String; 2]) {
    let (mut trader, mut entry, facts, hashes) =
        startup_history_tests::paid_entry_for_restart(reusable).await;
    let owner = trader.trading_address();
    let token = entry["token"].as_str().unwrap().parse().unwrap();
    let quantity = entry["inventory_atoms"].as_str().unwrap().parse().unwrap();
    let payout = entry["payout_atoms"].as_str().unwrap().parse().unwrap();
    let stub = json!({"blockNumber":"0x125","blockHash":B256::repeat_byte(0xa2),"transactionHash":B256::repeat_byte(0xa0),"transactionIndex":"0x0"});
    let (_, index) = synthetic_receipt(&stub, owner, token, quantity, payout);
    entry["payment"]["cash_log_index"] = json!(index);
    let inner = trader.client.synthetic.as_ref().unwrap().clone();
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(BatchTransport {
        inner,
        facts: facts.clone(),
        owner,
        token,
        quantity,
        payout,
        fault,
    }));
    (trader, entry, facts, hashes)
}
async fn verify(fault: &'static str) -> anyhow::Result<Value> {
    let (trader, entry, _, _) = entry_fixture(fault).await;
    let history = trader.reconcile_account_history().await?;
    let explanation = trader
        .explain_positions_mode(
            &history.totals,
            &HashMap::new(),
            U256::ZERO,
            crate::service::predict_fun::account::manual_restart_1d6a::PositionRead::Startup,
        )
        .await?;
    let (mut outer, binding) = super::super::tests::inputs();
    let identity = trader.identity();
    outer["account_identity"]["trading_address"] = json!(identity.trading_address);
    outer["account_identity"]["signer_address"] = json!(identity.signer_address);
    outer["startup_settlement_evidence"]["account_identity"] = outer["account_identity"].clone();
    outer["startup_settlement_evidence"]["sources"] = json!([{"producer":"OPERATOR_REDEMPTION_RECORD","path":"synthetic.json","sha256":"d".repeat(64)}]);
    outer["startup_settlement_evidence"]["entries"] = json!([entry]);
    let request = bind_startup_settlements(&outer, &binding, None).unwrap();
    let chain = trader.chain_read().await?;
    let result =
        verify_startup_settlements(&chain, &request, &history.totals, &explanation).await?;
    Ok(json!({"facts":result.facts,"sha":result.facts_sha}))
}
#[tokio::test]
async fn b25_batch_request_grammar_and_three_cold_reads() {
    let first = verify("").await.unwrap();
    for _ in 0..2 {
        assert_eq!(verify("").await.unwrap(), first);
    }
    assert_eq!(first["facts"]["paid"].as_array().unwrap().len(), 1);
    println!(
        "B25_SYNTHETIC_FULL_PROOF reads=3 facts_sha={}",
        first["sha"]
    );
}
#[tokio::test]
async fn b25_original_cash_proof_stays_strict() {
    for fault in ["H", "code", "unattributed"] {
        let error = verify(fault).await.unwrap_err();
        if fault == "unattributed" {
            assert!(error.to_string().contains("UNATTRIBUTED_CASH"), "{error}");
        }
    }
}

#[test]
fn b25_unique_resources_and_order() {
    let raw: Value = serde_json::from_str(REAL[0]).unwrap();
    let target = target(&binding()["inputs"][0]);
    let owner = "0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2"
        .parse()
        .unwrap();
    let (usdt, ctf, _) = assets(56, false, false);
    let expected = parse(&transaction(&raw), &[&target], owner, usdt, ctf)
        .unwrap()
        .leg(0);
    let mut reordered = raw.clone();
    reordered["logs"].as_array_mut().unwrap().reverse();
    assert_eq!(
        parse(&transaction(&reordered), &[&target], owner, usdt, ctf)
            .unwrap()
            .leg(0),
        expected
    );
    assert!(parse(&transaction(&raw), &[&target, &target], owner, usdt, ctf).is_err());
    for index in [1151, 1152, 1153, 1154, 1155, 1156] {
        let mut broken = raw.clone();
        broken["logs"]
            .as_array_mut()
            .unwrap()
            .retain(|log| number(&log["logIndex"]).unwrap() != index);
        assert!(
            parse(&transaction(&broken), &[&target], owner, usdt, ctf).is_err(),
            "missing {index}"
        );
    }
    let mut duplicate = raw.clone();
    let added = duplicate["logs"][0].clone();
    duplicate["logs"].as_array_mut().unwrap().push(added);
    assert!(parse(&transaction(&duplicate), &[&target], owner, usdt, ctf).is_err());
    // Same values do not authorize moving C/R to another request position.
    let mut swapped = raw.clone();
    let logs = swapped["logs"].as_array_mut().unwrap();
    let c = logs
        .iter()
        .position(|log| number(&log["logIndex"]).unwrap() == 1153)
        .unwrap();
    let r = logs
        .iter()
        .position(|log| number(&log["logIndex"]).unwrap() == 1154)
        .unwrap();
    let a = logs[c]["logIndex"].clone();
    logs[c]["logIndex"] = logs[r]["logIndex"].clone();
    logs[r]["logIndex"] = a;
    assert!(parse(&transaction(&swapped), &[&target], owner, usdt, ctf).is_err());
    // Equal-payout R resources cannot be borrowed across two different request conditions.
    let mut synthetic_target = target.clone();
    synthetic_target.condition = B256::repeat_byte(0xcc);
    let (mut cross, cash_index) =
        synthetic_receipt(&raw, owner, target.token, target.quantity, target.payout);
    assert_eq!(
        parse(&transaction(&cross), &[&synthetic_target], owner, usdt, ctf)
            .unwrap()
            .leg(0),
        Some((cash_index, U256::from(1)))
    );
    let parsed = transaction(&cross);
    let foreign = parsed
        .receipt
        .logs
        .iter()
        .find(|log| {
            log.topics.first() == Some(&PayoutRedemption::SIGNATURE_HASH)
                && decode::<PayoutRedemption>(log, 3, &[1])
                    .unwrap()
                    .conditionId
                    == B256::repeat_byte(0xdd)
        })
        .unwrap()
        .index;
    let logs = cross["logs"].as_array_mut().unwrap();
    let first = logs
        .iter()
        .position(|log| number(&log["logIndex"]).unwrap() == foreign)
        .unwrap();
    let second = logs
        .iter()
        .position(|log| number(&log["logIndex"]).unwrap() == cash_index - 1)
        .unwrap();
    let data = logs[first]["data"].clone();
    logs[first]["data"] = logs[second]["data"].clone();
    logs[second]["data"] = data;
    assert!(parse(&transaction(&cross), &[&synthetic_target], owner, usdt, ctf).is_err());
}
#[test]
fn b25_helper_binding_mutations() {
    let raw: Value = serde_json::from_str(REAL[0]).unwrap();
    let original = target(&binding()["inputs"][0]);
    let owner = "0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2"
        .parse()
        .unwrap();
    let (usdt, ctf, _) = assets(56, false, false);
    for change in ["token", "quantity", "payout", "condition", "owner"] {
        let mut target = original.clone();
        let mut account = owner;
        match change {
            "token" => target.token += U256::from(1),
            "quantity" => target.quantity += U256::from(1),
            "payout" => target.payout += U256::from(1),
            "condition" => target.condition = B256::repeat_byte(0x99),
            _ => account = Address::repeat_byte(0x99),
        }
        assert_ne!(
            parse(&transaction(&raw), &[&target], account, usdt, ctf)
                .ok()
                .and_then(|r| r.leg(0)),
            Some((1155, U256::from(2))),
            "{change}"
        );
    }
    for index in 1151..=1156 {
        for fault in ["emitter", "topic", "data", "trailing", "huge", "truncate"] {
            let mut broken = raw.clone();
            let log = broken["logs"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|log| number(&log["logIndex"]).unwrap() == index)
                .unwrap();
            match fault {
                "emitter" => log["address"] = json!(Address::repeat_byte(0x99)),
                "topic" => log["topics"][1] = json!(Address::repeat_byte(0x99).into_word()),
                "trailing" => {
                    log["data"] = json!(format!(
                        "{}{}",
                        log["data"].as_str().unwrap(),
                        "00".repeat(32)
                    ))
                }
                "truncate" => log["data"] = json!("0x"),
                "huge" => log["data"] = json!(format!("0x{}", "ff".repeat(192))),
                _ => {
                    let mut bytes =
                        hex::decode(log["data"].as_str().unwrap().trim_start_matches("0x"))
                            .unwrap();
                    let end = bytes.len() - 1;
                    bytes[end] ^= 1;
                    log["data"] = json!(format!("0x{}", hex::encode(bytes)));
                }
            }
            assert!(
                parse(&transaction(&broken), &[&original], owner, usdt, ctf).is_err(),
                "{index} {fault}"
            );
        }
    }
    for name in ["helper", "ctf"] {
        let expected = if name == "helper" {
            HELPER_SHA
        } else {
            CTF_SHA
        };
        check_code(&binding()[name]["runtime"], expected).unwrap();
        for code in ["0x", "0x0", "0xgg", "0x00"] {
            assert!(check_code(&json!(code), expected).is_err());
        }
    }
}
#[tokio::test]
async fn b25_cold_code_and_aggregate_limits() {
    let (trader, calls) = code_trader();
    assert!(trader
        .rpc("eth_getCode", json!([HELPER, "0x1"]))
        .await
        .is_err());
    assert!(calls.lock().is_empty());
    STARTUP_PROOF_BUDGET
        .scope(
            RefCell::new(Budget {
                counters: Counters::default(),
                started: Instant::now(),
            }),
            async {
                bind_block(1, 1).unwrap();
                for _ in 0..32 {
                    trader
                        .rpc("eth_getCode", json!([HELPER, "0x1"]))
                        .await
                        .unwrap();
                }
                assert!(trader
                    .rpc("eth_getCode", json!([HELPER, "0x1"]))
                    .await
                    .is_err());
                assert_eq!(calls.lock().len(), 32);
                assert!(charge_request("eth_call", &json!([])).is_err());
            },
        )
        .await;
    for params in [
        json!([HELPER, "latest"]),
        json!([HELPER, "0x01"]),
        json!([Address::ZERO, "0x1"]),
        json!([HELPER, "0x2"]),
        json!([HELPER, "0x1", 1]),
    ] {
        STARTUP_PROOF_BUDGET
            .scope(
                RefCell::new(Budget {
                    counters: Counters::default(),
                    started: Instant::now(),
                }),
                async {
                    bind_block(1, 1).unwrap();
                    assert!(trader.rpc("eth_getCode", params).await.is_err());
                },
            )
            .await;
    }
    // Explicit copy-mutation: synthetic tx identities exercise the 16-pair ceiling.
    let (trader, calls) = code_trader();
    let raw: Value = serde_json::from_str(REAL[0]).unwrap();
    let target = target(&binding()["inputs"][0]);
    let owner = "0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2"
        .parse()
        .unwrap();
    let (usdt, ctf, _) = assets(56, false, false);
    STARTUP_PROOF_BUDGET
        .scope(
            RefCell::new(Budget {
                counters: Counters::default(),
                started: Instant::now(),
            }),
            async {
                let mut tx = transaction(&raw);
                bind_block(tx.block_number, 16).unwrap();
                let chain = ChainRead {
                    trader: &trader,
                    block: format!("{:#x}", tx.block_number),
                    hash: tx.block_hash,
                    timestamp: U256::ZERO,
                };
                for index in 1..=16 {
                    tx.tx = B256::repeat_byte(index);
                    cold_redemption_legs(&chain, &tx, &[&target], owner, usdt, ctf)
                        .await
                        .unwrap();
                }
                assert_eq!(calls.lock().len(), 32);
                assert_eq!(
                    STARTUP_PROOF_BUDGET.with(|scope| scope.borrow().counters.requests),
                    32
                );
                tx.tx = B256::repeat_byte(17);
                assert!(
                    cold_redemption_legs(&chain, &tx, &[&target], owner, usdt, ctf)
                        .await
                        .is_err()
                );
                assert_eq!(calls.lock().len(), 32);
            },
        )
        .await;
}
#[tokio::test]
async fn b25_inactive_uses_original_redemption() {
    let (trader, entry, facts, _) = b25_entry_fixture().await;
    let raw = trader
        .rpc(
            "eth_getTransactionReceipt",
            json!([B256::repeat_byte(0xa0)]),
        )
        .await
        .unwrap();
    let target = CashTarget {
        condition: B256::repeat_byte(0xcc),
        token: entry["token"].as_str().unwrap().parse().unwrap(),
        quantity: entry["inventory_atoms"].as_str().unwrap().parse().unwrap(),
        payout: entry["payout_atoms"].as_str().unwrap().parse().unwrap(),
    };
    let (usdt, ctf, _) = assets(56, false, false);
    assert!(redemption_leg(
        &transaction(&raw),
        &target,
        trader.trading_address(),
        usdt,
        ctf
    )
    .is_err());
    assert!(!facts
        .rpc_calls
        .lock()
        .unwrap()
        .iter()
        .any(|method| method == "eth_getCode"));
}

#[test]
fn b25_terminal_abi_and_batch_elements() {
    let raw: Value = serde_json::from_str(REAL[0]).unwrap();
    let original = target(&binding()["inputs"][0]);
    let owner = "0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2"
        .parse()
        .unwrap();
    let (usdt, ctf, _) = assets(56, false, false);
    for fault in [
        "owner",
        "yield",
        "neg",
        "condition",
        "index",
        "amount",
        "payout",
        "length",
        "duplicate",
        "offset",
        "address_padding",
    ] {
        let mut broken = raw.clone();
        let tx = transaction(&raw);
        let source = tx
            .receipt
            .logs
            .iter()
            .find(|log| log.index == 1156)
            .unwrap();
        let mut event: Terminal = decode(source, 6, &[2, 3, 4, 5]).unwrap();
        match fault {
            "owner" => event.user = Address::repeat_byte(0x99),
            "yield" => event.isYieldBearing = true,
            "neg" => event.isNegRisk = true,
            "condition" => event.conditionIds[0] = B256::repeat_byte(0x99),
            "index" => event.indexSets[0] = U256::from(3),
            "amount" => event.amounts[0] += U256::from(1),
            "payout" => event.payouts[0] += U256::from(1),
            "length" => event.amounts.clear(),
            "duplicate" => {
                event.conditionIds.push(event.conditionIds[0]);
                event.indexSets.push(event.indexSets[0]);
                event.amounts.push(event.amounts[0]);
                event.payouts.push(event.payouts[0]);
            }
            _ => {}
        }
        let replacement = log(&raw, 1156, HELPER, event);
        let current = broken["logs"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|log| number(&log["logIndex"]).unwrap() == 1156)
            .unwrap();
        *current = replacement;
        if fault == "offset" {
            let mut bytes =
                hex::decode(current["data"].as_str().unwrap().trim_start_matches("0x")).unwrap();
            bytes[64..96].copy_from_slice(&U256::MAX.to_be_bytes::<32>());
            current["data"] = json!(format!("0x{}", hex::encode(bytes)));
        }
        if fault == "address_padding" {
            current["topics"][1] = json!(B256::repeat_byte(0x11));
        }
        assert!(
            parse(&transaction(&broken), &[&original], owner, usdt, ctf).is_err(),
            "{fault}"
        );
    }
    // Real competing users' Batch arrays cannot be dropped or treated as a set.
    let tx = transaction(&raw);
    let batch = tx
        .receipt
        .logs
        .iter()
        .find(|log| log.topics.first() == Some(&TransferBatch::SIGNATURE_HASH))
        .unwrap();
    for fault in ["repeat_id", "length", "operator"] {
        let mut event: TransferBatch = decode(batch, 2, &[0, 1]).unwrap();
        match fault {
            "repeat_id" => event.ids[1] = event.ids[0],
            "length" => {
                event.values.pop();
            }
            _ => event.operator = Address::repeat_byte(0x99),
        }
        let mut broken = raw.clone();
        let current = broken["logs"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|log| number(&log["logIndex"]).unwrap() == batch.index)
            .unwrap();
        *current = log(&raw, batch.index, ctf, event);
        assert!(
            parse(&transaction(&broken), &[&original], owner, usdt, ctf).is_err(),
            "{fault}"
        );
    }
}

#[test]
fn b25_zero_payout_other_user_and_route_inventory() {
    let raw: Value = serde_json::from_str(REAL[0]).unwrap();
    let owner = Address::repeat_byte(0x51);
    let other = Address::repeat_byte(0x52);
    let (usdt, ctf, _) = assets(56, false, false);
    let target = CashTarget {
        condition: B256::repeat_byte(0xcc),
        token: U256::from(77),
        quantity: U256::from(5),
        payout: U256::from(5),
    };
    let mut logs = Vec::new();
    request(
        &raw,
        &mut logs,
        other,
        vec![B256::repeat_byte(0xbb)],
        vec![U256::from(88)],
        vec![U256::ZERO],
        vec![U256::ZERO],
    );
    request(
        &raw,
        &mut logs,
        other,
        vec![B256::repeat_byte(0xbc)],
        vec![U256::from(89)],
        vec![U256::from(2)],
        vec![U256::ZERO],
    );
    let expected = request(
        &raw,
        &mut logs,
        owner,
        vec![target.condition],
        vec![target.token],
        vec![target.quantity],
        vec![target.payout],
    );
    let mut fixture = raw.clone();
    fixture["logs"] = json!(logs);
    assert_eq!(
        parse(&transaction(&fixture), &[&target], owner, usdt, ctf)
            .unwrap()
            .leg(0),
        Some((expected, U256::from(1)))
    );
    // Another user's burned route reserve can exceed their incoming S; target's cannot.
    let mut reserve = fixture.clone();
    let index = 4usize; // second user's B, after zero-quantity S/R/H and next S
    let tx = transaction(&reserve);
    let mut event: TransferSingle = decode(&tx.receipt.logs[index], 2, &[]).unwrap();
    event.value += U256::from(1);
    reserve["logs"][index] = log(&fixture, index as u64, ctf, event);
    assert!(parse(&transaction(&reserve), &[&target], owner, usdt, ctf).is_ok());
    let tx = transaction(&fixture);
    let burn = tx
        .receipt
        .logs
        .iter()
        .find(|log| log.index == expected - 3)
        .unwrap();
    let mut event: TransferSingle = decode(burn, 2, &[]).unwrap();
    event.value += U256::from(1);
    let mut conflict = fixture.clone();
    conflict["logs"][burn.index as usize] = log(&fixture, burn.index, ctf, event);
    assert!(parse(&transaction(&conflict), &[&target], owner, usdt, ctf).is_err());
}
