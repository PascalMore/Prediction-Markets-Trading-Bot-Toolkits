//! Real receipt/header attribution, separate from explicitly synthetic complete cash proofs.
use super::*;
const RECEIPTS: [&str; 6] = [
    include_str!("../../fixtures/direct_ctf/receipt-4694431.json"),
    include_str!("../../fixtures/direct_ctf/receipt-4709959.json"),
    include_str!("../../fixtures/direct_ctf/receipt-4767663.json"),
    include_str!("../../fixtures/direct_ctf/receipt-4821385.json"),
    include_str!("../../fixtures/direct_ctf/receipt-4821733.json"),
    include_str!("../../fixtures/direct_ctf/receipt-4829927.json"),
];
const HEADERS: [&str; 6] = [
    include_str!("../../fixtures/direct_ctf/header-4694431.json"),
    include_str!("../../fixtures/direct_ctf/header-4709959.json"),
    include_str!("../../fixtures/direct_ctf/header-4767663.json"),
    include_str!("../../fixtures/direct_ctf/header-4821385.json"),
    include_str!("../../fixtures/direct_ctf/header-4821733.json"),
    include_str!("../../fixtures/direct_ctf/header-4829927.json"),
];
fn rows() -> Value {
    serde_json::from_str(include_str!("../../fixtures/direct_ctf/binding.json")).unwrap()
}
fn real_transaction(ordinal: usize) -> CashTransaction {
    let raw: Value = serde_json::from_str(RECEIPTS[ordinal]).unwrap();
    let header: Value = serde_json::from_str(HEADERS[ordinal]).unwrap();
    let header = CashHeader {
        number: number(&header["number"]).unwrap(),
        hash: field(&header["hash"], "BLOCK").unwrap(),
        parent: field(&header["parentHash"], "PARENT").unwrap(),
        bloom: field(&header["logsBloom"], "BLOOM").unwrap(),
        txs: header["transactions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tx| field(tx, "TX").unwrap())
            .collect(),
    };
    let index = number(&raw["transactionIndex"]).unwrap() as usize;
    CashTransaction {
        block_number: header.number,
        block_hash: header.hash,
        tx: header.txs[index],
        receipt: parse_receipt(&raw, &header, index).unwrap(),
    }
}
async fn real_case(ordinal: usize) {
    let rows = rows();
    let row = &rows["inputs"][ordinal];
    let tx = real_transaction(ordinal);
    let target = target(row);
    let owner = "0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2"
        .parse()
        .unwrap();
    let (usdt, ctf, _) = assets(56, false, false);
    assert_eq!(
        tx.receipt.logs.len(),
        row["log_count"].as_u64().unwrap() as usize
    );
    for (text, key) in [
        (RECEIPTS[ordinal], "fixture_sha256"),
        (HEADERS[ordinal], "header_fixture_sha256"),
    ] {
        assert_eq!(
            super::super::super::super::super::manual_restart_1d6a::sha256_hex(text.as_bytes()),
            row[key].as_str().unwrap()
        );
    }
    let (trader, calls) = code_trader();
    STARTUP_PROOF_BUDGET
        .scope(
            RefCell::new(Budget {
                counters: Counters::default(),
                started: Instant::now(),
            }),
            async {
                bind_block(tx.block_number, 1).unwrap();
                let chain = ChainRead {
                    trader: &trader,
                    block: format!("{:#x}", tx.block_number),
                    hash: tx.block_hash,
                    timestamp: U256::ZERO,
                };
                let result = cold_redemption_legs(&chain, &tx, &[&target], owner, usdt, ctf)
                    .await
                    .unwrap();
                println!(
                    "D25_REAL market={} tx={} logs={} F={:?}",
                    row["market_id"],
                    tx.tx,
                    tx.receipt.logs.len(),
                    result.leg(0)
                );
                assert_eq!(
                    result.leg(0),
                    Some((
                        row["cash_log_index"].as_u64().unwrap(),
                        U256::from(row["index_set"].as_u64().unwrap())
                    ))
                );
                assert_eq!(calls.lock().len(), if ordinal == 0 { 1 } else { 2 });
                if ordinal == 0 {
                    assert_eq!(calls.lock()[0][0], json!(ctf));
                }
                assert!(calls
                    .lock()
                    .iter()
                    .all(|p| p[1] == format!("{:#x}", tx.block_number)));
            },
        )
        .await;
}
#[tokio::test]
async fn d25_direct_real_4694431() {
    real_case(0).await;
}
#[tokio::test]
async fn d25_new_six_full_receipts() {
    for ordinal in 0..6 {
        real_case(ordinal).await;
    }
}

fn owner() -> Address {
    "0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2"
        .parse()
        .unwrap()
}
fn direct_result(
    raw: &Value,
    targets: &[&CashTarget],
    account: Address,
) -> ProofResult<ColdRedemptions> {
    let (usdt, ctf, _) = assets(56, false, false);
    parse_direct(&transaction(raw), targets, account, usdt, ctf)
}
fn real_raw() -> Value {
    serde_json::from_str(RECEIPTS[0]).unwrap()
}
fn replace<E: SolEvent>(raw: &mut Value, index: usize, address: Address, event: E) {
    raw["logs"][index] = log(
        raw,
        number(&raw["logs"][index]["logIndex"]).unwrap(),
        address,
        event,
    );
}
#[test]
fn d25_binding_mutations() {
    let raw = real_raw();
    let original = target(&rows()["inputs"][0]);
    let (usdt, ctf, _) = assets(56, false, false);
    for fault in [
        "owner",
        "token",
        "condition",
        "Q+1",
        "Q-1",
        "Q0",
        "P+1",
        "P-1",
        "P0",
    ] {
        let mut binding = original.clone();
        let mut account = owner();
        match fault {
            "owner" => account = Address::repeat_byte(0x99),
            "token" => binding.token += U256::from(1),
            "condition" => binding.condition = B256::repeat_byte(0x99),
            "Q+1" => binding.quantity += U256::from(1),
            "Q-1" => binding.quantity -= U256::from(1),
            "Q0" => binding.quantity = U256::ZERO,
            "P+1" => binding.payout += U256::from(1),
            "P-1" => binding.payout -= U256::from(1),
            _ => binding.payout = U256::ZERO,
        }
        assert!(
            direct_result(&raw, &[&binding], account)
                .ok()
                .and_then(|r| r.leg(0))
                .is_none(),
            "{fault}"
        );
    }
    let tx = real_transaction(0);
    for fault in [
        "operator",
        "from",
        "to",
        "burn_token",
        "burn_value",
        "cash_from",
        "cash_to",
        "cash_value",
        "redeemer",
        "collateral",
        "parent",
        "condition",
        "index3",
        "index_empty",
        "index_multiple",
        "payout",
    ] {
        let mut broken = raw.clone();
        let mut burn: TransferSingle = decode(&tx.receipt.logs[1], 2, &[]).unwrap();
        let mut cash: Transfer = decode(&tx.receipt.logs[2], 1, &[]).unwrap();
        let mut redeem: PayoutRedemption = decode(&tx.receipt.logs[3], 3, &[1]).unwrap();
        match fault {
            "operator" => burn.operator = Address::repeat_byte(0x99),
            "from" => burn.from = Address::repeat_byte(0x99),
            "to" => burn.to = owner(),
            "burn_token" => burn.id += U256::from(1),
            "burn_value" => burn.value += U256::from(1),
            "cash_from" => cash.from = owner(),
            "cash_to" => cash.to = Address::repeat_byte(0x99),
            "cash_value" => cash.value += U256::from(1),
            "redeemer" => redeem.redeemer = Address::repeat_byte(0x99),
            "collateral" => redeem.collateralToken = ctf,
            "parent" => redeem.parentCollectionId = B256::repeat_byte(1),
            "condition" => redeem.conditionId = B256::repeat_byte(1),
            "index3" => redeem.indexSets = vec![U256::from(3)],
            "index_empty" => redeem.indexSets.clear(),
            "index_multiple" => redeem.indexSets.push(U256::from(2)),
            _ => redeem.payout += U256::from(1),
        }
        replace(&mut broken, 1, ctf, burn);
        replace(&mut broken, 2, usdt, cash);
        replace(&mut broken, 3, ctf, redeem);
        assert!(
            direct_result(&broken, &[&original], owner())
                .ok()
                .and_then(|r| r.leg(0))
                .is_none(),
            "{fault}"
        );
    }
    for index in 1..=3 {
        for fault in [
            "missing",
            "duplicate",
            "emitter",
            "signature",
            "address_padding",
            "trailing",
            "truncate",
            "huge",
        ] {
            let mut broken = raw.clone();
            match fault {
                "missing" => {
                    broken["logs"].as_array_mut().unwrap().remove(index);
                }
                "duplicate" => {
                    let added = broken["logs"][index].clone();
                    broken["logs"].as_array_mut().unwrap().push(added);
                }
                "emitter" => broken["logs"][index]["address"] = json!(Address::repeat_byte(0x99)),
                "signature" => broken["logs"][index]["topics"][0] = json!(B256::ZERO),
                "address_padding" => {
                    broken["logs"][index]["topics"][1] = json!(B256::repeat_byte(0xff))
                }
                "trailing" => {
                    broken["logs"][index]["data"] = json!(format!(
                        "{}{}",
                        broken["logs"][index]["data"].as_str().unwrap(),
                        "00".repeat(32)
                    ))
                }
                "truncate" => broken["logs"][index]["data"] = json!("0x"),
                _ => broken["logs"][index]["data"] = json!(format!("0x{}", "ff".repeat(192))),
            }
            assert!(
                direct_result(&broken, &[&original], owner()).is_err(),
                "{index} {fault}"
            );
        }
    }
}

fn direct_segment(raw: &Value, user: Address, binding: &CashTarget, start: u64) -> Vec<Value> {
    let (usdt, ctf, _) = assets(56, false, false);
    let mut logs = Vec::new();
    if !binding.quantity.is_zero() {
        logs.push(log(
            raw,
            start,
            ctf,
            TransferSingle {
                operator: user,
                from: user,
                to: Address::ZERO,
                id: binding.token,
                value: binding.quantity,
            },
        ));
    }
    if !binding.payout.is_zero() {
        logs.push(log(
            raw,
            start + logs.len() as u64,
            usdt,
            Transfer {
                from: ctf,
                to: user,
                value: binding.payout,
            },
        ));
    }
    logs.push(log(
        raw,
        start + logs.len() as u64,
        ctf,
        PayoutRedemption {
            redeemer: user,
            collateralToken: usdt,
            parentCollectionId: B256::ZERO,
            conditionId: binding.condition,
            indexSets: vec![U256::from(1)],
            payout: binding.payout,
        },
    ));
    logs
}
#[test]
fn d25_joint_resources() {
    let mut raw = real_raw();
    let first = target(&rows()["inputs"][0]);
    let mut second = first.clone();
    second.condition = B256::repeat_byte(0x77);
    second.token += U256::from(1);
    let mut logs = direct_segment(&raw, Address::repeat_byte(0x99), &first, 0);
    logs.extend(direct_segment(&raw, owner(), &first, 3));
    logs.extend(direct_segment(&raw, owner(), &second, 6));
    raw["logs"] = json!(logs);
    let result = direct_result(&raw, &[&first, &second], owner()).unwrap();
    assert_eq!(result.leg(0), Some((4, U256::from(1))));
    assert_eq!(result.leg(1), Some((7, U256::from(1))));
    let mut reversed = raw.clone();
    reversed["logs"].as_array_mut().unwrap().reverse();
    assert_eq!(
        direct_result(&reversed, &[&first, &second], owner())
            .unwrap()
            .leg(0),
        result.leg(0)
    );
    assert!(direct_result(&raw, &[&first, &first], owner()).is_err());
    for fault in [
        "shared_cash",
        "shared_burn",
        "swap_R",
        "duplicate_R",
        "duplicate_index",
        "inverse",
        "mixed",
        "batch",
        "tail",
    ] {
        let mut broken = raw.clone();
        match fault {
            "shared_cash" => {
                broken["logs"].as_array_mut().unwrap().remove(7);
            }
            "shared_burn" => {
                broken["logs"].as_array_mut().unwrap().remove(6);
            }
            "swap_R" => {
                let data = broken["logs"][5]["data"].clone();
                broken["logs"][5]["data"] = broken["logs"][8]["data"].clone();
                broken["logs"][8]["data"] = data;
            }
            "duplicate_R" => {
                let mut added = broken["logs"][5].clone();
                added["logIndex"] = json!("0x9");
                broken["logs"].as_array_mut().unwrap().push(added);
            }
            "duplicate_index" => broken["logs"][4]["logIndex"] = json!("0x3"),
            "inverse" => {
                broken["logs"][3]["logIndex"] = json!("0x4");
                broken["logs"][4]["logIndex"] = json!("0x3");
            }
            "mixed" => {
                let mut added = broken["logs"][3].clone();
                added["address"] = json!(HELPER);
                added["logIndex"] = json!("0x9");
                broken["logs"].as_array_mut().unwrap().push(added);
            }
            "batch" => {
                let (_, ctf, _) = assets(56, false, false);
                replace(
                    &mut broken,
                    3,
                    ctf,
                    TransferBatch {
                        operator: owner(),
                        from: owner(),
                        to: Address::ZERO,
                        ids: vec![first.token],
                        values: vec![first.quantity],
                    },
                );
            }
            _ => {
                let mut added = broken["logs"][3].clone();
                added["logIndex"] = json!("0x9");
                broken["logs"].as_array_mut().unwrap().push(added);
            }
        }
        if fault == "mixed" {
            let (usdt, ctf, _) = assets(56, false, false);
            assert!(parse(
                &transaction(&broken),
                &[&first, &second],
                owner(),
                usdt,
                ctf
            )
            .is_err());
        } else {
            assert!(
                direct_result(&broken, &[&first, &second], owner()).is_err(),
                "{fault}"
            );
        }
    }
    for burn in [U256::ZERO, U256::from(1)] {
        let mut zero = first.clone();
        zero.quantity = burn;
        zero.payout = U256::ZERO;
        let mut zero_raw = real_raw();
        let mut logs = direct_segment(&zero_raw, Address::repeat_byte(0x99), &zero, 0);
        logs.extend(direct_segment(
            &zero_raw,
            owner(),
            &first,
            logs.len() as u64,
        ));
        zero_raw["logs"] = json!(logs);
        assert!(direct_result(&zero_raw, &[&first], owner())
            .unwrap()
            .leg(0)
            .is_some());
    }
}

/// Entirely synthetic original history + official + full block + balances, not a real cash proof.
struct DirectTransport {
    inner: Arc<dyn SyntheticTransport>,
    facts: Arc<r16_fixture::Facts>,
    owner: Address,
    target: CashTarget,
    fault: &'static str,
}
impl SyntheticTransport for DirectTransport {
    fn auth_token(&self) -> String {
        self.inner.auth_token()
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_getCode" {
            assert_eq!(params[0], json!(assets(56, false, false).1));
            self.facts.rpc_calls.lock().unwrap().push(method.into());
            return match self.fault {
                "code" => Ok(json!("0x00")),
                "empty_code" => Ok(json!("0x")),
                "code_read" => Err(read_error("SYNTHETIC_ARCHIVE")),
                _ => Ok(binding()["ctf"]["runtime"].clone()),
            };
        }
        if self.fault == "archive" && method == "eth_call" && params[1] == "0x124" {
            return Err(read_error("SYNTHETIC_ARCHIVE"));
        }
        let mut request = params.clone();
        if self.fault == "index" && method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap_or("");
            if data.starts_with(&format!(
                "0x{}",
                hex::encode(RedemptionRead::getCollectionIdCall::SELECTOR)
            )) {
                // Synthetic archive has a distinct position for the other legal index set.
                let mut bytes = hex::decode(&data[2..]).unwrap();
                let end = bytes.len();
                bytes[end - 32..].copy_from_slice(&U256::from(1).to_be_bytes::<32>());
                request[0]["data"] = json!(format!("0x{}", hex::encode(bytes)));
            }
        }
        let mut result = self.inner.rpc(method, &request)?;
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap_or("");
            if (matches!(self.fault, "derive" | "index") && data.starts_with("0x39dd7530"))
                || (self.fault == "balance"
                    && data.starts_with("0x70a08231")
                    && params[1] == "0x125")
            {
                return Ok(json!(format!(
                    "0x{:064x}",
                    U256::from_str_radix(result.as_str().unwrap().trim_start_matches("0x"), 16)
                        .unwrap()
                        + U256::from(1)
                )));
            }
        }
        if method == "eth_getBlockByNumber" && params[0] == "0x125" {
            if self.fault == "parent" {
                result["parentHash"] = json!(B256::repeat_byte(0xee));
            }
            if self.fault == "reorg" {
                result["hash"] = json!(B256::repeat_byte(0xee));
            }
        }
        let mutate = |receipt: &mut Value| {
            let mut logs = direct_segment(receipt, self.owner, &self.target, 0);
            match self.fault {
                "B" => {
                    logs.remove(0);
                }
                "C" => {
                    logs.remove(1);
                }
                "R" => {
                    logs.remove(2);
                }
                "index" => {
                    let (_, ctf, _) = assets(56, false, false);
                    let tx = transaction(
                        &json!({"logs":logs,"status":"0x1","blockNumber":receipt["blockNumber"],"blockHash":receipt["blockHash"],"transactionHash":receipt["transactionHash"],"transactionIndex":receipt["transactionIndex"]}),
                    );
                    let mut r: PayoutRedemption = decode(&tx.receipt.logs[2], 3, &[1]).unwrap();
                    r.indexSets = vec![U256::from(2)];
                    logs[2] = log(receipt, 2, ctf, r);
                }
                "removed" => logs[0]["removed"] = json!(true),
                "unattributed" | "offsetting" => {
                    let usdt = assets(56, false, false).0;
                    logs.push(log(
                        receipt,
                        3,
                        usdt,
                        Transfer {
                            from: Address::repeat_byte(0x49),
                            to: self.owner,
                            value: U256::from(1),
                        },
                    ));
                    if self.fault == "offsetting" {
                        logs.push(log(
                            receipt,
                            4,
                            usdt,
                            Transfer {
                                from: self.owner,
                                to: Address::repeat_byte(0x49),
                                value: U256::from(1),
                            },
                        ));
                    }
                }
                _ => {}
            }
            receipt["logs"] = json!(logs);
            if self.fault == "status" {
                receipt["status"] = json!("0x0");
            }
        };
        if method == "eth_getBlockReceipts" {
            for raw in result.as_array_mut().unwrap() {
                mutate(raw);
            }
        }
        if method == "eth_getTransactionReceipt" && params[0] == json!(B256::repeat_byte(0xa0)) {
            if self.fault != "dual" {
                mutate(&mut result);
            }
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
async fn entry_direct(
    fault: &'static str,
) -> (
    PredictFunTrader,
    Value,
    Arc<r16_fixture::Facts>,
    [String; 2],
) {
    let (mut trader, mut entry, facts, hashes) =
        startup_history_tests::r25_paid_entry_fixture().await;
    let target = CashTarget {
        condition: B256::repeat_byte(0xcc),
        token: entry["token"].as_str().unwrap().parse().unwrap(),
        quantity: entry["inventory_atoms"].as_str().unwrap().parse().unwrap(),
        payout: entry["payout_atoms"].as_str().unwrap().parse().unwrap(),
    };
    entry["payment"]["cash_log_index"] = json!(1);
    let inner = trader.client.synthetic.as_ref().unwrap().clone();
    let owner = trader.trading_address();
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(Arc::new(DirectTransport {
        inner,
        facts: facts.clone(),
        owner,
        target,
        fault,
    }));
    (trader, entry, facts, hashes)
}
pub(crate) async fn d25_entry_fixture() -> (
    PredictFunTrader,
    Value,
    Arc<r16_fixture::Facts>,
    [String; 2],
) {
    entry_direct("").await
}
struct DirectFault {
    inner: Arc<dyn SyntheticTransport>,
    fault: &'static str,
}
impl SyntheticTransport for DirectFault {
    fn auth_token(&self) -> String {
        self.inner.auth_token()
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        let mut result = self.inner.rpc(method, params)?;
        if self.fault == "code" && method == "eth_getCode" {
            return Ok(json!("0x00"));
        }
        let damage = |raw: &mut Value| {
            let index = match self.fault {
                "B" => 0,
                "C" => 1,
                "R" => 2,
                _ => panic!("unexpected fault"),
            };
            raw["logs"].as_array_mut().unwrap().remove(index);
        };
        if method == "eth_getBlockReceipts" {
            for raw in result.as_array_mut().unwrap() {
                if self.fault != "code" {
                    damage(raw);
                }
            }
        }
        if method == "eth_getTransactionReceipt"
            && params[0] == json!(B256::repeat_byte(0xa0))
            && self.fault != "code"
        {
            damage(&mut result);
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
pub(crate) fn d25_fault_trader(
    source: &PredictFunTrader,
    orders: &[String],
    fault: &'static str,
) -> PredictFunTrader {
    let mut trader = startup_history_tests::r25_cold_entry_trader(source, orders);
    let inner = trader.client.synthetic.as_ref().unwrap().clone();
    Arc::get_mut(&mut trader.client).unwrap().synthetic =
        Some(Arc::new(DirectFault { inner, fault }));
    trader
}
async fn verify_direct(fault: &'static str) -> anyhow::Result<Value> {
    let (trader, entry, _, _) = entry_direct(fault).await;
    let history = trader.reconcile_account_history().await?;
    let explanation = trader
        .explain_positions_mode(
            &history.totals,
            &HashMap::new(),
            U256::ZERO,
            crate::service::predict_fun::account::manual_restart_1d6a::PositionRead::Startup,
        )
        .await?;
    let (mut outer, binding) = super::super::super::tests::inputs();
    let identity = trader.identity();
    outer["account_identity"]["trading_address"] = json!(identity.trading_address);
    outer["account_identity"]["signer_address"] = json!(identity.signer_address);
    outer["startup_settlement_evidence"]["account_identity"] = outer["account_identity"].clone();
    outer["startup_settlement_evidence"]["sources"] = json!([{"producer":"OPERATOR_REDEMPTION_RECORD","path":"synthetic.json","sha256":"d".repeat(64)}]);
    outer["startup_settlement_evidence"]["entries"] = json!([entry]);
    if fault == "pair" {
        let entry=&mut outer["startup_settlement_evidence"]["entries"][0];
        let yes=entry["yes_token"].clone();entry["yes_token"]=entry["no_token"].clone();entry["no_token"]=yes;
    }
    let request =
        bind_startup_settlements(&outer, &binding, None).map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let chain = trader.chain_read().await?;
    let result =
        verify_startup_settlements(&chain, &request, &history.totals, &explanation).await?;
    Ok(json!({"facts":result.facts,"sha":result.facts_sha}))
}
#[tokio::test]
async fn d25_original_cash_proof() {
    assert_eq!(
        verify_direct("").await.unwrap()["facts"]["paid"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    for fault in [
        "B",
        "C",
        "R",
        "code",
        "empty_code",
        "code_read",
        "unattributed",
        "offsetting",
        "derive",
        "index",
        "pair",
        "balance",
        "archive",
        "dual",
        "parent",
        "reorg",
        "removed",
        "status",
    ] {
        let result = verify_direct(fault).await;
        assert!(result.is_err(), "{fault}: {result:?}");
        println!("D25_SYNTHETIC_REJECT {fault}: {}", result.unwrap_err());
    }
}
#[tokio::test]
async fn d25_three_cold_reads() {
    let first = verify_direct("").await.unwrap();
    for _ in 0..2 {
        assert_eq!(verify_direct("").await.unwrap(), first);
    }
    println!(
        "D25_SYNTHETIC_FULL_PROOF reads=3 facts_sha={}",
        first["sha"]
    );
}
#[tokio::test]
async fn d25_code_budget_and_inactive() {
    let (usdt, ctf, _) = assets(56, false, false);
    let target = target(&rows()["inputs"][0]);
    let (trader, calls) = code_trader();
    assert!(trader
        .rpc("eth_getCode", json!([ctf, "0x1"]))
        .await
        .is_err());
    assert!(calls.lock().is_empty());
    for params in [
        json!([ctf, "latest"]),
        json!([ctf, "0x01"]),
        json!([owner(), "0x1"]),
        json!([ctf, "0x2"]),
        json!([ctf, "0x1", 0]),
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
    for mixed in [false, true] {
        let (trader, calls) = code_trader();
        STARTUP_PROOF_BUDGET
            .scope(
                RefCell::new(Budget {
                    counters: Counters::default(),
                    started: Instant::now(),
                }),
                async {
                    let mut tx = real_transaction(0);
                    bind_block(tx.block_number, 16).unwrap();
                    let helper_raw: Value = serde_json::from_str(REAL[0]).unwrap();
                    let helper = target_from_old();
                    let mut htx = transaction(&helper_raw);
                    bind_block(htx.block_number, 16).unwrap();
                    for index in 1..=16u8 {
                        let (current, binding) = if mixed && index % 2 == 0 {
                            (&mut htx, &helper)
                        } else {
                            (&mut tx, &target)
                        };
                        current.tx = B256::repeat_byte(index);
                        let chain = ChainRead {
                            trader: &trader,
                            block: format!("{:#x}", current.block_number),
                            hash: current.block_hash,
                            timestamp: U256::ZERO,
                        };
                        assert!(cold_redemption_legs(
                            &chain,
                            current,
                            &[binding],
                            owner(),
                            usdt,
                            ctf
                        )
                        .await
                        .unwrap()
                        .leg(0)
                        .is_some());
                    }
                    let used = if mixed { 24 } else { 16 };
                    assert_eq!(calls.lock().len(), used);
                    tx.tx = B256::repeat_byte(17);
                    let chain = ChainRead {
                        trader: &trader,
                        block: format!("{:#x}", tx.block_number),
                        hash: tx.block_hash,
                        timestamp: U256::ZERO,
                    };
                    assert!(
                        cold_redemption_legs(&chain, &tx, &[&target], owner(), usdt, ctf)
                            .await
                            .is_err()
                    );
                    assert_eq!(calls.lock().len(), used);
                },
            )
            .await;
    }
    for fault in ["requests", "bytes", "time", "code_limit", "failure"] {
        let (trader, calls) = code_trader();
        let (bad, _, _, _) = entry_direct("code_read").await;
        STARTUP_PROOF_BUDGET
            .scope(
                RefCell::new(Budget {
                    counters: Counters::default(),
                    started: Instant::now(),
                }),
                async {
                    let tx = real_transaction(0);
                    bind_block(tx.block_number, 1).unwrap();
                    if fault == "code_limit" {
                        for _ in 0..32 {
                            trader
                                .rpc(
                                    "eth_getCode",
                                    json!([ctf, format!("{:#x}", tx.block_number)]),
                                )
                                .await
                                .unwrap();
                        }
                        assert_eq!(calls.lock().len(), 32);
                    } else if fault == "failure" {
                        // A dispatched RPC failure consumes its request/code/transaction reservation.
                        let chain = ChainRead {
                            trader: &bad,
                            block: format!("{:#x}", tx.block_number),
                            hash: tx.block_hash,
                            timestamp: U256::ZERO,
                        };
                        assert!(
                            cold_redemption_legs(&chain, &tx, &[&target], owner(), usdt, ctf)
                                .await
                                .is_err()
                        );
                        STARTUP_PROOF_BUDGET.with(|scope| {
                            let scope = scope.borrow();
                            assert_eq!(scope.counters.requests, 1);
                            assert_eq!(scope.counters.code_txs.len(), 1);
                        });
                    } else {
                        STARTUP_PROOF_BUDGET.with(|scope| {
                            let mut scope = scope.borrow_mut();
                            match fault {
                                "requests" => scope.counters.requests = 2400,
                                "bytes" => scope.counters.bytes = 32 * 1024 * 1024,
                                _ => {
                                    scope.started =
                                        Instant::now() - std::time::Duration::from_secs(61)
                                }
                            }
                        });
                    }
                    if fault == "bytes" {
                        assert!(charge_bytes(1).is_err());
                    }
                    let before = calls.lock().len();
                    let chain = ChainRead {
                        trader: &trader,
                        block: format!("{:#x}", tx.block_number),
                        hash: tx.block_hash,
                        timestamp: U256::ZERO,
                    };
                    assert!(
                        cold_redemption_legs(&chain, &tx, &[&target], owner(), usdt, ctf)
                            .await
                            .is_err()
                    );
                    assert_eq!(calls.lock().len(), before);
                },
            )
            .await;
    }
}
fn target_from_old() -> CashTarget {
    target(&binding()["inputs"][0])
}

#[tokio::test]
async fn d25_inactive_preserves_old_path() {
    let raw = real_raw();
    let target = target(&rows()["inputs"][0]);
    let (usdt, ctf, _) = assets(56, false, false);
    assert_eq!(
        redemption_leg(&real_transaction(0), &target, owner(), usdt, ctf).unwrap(),
        None
    );
    let (trader, calls) = code_trader();
    let tx = real_transaction(0);
    let chain = ChainRead {
        trader: &trader,
        block: format!("{:#x}", tx.block_number),
        hash: tx.block_hash,
        timestamp: U256::ZERO,
    };
    assert!(
        cold_redemption_legs(&chain, &tx, &[&target], owner(), usdt, ctf)
            .await
            .is_err()
    );
    assert!(calls.lock().is_empty());
    assert!(!active());
    assert_eq!(raw["logs"].as_array().unwrap().len(), 5);
}
