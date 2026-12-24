//! One account observation, with evidence referring only to sync-consumed generations.

use super::*;
pub(in crate::service::predict_fun::account) mod startup_settlement;
pub(in crate::service::predict_fun::account) mod current_takeover;
#[cfg(test)]
#[path = "../../../bin/btc5m_reconcile.rs"]
mod native_reader;
#[cfg(test)]
pub(crate) use startup_settlement::{b25_entry_fixture, b25_fault_trader};
#[cfg(test)]
pub(crate) use startup_settlement::{d25_entry_fixture, d25_fault_trader};
use crate::service::venue::{Accounting, BoundClaimEvidence, ExecutionSnapshot, OrderIdentity,
    RuntimeAccountObservation, RuntimeClaimInventory};
use crate::models::Side;
use std::{cell::RefCell, future::Future};

// One local scope for the whole read, including pages before the account RPCs.
// Keep raw replies, credentials and opaque cursor values out of the receipt.
#[derive(Default)]
struct IncidentPages {
    requests: Vec<Value>,
    sources: Vec<String>,
    categories: BTreeMap<String, i64>,
    calls: Vec<Value>,
    params: Vec<String>,
    results: Vec<String>,
}

tokio::task_local! { static PAGES: RefCell<IncidentPages>; }

pub(in crate::service::predict_fun) fn record_page(path: &str, text: &str, cursor: Option<&str>, sent:i64) {
    use super::manual_restart_1d6a::sha256_hex;
    let _ = PAGES.try_with(|slot| {
        let mut pages = slot.borrow_mut();
        let endpoint = path.split('?').next().unwrap_or(path);
        pages.requests.push(json!([endpoint,sha256_hex(path.as_bytes()),
            chrono::Utc::now().timestamp_millis(),cursor.map(|s|sha256_hex(s.as_bytes())),sent]));
        pages.sources.push(sha256_hex(text.as_bytes()));
    });
}

pub(in crate::service::predict_fun) fn record_category(slug: &str, id: i64) -> anyhow::Result<()> {
    let previous = PAGES.try_with(|slot| slot.borrow_mut().categories.insert(slug.to_owned(),id)).ok().flatten();
    if previous.is_some_and(|old| old != id) { anyhow::bail!("FACT_INCOMPLETE:R28_CATEGORY_DRIFT"); }
    Ok(())
}

fn activity_error(reason: &'static str) -> VenueError {
    VenueError::new(VenueErrorCode::FactIncomplete, "ACTIVITY", reason)
}

// LEGACY has no activity order id. Match the exact signed ratio, never the
// average/executed price. Do not round a non-integral limit into a match.
fn signed_terms(bound:&super::super::fills::BoundOrder, side:Side) -> Result<(U256,U256),VenueError> {
    let (cash,shares)=if side==Side::Buy { (bound.maker_amount,bound.taker_amount) }
        else { (bound.taker_amount,bound.maker_amount) };
    if shares!=bound.requested || cash.is_zero() || cash>shares {
        return Err(mismatch("R28_BOUND"));
    }
    Ok((cash,shares))
}

#[derive(Default)]
struct ActivityOrders {
    created: HashSet<String>,
    cancelled: HashSet<String>,
    matched: HashSet<String>,
}

impl ActivityOrders {
    fn check(&mut self,trader:&PredictFunTrader,history:&startup_history::HistoryRead,
        event:&Value,id:u64,token:&str,stamp:i64,start:i64) -> Result<(),VenueError> {
        use super::super::fills::{FeeFact,FeeKind,leg_fingerprint};
        use alloy_primitives::U512;
        let unknown=||activity_error("R28_ACTIVITY_UNATTRIBUTED");
        let conflict=||activity_error("R28_ACTIVITY_CONFLICT");
        let state=||activity_error("R28_ACTIVITY_STATE");
        let name=event["name"].as_str().ok_or_else(unknown)?;
        let order=&event["order"];
        if !matches!(name,"CREATE"|"CANCEL"|"MATCH_SUCCESS") || stamp<start { return Err(unknown()); }
        if order.as_object().is_none_or(|o|o.keys().any(|k|!matches!(k.as_str(),"quoteType"|"amount"|"price"|"fee")))
            || name!="MATCH_SUCCESS" && (order.get("fee").is_some() || ["transactionHash","priceExecuted","amountFilled"]
                .iter().any(|k|event.get(*k).is_some())) { return Err(conflict()); }
        let limit=order["price"].as_str().and_then(|s|s.parse::<U256>().ok())
            .filter(|p|order["price"]==p.to_string()).ok_or_else(||activity_error("R28_ACTIVITY_LIMIT"))?;
        let mut candidate=None;
        let mut wrong_limit=false;
        let orders=trader.bound_orders.read();
        let account=trader.identity();
        for (hash,legs) in &history.live {
            let bound=orders.get(hash).ok_or_else(unknown)?;
            let record=bound.handle.lock();
            let identity=&record.identity;
            if bound.market.id!=id || identity.token_id!=token || order["amount"]!=bound.requested.to_string()
                || order["quoteType"]!=if identity.side==Side::Buy {"Bid"} else {"Ask"} { continue; }
            let (cash,shares)=signed_terms(bound,identity.side)?;
            if U512::from(limit)*U512::from(shares)!=U512::from(cash)*U512::from(crate::service::predict_fun::WEI) {
                wrong_limit=true;
                continue;
            }
            if identity.account!=account || identity.market_id!=id || identity.signed_hash.as_ref()!=Some(hash)
                || identity.local_attempt_id==0 || identity.venue_order_id.as_deref().is_none_or(str::is_empty)
                || record.request_gross_atoms!=shares || record.submission!=crate::service::venue::Submission::Accepted
                || !matches!(record.phase,AttemptPhase::Submitted|AttemptPhase::Closed)
                || stamp.div_euclid(1000)>=bound.expiration { return Err(state()); }
            if candidate.replace((hash,legs,record.phase==AttemptPhase::Closed,shares)).is_some() {
                return Err(activity_error("R28_ACTIVITY_AMBIGUOUS"));
            }
        }
        let (hash,legs,closed,shares)=candidate.ok_or_else(||if wrong_limit {
            activity_error("R28_ACTIVITY_LIMIT")
        } else { unknown() })?;
        // Events are newest first. A cancellation is only corroboration of an
        // independently closed remainder; it never closes a live order here.
        if self.created.contains(hash) { return Err(conflict()); }
        if name!="MATCH_SUCCESS" {
            let mut remaining=shares;
            for leg in legs {
                let executed=chrono::DateTime::parse_from_rfc3339(&leg.executed_at).map_err(|_|state())?.timestamp_millis();
                if (name=="CREATE" && executed<stamp) || (name=="CANCEL" && executed>stamp) { return Err(state()); }
                remaining=remaining.checked_sub(leg.q_atoms).ok_or_else(conflict)?;
            }
            if name=="CREATE" { self.created.insert(hash.clone()); }
            else if !closed || remaining.is_zero() { return Err(state()); }
            else if !self.cancelled.insert(hash.clone()) { return Err(conflict()); }
            return Ok(());
        }
        let mut matches=legs.iter().filter(|leg|leg.order_hash==*hash && leg.token_id==token
            && leg.tx_hash.is_some() && leg.tx_hash.as_deref()==event["transactionHash"].as_str()
            && order["quoteType"]==leg.quote_type && event["amountFilled"]==leg.q_atoms.to_string()
            && event["priceExecuted"]==leg.p_atoms.to_string());
        let leg=matches.next().ok_or_else(unknown)?;
        let FeeFact::Known { amount,kind }=leg.fee else { return Err(activity_error("R28_LEG_FEE")) };
        if matches.next().is_some() || !self.matched.insert(leg_fingerprint(leg))
            || order.get("fee").is_some_and(|fee|fee.as_object().is_none_or(|f|f.len()!=2)
                || fee["amount"]!=amount.to_string() || fee["type"]!=if kind==FeeKind::Shares {"SHARES"} else {"COLLATERAL"}) {
            return Err(conflict());
        }
        Ok(())
    }
}

impl PredictFunTrader {
    /// Preserve request order separately from join! completion order. RPC exposes
    /// decoded results, not the transport envelope. No raw payload leaves the slot.
    pub(super) async fn evidence_rpc(&self, method:&str, params:Value) -> Result<Value,VenueError> {
        use super::manual_restart_1d6a::sha256_hex;
        let index = PAGES.try_with(|scope| {
            let mut pages = scope.borrow_mut();
            let index = pages.calls.len();
            let rest = pages.requests.len();
            let code = match method {
                "eth_chainId"=>"I", "eth_getBlockByNumber"=>"B", "eth_getBalance"=>"G",
                "eth_call"=>"C", "eth_getBlockReceipts"=>"R", "eth_getTransactionReceipt"=>"T", _=>"?",
            };
            pages.calls.push(json!([code,rest,chrono::Utc::now().timestamp_millis()]));
            pages.params.push(sha256_hex(params.to_string().as_bytes()));
            index
        });
        let reply = self.rpc(method,params).await?;
        if let Ok(index) = index {
            PAGES.with(|scope| {
                let mut pages = scope.borrow_mut();
                let completed = pages.results.len();
                let row = &mut pages.calls[index];
                let elapsed = chrono::Utc::now().timestamp_millis()-row[2].as_i64().unwrap();
                row.as_array_mut().unwrap().extend([json!(elapsed),json!(completed)]);
                pages.results.push(sha256_hex(reply.to_string().as_bytes()));
            });
        }
        Ok(reply)
    }

    /// An activity is not a settlement. Without attribution, never classify it as cleared.
    async fn incident_activity(&self, history: &startup_history::HistoryRead,
        redemptions: &mut BTreeMap<String,(u64,B256)>) -> anyhow::Result<(Value,Value)> {
        let proof = history.incident.as_ref().ok_or_else(|| read_error("R28_PARTITION_MISSING"))?;
        let lower = proof.last_observed.timestamp_millis() - 1;
        let upper = chrono::Utc::now().timestamp_millis() + 1;
        let mut previous = upper;
        let mut expiry = Vec::new();
        let mut orders=ActivityOrders::default();
        let invalid = activity_error;
        let mut located=BTreeMap::new();
        let request=current_takeover::context_request(self);
        let start=request.as_ref().and_then(|r|r.incident_final()).and_then(|v|v["started_at"].as_str())
            .and_then(|s|chrono::DateTime::parse_from_rfc3339(s).ok()).map(|t|t.timestamp_millis());
        if lower >= upper { return Err(invalid("R28_ACTIVITY_INTERVAL").into()); }
        let mut seen = std::collections::HashSet::new();
        let mut after: Option<String> = None;
        for _ in 0..super::super::fills::MAX_PAGES {
            let mut path = format!("/account/activity?first=100&occurredAfter={lower}&occurredBefore={upper}");
            if let Some(cursor) = &after {
                path.push_str("&after=");
                path.extend(url::form_urlencoded::byte_serialize(cursor.as_bytes()));
            }
            let page = self.incident_get::<Vec<Value>>(&path).await
                .map_err(|error| super::super::request::account_read_error(error,"ACTIVITY"))?;
            if page.data.len()>100 { return Err(invalid("R28_ACTIVITY_PAGE_SIZE").into()); }
            for event in &page.data {
                if !matches!(event["name"].as_str(),Some("CREATE"|"MATCH_SUCCESS"|"CANCEL"|"INVALIDATE"|
                    "NO_MARKET_MATCH"|"EXPIRED"|"REJECTED_POST_ONLY"|"CONVERT"|"MERGE"|"SPLIT"|"REDEEM"|"REFUND"))
                    || event["createdAt"].as_str().is_none_or(str::is_empty)
                    || event["market"]["id"].as_i64().is_none()
                    || event["market"]["categorySlug"].as_str().is_none_or(str::is_empty) {
                    return Err(invalid("R28_ACTIVITY_SCHEMA").into());
                }
                let stamp = chrono::DateTime::parse_from_rfc3339(event["createdAt"].as_str().unwrap())
                    .map_err(|_|invalid("R28_ACTIVITY_TIME"))?.timestamp_millis();
                if stamp<=lower || stamp>=upper || stamp>previous { return Err(invalid("R28_ACTIVITY_INTERVAL").into()); }
                previous = stamp;
                let id = event["market"]["id"].as_u64().ok_or_else(||invalid("R28_ACTIVITY_MARKET"))?;
                let (market,_,_) = history.markets.get(&id).ok_or_else(||invalid("R28_ACTIVITY_MARKET"))?;
                let token = event["outcome"]["onChainId"].as_str().ok_or_else(||invalid("R28_ACTIVITY_TOKEN"))?;
                if market.category_slug.as_deref()!=event["market"]["categorySlug"].as_str()
                    || event["market"].get("protocol").is_some_and(|v|v!="LEGACY")
                    || event["market"].get("isNegRisk").is_some_and(|v|*v!=market.is_neg_risk)
                    || event["market"].get("isYieldBearing").is_some_and(|v|*v!=market.is_yield_bearing)
                    || event["market"].get("conditionId").is_some_and(|v|*v!=json!(market.condition_id))
                    || event["market"].get("outcomes").is_some_and(|v|v.as_array().is_none_or(|rows|
                        !rows.iter().map(|r|r["onChainId"].as_str()).eq(market.outcomes.iter().map(|o|Some(o.on_chain_id.as_str())))))
                    || !market.outcomes.iter().any(|outcome|outcome.on_chain_id==token)
                    || event.as_object().unwrap().keys().any(|k|!matches!(k.as_str(),"name"|"createdAt"|"market"|
                        "outcome"|"transactionHash"|"amountFilled"|"priceExecuted"|"order")) {
                    return Err(invalid("R28_ACTIVITY_MARKET").into());
                }
                // A terminal, non-monetary clue for this exact object and expiry
                // instant is not an order identifier or evidence of zero fills.
                let a = &proof.batch["A"];
                if event["name"]=="EXPIRED" && event["createdAt"]==a["expires_at"] && a["token"]==token
                    && a["market_id"]==id.to_string() && expiry.is_empty()
                    && ["order","transactionHash","amountFilled","priceExecuted"].iter().all(|k|event.get(*k).is_none()) {
                    expiry.push(json!(["EXPIRED",id,token,event["createdAt"]]));
                    continue;
                }
                if event["name"]=="REDEEM" {
                    // A locator, never a payment. The live read proves the burn and credit.
                    let tx = event["transactionHash"].as_str().and_then(|s|s.parse::<B256>().ok())
                        .filter(|tx|!tx.is_zero()).ok_or_else(||invalid("R28_REDEEM_TX"))?;
                    if ["order","amountFilled","priceExecuted"].iter().any(|k|event.get(*k).is_some())
                        || !history.live.keys().any(|hash|self.bound_orders.read().get(hash).is_some_and(|bound|
                            bound.market.id==id && bound.handle.lock().identity.token_id==token))
                        || start.is_none_or(|first|stamp<first) || located.insert(token.to_owned(),(id,tx)).is_some() {
                        return Err(invalid("R28_REDEEM_OWNER").into());
                    }
                    continue;
                }
                orders.check(self,history,event,id,token,stamp,start.ok_or_else(||invalid("R28_ACTIVITY_UNATTRIBUTED"))?)?;
            }
            let Some(next) = page.cursor else {
                *redemptions=located;
                return Ok((json!({"occurredAfter":lower,"occurredBefore":upper}),Value::Array(expiry)));
            };
            if next.is_empty() || next.len()>1024 || !seen.insert(next.clone()) {
                return Err(invalid("R28_ACTIVITY_CURSOR").into());
            }
            after = Some(next);
        }
        Err(invalid("R28_ACTIVITY_PAGE_CAP").into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FillCashLeg {
    pub tx: B256,
    pub log_index: U256,
    pub block_number: U256,
    pub block_hash: B256,
    pub incoming: bool,
    pub atoms: U256,
}

#[derive(Debug, Clone)]
pub(crate) struct FillCashEvidence {
    pub identity: OrderIdentity,
    pub generation: u64,
    pub legs: Vec<FillCashLeg>,
}

#[derive(Default)]
struct FillRead {
    receipts: Option<Vec<FillCashLeg>>,
    evidence: Option<FillCashEvidence>,
}

tokio::task_local! { static FILL_READ: RefCell<FillRead>; }

pub(crate) async fn capture_fill_evidence<T>(read: impl Future<Output = T>) -> (T, Option<FillCashEvidence>) {
    FILL_READ.scope(RefCell::new(FillRead { receipts: Some(Vec::new()), evidence: None }), async {
        let result = read.await;
        let evidence = FILL_READ.with(|slot| slot.borrow_mut().evidence.take());
        (result, evidence)
    }).await
}

pub(in crate::service::predict_fun) fn finish_fill_read(snapshot: &ExecutionSnapshot) {
    let _ = FILL_READ.try_with(|slot| {
        let mut read = slot.borrow_mut();
        let legs = read.receipts.take();
        read.evidence = legs.filter(|_| snapshot.pages_complete && snapshot.accounting_complete()
            && snapshot.submission == crate::service::venue::Submission::Accepted
            && matches!(snapshot.closure, crate::service::venue::Closure::Final { .. }))
            .map(|legs| FillCashEvidence { identity: snapshot.identity.clone(), generation: snapshot.generation, legs });
    });
}

pub(super) fn observe_fill_receipt(receipt: &Value, identity: &OrderIdentity,
    route: [Address; 4], token: U256, expected: &Accounting) {
    let _ = FILL_READ.try_with(|slot| {
        let mut read = slot.borrow_mut();
        if let Some(legs) = &mut read.receipts {
            match project_fill_receipt(receipt, identity, route, token, expected) {
                Some(leg) => {
                    remember_incident_receipt(&leg, receipt);
                    legs.push(leg);
                }
                None => read.receipts = None,
            }
        }
    });
}

// Only the unambiguous direct exchange route is projected. Legacy settlement
// still accepts its original aggregation; its net is not attribution evidence.
fn project_fill_receipt(receipt: &Value, identity: &OrderIdentity,
    [owner, exchange, usdt, ctf]: [Address; 4], token: U256, expected: &Accounting) -> Option<FillCashLeg> {
    let incoming = identity.side == Side::Sell;
    let (cash_from, cash_to) = if incoming { (exchange, owner) } else { (owner, exchange) };
    let signed: B256 = identity.signed_hash.as_deref()?.parse().ok()?;
    let mut fill_seen = false;
    let mut inventory_seen = false;
    let mut cash_index = None;
    for log in receipt["logs"].as_array()? {
        let address: Address = log["address"].as_str()?.parse().ok()?;
        if ![exchange, usdt, ctf].contains(&address) { continue; }
        let topics: Vec<B256> = serde_json::from_value(log["topics"].clone()).ok()?;
        let data = hex::decode(log["data"].as_str()?.strip_prefix("0x")?).ok()?;
        match (address, topics.first()) {
            (emitter, Some(sig)) if emitter == exchange && *sig == OrderFilled::SIGNATURE_HASH => {
                let fill = OrderFilled::decode_raw_log(topics.iter().copied(), &data, true).ok()?;
                if fill.maker != owner { continue; }
                if fill_seen || fill.orderHash != signed || fill.taker != exchange { return None; }
                fill_seen = true;
            }
            (emitter, Some(sig)) if emitter == usdt && *sig == Transfer::SIGNATURE_HASH => {
                let transfer = Transfer::decode_raw_log(topics.iter().copied(), &data, true).ok()?;
                if transfer.from != owner && transfer.to != owner { continue; }
                if cash_index.is_some() || (transfer.from, transfer.to) != (cash_from, cash_to)
                    || Some(&transfer.value) != expected.net_cash.value() { return None; }
                cash_index = Some(rpc_quantity(&log["logIndex"]).ok()?);
            }
            (emitter, Some(sig)) if emitter == ctf && *sig == TransferSingle::SIGNATURE_HASH => {
                let transfer = TransferSingle::decode_raw_log(topics.iter().copied(), &data, true).ok()?;
                if transfer.id != token || (transfer.from != owner && transfer.to != owner) { continue; }
                if inventory_seen || transfer.operator != exchange || (transfer.from, transfer.to) != (cash_to, cash_from)
                    || Some(&transfer.value) != expected.net_inventory.value() { return None; }
                inventory_seen = true;
            }
            (emitter, Some(sig)) if emitter == ctf && *sig == TransferBatch::SIGNATURE_HASH => {
                let transfer = TransferBatch::decode_raw_log(topics.iter().copied(), &data, true).ok()?;
                if transfer.ids.contains(&token) && (transfer.from == owner || transfer.to == owner) { return None; }
            }
            _ => {}
        }
    }
    if !fill_seen || !inventory_seen { return None; }
    Some(FillCashLeg {
        tx: receipt["transactionHash"].as_str()?.parse().ok()?,
        log_index: cash_index?,
        block_number: rpc_quantity(&receipt["blockNumber"]).ok()?,
        block_hash: receipt["blockHash"].as_str()?.parse().ok()?,
        incoming,
        atoms: *expected.net_cash.value()?,
    })
}

use futures_util::{stream, StreamExt};
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CashAnchor {
    pub number: u64,
    pub hash: B256,
    pub timestamp: U256,
    pub collateral: U256,
    pub identity: AccountIdentity,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CashProofError {
    Unavailable(&'static str),
    Read(VenueError),
    Conflict(&'static str),
}

use CashProofError::{Conflict, Unavailable};

impl From<VenueError> for CashProofError {
    fn from(error: VenueError) -> Self {
        match (error.code, error.reason.as_str()) {
            // The RPC boundary also uses ReadUnavailable for invalid or absent replies.
            (VenueErrorCode::ReadUnavailable, "RPC_RESULT_MISSING") => Unavailable("RPC_RESULT_MISSING"),
            (VenueErrorCode::ReadUnavailable, "RPC_JSON" | "RPC_RESPONSE" | "ABI_RESULT"
                | "INVALID_HEX" | "RPC_METHOD_NOT_ALLOWED" | "MISSING_READ_CONTEXT") => Conflict("PROOF_RPC_INVALID"),
            (VenueErrorCode::ReadUnavailable, _) => Self::Read(error),
            _ => Conflict("PROOF_READ_INVALID"),
        }
    }
}

// Restrict the new reply classification to the existing bound R22 subreads.
tokio::task_local! { static ACTIVE_R22_RPC: (); }

async fn r22_rpc_reply<T>(active: bool, read: impl Future<Output = T>) -> T {
    if active { ACTIVE_R22_RPC.scope((), read).await } else { read.await }
}

// Shared by the HTTP reply and the offline raw-response fixture.
pub(in crate::service::predict_fun) fn decode_rpc_reply(body: Value) -> Result<Value, VenueError> {
    if body.get("id") != Some(&json!(1)) || body.get("jsonrpc") != Some(&json!("2.0")) {
        return Err(read_error("RPC_RESPONSE"));
    }
    if let Some(error) = body.get("error") {
        // Ethereum RPC -32005 (Limit exceeded). Never classify by provider text.
        if ACTIVE_R22_RPC.try_with(|_| ()).is_ok() && body.get("result").is_none()
            && error.is_object() && error["code"].as_i64() == Some(-32005)
            && error["message"].is_string()
        {
            return Err(read_error("RPC_LIMIT_EXCEEDED"));
        }
        return Err(read_error("RPC_RESPONSE"));
    }
    body.get("result")
        .filter(|value| !value.is_null())
        .cloned()
        .ok_or_else(|| read_error("RPC_RESULT_MISSING"))
}

type ProofResult<T> = Result<T, CashProofError>;

fn field<T: serde::de::DeserializeOwned>(value: &Value, reason: &'static str) -> ProofResult<T> {
    serde_json::from_value(value.clone()).map_err(|_| Unavailable(reason))
}

fn number(value: &Value) -> ProofResult<u64> {
    u64::try_from(rpc_quantity(value).map_err(|_| Unavailable("QUANTITY"))?)
        .map_err(|_| Conflict("QUANTITY_OVERFLOW"))
}

struct CashHeader {
    number: u64,
    hash: B256,
    parent: B256,
    bloom: alloy_primitives::Bloom,
    txs: Vec<B256>,
}

#[derive(Debug, PartialEq, Eq)]
struct CashLog {
    index: u64,
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
}

#[derive(Debug, PartialEq, Eq)]
struct CashReceipt {
    status: u64,
    logs: Vec<CashLog>,
}

#[derive(Debug)]
struct CashTransaction {
    block_number: u64,
    block_hash: B256,
    tx: B256,
    receipt: CashReceipt,
}

fn parse_receipt(raw: &Value, header: &CashHeader, index: usize) -> ProofResult<CashReceipt> {
    check_receipt_identity(raw, header, index)?;
    let status = number(&raw["status"])?;
    let raw_logs = raw["logs"].as_array().ok_or(Unavailable("RECEIPT_LOGS"))?;
    if status > 1 || (status == 0 && !raw_logs.is_empty()) {
        return Err(Conflict("RECEIPT_STATUS"));
    }
    let mut logs = Vec::with_capacity(raw_logs.len());
    for log in raw_logs {
        if field::<bool>(&log["removed"], "LOG_REMOVED")? {
            return Err(Conflict("LOG_REMOVED"));
        }
        check_receipt_identity(log, header, index)?;
        logs.push(CashLog {
            index: number(&log["logIndex"])?,
            address: field(&log["address"], "LOG_ADDRESS")?,
            topics: field(&log["topics"], "LOG_TOPICS")?,
            data: field(&log["data"], "LOG_DATA")?,
        });
    }
    if startup_settlement::active() {
        logs.sort_by_key(|log| log.index);
        if logs.windows(2).any(|pair| pair[0].index == pair[1].index) { return Err(Conflict("DUPLICATE_PAYOUT_LEG")); }
    }
    Ok(CashReceipt { status, logs })
}

fn check_receipt_identity(raw: &Value, header: &CashHeader, index: usize) -> ProofResult<()> {
    if number(&raw["blockNumber"])? != header.number
        || field::<B256>(&raw["blockHash"], "RECEIPT_BLOCK")? != header.hash
        || number(&raw["transactionIndex"])? != index as u64
        || field::<B256>(&raw["transactionHash"], "RECEIPT_TX")? != header.txs[index]
    {
        return Err(Conflict("RECEIPT_IDENTITY"));
    }
    Ok(())
}

/// One fenced read only. Closed orders carry no payment authority.
tokio::task_local! {
    pub(crate) static INCIDENT_LEFT: Option<CashAnchor>;
    static INCIDENT_RECEIPTS: RefCell<Vec<(FillCashLeg, Value)>>;
}

// Only the strict projections made by this read may explain its owner transfers.
fn remember_incident_receipt(leg: &FillCashLeg, receipt: &Value) {
    let _ = INCIDENT_RECEIPTS.try_with(|rows| {
        rows.borrow_mut().push((leg.clone(), receipt.clone()));
    });
}

struct IncidentCash {
    incoming: U256,
    outgoing: U256,
    payments: BTreeMap<String,FillCashLeg>,
}

impl IncidentCash {
    fn new(incoming: U256, outgoing: U256) -> Self {
        Self { incoming, outgoing, payments:BTreeMap::new() }
    }

    fn credit(&mut self, token:&str, leg:FillCashLeg) -> Result<(),VenueError> {
        if !leg.incoming || leg.atoms.is_zero() || self.payments.contains_key(token)
            || self.payments.values().any(|paid|paid.tx==leg.tx) {
            return Err(mismatch("R28_DUPLICATE_PAYOUT"));
        }
        self.incoming=self.incoming.checked_add(leg.atoms).ok_or_else(||mismatch("R28_FILL_OVERFLOW"))?;
        self.payments.insert(token.to_owned(),leg);
        Ok(())
    }

    fn reconcile(&self,cash:U256) -> Result<(),VenueError> {
        if cash.checked_add(self.outgoing)!=Some(self.incoming) { return Err(mismatch("R28_LIVE_CASH")); }
        Ok(())
    }

    // R22 proves (left, right]; cumulative activity can also contain earlier payments.
    fn check_segment(&self,left:&CashAnchor,target:&CashTarget,proof:&CashProof) -> Result<(),VenueError> {
        let expected=self.payments.get(&target.token.to_string())
            .filter(|leg|leg.block_number>U256::from(left.number));
        if proof.payout.as_ref()!=expected || expected.is_some_and(|leg|leg.atoms!=target.payout) {
            return Err(mismatch("R28_CLAIM_SEGMENT"));
        }
        Ok(())
    }
}

impl ChainRead<'_> {
    async fn incident_redemption(&self, tx:B256, target:&CashTarget, start:U256, cash:U256) -> ProofResult<FillCashLeg> {
        let raw=self.trader.evidence_rpc("eth_getTransactionReceipt",json!([tx])).await?;
        let height=number(&raw["blockNumber"])?;
        let anchor=self.cash_anchor(cash)?;
        if anchor.identity.chain_id!=56 || height>anchor.number || tx.is_zero() {
            return Err(Conflict("R28_REDEEM_BLOCK"));
        }
        let block=self.trader.evidence_rpc("eth_getBlockByNumber",json!([format!("{height:#x}"),false])).await?;
        let timestamp=rpc_quantity(&block["timestamp"])?;
        let header=self.cash_header(height,[&anchor,&anchor]).await?;
        if timestamp<start || timestamp>anchor.timestamp || number(&block["number"])?!=height
            || header.hash.is_zero() || field::<B256>(&block["hash"],"HEADER_HASH")?!=header.hash {
            return Err(Conflict("R28_REDEEM_BLOCK"));
        }
        let index=header.txs.iter().position(|hash|*hash==tx).ok_or(Conflict("RECEIPT_IDENTITY"))?;
        let mut log_count=0;
        charge_logs(&raw,&mut log_count)?;
        let receipt=parse_receipt(&raw,&header,index)?;
        if receipt.status!=1 || receipt.logs.windows(2).any(|w|w[0].index>=w[1].index) {
            return Err(Conflict("R28_REDEEM_RECEIPT"));
        }
        let transaction=CashTransaction { block_number:height, block_hash:header.hash, tx, receipt };
        let owner=self.trader.trading_address();
        let (usdt,ctf,_)=assets(56,false,false);
        let (index,index_set)=redemption_leg(&transaction,target,owner,usdt,ctf)?
            .ok_or(Conflict("R28_REDEEM_MISSING"))?;
        for log in &transaction.receipt.logs {
            if let Some(transfer)=cash_transfer(log,usdt)? {
                if (transfer.from==owner || transfer.to==owner) && log.index!=index {
                    return Err(Conflict("UNATTRIBUTED_CASH"));
                }
            }
        }
        let collection=self.call(ctf,RedemptionRead::getCollectionIdCall {
            parentCollectionId:B256::ZERO,conditionId:target.condition,indexSet:index_set }).await?._0;
        let position=self.call(ctf,RedemptionRead::getPositionIdCall {
            collateralToken:usdt,collectionId:collection }).await?._0;
        if position!=target.token || self.cash_header(height,[&anchor,&anchor]).await?.hash!=header.hash {
            return Err(Conflict("R28_REDEEM_DRIFT"));
        }
        let leg = FillCashLeg { tx,log_index:U256::from(index),block_number:U256::from(height),
            block_hash:header.hash,incoming:true,atoms:target.payout };
        remember_incident_receipt(&leg, &raw);
        Ok(leg)
    }

    async fn check_live_segment(&self, left: &CashAnchor, cash: U256) -> ProofResult<()> {
        let right = self.cash_anchor(cash)?;
        let owner = self.trader.trading_address();
        let (usdt, _, _) = assets(right.identity.chain_id, false, false);
        let mut expected = HashMap::new();
        for (leg, raw) in INCIDENT_RECEIPTS.with(|rows| rows.take()) {
            if leg.block_number > U256::from(right.number) { return Err(Conflict("R28_FUTURE_LEG")); }
            if leg.block_number <= U256::from(left.number) { continue; }
            if expected.insert(leg.tx, (leg, raw)).is_some() { return Err(Conflict("R28_DUPLICATE_LEG")); }
        }
        let (txs, short) = self.cash_census_inner(left, &right, true).await?;
        let mut balance = left.collateral;
        for tx in txs {
            for log in &tx.receipt.logs {
                let Some(transfer) = cash_transfer(log, usdt)? else { continue; };
                if transfer.from != owner && transfer.to != owner { continue; }
                let (leg, raw) = expected.remove(&tx.tx).ok_or(Conflict("UNATTRIBUTED_CASH"))?;
                let header = self.cash_header(tx.block_number, [left, &right]).await?;
                let index = header.txs.iter().position(|hash| *hash == tx.tx).ok_or(Conflict("RECEIPT_IDENTITY"))?;
                if transfer.from == transfer.to || leg.incoming != (transfer.to == owner)
                    || leg.atoms != transfer.value || leg.log_index != U256::from(log.index)
                    || leg.block_number != U256::from(tx.block_number) || leg.block_hash != tx.block_hash
                    || header.hash != tx.block_hash || parse_receipt(&raw, &header, index)? != tx.receipt {
                    return Err(Conflict("CASH_LEG_ATTRIBUTION"));
                }
                balance = if leg.incoming { balance.checked_add(leg.atoms) } else { balance.checked_sub(leg.atoms) }
                    .ok_or(Conflict("CASH_OVERFLOW"))?;
            }
        }
        if short || !expected.is_empty() { return Err(Unavailable("RECEIPT_CENSUS_SHORT")); }
        if balance != cash { return Err(Conflict("CASH_DELTA")); }
        Ok(())
    }

    /// Height-pinned calls must still refer to the same block after the last await.
    async fn check_incident_anchor(&self) -> anyhow::Result<()> {
        let head = self.trader.evidence_rpc("eth_getBlockByNumber",json!([self.block,false])).await?;
        if head["number"]!=self.block || head["hash"]!=json!(self.hash)
            || rpc_quantity(&head["timestamp"])?!=self.timestamp {
            return Err(mismatch("R28_ANCHOR_DRIFT").into());
        }
        Ok(())
    }

    /// Re-use the original same-chain settlement decoder, not an order-detail
    /// poll. Live state still owns applied deltas and the R22 claim decision.
    async fn check_incident_live(&self, history:&startup_history::HistoryRead, open:&[String],
        closed:&[RuntimeClaimInventory], cash:U256, redemptions:BTreeMap<String,(u64,B256)>)
        -> anyhow::Result<IncidentCash> {
        use super::super::fills;
        let trader = self.trader;
        let request = current_takeover::context_request(trader).ok_or_else(||mismatch("R28_CONTEXT_MISSING"))?;
        let outer = request.incident_final().ok_or_else(||mismatch("R28_FINAL_MISSING"))?;
        let opening = outer["cash_atoms"].as_str().ok_or_else(||mismatch("R28_CASH_DRIFT"))?.parse::<U256>()?;
        let start=chrono::DateTime::parse_from_rfc3339(outer["started_at"].as_str()
            .ok_or_else(||mismatch("R28_LIVE_TIME"))?)?;
        let first_second=U256::from(u64::try_from(start.timestamp())?);
        // Reopen only the located pre-window movements against K0, never
        // against a later balance which includes live fills and payouts.
        let proof=history.incident.as_ref().ok_or_else(||mismatch("R28_PARTITION_MISSING"))?;
        Box::pin(self.incident_changes(proof,opening)).await.map_err(|error|match error {
            CashProofError::Read(error)=>error,
            Conflict(reason)=>mismatch(reason),
            Unavailable(reason)=>read_error(reason),
        })?;
        let mut incoming = opening;
        let mut outgoing = U256::ZERO;
        let mut resting = HashSet::new();
        let mut receipts = HashSet::new();
        let mut owners = HashSet::new();
        let mut inventory=BTreeMap::new();
        let mut attempts=HashSet::new();
        let mut venue_ids=HashSet::new();
        let mut occupied=U256::ZERO;
        let mut reserved=BTreeMap::<String,U256>::new();
        for (hash,legs) in &history.live {
            let bound = trader.bound_orders.read().get(hash).cloned().ok_or_else(||mismatch("R28_BOUND"))?;
            let record = bound.handle.lock().clone();
            let identity = &record.identity;
            if identity.account!=trader.identity() || identity.signed_hash.as_ref()!=Some(hash)
                || identity.local_attempt_id==0 || record.request_gross_atoms!=bound.requested
                || record.submission!=crate::service::venue::Submission::Accepted
                || !matches!(record.phase,AttemptPhase::Submitted|AttemptPhase::Closed)
                || !attempts.insert(identity.local_attempt_id) || identity.market_id!=bound.market.id {
                return Err(mismatch("R28_BOUND").into());
            }
            let id = identity.venue_order_id.as_ref().filter(|s|!s.is_empty()).ok_or_else(||mismatch("R28_BOUND"))?;
            if !venue_ids.insert(id.clone()) { return Err(mismatch("R28_BOUND").into()); }
            if open.contains(id) && (record.phase==AttemptPhase::Closed || !resting.insert(id.clone())
                || bound.expiration<=0 || self.timestamp>=U256::from(bound.expiration as u64)) {
                return Err(mismatch("R28_OPEN_ORDER").into());
            }
            if record.phase!=AttemptPhase::Closed && !open.contains(id) { return Err(mismatch("R28_IN_FLIGHT").into()); }
            let (limit_cash,shares)=signed_terms(&bound,identity.side)?;
            if identity.side==Side::Buy && limit_cash>record.r0 { return Err(mismatch("R28_BOUND").into()); }
            for leg in legs {
                use alloy_primitives::U512;
                let executed=chrono::DateTime::parse_from_rfc3339(&leg.executed_at)?;
                let cost=U512::from(leg.p_atoms)*U512::from(shares);
                let limit=U512::from(limit_cash)*U512::from(crate::service::predict_fun::WEI);
                if executed<start || executed.timestamp()>=bound.expiration
                    || U256::from(u64::try_from(executed.timestamp())?)>self.timestamp
                    || leg.order_hash!=*hash || leg.token_id!=identity.token_id
                    || leg.quote_type!=if identity.side==Side::Buy {"Bid"} else {"Ask"}
                    || if identity.side==Side::Buy {cost>limit} else {cost<limit} {
                    return Err(mismatch("R28_FILL_CONSTRAINT").into());
                }
            }
            let facts = fills::cumulative(legs,U256::ZERO)?;
            if open.contains(id) {
                let remaining=shares.checked_sub(facts.gross_q_atoms).filter(|q|!q.is_zero())
                    .ok_or_else(||mismatch("R28_OPEN_ORDER"))?;
                let required=if identity.side==Side::Buy {
                    use alloy_primitives::U512;
                    let value=(U512::from(remaining)*U512::from(limit_cash)).div_ceil(U512::from(shares));
                    occupied=occupied.checked_add(value.to::<U256>()).ok_or_else(||mismatch("R28_FILL_OVERFLOW"))?;
                    if occupied>cash { return Err(mismatch("R28_OPEN_OCCUPANCY").into()); }
                    occupied
                } else {
                    if record.reserved_sell<remaining { return Err(mismatch("R28_OPEN_OCCUPANCY").into()); }
                    let total=reserved.entry(identity.token_id.clone()).or_default();
                    *total=total.checked_add(remaining).ok_or_else(||mismatch("R28_FILL_OVERFLOW"))?;
                    remaining
                };
                self.authorize(&bound.market,identity.token_id.parse()?,identity.side,required).await?;
            }
            if facts.gross_q_atoms>bound.requested || facts.tx_hashes.iter().any(|tx|!receipts.insert(tx.clone())) {
                return Err(mismatch("R28_FILL_CONFLICT").into());
            }
            let accounting = fills::accounting(identity.side,facts.gross_q_atoms,facts.gross_cash_atoms,
                facts.collateral_fee_atoms,facts.share_fee_atoms);
            // Require the original per-receipt projection as well as settled's
            // aggregate check. Opposing unrelated transfers cannot cancel out.
            let projected=FILL_READ.scope(RefCell::new(FillRead { receipts:Some(vec![]),evidence:None }),async {
                if !Box::pin(self.settled(&bound,identity,legs,&accounting)).await? {
                    return Err(mismatch("R28_UNSETTLED_FILL"));
                }
                FILL_READ.with(|slot|slot.borrow_mut().receipts.take()).ok_or_else(||mismatch("R28_FILL_ROUTE"))
            }).await?;
            if projected.len()!=facts.tx_hashes.len() {
                return Err(mismatch("R28_UNSETTLED_FILL").into());
            }
            for payment in &projected {
                let block=trader.evidence_rpc("eth_getBlockByNumber",json!([format!("{:#x}",payment.block_number),false])).await?;
                let stamp=rpc_quantity(&block["timestamp"])?;
                if payment.tx.is_zero() || payment.block_hash.is_zero() || block["hash"]!=json!(payment.block_hash)
                    || rpc_quantity(&block["number"])?!=payment.block_number || stamp<first_second || stamp>self.timestamp
                    || block["transactions"].as_array().is_none_or(|txs|txs.iter().filter(|tx|**tx==json!(payment.tx)).count()!=1) {
                    return Err(mismatch("R28_FILL_BLOCK").into());
                }
            }
            // A consumed claim may no longer be in `closed`. Reconstruct only
            // current-window holdings from verified executions, never from H.
            {
                if redemptions.get(&identity.token_id).is_some_and(|(market,_)|
                    identity.market_id!=*market || record.phase!=AttemptPhase::Closed) {
                    return Err(mismatch("R28_REDEEM_OWNER").into());
                }
                let (buys,sells,last,id)=inventory.entry(identity.token_id.clone())
                    .or_insert((U256::ZERO,U256::ZERO,U256::ZERO,identity.market_id));
                if *id!=identity.market_id { return Err(mismatch("R28_BOUND_MARKET").into()); }
                let total=if identity.side==Side::Buy {buys} else {sells};
                let amount=*accounting.net_inventory.value().ok_or_else(||mismatch("R28_FILL_AMOUNT"))?;
                *total=total.checked_add(amount).ok_or_else(||mismatch("R28_FILL_OVERFLOW"))?;
                for leg in projected { *last=(*last).max(leg.block_number); }
            }
            let net = *accounting.net_cash.value().ok_or_else(||mismatch("R28_FILL_AMOUNT"))?;
            let total = if identity.side==Side::Buy { &mut outgoing } else { &mut incoming };
            *total = total.checked_add(net).ok_or_else(||mismatch("R28_FILL_OVERFLOW"))?;
            for item in closed.iter().filter(|item|item.identity.signed_hash.as_ref()==Some(hash)) {
                if &item.identity!=identity || !owners.insert(hash) || record.phase!=AttemptPhase::Closed
                    || accounting.net_inventory.value()!=Some(&item.inventory_atoms) {
                    return Err(mismatch("R28_CLAIM_OWNER").into());
                }
            }
        }
        if resting.len()!=open.len() || owners.len()!=closed.len() { return Err(mismatch("R28_LIVE_OWNER").into()); }
        let mut ledger=IncidentCash::new(incoming,outgoing);
        for (token,(id,tx)) in redemptions {
            let (buys,sells,last_fill,_)=inventory.remove(&token).ok_or_else(||mismatch("R28_REDEEM_OWNER"))?;
            let quantity=buys.checked_sub(sells).filter(|q|!q.is_zero()).ok_or_else(||mismatch("R28_REDEEM_OWNER"))?;
            let mut candidates=closed.iter().filter(|item|item.identity.token_id==token);
            if candidates.next().is_some_and(|owner|owner.identity.market_id!=id || owner.identity.side!=Side::Buy
                || owner.inventory_atoms!=quantity) { return Err(mismatch("R28_REDEEM_OWNER").into()); }
            let (route,market,_)=history.markets.get(&id).ok_or_else(||mismatch("R28_REDEEM_OWNER"))?;
            if candidates.next().is_some() || route.is_neg_risk || route.is_yield_bearing
                || receipts.iter().any(|hash|hash.parse::<B256>().ok()==Some(tx))
                || !self.position_balance(route,&token).await?.is_zero() {
                return Err(mismatch("R28_REDEEM_OWNER").into());
            }
            let claim=PredictFunTrader::settlement_from_market(&token,route,market.clone())?
                .and_then(|settled|settled.claimed_win(&token,quantity))
                .ok_or_else(||mismatch("R28_REDEEM_UNSETTLED"))?;
            let target=CashTarget { condition:route.condition_id.filter(|id|!id.is_zero())
                .ok_or_else(||mismatch("R28_REDEEM_CONDITION"))?,token:token.parse()?,
                quantity,payout:claim.claim_atoms };
            let leg=Box::pin(self.incident_redemption(tx,&target,first_second,cash)).await
                .map_err(|error|match error {
                    CashProofError::Read(error)=>error,
                    Conflict(reason)=>mismatch(reason),
                    Unavailable(reason)=>read_error(reason),
                })?;
            if leg.block_number<=last_fill { return Err(mismatch("R28_REDEEM_TIME").into()); }
            ledger.credit(&token,leg)?;
        }
        // A missing REST row does not prove zero. Include open sells in the
        // per-token check even if no order for this token has filled yet.
        for (token,(buys,sells,_,id)) in inventory {
            let expected=buys.checked_sub(sells).ok_or_else(||mismatch("R28_LIVE_INVENTORY"))?;
            let (route,market,_)=history.markets.get(&id).ok_or_else(||mismatch("R28_BOUND_MARKET"))?;
            let actual=self.position_balance(route,&token).await?;
            if reserved.get(&token).is_some_and(|held|*held>actual) {
                return Err(mismatch("R28_OPEN_OCCUPANCY").into());
            }
            if actual!=expected && !(actual.is_zero() && PredictFunTrader::settlement_from_market(
                &token,route,market.clone())?.is_some_and(|result|result.payout==0.0)) {
                return Err(mismatch("R28_LIVE_INVENTORY").into());
            }
        }
        ledger.reconcile(cash)?;
        Ok(ledger)
    }

    /// Only an independently settled, directly attributable token movement can
    /// explain this discontinuity. Never turn the old reservation into cash.
    async fn incident_changes(&self, proof: &super::manual_restart_1d6a::current_takeover::IncidentHistory,
        cash: U256) -> ProofResult<Value> {
        let expected = proof.first_changes.as_ref();
        if cash == proof.old_cash && expected.is_none_or(|rows| rows == &json!([])) {
            return Ok(json!([]));
        }
        let owner = self.trader.trading_address();
        let mut right = self.cash_anchor(cash)?;
        let (usdt, _, _) = assets(right.identity.chain_id, false, false);
        // A later slot reopens the located interval. It must never move the
        // search window forward and silently drop an already known operation.
        let lower = if let Some(rows) = expected {
            let rows = rows.as_array().ok_or(Conflict("R28_CHANGE_LOCATION"))?;
            let mut heights = rows.iter().map(|row|row["block_number"].as_u64()
                .ok_or(Conflict("R28_CHANGE_LOCATION"))).collect::<ProofResult<Vec<_>>>()?;
            heights.sort_unstable();
            let last = *heights.last().ok_or(Conflict("R28_CHANGE_RESIDUAL"))?;
            let before = heights[0].checked_sub(1).ok_or(Conflict("R28_CHANGE_INTERVAL"))?;
            if last>right.number || last-before>96 { return Err(Conflict("R28_CHANGE_INTERVAL")); }
            if last<right.number {
                let block = format!("{last:#x}");
                let raw = self.trader.evidence_rpc("eth_getBlockByNumber",json!([block,false])).await?;
                let end = ChainRead { trader:self.trader,block,hash:field(&raw["hash"],"HEADER_HASH")?,
                    timestamp:rpc_quantity(&raw["timestamp"])? };
                if number(&raw["number"])?!=last || end.timestamp>self.timestamp || end.hash.is_zero()
                    || end.call(usdt,TokenRead::balanceOfCall { owner }).await?._0!=cash {
                    return Err(Conflict("R28_CHANGE_RESIDUAL"));
                }
                right=end.cash_anchor(cash)?;
            }
            before
        } else { right.number.checked_sub(96).ok_or(Unavailable("HEADER_BUDGET"))? };
        let raw = self.trader.evidence_rpc("eth_getBlockByNumber", json!([format!("{lower:#x}"),false])).await?;
        let left = ChainRead { trader:self.trader, block:format!("{lower:#x}"),
            hash:field(&raw["hash"],"HEADER_HASH")?, timestamp:rpc_quantity(&raw["timestamp"])? };
        if number(&raw["number"])? != lower || left.hash.is_zero() || left.timestamp >= right.timestamp
            || left.timestamp <= U256::from(proof.last_observed.timestamp().max(0) as u64) {
            return Err(Conflict("R28_CHANGE_INTERVAL"));
        }
        let previous = left.call(usdt, TokenRead::balanceOfCall { owner }).await?._0;
        if previous != proof.old_cash { return Err(Unavailable("R28_CHANGE_LOCATION")); }
        let (transactions, short) = self.cash_census_inner(&left.cash_anchor(previous)?, &right, true).await?;
        if short { return Err(Unavailable("R28_CHANGE_RECEIPTS")); }
        let mut changes = BTreeMap::new();
        let mut reflected = previous;
        let mut transactions=transactions.into_iter().peekable();
        let mut changed_block=None;
        while let Some(tx)=transactions.next() {
            for log in &tx.receipt.logs {
                let Some(transfer) = cash_transfer(log, usdt)? else { continue; };
                if transfer.from != owner && transfer.to != owner { continue; }
                // A contract call, redemption or a bundled fill is not a plain transfer.
                if tx.receipt.status != 1 || tx.receipt.logs.len() != 1 || transfer.from == transfer.to
                    || transfer.from.is_zero() || transfer.to.is_zero() || transfer.value.is_zero() || tx.tx.is_zero() {
                    return Err(Conflict("R28_CHANGE_ATTRIBUTION"));
                }
                let block = self.trader.evidence_rpc("eth_getBlockByNumber",json!([format!("{:#x}",tx.block_number),false])).await?;
                let timestamp = number(&block["timestamp"])?;
                if number(&block["number"])? != tx.block_number || field::<B256>(&block["hash"],"HEADER_HASH")? != tx.block_hash
                    || U256::from(timestamp) <= left.timestamp || U256::from(timestamp) > right.timestamp {
                    return Err(Conflict("R28_CHANGE_BLOCK"));
                }
                let raw = self.trader.evidence_rpc("eth_getTransactionReceipt",json!([tx.tx])).await?;
                let header = CashHeader { number:tx.block_number, hash:tx.block_hash,
                    txs:field(&block["transactions"],"HEADER_TRANSACTIONS")?,
                    parent:field(&block["parentHash"],"HEADER_PARENT")?, bloom:field(&block["logsBloom"],"HEADER_BLOOM")? };
                let index = header.txs.iter().position(|hash| hash == &tx.tx).ok_or(Conflict("RECEIPT_IDENTITY"))?;
                if parse_receipt(&raw,&header,index)? != tx.receipt || field::<Address>(&raw["to"],"RECEIPT_TO")? != usdt
                    || field::<Address>(&raw["from"],"RECEIPT_FROM")? != transfer.from {
                    return Err(Conflict("R28_CHANGE_ATTRIBUTION"));
                }
                let incoming = transfer.to == owner;
                reflected = if incoming { reflected.checked_add(transfer.value) } else { reflected.checked_sub(transfer.value) }
                    .ok_or(Conflict("R28_CHANGE_OVERFLOW"))?;
                let key = (timestamp,tx.tx,log.index);
                let row = json!({"transaction_hash":tx.tx,"log_index":log.index,"block_hash":tx.block_hash,
                    "block_number":tx.block_number,"timestamp_seconds":timestamp,"kind":"TRANSFER","owner":owner,
                    "from":transfer.from,"to":transfer.to,"asset":usdt,"direction":if incoming {"IN"} else {"OUT"},
                    "amount":transfer.value.to_string(),"unit":"USDT_ATOMS_18","fee_atoms":"0",
                    "settlement":"SUCCESS","reflection":"RECEIPT_AND_BALANCE_DELTA"});
                if changes.insert(key,row).is_some() { return Err(Conflict("R28_DUPLICATE_CHANGE")); }
                changed_block=Some(U256::from(timestamp));
            }
            // The chain exposes end-of-block balances, not per-log balances.
            // Check each affected intermediate block before accepting any offset.
            if transactions.peek().is_none_or(|next|next.block_number!=tx.block_number) {
                if let Some(timestamp)=changed_block.take().filter(|_|tx.block_number<right.number) {
                    let point=ChainRead { trader:self.trader,block:format!("{:#x}",tx.block_number),
                        hash:tx.block_hash,timestamp };
                    if point.call(usdt,TokenRead::balanceOfCall {owner}).await?._0!=reflected {
                        return Err(Conflict("R28_CHANGE_INTERMEDIATE"));
                    }
                    self.cash_header(tx.block_number,[&point.cash_anchor(reflected)?, &right]).await?;
                }
            }
        }
        let rows = Value::Array(changes.into_values().collect());
        if reflected != cash || expected.is_some_and(|first| first != &rows) {
            return Err(Conflict("R28_CHANGE_RESIDUAL"));
        }
        Ok(rows)
    }

    fn cash_anchor(&self, collateral: U256) -> ProofResult<CashAnchor> {
        Ok(CashAnchor { number: number(&json!(self.block))?, hash: self.hash,
            timestamp: self.timestamp, collateral, identity: self.trader.identity() })
    }

    async fn cash_header(&self, height: u64, endpoints: [&CashAnchor; 2]) -> ProofResult<CashHeader> {
        let raw = self.trader.evidence_rpc("eth_getBlockByNumber", json!([format!("{height:#x}"), false])).await?;
        let number = number(&raw["number"])?;
        let hash = field(&raw["hash"], "HEADER_HASH")?;
        if number != height || endpoints.iter().any(|end| end.number == height && end.hash != hash) {
            return Err(Conflict("CANONICAL_ENDPOINT"));
        }
        Ok(CashHeader { number, hash, parent: field(&raw["parentHash"], "HEADER_PARENT")?,
            bloom: field(&raw["logsBloom"], "HEADER_BLOOM")?,
            txs: field(&raw["transactions"], "HEADER_TRANSACTIONS")? })
    }

    async fn cash_census(&self, left: &CashAnchor, right: &CashAnchor) -> ProofResult<(Vec<CashTransaction>, bool)> {
        self.cash_census_inner(left,right,false).await
    }

    async fn cash_census_inner(&self, left:&CashAnchor, right:&CashAnchor, incident:bool)
        -> ProofResult<(Vec<CashTransaction>,bool)> {
        let span = right.number.checked_sub(left.number).ok_or(Conflict("BLOCK_REGRESSION"))?;
        if left.identity != right.identity || right.timestamp < left.timestamp || (span == 0 && (left.hash != right.hash
            || left.collateral != right.collateral || left.timestamp != right.timestamp)) {
            return Err(Conflict("ANCHOR_CONFLICT"));
        }
        if span > 96 { return Err(Unavailable("HEADER_BUDGET")); }
        let owner = self.trader.trading_address();
        let (usdt, _, _) = assets(right.identity.chain_id, false, false);
        let topic = owner.into_word();
        let ends = [left, right];
        let mut headers = stream::iter(left.number..=right.number)
            .map(|height| self.cash_header(height, ends)).buffered(8);
        let mut previous: Option<CashHeader> = None;
        let mut candidates = Vec::new();
        let mut tx_count = 0usize;
        let mut seen = HashSet::new();
        while let Some(header) = headers.next().await {
            let header = header?;
            if let Some(parent) = previous.replace(header) {
                let child = previous.as_ref().unwrap();
                if child.parent != parent.hash { return Err(Conflict("HEADER_PARENT")); }
                if parent.number != left.number && cash_candidate(&parent, usdt, topic) {
                    push_candidate(parent, &mut candidates, &mut tx_count, &mut seen)?;
                }
            }
        }
        if let Some(last) = previous.filter(|last| last.number != left.number && cash_candidate(last, usdt, topic)) {
            push_candidate(last, &mut candidates, &mut tx_count, &mut seen)?;
        }
        let mut log_count = 0usize;
        let mut census = Vec::with_capacity(tx_count);
        let mut short_logs = false;
        for header in &candidates {
            let batch = self.trader.evidence_rpc("eth_getBlockReceipts", json!([format!("{:#x}", header.number)])).await?;
            let batch = batch.as_array().ok_or(Unavailable("BLOCK_RECEIPTS"))?;
            // §R22.2(3) requires an exact no-null batch; a null entry stays
            // missing evidence even when every single receipt read agrees.
            short_logs |= batch.iter().any(Value::is_null);
            let mut indexed = BTreeMap::new();
            for raw in batch.iter().filter(|raw| !raw.is_null()) {
                let index = usize::try_from(number(&raw["transactionIndex"])?)
                    .map_err(|_| Conflict("RECEIPT_INDEX"))?;
                if index >= header.txs.len() || indexed.contains_key(&index) {
                    return Err(Conflict("EXTRA_OR_DUPLICATE_RECEIPT"));
                }
                charge_logs(raw, &mut log_count)?;
                indexed.insert(index, (raw,parse_receipt(raw, header, index)?));
            }
            let mut singles = stream::iter(header.txs.iter().copied()).map(|tx: B256| async move {
                self.trader.evidence_rpc("eth_getTransactionReceipt", json!([tx])).await
            }).buffered(4).enumerate();
            let mut next_log = 0u64;
            while let Some((index, single)) = singles.next().await {
                let single = single?;
                charge_logs(&single, &mut log_count)?;
                let full = parse_receipt(&single, header, index)?;
                if let Some((raw,batch)) = indexed.remove(&index) {
                    if incident && (raw["from"]!=single["from"] || raw["to"]!=single["to"]) {
                        return Err(Conflict("RECEIPT_READ_DISAGREEMENT"));
                    }
                    if batch.status != full.status || batch.logs.iter().zip(&full.logs).any(|(a, b)| a != b) {
                        return Err(Conflict("RECEIPT_READ_DISAGREEMENT"));
                    }
                    short_logs |= batch.logs.len() != full.logs.len();
                } else {
                    short_logs = true;
                }
                for log in &full.logs {
                    if log.index != next_log { return Err(Conflict("BLOCK_LOG_INDEX")); }
                    next_log += 1;
                }
                census.push(CashTransaction { block_number: header.number, block_hash: header.hash,
                    tx: header.txs[index], receipt: full });
            }
        }
        // Check canonicality again after the last child read, not only at entry.
        for end in ends { self.cash_header(end.number, ends).await?; }
        // Keep independently checked logs even on a short batch response so
        // already-proven conflicts cannot be downgraded to missing evidence.
        Ok((census, short_logs))
    }
}

fn cash_candidate(header: &CashHeader, usdt: Address, owner: B256) -> bool {
    header.bloom.contains_input(alloy_primitives::BloomInput::Raw(usdt.as_slice()))
        && header.bloom.contains_input(alloy_primitives::BloomInput::Raw(Transfer::SIGNATURE_HASH.as_slice()))
        && header.bloom.contains_input(alloy_primitives::BloomInput::Raw(owner.as_slice()))
}

fn push_candidate(header: CashHeader, candidates: &mut Vec<CashHeader>, count: &mut usize,
    seen: &mut HashSet<B256>) -> ProofResult<()> {
    if header.txs.iter().any(|tx| !seen.insert(*tx)) { return Err(Conflict("DUPLICATE_HEADER_TX")); }
    *count = count.checked_add(header.txs.len()).ok_or(Unavailable("RECEIPT_BUDGET"))?;
    if candidates.len() >= 32 || *count > 4096 / 2 { return Err(Unavailable("RECEIPT_BUDGET")); }
    candidates.push(header);
    Ok(())
}

fn charge_logs(raw: &Value, count: &mut usize) -> ProofResult<()> {
    let logs = raw["logs"].as_array().ok_or(Unavailable("RECEIPT_LOGS"))?;
    *count = count.checked_add(logs.len()).filter(|count| *count <= 32768)
        .ok_or(Unavailable("LOG_BUDGET"))?;
    Ok(())
}

sol! {
    event PayoutRedemption(address indexed redeemer, address indexed collateralToken,
        bytes32 indexed parentCollectionId, bytes32 conditionId, uint256[] indexSets, uint256 payout);
    interface RedemptionRead {
        function getCollectionId(bytes32 parentCollectionId, bytes32 conditionId, uint256 indexSet) external view returns (bytes32);
        function getPositionId(address collateralToken, bytes32 collectionId) external view returns (uint256);
    }
}

/// Input for the proof only. The Broker must bind this to the current official
/// result and fully applied execution before it can consume any evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CashTarget {
    pub condition: B256,
    pub token: U256,
    pub quantity: U256,
    pub payout: U256,
}

#[derive(Debug, Clone)]
pub(crate) struct CashProof {
    pub payout: Option<FillCashLeg>,
    pub other_in: U256,
    pub other_out: U256,
    pub claims: HashMap<u64, FillCashLeg>,
}

/// Private adapter-to-Broker observation, never a successful account receipt.
#[derive(Debug)]
pub(crate) struct PositionLag {
    pub token: String,
    pub quantity: U256,
    pub anchor: ProofResult<CashAnchor>,
    pub proof: Option<ProofResult<(LagCashProof, Vec<crate::service::venue::TradableMarket>)>>,
    pub double_zero: bool,
    pub observation: RuntimeAccountObservation,
}

#[derive(Debug, Clone)]
pub(crate) struct LagCashProof {
    pub owner: RuntimeClaimInventory,
    pub left: CashAnchor,
    pub target: CashTarget,
    pub cash: CashProof,
    pub sampled: crate::service::observation::CheckTime,
}

pub(crate) type LagProofRequest = (CashAnchor, CashTarget, Vec<FillCashLeg>, crate::service::observation::CheckTime,
    Option<(CashAnchor, Option<FillCashLeg>)>);
pub(crate) type LagTarget = Box<dyn Fn(&PositionLag, &RuntimeClaimInventory,
    &crate::service::venue::TradableMarket, &NativeSettlementMarket, bool) -> ProofResult<LagProofRequest> + Send + Sync>;
tokio::task_local! { pub(crate) static LAG_BOOKED: HashSet<u64>; }

pub(crate) type OfficialBatch = HashMap<u64, (crate::service::venue::TradableMarket, Option<NativeSettlementMarket>)>;
tokio::task_local! {
    pub(crate) static LAG_TARGET: LagTarget;
    pub(crate) static LAG_OWNER: Option<RuntimeClaimInventory>;
    pub(crate) static OFFICIAL_BATCH: OfficialBatch;
}

impl std::fmt::Display for PositionLag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("R22_POSITION_LAG")
    }
}
impl std::error::Error for PositionLag {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NativeSettlementMarket {
    pub id: u64,
    pub condition: Option<B256>,
    pub tokens: [String; 2],
    pub neg_risk: bool,
    pub yield_bearing: bool,
}

tokio::task_local! {
    static POSITION_LAG_READ: ();
    static NATIVE_SETTLEMENT: RefCell<Option<NativeSettlementMarket>>;
}

pub(crate) async fn capture_native_market<T>(read: impl Future<Output = T>) -> (T, Option<NativeSettlementMarket>) {
    NATIVE_SETTLEMENT.scope(RefCell::new(None), async {
        let result = read.await;
        (result, NATIVE_SETTLEMENT.with(|slot| slot.borrow_mut().take()))
    }).await
}

pub(in crate::service::predict_fun) fn project_native_market(id: u64, market: &ApiMarket) {
    let _ = NATIVE_SETTLEMENT.try_with(|slot| {
        let [yes, no] = market.outcomes.as_slice() else { return; };
        if market.id != id || yes.on_chain_id == no.on_chain_id { return; }
        *slot.borrow_mut() = Some(NativeSettlementMarket { id, condition: market.condition_id,
            tokens: [yes.on_chain_id.clone(), no.on_chain_id.clone()],
            neg_risk: market.is_neg_risk, yield_bearing: market.is_yield_bearing });
    });
}

pub(crate) async fn capture_position_lag<T>(read: impl Future<Output = T>) -> T {
    POSITION_LAG_READ.scope((), read).await
}

pub(crate) fn inventory_mismatch() -> VenueError {
    VenueError::new(VenueErrorCode::ReconciliationRequired, "positions", "INVENTORY_MISMATCH")
}

#[derive(Debug)]
pub(crate) struct CashObservationPending;

impl std::fmt::Display for CashObservationPending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("R22_CASH_OBSERVATION_PENDING")
    }
}
impl std::error::Error for CashObservationPending {}

#[derive(Default)]
struct CashRead {
    request: Option<(CashAnchor, CashTarget, Vec<FillCashLeg>)>,
    evidence: Option<ProofResult<(CashAnchor, Option<CashProof>)>>,
}

tokio::task_local! { static CASH_READ: RefCell<CashRead>; }

pub(crate) async fn capture_cash_evidence<T>(
    request: Option<(CashAnchor, CashTarget, Vec<FillCashLeg>)>, read: impl Future<Output = T>,
) -> (T, Option<ProofResult<(CashAnchor, Option<CashProof>)>>) {
    CASH_READ.scope(RefCell::new(CashRead { request, evidence: None }), async {
        let result = read.await;
        (result, CASH_READ.with(|slot| slot.borrow_mut().evidence.take()))
    }).await
}

impl ChainRead<'_> {
    async fn observe_cash(&self, collateral: U256) -> ProofResult<(CashAnchor, Option<CashProof>)> {
        let anchor = self.cash_anchor(collateral)?;
        let request = CASH_READ.with(|slot| slot.borrow_mut().request.take());
        let proof = if let Some((left, target, other)) = request {
            Some(tokio::time::timeout(Duration::from_secs(20), self.prove_cash(&left, &anchor, &target, &other, &[], 0))
                .await.map_err(|_| Unavailable("CENSUS_TIMEOUT"))??)
        } else { None };
        Ok((anchor, proof))
    }

    async fn prove_cash(&self, left: &CashAnchor, right: &CashAnchor, target: &CashTarget,
        other: &[FillCashLeg], claims: &[(u64, CashTarget)], max_extra: usize) -> ProofResult<CashProof> {
        if right.identity.chain_id != 56 { return Err(Unavailable("REDEMPTION_ROUTE")); }
        let mut conditions = HashSet::from([target.condition]);
        let mut tokens = HashSet::from([target.token]);
        if claims.iter().any(|(_, claim)| !conditions.insert(claim.condition) || !tokens.insert(claim.token)) {
            return Err(Conflict("DUPLICATE_CLAIM_BINDING"));
        }
        let (usdt, ctf, _) = assets(right.identity.chain_id, false, false);
        let owner = self.trader.trading_address();
        let (txs, incomplete) = self.cash_census(left, right).await?;
        let mut proof = CashProof { payout: None, other_in: U256::ZERO, other_out: U256::ZERO, claims: HashMap::new() };
        let mut derivations = Vec::new();
        for tx in txs {
            let mut redemptions = HashMap::new();
            let bindings: Vec<_> = std::iter::once((None, target)).chain(claims.iter().map(|(id, claim)| (Some(*id), claim))).collect();
            let cold = if startup_settlement::active() {
                Some(startup_settlement::cold_redemption_legs(self, &tx, &bindings.iter().map(|(_,binding)| *binding).collect::<Vec<_>>(), owner, usdt, ctf).await?)
            } else { None };
            for (ordinal, (id, binding)) in bindings.into_iter().enumerate() {
                let leg = match &cold { Some(cold) => cold.leg(ordinal), None => redemption_leg(&tx, binding, owner, usdt, ctf)? };
                if let Some((index, index_set)) = leg {
                    if redemptions.insert(index, (id, binding, index_set)).is_some() {
                        return Err(Conflict("DUPLICATE_PAYOUT_LEG"));
                    }
                }
            }
            for log in &tx.receipt.logs {
                let Some(transfer) = cash_transfer(log, usdt)? else { continue; };
                if transfer.from != owner && transfer.to != owner { continue; }
                if transfer.from == owner && transfer.to == owner { return Err(Conflict("SELF_TRANSFER")); }
                let leg = FillCashLeg { tx: tx.tx, log_index: U256::from(log.index),
                    block_number: U256::from(tx.block_number), block_hash: tx.block_hash,
                    incoming: transfer.to == owner, atoms: transfer.value };
                let mut attributed = other.iter().filter(|item| item.tx == leg.tx && item.log_index == leg.log_index);
                let known = attributed.next();
                if attributed.next().is_some() || known.is_some_and(|known| known != &leg) {
                    return Err(Conflict("CASH_LEG_ATTRIBUTION"));
                }
                if let Some((id, binding, index_set)) = redemptions.remove(&log.index) {
                    if known.is_some() { return Err(Conflict("DUPLICATE_PAYOUT")); }
                    derivations.push((binding, index_set, tx.block_number, tx.block_hash));
                    if let Some(id) = id {
                        proof.other_in = proof.other_in.checked_add(leg.atoms).ok_or(Conflict("CASH_OVERFLOW"))?;
                        if proof.claims.insert(id, leg).is_some() { return Err(Conflict("DUPLICATE_PAYOUT")); }
                    } else if proof.payout.replace(leg).is_some() { return Err(Conflict("DUPLICATE_PAYOUT")); }
                } else {
                    if known.is_none() { return Err(Conflict("UNATTRIBUTED_CASH")); }
                    let total = if leg.incoming { &mut proof.other_in } else { &mut proof.other_out };
                    *total = total.checked_add(leg.atoms).ok_or(Conflict("CASH_OVERFLOW"))?;
                }
            }
        }
        // Compare every identified owner transfer before a missing derivation can
        // mask an already established cash conflict elsewhere in this census.
        for (binding, index_set, height, hash) in derivations {
            let collection = self.call(ctf, RedemptionRead::getCollectionIdCall {
                parentCollectionId: B256::ZERO, conditionId: binding.condition, indexSet: index_set,
            }).await?._0;
            let position = self.call(ctf, RedemptionRead::getPositionIdCall {
                collateralToken: usdt, collectionId: collection,
            }).await?._0;
            if position != binding.token { return Err(Conflict("REDEMPTION_POSITION_ID")); }
            if self.cash_header(height, [left, right]).await?.hash != hash {
                return Err(Conflict("PAYOUT_REORG"));
            }
        }
        // Count only attributed payouts, after their token and block are proved.
        if proof.claims.len() > max_extra { return Err(Conflict("R22_CLAIM_SCOPE")); }
        if incomplete { return Err(Unavailable("RECEIPT_CENSUS_SHORT")); }
        let payout = proof.payout.as_ref().map_or(U256::ZERO, |leg| leg.atoms);
        if left.collateral.checked_add(proof.other_in).and_then(|cash| cash.checked_add(payout))
            .zip(right.collateral.checked_add(proof.other_out)).is_none_or(|(expected, actual)| expected != actual)
        {
            return Err(Conflict("CASH_DELTA"));
        }
        for end in [left, right] { self.cash_header(end.number, [left, right]).await?; }
        Ok(proof)
    }
}

fn cash_transfer(log: &CashLog, usdt: Address) -> ProofResult<Option<Transfer>> {
    if log.address != usdt || log.topics.first() != Some(&Transfer::SIGNATURE_HASH) { return Ok(None); }
    Transfer::decode_raw_log(log.topics.iter().copied(), &log.data, true).map(Some)
        .map_err(|_| Unavailable("CASH_TRANSFER_ABI"))
}

fn redemption_leg(tx: &CashTransaction, target: &CashTarget, owner: Address, usdt: Address, ctf: Address)
    -> ProofResult<Option<(u64, U256)>> {
    let mut redemptions = Vec::new();
    let mut inventory = Vec::new();
    let mut cash = Vec::new();
    for log in &tx.receipt.logs {
        if let Some(transfer) = cash_transfer(log, usdt)? { cash.push((log.index, transfer)); }
        if log.address != ctf { continue; }
        match log.topics.first() {
            Some(sig) if *sig == PayoutRedemption::SIGNATURE_HASH => {
                let event = PayoutRedemption::decode_raw_log(log.topics.iter().copied(), &log.data, true)
                    .map_err(|_| Unavailable("REDEMPTION_ABI"))?;
                if event.conditionId == target.condition { redemptions.push(event); }
            }
            Some(sig) if *sig == TransferSingle::SIGNATURE_HASH => {
                let event = TransferSingle::decode_raw_log(log.topics.iter().copied(), &log.data, true)
                    .map_err(|_| Unavailable("REDEMPTION_1155_ABI"))?;
                if event.id == target.token { inventory.push(event); }
            }
            Some(sig) if *sig == TransferBatch::SIGNATURE_HASH => {
                let event = TransferBatch::decode_raw_log(log.topics.iter().copied(), &log.data, true)
                    .map_err(|_| Unavailable("REDEMPTION_1155_ABI"))?;
                if event.ids.contains(&target.token) && (event.from == owner || event.to == owner) {
                    return Err(Conflict("REDEMPTION_1155_ROUTE"));
                }
            }
            _ => {}
        }
    }
    let mut credited = None;
    for event in redemptions {
        let route = event.redeemer;
        let funded: Vec<_> = cash.iter().filter(|(_, leg)| leg.from == route && leg.to == owner).collect();
        let sent: Vec<_> = inventory.iter().filter(|leg| leg.from == owner && leg.to == route).collect();
        if funded.is_empty() && sent.is_empty() { continue; } // Other users can redeem this condition in the same block.
        let burned: Vec<_> = inventory.iter().filter(|leg| leg.from == route && leg.to == Address::ZERO).collect();
        let paid: Vec<_> = cash.iter().filter(|(_, leg)| leg.from == ctf && leg.to == route).collect();
        let ([index_set], [out], [burn], [(_, paid)], [(log_index, incoming)]) =
            (event.indexSets.as_slice(), sent.as_slice(), burned.as_slice(), paid.as_slice(), funded.as_slice())
        else { return Err(Conflict("REDEMPTION_LEGS")); };
        if route == owner || route == Address::ZERO || route == ctf || event.parentCollectionId != B256::ZERO
            || event.collateralToken != usdt || ![U256::from(1), U256::from(2)].contains(index_set)
            || target.quantity.is_zero() || target.payout.is_zero() || event.payout != target.payout
            || out.value != target.quantity || burn.value != target.quantity || burn.operator != route
            || paid.value != target.payout || incoming.value != target.payout
            || credited.replace((*log_index, *index_set)).is_some()
        {
            return Err(Conflict("REDEMPTION_BINDING"));
        }
    }
    Ok(credited)
}

impl PredictFunTrader {
    async fn native_claim_market(&self, owner: &RuntimeClaimInventory, route: &ApiMarket)
        -> ProofResult<(crate::service::venue::TradableMarket, NativeSettlementMarket)> {
        use crate::service::venue::MarketData;
        let (market, native) = match OFFICIAL_BATCH.try_with(|batch| batch.get(&owner.identity.market_id).cloned()) {
            Ok(Some(facts)) => facts,
            Ok(None) => return Err(Unavailable("OFFICIAL_BATCH")),
            Err(_) => {
                let (read, native) = capture_native_market(self.client.settlement_market(owner.identity.market_id)).await;
                let market = read.map_err(|error| {
                    let error = super::super::settlement_read_error(error);
                    match error.downcast::<VenueError>() {
                        Ok(error) => CashProofError::from(error),
                        Err(_) => Conflict("OFFICIAL_READ_INVALID"),
                    }
                })?;
                (market, native)
            }
        };
        let native = native.ok_or(Unavailable("OFFICIAL_NATIVE"))?;
        let [yes, no] = route.outcomes.as_slice() else { return Err(Conflict("LAG_ROUTE")); };
        if native.id != route.id || native.condition != route.condition_id
            || native.tokens != [yes.on_chain_id.clone(), no.on_chain_id.clone()]
            || native.neg_risk || native.yield_bearing
        { return Err(Conflict("OFFICIAL_ROUTE")); }
        Ok((market, native))
    }

    async fn prove_position_lag(&self, chain: &ChainRead<'_>, lag: &PositionLag,
        owner: &RuntimeClaimInventory, route: &ApiMarket, closed: &[RuntimeClaimInventory])
        -> ProofResult<(LagCashProof, Vec<crate::service::venue::TradableMarket>)> {
        let right = lag.anchor.as_ref().map_err(|_| Unavailable("LAG_ANCHOR"))?;
        let (market, native) = self.native_claim_market(owner, route).await?;
        let (left, target, fills, sampled, frozen) = LAG_TARGET.with(|make| make(lag, owner, &market, &native, false))?;
        let mut markets = vec![market];
        let mut claims = Vec::new();
        if lag.double_zero {
            for claim in &lag.observation.bound_claims {
                let id = claim.identity.local_attempt_id;
                if claim.identity == owner.identity || LAG_BOOKED.with(|booked| booked.contains(&id)) { continue; }
                let inventory = closed.iter().find(|item| item.identity == claim.identity)
                    .ok_or(Conflict("CLAIM_OWNER"))?;
                let hash = inventory.identity.signed_hash.as_deref().ok_or(Conflict("CLAIM_ORDER"))?;
                let route = self.bound_orders.read().get(hash).ok_or(Conflict("CLAIM_ORDER"))?.market.clone();
                let (market, native) = self.native_claim_market(inventory, &route).await?;
                let (_, binding, _, _, _) = LAG_TARGET.with(|make| make(lag, inventory, &market, &native, true))?;
                claims.push((id, binding));
                markets.push(market);
            }
        }
        // Only a target already proved in A may share C with one independent payout.
        let max_extra = usize::from(frozen.as_ref().is_some_and(|(_, paid)| paid.is_some()));
        let active = LAG_OWNER.try_with(|frozen| frozen.as_ref()
            .is_some_and(|frozen| frozen.identity == owner.identity)).unwrap_or(false);
        let cash = tokio::time::timeout(Duration::from_secs(20), r22_rpc_reply(active, async {
            let cash = chain.prove_cash(&left, right, &target, &fills, &claims, max_extra).await?;
            if let Some((a0, paid)) = &frozen {
                chain.cash_header(a0.number, [a0, &left]).await?;
                if let Some(leg) = paid {
                    let height = u64::try_from(leg.block_number).map_err(|_| Conflict("PAYOUT_HEIGHT"))?;
                    if chain.cash_header(height, [a0, &left]).await?.hash != leg.block_hash {
                        return Err(Conflict("PAYOUT_REORG"));
                    }
                }
                // Check A and the response block again after the prior segment.
                for end in [&left, right] { chain.cash_header(end.number, [&left, right]).await?; }
            }
            Ok(cash)
        })).await.map_err(|_| Unavailable("CENSUS_TIMEOUT"))??;
        if claims.iter().any(|(id, _)| !cash.claims.contains_key(id)) { return Err(Unavailable("CLAIM_PAYOUT")); }
        Ok((LagCashProof { owner: owner.clone(), left, target, cash, sampled }, markets))
    }

    /// Hold the read counter stable through synchronous local bookkeeping.
    pub(crate) fn commit_at_claim_read_generation(
        &self, closed: &[RuntimeClaimInventory], commit: &mut dyn FnMut() -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let generations = self.generations.read();
        for inventory in closed {
            let hash = inventory.identity.signed_hash.as_deref()
                .ok_or_else(|| anyhow::anyhow!("RECONCILIATION_REQUIRED:UNBOUND_ORDER"))?;
            if generations.get(hash).copied() != Some(inventory.validated_read_generation) {
                anyhow::bail!("RECONCILIATION_REQUIRED:CLAIM_GENERATION");
            }
        }
        let committed = commit();
        drop(generations);
        committed
    }
    /// Split only after full pagination. A current token must have its own
    /// account, bound market, and unambiguous route outside the retired set.
    async fn incident_positions(&self, chain: &ChainRead<'_>, history: &startup_history::HistoryRead)
        -> anyhow::Result<(startup_history::ExplainedPositions,Value,Vec<(String,U256)>)> {
        let mut active = Vec::new();
        let mut retired = Vec::new();
        for (token, amount, market) in self.position_pages(true).await? {
            if history.totals.contains_key(&token) {
                retired.push((token,amount,market));
                continue;
            }
            if !history.live.keys().any(|hash|self.bound_orders.read().get(hash).is_some_and(|bound| {
                let record = bound.handle.lock();
                record.identity.token_id==token && record.identity.market_id==market.id
                    && record.identity.account==self.identity() && bound.market.condition_id==market.condition_id
                    && bound.market.is_neg_risk==market.is_neg_risk && bound.market.is_yield_bearing==market.is_yield_bearing
                    && bound.market.outcomes.iter().map(|o|&o.on_chain_id).eq(market.outcomes.iter().map(|o|&o.on_chain_id))
            })) { return Err(VenueError::new(VenueErrorCode::ReconciliationRequired,"POSITIONS","R28_UNEXPLAINED_INVENTORY").into()); }
            active.push((token,amount));
        }
        let (explanation, rows) = Box::pin(current_takeover::check_incident_retirements(chain,history,retired)).await?;
        Ok((explanation,rows,active))
    }

    pub(super) async fn recheck_incident_positions(&self) -> anyhow::Result<Vec<(String,U256)>> {
        let mut guard = current_takeover::RecoveryGuard::for_context(self);
        let generations=self.generations.read().clone();
        let pending = current_takeover::cold_required(self)?;
        let history = Box::pin(self.reconcile_account_history()).await?;
        self.check_incident_binding(&history,pending)?;
        let chain = self.chain_read().await?;
        let proof = history.incident.as_ref().ok_or_else(||read_error("R28_PARTITION_MISSING"))?;
        proof.check_execution_boundary(chain.timestamp,chrono::Utc::now())?;
        let (_,_,active) = Box::pin(self.incident_positions(&chain,&history)).await?;
        for (token,amount) in &active {
            chain.position(&self.client.market_for_token(token)?,token,*amount).await?;
        }
        chain.check_incident_anchor().await?;
        self.check_incident_binding(&history,pending)?;
        if *self.generations.read()!=generations || self.bound_orders.read().len()!=history.live.len()
            || history.live.keys().any(|key|!self.bound_orders.read().contains_key(key)) {
            return Err(mismatch("R28_LIVE_GENERATION").into());
        }
        guard.disarm();
        Ok(active)
    }

    /// Read the original account legs once; runtime evidence never polls execution.
    pub(crate) async fn read_runtime_account_observation(
        &self,
        closed: Option<&[RuntimeClaimInventory]>,
    ) -> anyhow::Result<RuntimeAccountObservation> {
        use super::super::ApiAccount;
        use reqwest::Method;
        let identity = self.identity();
        let result: anyhow::Result<RuntimeAccountObservation> = async {
            let mut recovery_guard = current_takeover::RecoveryGuard::for_context(self);
            // Never consume a position, balance or claim before the complete source
            // and match comparison. This applies to warm reads and lag probes too.
            if self.incident_required()? {
                return PAGES.scope(RefCell::new(IncidentPages::default()), Box::pin(async {
                let started = chrono::Utc::now().timestamp_millis();
                let generations = self.generations.read().clone();
                let history = Box::pin(self.reconcile_account_history()).await?;
                history.visible_sha()?;
                let proof = history.incident.as_ref().ok_or_else(|| VenueError::new(
                    VenueErrorCode::FactIncomplete, "MATCHES", "R28_PARTITION_MISSING"))?;
                let chain = self.chain_read().await?;
                proof.check_execution_boundary(chain.timestamp, chrono::Utc::now())?;
                if chain.hash.is_zero() || chain.block == "0x0" {
                    return Err(VenueError::new(VenueErrorCode::FactIncomplete, "CHAIN", "R28_BLOCK_IDENTITY").into());
                }
                let account = self.incident_get::<ApiAccount>("/account").await
                    .map_err(|error| super::super::request::account_read_error(error, "ACCOUNT"))?;
                check_identity(&account.data.address, &identity)?;
                let (cash, gas) = chain.balances().await?;
                if gas.is_zero() || cash.is_zero() {
                    return Err(VenueError::new(VenueErrorCode::FactIncomplete, "CHAIN", "R28_CASH_OR_GAS_ZERO").into());
                }
                let request = current_takeover::context_request(self).ok_or_else(||
                    VenueError::new(VenueErrorCode::FactIncomplete, "ACCOUNT", "R28_CONTEXT_MISSING"))?;
                let cold = current_takeover::cold_required(self)?;
                if cold {
                    if closed.is_some() || !history.live.is_empty() { return Err(mismatch("R28_COLD_SCOPE").into()); }
                    if request.incident_final().is_some_and(|outer| outer["cash_atoms"] != cash.to_string()) {
                        return Err(VenueError::new(VenueErrorCode::ReconciliationRequired, "CHAIN", "R28_CASH_DRIFT").into());
                    }
                } else { self.check_incident_binding(&history,false)?; }
                let open_orders = self.open_order_pages((!cold).then_some(&history)).await?;
                if cold && !open_orders.is_empty() {
                        return Err(VenueError::new(VenueErrorCode::ReconciliationRequired, "ORDERS", "R28_OPEN_ORDER").into());
                }
                let allowance = Box::pin(current_takeover::check_incident_route(&chain, &history, &request)).await?;
                let mut redemptions=BTreeMap::new();
                let activity = Box::pin(self.incident_activity(&history,&mut redemptions)).await?;
                let (explanation,retired,positions) = Box::pin(self.incident_positions(&chain,&history)).await?;
                if cold {
                    let changes = Box::pin(chain.incident_changes(proof, cash)).await.map_err(|error| match error {
                        CashProofError::Read(error) => error,
                        Conflict(reason) => VenueError::new(VenueErrorCode::ReconciliationRequired,"TRANSFER",reason),
                        Unavailable(reason) => VenueError::new(VenueErrorCode::FactIncomplete,"TRANSFER",reason),
                    })?;
                    chain.check_incident_anchor().await?;
                    let snapshot = AccountSnapshot { identity: identity.clone(), collateral_atoms: Some(cash),
                        gas_atoms: Some(gas), positions: vec![], positions_explained: explanation.explained,
                        settled_zero: explanation.settled_zero, claimed_win: explanation.claimed_win,
                        open_orders: vec![], complete: true };
                    let seed = current_takeover::qualify_incident(&request, &chain, &history, &snapshot,
                        retired, allowance, changes, activity, started)?;
                    #[cfg(test)]
                    current_takeover::tests::before_history_stage(self).await;
                    self.check_history_scope()?;
                    if current_takeover::context_request(self).as_ref()!=Some(&request)
                        || !self.incident_required()? || !self.bound_orders.read().is_empty()
                        || !self.history_proven.read().is_empty() || *self.generations.read()!=generations {
                        return Err(mismatch("R28_COLD_SCOPE").into());
                    }
                    request.check_identity(&identity,chrono::Utc::now())?;
                    if seed {
                        self.stage_history(&snapshot, &history, explanation.official)?;
                        let _ = CASH_READ.try_with(|slot| {
                            slot.borrow_mut().evidence = Some(chain.cash_anchor(cash).map(|anchor| (anchor, None)));
                        });
                    }
                    recovery_guard.disarm();
                    return Ok(RuntimeAccountObservation { snapshot, bound_claims: vec![] });
                }
                let coverage = proof.first_coverage.as_ref().ok_or_else(||mismatch("R28_COVERAGE"))?;
                if coverage["measured"]["activity"]!=activity.1 || coverage["measured"]["fees"]!=history.incident_fees()?
                    || retired!=proof.batch["contributions"] { return Err(mismatch("R28_COVERAGE_DRIFT").into()); }
                let left = INCIDENT_LEFT.try_with(Clone::clone).ok().flatten()
                    .ok_or_else(|| mismatch("R28_LEFT_ANCHOR"))?;
                let ledger = INCIDENT_RECEIPTS.scope(RefCell::new(Vec::new()), Box::pin(async {
                    let ledger = Box::pin(chain.check_incident_live(&history, &open_orders,
                        closed.unwrap_or_default(), cash, redemptions)).await?;
                    Box::pin(chain.check_live_segment(&left, cash)).await.map_err(|error| match error {
                        CashProofError::Read(error) => error,
                        Conflict(reason) | Unavailable(reason) => mismatch(reason),
                    })?;
                    Ok::<_, anyhow::Error>(ledger)
                })).await?;
                self.check_incident_binding(&history,false)?;
                let result = Box::pin(self.finish_account_read(closed,chain,&history,positions,open_orders,
                    cash,gas,explanation,Some((&generations,ledger)))).await?;
                recovery_guard.disarm();
                Ok(result)
                })).await;
            }
            // Positions populate the market cache used by declared-order history.
            // Keep other legs concurrent, and keep the original error priority.
            let position_history = async {
                let positions = self.read_positions().await;
                let history = if positions.is_ok() {
                    self.reconcile_account_history().await
                } else {
                    Ok(startup_history::HistoryRead::default())
                };
                (positions, history)
            };
            let ((positions, history), open_orders, account, chain) = tokio::join!(
                position_history,
                self.read_open_orders(),
                self.authed::<ApiAccount>(Method::GET, "/account", None),
                self.chain_read(),
            );
            let positions = positions?;
            let open_orders = open_orders?;
            let observed = account
                .map_err(|error| super::super::request::account_read_error(error, "ACCOUNT"))?
                .data.address;
            check_identity(&observed, &identity)?;
            let chain = chain?;
            let history = history?;
            let observed: HashMap<_, _> = positions.iter()
                .filter(|(_, amount)| !amount.is_zero()).cloned().collect();
            let (collateral_atoms, gas_atoms) = chain.balances().await?;
            let explanation = self.explain_positions_mode(
                &history.totals, &observed, collateral_atoms, super::manual_restart_1d6a::read_scope(closed.is_some()),
            ).await?;
            let read = Box::pin(self.finish_account_read(closed,chain,&history,positions,open_orders,
                collateral_atoms,gas_atoms,explanation,None)).await?;
            recovery_guard.disarm();
            Ok(read)
        }.await.map_err(|error:anyhow::Error| {
            if error.is::<CashObservationPending>() || error.is::<PositionLag>() { return error; }
            super::super::request::account_read_error(error, "RUNTIME_ACCOUNT")
        });
        self.record_account_result(identity,result)
    }

    async fn finish_account_read(&self, closed: Option<&[RuntimeClaimInventory]>, chain: ChainRead<'_>,
        history:&startup_history::HistoryRead, positions:Vec<(String,U256)>, open_orders:Vec<String>,
        collateral_atoms:U256, gas_atoms:U256, mut explanation:startup_history::ExplainedPositions,
        incident:Option<(&HashMap<String,u64>,IncidentCash)>) -> anyhow::Result<RuntimeAccountObservation> {
            let identity = self.identity();
            let fence = || -> anyhow::Result<()> {
                if let Some((expected,_)) = incident.as_ref() {
                    self.check_incident_binding(history,false)?;
                    let orders = self.bound_orders.read();
                    if &*self.generations.read()!=*expected || history.live.len()!=orders.len()
                        || history.live.keys().any(|hash|!orders.contains_key(hash)) {
                        return Err(mismatch("R28_LIVE_GENERATION").into());
                    }
                }
                Ok(())
            };
            let observed: HashMap<_, _> = positions.iter().filter(|(_,amount)|!amount.is_zero()).cloned().collect();
            let inspect_lag = closed.is_some() && POSITION_LAG_READ.try_with(|_| ()).is_ok();
            let frozen_owner = LAG_OWNER.try_with(Clone::clone).ok().flatten();
            let active = frozen_owner.is_some();
            let proofs = positions.iter().map(|(token, amount)| {
                let chain = &chain;
                async move {
                    let market = self.client.market_for_token(token)?;
                    if inspect_lag {
                        let actual = r22_rpc_reply(active, chain.position_balance(&market, token)).await.map_err(|error| {
                            if error.code != VenueErrorCode::ReadUnavailable { return error; }
                            match CashProofError::from(error.clone()) {
                                CashProofError::Read(_) => error,
                                _ => VenueError::new(VenueErrorCode::FactIncomplete, &error.step, &error.reason),
                            }
                        })?;
                        if actual != *amount {
                            tracing::warn!(branch = "REST_CHAIN_QUANTITY", token, expected_atoms = %amount,
                                actual_atoms = %actual, block = %chain.block, "inventory reconciliation pending proof");
                            if !amount.is_zero() && actual.is_zero() && !market.is_neg_risk && !market.is_yield_bearing {
                                return Ok(Some((token.clone(), *amount, market)));
                            }
                            return Err(inventory_mismatch().into());
                        }
                    } else {
                        chain.position(&market, token, *amount).await?;
                    }
                    Ok::<_, anyhow::Error>(None)
                }
            });
            let mut lag = None;
            let mut unavailable = None;
            // All of these proofs have already returned. A confirmed conflict or
            // a second discrepancy wins over an incomplete read in either order.
            for proof in futures_util::future::join_all(proofs).await {
                match proof {
                    Ok(Some(found)) if lag.is_none() => lag = Some(found),
                    Ok(None) => (),
                    Ok(Some(_)) => return Err(inventory_mismatch().into()),
                    Err(error) if inspect_lag && error.downcast_ref::<VenueError>()
                        .is_some_and(|error| error.code == VenueErrorCode::ReadUnavailable) => {
                        unavailable.get_or_insert(error);
                    }
                    Err(error) => return Err(error),
                }
            }
            if let Some(error) = unavailable {
                if let Some((token, amount, market)) = &lag {
                    if !open_orders.is_empty() || !frozen_owner.as_ref().is_some_and(|owner| {
                        &owner.identity.token_id == token && owner.inventory_atoms == *amount
                            && owner.identity.market_id == market.id
                    }) {
                        return Err(inventory_mismatch().into());
                    }
                }
                return Err(error);
            }
            let mut bound_claims = Vec::new();
            let mut double_zero = None;
            for inventory in closed.unwrap_or_default() {
                if inventory.identity.account != identity {
                    anyhow::bail!("RECONCILIATION_REQUIRED:CLAIM_IDENTITY");
                }
                if observed.contains_key(&inventory.identity.token_id) { continue; }
                let hash = inventory.identity.signed_hash.as_deref()
                    .ok_or_else(|| anyhow::anyhow!("RECONCILIATION_REQUIRED:UNBOUND_ORDER"))?;
                let bound = self.bound_orders.read().get(hash).cloned()
                    .ok_or_else(|| anyhow::anyhow!("RECONCILIATION_REQUIRED:UNBOUND_ORDER"))?;
                let record = bound.handle.lock().clone();
                if record.identity != inventory.identity || record.phase != AttemptPhase::Closed
                    || self.generations.read().get(hash).copied() != Some(inventory.validated_read_generation)
                {
                    anyhow::bail!("RECONCILIATION_REQUIRED:CLAIM_GENERATION");
                }
                // REST can hide a losing outcome without burning its ERC-1155 token.
                // Read once at the original pinned block; only exact or zero can be explained.
                let chain_inventory = chain.position_balance(&bound.market, &inventory.identity.token_id).await?;
                if frozen_owner.as_ref().is_some_and(|owner| owner.identity.token_id == inventory.identity.token_id) {
                    if !chain_inventory.is_zero() || lag.is_some() || double_zero.is_some() {
                        return Err(inventory_mismatch().into());
                    }
                    double_zero = Some((inventory.identity.token_id.clone(), inventory.inventory_atoms, bound.market.clone()));
                }
                if !chain_inventory.is_zero() && chain_inventory != inventory.inventory_atoms {
                    tracing::warn!(branch = "CLOSED_CHAIN_QUANTITY", token = %inventory.identity.token_id,
                        expected_atoms = %inventory.inventory_atoms, actual_atoms = %chain_inventory,
                        block = %chain.block, "inventory reconciliation refused");
                    return Err(VenueError::new(VenueErrorCode::ReconciliationRequired, "positions", "INVENTORY_MISMATCH").into());
                }
                let settlement = if incident.is_some() {
                    let (route,market,_)=history.markets.get(&inventory.identity.market_id)
                        .ok_or_else(||mismatch("R28_CLAIM_OWNER"))?;
                    Self::settlement_from_market(&inventory.identity.token_id,route,market.clone())?
                } else { self.official_settlement(&inventory.identity.token_id).await? };
                let Some(settlement) = settlement else {
                    if incident.is_some() { return Err(mismatch("R28_CLAIM_UNSETTLED").into()); }
                    if !chain_inventory.is_zero() {
                        tracing::warn!(branch = "SETTLEMENT_UNAVAILABLE", token = %inventory.identity.token_id,
                            expected_atoms = %inventory.inventory_atoms, actual_atoms = %chain_inventory,
                            block = %chain.block, "inventory reconciliation refused");
                        return Err(VenueError::new(VenueErrorCode::ReconciliationRequired, "positions", "INVENTORY_MISMATCH").into());
                    }
                    continue;
                };
                let yes = bound.market.outcomes.first()
                    .ok_or_else(|| anyhow::anyhow!("FACT_INCOMPLETE:MISSING_TOKEN"))?;
                let no = bound.market.outcomes.get(1)
                    .ok_or_else(|| anyhow::anyhow!("FACT_INCOMPLETE:MISSING_TOKEN"))?;
                if settlement.market_id != inventory.identity.market_id
                    || bound.market.outcomes.len() != 2 || yes.on_chain_id == no.on_chain_id
                    || ![&yes.on_chain_id, &no.on_chain_id].contains(&&inventory.identity.token_id)
                    || self.generations.read().get(hash).copied() != Some(inventory.validated_read_generation)
                    || bound.handle.lock().identity != inventory.identity
                    || bound.handle.lock().phase != AttemptPhase::Closed
                {
                    anyhow::bail!("RECONCILIATION_REQUIRED:CLAIM_GENERATION");
                }
                if settlement.payout == 0.0 {
                    explanation.settled_zero.push(settlement.settled_zero(&inventory.identity.token_id));
                    continue;
                }
                if !chain_inventory.is_zero() {
                    tracing::warn!(branch = "POSITIVE_PAYOUT_UNBURNED", token = %inventory.identity.token_id,
                        expected_atoms = %inventory.inventory_atoms, actual_atoms = %chain_inventory,
                        block = %chain.block, "inventory reconciliation refused");
                    return Err(VenueError::new(VenueErrorCode::ReconciliationRequired, "positions", "INVENTORY_MISMATCH").into());
                }
                let Some(claim) = settlement.claimed_win(
                    &inventory.identity.token_id, inventory.inventory_atoms,
                ) else {
                    if incident.is_some() { return Err(mismatch("R28_CLAIM_AMOUNT").into()); }
                    continue;
                };
                bound_claims.push(BoundClaimEvidence {
                    identity: inventory.identity.clone(),
                    execution_generation: inventory.execution_generation,
                    yes_token: yes.on_chain_id.clone(), no_token: no.on_chain_id.clone(),
                    inventory_atoms: inventory.inventory_atoms,
                    claim_atoms: claim.claim_atoms, payout_millionths: claim.payout_millionths,
                });
            }
            if let Some((_,ledger))=&incident {
                let mut consumed=HashSet::new();
                for claim in &bound_claims {
                    let token=&claim.identity.token_id;
                    if !consumed.insert(token) || ledger.payments.get(token).is_none_or(|leg|leg.atoms!=claim.claim_atoms) {
                        return Err(mismatch("R28_CLAIM_PAYMENT").into());
                    }
                }
                // A rechecked payment outside the claim batch reconciles cash
                // only. Never manufacture BoundClaimEvidence for an absent owner.
                if ledger.payments.keys().any(|token|!consumed.contains(token)
                    && (observed.contains_key(token) || closed.unwrap_or_default().iter().any(|c|c.identity.token_id==*token))
                    && lag.as_ref().is_none_or(|(stale,_,_)|stale!=token)) {
                    return Err(mismatch("R28_CLAIM_PAYMENT").into());
                }
            }
            // Recheck the whole batch: an earlier owner must not race a later await.
            if history.incident.is_some() { chain.check_incident_anchor().await?; }
            fence()?;
            self.commit_at_claim_read_generation(closed.unwrap_or_default(), &mut || Ok(()))?;
            if closed.is_none() && history.incident.is_none() {
                current_takeover::qualify(&chain, &history.totals, &history.recovery_orders, &mut explanation,
                    &positions, &open_orders, collateral_atoms, gas_atoms).await?;
                startup_settlement::qualify_cold_read(&chain, &history.totals, &mut explanation,
                    &positions, &open_orders, collateral_atoms).await?;
            }
            let observation = RuntimeAccountObservation {
                snapshot: AccountSnapshot {
                    identity: identity.clone(), collateral_atoms: Some(collateral_atoms),
                    gas_atoms: Some(gas_atoms), positions,
                    positions_explained: explanation.explained,
                    settled_zero: explanation.settled_zero, claimed_win: explanation.claimed_win,
                    open_orders, complete: true,
                },
                bound_claims,
            };
            let is_double_zero = double_zero.is_some();
            if let Some((token, quantity, route)) = lag.or(double_zero) {
                if !observation.snapshot.open_orders.is_empty() { return Err(inventory_mismatch().into()); }
                let mut lag = PositionLag { token, quantity, anchor: chain.cash_anchor(collateral_atoms),
                    proof: None, double_zero: is_double_zero, observation };
                let mut owners = closed.unwrap_or_default().iter().filter(|item| item.identity.token_id == lag.token);
                if LAG_TARGET.try_with(|_| ()).is_ok() {
                    if let Some(owner) = owners.next().filter(|owner| owners.next().is_none()
                        && owner.identity.market_id == route.id && owner.inventory_atoms == lag.quantity) {
                        lag.proof = Some(self.prove_position_lag(&chain, &lag, owner, &route, closed.unwrap_or_default()).await);
                        if let Some((_,ledger))=&incident {
                            if let Some(Ok((segment,_)))=&lag.proof {
                                ledger.check_segment(&segment.left,&segment.target,&segment.cash)?;
                                for (id,leg) in &segment.cash.claims {
                                    let other=closed.unwrap_or_default().iter().find(|item|item.identity.local_attempt_id==*id)
                                        .ok_or_else(||mismatch("R28_CLAIM_OWNER"))?;
                                    if ledger.payments.get(&other.identity.token_id)!=Some(leg) {
                                        return Err(mismatch("R28_CLAIM_SEGMENT").into());
                                    }
                                }
                            }
                            chain.check_incident_anchor().await?;
                        }
                        self.commit_at_claim_read_generation(closed.unwrap_or_default(), &mut || Ok(()))?;
                    }
                }
                fence()?;
                return Err(lag.into());
            }
            if closed.is_none() && history.incident.is_none() {
                #[cfg(test)]
                current_takeover::tests::before_history_stage(self).await;
                self.stage_history(&observation.snapshot, &history, explanation.official)?;
            } else if let Ok(probing) = CASH_READ.try_with(|slot| slot.borrow().request.is_some()) {
                if probing {
                    let segment=CASH_READ.with(|slot|slot.borrow().request.as_ref()
                        .map(|(left,target,_)|(left.clone(),target.clone())));
                    let evidence = chain.observe_cash(collateral_atoms).await;
                    if let Some((_,ledger))=&incident {
                        if let (Some((left,target)),Ok((_,Some(proof))))=(segment,&evidence) {
                            ledger.check_segment(&left,&target,proof)?;
                        }
                        chain.check_incident_anchor().await?;
                    }
                    fence()?;
                    self.commit_at_claim_read_generation(closed.unwrap_or_default(), &mut || Ok(()))?;
                    CASH_READ.with(|slot| slot.borrow_mut().evidence = Some(evidence));
                    // An observation carrying an R22 proof is not an account success.
                    return Err(CashObservationPending.into());
                }
                // The normal read already fenced the full observation. No proof read or adapter state.
                CASH_READ.with(|slot| {
                    slot.borrow_mut().evidence = Some(chain.cash_anchor(collateral_atoms).map(|anchor| (anchor, None)));
                });
            }
            Ok(observation)
    }

    fn record_account_result(&self,identity:AccountIdentity,result:anyhow::Result<RuntimeAccountObservation>)
        -> anyhow::Result<RuntimeAccountObservation> {
        match &result {
            Ok(_) => self.gate.record_read_success(&identity, "snapshot"),
            Err(error) if error.is::<CashObservationPending>() || error.is::<PositionLag>() => {},
            Err(error) => {
                self.discard_pending_history();
                if let Some(error) = error.downcast_ref::<VenueError>()
                    .filter(|error| error.code == VenueErrorCode::AccountMismatch)
                {
                    self.gate.record_mismatch(&identity, &error.reason);
                } else {
                    self.gate.record_read_failure(&identity, "snapshot", "READ_FAILED");
                }
            }
        }
        result
    }
}

#[cfg(test)]
pub(crate) mod cash_census_tests {
    use super::*;
    use crate::service::predict_fun::controlled::r16_fixture::{self, BatchNull, RedemptionFixture,
        RedemptionStage::*, REDEMPTION_ATOMS};
    use crate::service::venue::OrderVenue;
    use std::sync::atomic::Ordering;

    #[tokio::test]
    async fn r22_adapter_cash_census_requires_both_complete_log_reads() {
        let (trader, transport, _, facts) = r16_fixture::trader();
        *facts.redemption.lock().unwrap() = Some(RedemptionFixture::new(Before));
        let (read, proof) = capture_cash_evidence(None, trader.runtime_account_observation(&[])).await;
        let (left, before) = proof.unwrap().unwrap();
        assert_eq!(read.unwrap().snapshot.collateral_atoms, Some(left.collateral));
        assert!(before.is_none());
        let atoms = U256::from(REDEMPTION_ATOMS);
        *facts.cash_offset.lock().unwrap() = i128::from(REDEMPTION_ATOMS);
        for stage in [Complete, ShortBatch, ExtraLegs, ShortWithExtraLegs, Foreign] {
            let script = RedemptionFixture::new(stage);
            let target = CashTarget { condition: script.condition, token: script.token, quantity: atoms, payout: atoms };
            *facts.redemption.lock().unwrap() = Some(script);
            facts.rpc_calls.lock().unwrap().clear();
            let (read, proof) = capture_cash_evidence(Some((left.clone(), target, Vec::new())),
                trader.runtime_account_observation(&[])).await;
            assert!(read.unwrap_err().is::<CashObservationPending>());
            let result = proof.unwrap();
            match stage {
                Complete => {
                    let (right, proof) = result.unwrap();
                    assert_eq!(right.collateral - left.collateral, atoms);
                    let proof = proof.unwrap();
                    assert_eq!((proof.other_in, proof.other_out), (U256::ZERO, U256::ZERO));
                    let leg = proof.payout.unwrap();
                    assert_eq!((leg.log_index, leg.atoms, leg.block_hash, leg.incoming), (U256::from(4), atoms, right.hash, true));
                }
                ShortBatch => assert_eq!(result.unwrap_err(), CashProofError::Unavailable("RECEIPT_CENSUS_SHORT")),
                ExtraLegs | ShortWithExtraLegs | Foreign => assert_eq!(result.unwrap_err(), CashProofError::Conflict("UNATTRIBUTED_CASH")),
                Before | After | WrongParent => unreachable!(),
            }
            assert_cash_receipt_reads(&facts, 1);
        }
        // A null slot prevents a proof, but not a conflict independently
        // established by a valid receipt in that same batch.
        for (stage, batch_null, expected) in [
            (Complete, BatchNull::Trailing, CashProofError::Unavailable("RECEIPT_CENSUS_SHORT")),
            (Complete, BatchNull::Only, CashProofError::Unavailable("RECEIPT_CENSUS_SHORT")),
            (ExtraLegs, BatchNull::Trailing, CashProofError::Conflict("UNATTRIBUTED_CASH")),
        ] {
            let mut script = RedemptionFixture::new(stage);
            script.batch_null = batch_null;
            let target = CashTarget { condition: script.condition, token: script.token, quantity: atoms, payout: atoms };
            *facts.redemption.lock().unwrap() = Some(script);
            facts.rpc_calls.lock().unwrap().clear();
            let (read, proof) = capture_cash_evidence(Some((left.clone(), target, Vec::new())),
                trader.runtime_account_observation(&[])).await;
            assert!(read.unwrap_err().is::<CashObservationPending>());
            assert_eq!(proof.unwrap().unwrap_err(), expected, "{batch_null:?}");
            assert_cash_receipt_reads(&facts, 1);
        }
        assert_eq!(transport.signs.load(Ordering::SeqCst), 0);
        assert_eq!(transport.posts.load(Ordering::SeqCst), 0);
    }

    // Assert the adapter evidence before the drive test checks the Broker disposition.
    pub(crate) fn assert_lag_cash_evidence(error: anyhow::Error, fault: Option<&str>,
        left: &CashAnchor, closed: &RuntimeClaimInventory) {
        if fault == Some("generation") {
            assert!(!error.is::<PositionLag>());
            return;
        }
        let lag = error.downcast::<PositionLag>().unwrap();
        let proof = lag.proof.unwrap();
        match fault {
            None => {
                let (proof, _) = proof.unwrap();
                assert_eq!(&proof.left, left);
                assert_eq!(&proof.owner, closed);
                let paid = proof.cash.payout.unwrap();
                assert_eq!(paid.atoms, closed.inventory_atoms);
                assert_eq!(paid.block_hash, lag.anchor.unwrap().hash);
            }
            Some("condition" | "token") => assert!(matches!(proof, Err(Conflict(_)))),
            Some("route") => assert_eq!(proof.unwrap_err(), Conflict("OFFICIAL_ROUTE")),
            Some("block") => assert_eq!(proof.unwrap_err(), Conflict("HEADER_PARENT")),
            Some("foreign") => assert_eq!(proof.unwrap_err(), Conflict("UNATTRIBUTED_CASH")),
            _ => unreachable!(),
        }
    }

    pub(crate) async fn assert_native_market_binding(client: &crate::service::predict_fun::PredictFunClient) {
        use crate::service::venue::MarketData;
        let (official, native) = capture_native_market(client.settlement_market(1)).await;
        let official = official.unwrap();
        let native = native.unwrap();
        assert_eq!(native.id, official.id);
        assert_eq!(native.tokens, [official.yes_token, official.no_token]);
        assert!(!native.neg_risk && !native.yield_bearing);
    }

    fn assert_cash_receipt_reads(facts: &r16_fixture::Facts, count: usize) {
        let calls = facts.rpc_calls.lock().unwrap();
        for method in ["eth_getBlockReceipts", "eth_getTransactionReceipt"] {
            assert_eq!(calls.iter().filter(|call| call.as_str() == method).count(), count, "{method}");
        }
    }

    #[tokio::test]
    async fn r22_c_census_rejects_two_independently_proven_extra_payouts() {
        let (trader, transport, _, facts) = r16_fixture::trader();
        let payout = |condition, token: u64, atoms: u64| CashTarget {
            condition: B256::repeat_byte(condition), token: U256::from(token),
            quantity: U256::from(atoms), payout: U256::from(atoms),
        };
        // The target was paid before C. Only the two independent read-side
        // bindings below can appear in (A,C]; no market or order setup is needed.
        let target = payout(0xcc, 99, REDEMPTION_ATOMS);
        let extras = [(11, payout(0x41, 77, 700)), (12, payout(0xdd, 177, 900))];
        let canonical = [(0x125u64, 0xa2, 0xa0), (0x126, 0xa4, 0xa5)];
        *facts.redemption.lock().unwrap() = Some(RedemptionFixture::new(Before));
        let chain = trader.chain_read().await.unwrap();
        let left = chain.cash_anchor(chain.balances().await.unwrap().0).unwrap();
        assert_eq!(left.number, 0x124);

        for active in [&extras[..1], &extras[1..], &extras[..]] {
            let payment = |id| active.iter().find(|(owner, _)| *owner == id).map(|(_, proof)| proof.payout);
            let delta: u64 = active.iter().map(|(_, proof)| proof.payout.to::<u64>()).sum();
            *facts.cash_offset.lock().unwrap() = i128::from(delta);
            *facts.redemption.lock().unwrap() = Some(RedemptionFixture::c_census(payment(11), payment(12)));
            let chain = trader.chain_read().await.unwrap();
            let right = chain.cash_anchor(chain.balances().await.unwrap().0).unwrap();
            assert_eq!(right.number, 0x126);
            assert_eq!(right.collateral - left.collateral, U256::from(delta));
            facts.rpc_calls.lock().unwrap().clear();
            let proof = chain.prove_cash(&left, &right, &target, &[], active, 1).await;
            assert_cash_receipt_reads(&facts, active.len());
            if let [(id, extra)] = active {
                let proof = proof.unwrap();
                assert!(proof.payout.is_none());
                assert_eq!((proof.other_in, proof.other_out), (extra.payout, U256::ZERO));
                let (height, hash, tx) = canonical[usize::from(*id == 12)];
                assert_eq!(proof.claims.len(), 1);
                assert_eq!(proof.claims[id], FillCashLeg {
                    tx: B256::repeat_byte(tx), log_index: U256::from(4), block_number: U256::from(height),
                    block_hash: B256::repeat_byte(hash), incoming: true, atoms: extra.payout,
                });
            } else {
                assert_eq!(proof.unwrap_err(), Conflict("R22_CLAIM_SCOPE"));
            }
        }
        assert_eq!(transport.signs.load(Ordering::SeqCst), 0);
        assert_eq!(transport.posts.load(Ordering::SeqCst), 0);
    }
}
