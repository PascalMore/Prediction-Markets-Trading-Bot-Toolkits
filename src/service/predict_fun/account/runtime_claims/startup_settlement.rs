//! R25's cold-start-only bounded payment proof. No payment algorithm lives here.
use super::*;
mod batch_redemption;
pub(super) use batch_redemption::cold_redemption_legs;
#[cfg(test)]
pub(crate) use batch_redemption::tests::{b25_entry_fixture, b25_fault_trader};
#[cfg(test)]
pub(crate) use batch_redemption::tests::{d25_entry_fixture, d25_fault_trader};
use super::super::startup_history::ExplainedPositions;
use crate::config::controlled_live::ActivationAccountIdentity;
use crate::service::predict_fun::account::manual_restart_1d6a::Refusal;
use chrono::{DateTime, Utc};
use std::time::Instant;

const SET_BYTES: usize = 32768;
const RESPONSE_BYTES: usize = 1048576;

/// Parsed locators are expectations, never evidence of payment.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    market: u64,
    condition: B256,
    yes: U256,
    no: U256,
    target: CashTarget,
    millionths: u64,
    tx: B256,
    height: u64,
    hash: B256,
    tx_index: u64,
    log_index: u64,
}

/// A closed, identity-bound request, constructed only by the strict pure binder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::service::predict_fun::account) struct ValidatedStartupSettlements {
    set: Value,
    set_sha: String,
    binding: Value,
    old_target: Value,
    account: ActivationAccountIdentity,
    deployment: String,
    not_before: DateTime<Utc>,
    expires: DateTime<Utc>,
    entries: Vec<Entry>,
    phase: ProofPhase,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ProofPhase { Observation, Final(String) }

/// Only the verifier can construct this one-read output.
#[derive(Debug)]
pub(in crate::service::predict_fun::account) struct VerifiedStartupSettlements {
    facts: Value,
    facts_sha: String,
    set_sha: String,
}

fn drift<T>() -> Result<T, Refusal> { Err(Refusal::ApprovalDrift) }

fn exact<'a>(value: &'a Value, names: &[&str]) -> Result<&'a serde_json::Map<String, Value>, Refusal> {
    let object = value.as_object().ok_or(Refusal::ApprovalDrift)?;
    if object.len() != names.len() || names.iter().any(|key| !object.contains_key(*key)) { return drift(); }
    Ok(object)
}

fn integer(value: &Value) -> Result<u64, Refusal> {
    // serde_json preserves integer versus floating/exponent token here.
    value.as_u64().ok_or(Refusal::ApprovalDrift)
}

fn decimal(value: &Value) -> Result<U256, Refusal> {
    let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
    if text.is_empty() || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|byte| byte.is_ascii_digit()) { return drift(); }
    text.parse().map_err(|_| Refusal::ApprovalDrift)
}

fn digest(value: &Value) -> Result<String, Refusal> {
    let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
    if text.len() != 64 || !text.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
        return drift();
    }
    Ok(text.to_owned())
}

fn hash(value: &Value) -> Result<B256, Refusal> {
    let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
    let tail = text.strip_prefix("0x").ok_or(Refusal::ApprovalDrift)?;
    digest(&json!(tail))?;
    let parsed: B256 = text.parse().map_err(|_| Refusal::ApprovalDrift)?;
    if parsed == B256::ZERO { return drift(); }
    Ok(parsed)
}

fn public_id(value: &Value) -> Result<&str, Refusal> {
    let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
    if text.is_empty() || text.len() > 64 || text.starts_with('-') || !text.bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_-".contains(&byte)) { return drift(); }
    Ok(text)
}

fn instant(value: &Value) -> Result<DateTime<Utc>, Refusal> {
    DateTime::parse_from_rfc3339(value.as_str().ok_or(Refusal::ApprovalDrift)?)
        .map(|time| time.with_timezone(&Utc)).map_err(|_| Refusal::ApprovalDrift)
}

pub(in crate::service::predict_fun::account) fn canonical_lf(value: &Value) -> Result<Vec<u8>, Refusal> {
    // Python's original canonical writer uses ensure_ascii=True. Encode each
    // non-ASCII scalar as its UTF-16 JSON escape (including surrogate pairs).
    let text = serde_json::to_string(value).map_err(|_| Refusal::ApprovalDrift)?;
    let mut encoded = Vec::new();
    for character in text.chars() {
        if character.is_ascii() { encoded.push(character as u8); }
        else {
            for unit in character.encode_utf16(&mut [0; 2]) {
                encoded.extend_from_slice(format!("\\u{unit:04x}").as_bytes());
            }
        }
    }
    encoded.push(b'\n');
    Ok(encoded)
}

fn sha(value: &Value) -> Result<String, Refusal> {
    Ok(super::super::manual_restart_1d6a::sha256_hex(&canonical_lf(value)?))
}

/// Bind the full strict object to its outer safety facts or final approval.
/// `expected_facts` is mandatory for Final; observation construction is separate.
pub(in crate::service::predict_fun::account) fn bind_startup_settlements(
    outer: &Value, binding: &Value, expected_facts: Option<&Value>,
) -> Result<ValidatedStartupSettlements, Refusal> {
    if outer["schema_version"] != if expected_facts.is_some() {
        "btc5m-manual-restart/2"
    } else { "btc5m-restart-safety-facts/2" } { return drift(); }
    exact(binding, &["run_id", "risk_window_id", "authorization_ref", "attempt_id", "candidate_identity"])?;
    for name in ["run_id", "risk_window_id", "authorization_ref", "attempt_id"] { public_id(&binding[name])?; }
    if binding["attempt_id"] != binding["run_id"] { return drift(); }
    exact(&binding["candidate_identity"], &["binary_sha256"])?;
    digest(&binding["candidate_identity"]["binary_sha256"])?;
    let mut old_target = json!({});
    for name in ["old_run_id", "old_risk_window_id", "old_authorization_ref"] {
        public_id(&outer[name])?;
        old_target[name] = outer[name].clone();
    }
    for name in ["old_candidate_digest", "old_activation_sha256"] {
        digest(&outer[name])?;
        old_target[name] = outer[name].clone();
    }
    if outer["old_run_id"] != super::super::manual_restart_1d6a::OLD_RUN_ID
        || binding["run_id"] == outer["old_run_id"]
        || binding["risk_window_id"] == outer["old_risk_window_id"]
        || binding["authorization_ref"] == outer["old_authorization_ref"] { return drift(); }
    let set = &outer["startup_settlement_evidence"];
    exact(set, &["schema_version", "chain_id", "account_identity", "deployment_id",
        "collateral_contract", "ctf_contract", "sources", "entries"])?;
    if canonical_lf(set)?.len() > SET_BYTES || set["schema_version"] != "btc5m-startup-settlements/1"
        || integer(&set["chain_id"])? != 56 || set["account_identity"] != outer["account_identity"]
        || set["deployment_id"] != outer["deployment_id"] { return drift(); }
    let account: ActivationAccountIdentity = serde_json::from_value(set["account_identity"].clone())
        .map_err(|_| Refusal::ApprovalDrift)?;
    account.check().map_err(|_| Refusal::ApprovalDrift)?;
    let deployment = public_id(&set["deployment_id"] )?.to_owned();
    let (usdt, ctf, _) = assets(56, false, false);
    for (name, address) in [("collateral_contract", usdt), ("ctf_contract", ctf)] {
        if set[name].as_str().and_then(|text| text.parse::<Address>().ok()) != Some(address) { return drift(); }
    }
    let sources = set["sources"].as_array().ok_or(Refusal::ApprovalDrift)?;
    let raw_entries = set["entries"].as_array().ok_or(Refusal::ApprovalDrift)?;
    if sources.len() > 16 || raw_entries.len() > 16 || sources.is_empty() != raw_entries.is_empty() { return drift(); }
    let mut paths = HashSet::new();
    for source in sources {
        exact(source, &["producer", "path", "sha256"])?;
        let path = source["path"].as_str().ok_or(Refusal::ApprovalDrift)?;
        if source["producer"] != "OPERATOR_REDEMPTION_RECORD" || path.is_empty() || path.len() > 240
            || path.starts_with('/') || path.contains('\\') || path.contains('\0')
            || path.split('/').any(|part| part.is_empty() || part == "." || part == "..")
            || !paths.insert(path) { return drift(); }
        digest(&source["sha256"])?;
    }
    let mut entries = Vec::new();
    let mut conditions = HashSet::new();
    let mut cash_legs = HashSet::new();
    let mut used_sources = HashSet::new();
    for entry in raw_entries {
        exact(entry, &["market_id", "condition_id", "yes_token", "no_token", "token",
            "inventory_atoms", "payout_millionths", "payout_atoms", "payment"])?;
        let market = integer(&entry["market_id"])?;
        let condition = hash(&entry["condition_id"])?;
        let yes = decimal(&entry["yes_token"])?;
        let no = decimal(&entry["no_token"])?;
        let token = decimal(&entry["token"])?;
        let quantity = decimal(&entry["inventory_atoms"])?;
        let payout = decimal(&entry["payout_atoms"])?;
        let millionths = integer(&entry["payout_millionths"])?;
        if market == 0 || yes == no || ![yes, no].contains(&token) || quantity.is_zero() || payout.is_zero()
            || ![500000, 1000000].contains(&millionths) || !conditions.insert(condition)
            || entries.last().is_some_and(|last: &Entry| last.target.token >= token) { return drift(); }
        let payment = &entry["payment"];
        exact(payment, &["source_index", "tx_hash", "block_number", "block_hash", "transaction_index", "cash_log_index"])?;
        let source = integer(&payment["source_index"])?;
        if source >= sources.len() as u64 { return drift(); }
        used_sources.insert(source);
        let tx = hash(&payment["tx_hash"])?;
        let height = integer(&payment["block_number"])?;
        let log_index = integer(&payment["cash_log_index"])?;
        if height == 0 || !cash_legs.insert((tx, log_index)) { return drift(); }
        entries.push(Entry { market, condition, yes, no,
            target: CashTarget { condition, token, quantity, payout }, millionths, tx, height,
            hash: hash(&payment["block_hash"] )?, tx_index: integer(&payment["transaction_index"] )?, log_index });
    }
    if used_sources.len() != sources.len() { return drift(); }
    let not_before = instant(&outer["not_before"])?;
    let expires = instant(&outer["expires_at"])?;
    if expires <= not_before { return drift(); }
    let phase = match expected_facts {
        Some(expected) => ProofPhase::Final(digest(expected)?),
        None => ProofPhase::Observation,
    };
    Ok(ValidatedStartupSettlements { set: set.clone(), set_sha: sha(set)?, binding: binding.clone(),
        old_target, account, deployment, not_before, expires, entries, phase })
}

/// Budget lifetime is one verify future. Failed/cancelled requests are never refunded.
#[derive(Default)]
struct Counters {
    requests: usize, bytes: usize, headers: usize, txs: usize, receipts: usize, logs: usize, code: usize,
    counted_blocks: HashMap<u64, usize>,
    code_txs: HashSet<B256>,
    closed: bool,
}
struct Budget { counters: Counters, started: Instant }
tokio::task_local! { static STARTUP_PROOF_BUDGET: RefCell<Budget>; }

fn charge(count: &mut usize, amount: usize, limit: usize) -> Result<(), VenueError> {
    *count = count.checked_add(amount).ok_or_else(|| read_error("STARTUP_PROOF_BUDGET"))?;
    if *count > limit { return Err(read_error("STARTUP_PROOF_BUDGET")); }
    Ok(())
}

fn budget<T>(action: impl FnOnce(&mut Counters) -> Result<T, VenueError>) -> Result<Option<T>, VenueError> {
    STARTUP_PROOF_BUDGET.try_with(|scope| {
        let mut scope = scope.borrow_mut();
        if scope.started.elapsed() >= Duration::from_secs(60) { return Err(read_error("STARTUP_PROOF_TIMEOUT")); }
        if scope.counters.closed { return Err(read_error("STARTUP_PROOF_BUDGET")); }
        let result = action(&mut scope.counters);
        // Scope-local and non-refundable: all subsequent methods refuse before
        // transport, including when an earlier charge overflowed arithmetically.
        if result.is_err() { scope.counters.closed = true; }
        result
    }).ok().transpose()
}

fn bind_block(height: u64, transactions: usize) -> Result<(), VenueError> {
    budget(|counts| {
        if let Some(&known) = counts.counted_blocks.get(&height) {
            if known != transactions { return Err(read_error("STARTUP_PROOF_BUDGET")); }
        } else {
            charge(&mut counts.txs, transactions, 2048)?;
            counts.counted_blocks.insert(height, transactions);
        }
        Ok(())
    })?;
    Ok(())
}

pub(in crate::service::predict_fun::account) fn charge_request(method: &str, params: &Value) -> Result<usize, VenueError> {
    Ok(budget(|counts| {
        charge(&mut counts.requests, 1, 2400)?;
        if method == "eth_getBlockByNumber" { charge(&mut counts.headers, 1, 192)?; }
        let receipts = match method {
            "eth_getBlockReceipts" => {
                let height = params[0].as_str().and_then(|text| text.strip_prefix("0x"))
                    .and_then(|text| u64::from_str_radix(text, 16).ok())
                    .ok_or_else(|| read_error("STARTUP_PROOF_BUDGET"))?;
                *counts.counted_blocks.get(&height).ok_or_else(|| read_error("STARTUP_PROOF_BUDGET"))?
            }
            "eth_getTransactionReceipt" => 1,
            _ => 0,
        };
        // Reserve before await: concurrent reads cannot spend the same remainder.
        // Failure/cancellation or a short response never refunds this reservation.
        charge(&mut counts.receipts, receipts, 4096)?;
        Ok(receipts)
    })?.unwrap_or(0))
}

fn charge_response(method: &str, result: &Value, reserved: usize) -> Result<(), VenueError> {
    budget(|counts| {
        match method {

            "eth_getBlockReceipts" => {
                let receipts = result.as_array().ok_or_else(|| read_error("RPC_RESPONSE"))?;
                charge(&mut counts.receipts, receipts.len().saturating_sub(reserved), 4096)?;
                for receipt in receipts {
                    if let Some(logs) = receipt["logs"].as_array() { charge(&mut counts.logs, logs.len(), 32768)?; }
                }
            }
            "eth_getTransactionReceipt" => {
                charge(&mut counts.receipts, 1usize.saturating_sub(reserved), 4096)?;
                if let Some(logs) = result["logs"].as_array() { charge(&mut counts.logs, logs.len(), 32768)?; }
            }
            _ => {}
        }
        Ok(())
    })?;
    Ok(())
}

fn charge_bytes(length: usize) -> Result<(), VenueError> {
    budget(|counts| charge(&mut counts.bytes, length, 33554432))?;
    Ok(())
}

pub(in crate::service::predict_fun::account) fn active() -> bool {
    STARTUP_PROOF_BUDGET.try_with(|_| ()).is_ok()
}

pub(in crate::service::predict_fun::account) fn allow_code_request(params: &Value) -> Result<(), VenueError> {
    if !active() { return Err(read_error("RPC_METHOD_NOT_ALLOWED")); }
    let height = batch_redemption::code_params(params)?;
    budget(|counts| {
        if !counts.counted_blocks.contains_key(&height) { return Err(read_error("RPC_METHOD_NOT_ALLOWED")); }
        charge(&mut counts.code, 1, 32)
    })?;
    Ok(())
}

/// Active HTTP reads reject before appending an oversized chunk, not after JSON allocation.
fn append_chunk(bytes: &mut Vec<u8>, chunk: &[u8]) -> Result<(), VenueError> {
    charge_bytes(chunk.len())?;
    if bytes.len().checked_add(chunk.len()).is_none_or(|size| size > RESPONSE_BYTES) {
        budget::<()>(|_| Err(read_error("STARTUP_PROOF_BUDGET")))?;
        return Err(read_error("STARTUP_PROOF_BUDGET"));
    }
    bytes.extend_from_slice(chunk);
    Ok(())
}

pub(in crate::service::predict_fun::account) async fn decode_response(
    method: &str, mut response: reqwest::Response, reserved: usize,
) -> Result<Value, VenueError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| read_error("RPC_RESPONSE"))? {
        append_chunk(&mut bytes, &chunk)?;
    }
    let body = crate::config::run_parameters::strict_value(
        std::str::from_utf8(&bytes).map_err(|_| read_error("RPC_JSON"))?,
    ).map_err(|_| read_error("RPC_JSON"))?;
    let result = decode_rpc_reply(body)?;
    charge_response(method, &result, reserved)?;
    Ok(result)
}

#[cfg(test)]
pub(in crate::service::predict_fun::account) fn decode_synthetic(method: &str, result: Value, reserved: usize) -> Result<Value, VenueError> {
    if !active() { return Ok(result); }
    struct BoundedWriter { bytes: Vec<u8>, failure: Option<VenueError> }
    impl std::io::Write for BoundedWriter {
        fn write(&mut self, chunk: &[u8]) -> std::io::Result<usize> {
            let result = append_chunk(&mut self.bytes, chunk);
            if let Err(error) = result {
                self.failure = Some(error);
                return Err(std::io::Error::other("bounded synthetic response"));
            }
            Ok(chunk.len())
        }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    let mut writer = BoundedWriter { bytes: Vec::new(), failure: None };
    if serde_json::to_writer(&mut writer, &result).is_err() {
        return Err(writer.failure.unwrap_or_else(|| read_error("RPC_JSON")));
    }
    let bytes = writer.bytes;
    let result = crate::config::run_parameters::strict_value(std::str::from_utf8(&bytes)
        .map_err(|_| read_error("RPC_JSON"))?).map_err(|_| read_error("RPC_JSON"))?;
    charge_response(method, &result, reserved)?;
    Ok(result)
}

fn proof_error(error: CashProofError) -> anyhow::Error {
    match error {
        CashProofError::Read(error) => error.into(),
        CashProofError::Unavailable(reason) => VenueError::new(VenueErrorCode::FactIncomplete, "startup_settlement", reason).into(),
        CashProofError::Conflict(reason) => VenueError::new(VenueErrorCode::ReconciliationRequired, "startup_settlement", reason).into(),
    }
}

fn incomplete(reason: &str) -> anyhow::Error {
    VenueError::new(VenueErrorCode::FactIncomplete, "startup_settlement", reason).into()
}
fn conflict(reason: &str) -> anyhow::Error {
    VenueError::new(VenueErrorCode::ReconciliationRequired, "startup_settlement", reason).into()
}

impl ValidatedStartupSettlements {
    fn check_current(&self, chain: &ChainRead<'_>) -> anyhow::Result<()> {
        self.check_identity(&chain.trader.identity()).map_err(Into::into)
    }

    pub(in crate::service::predict_fun::account) fn check_identity(&self, identity: &AccountIdentity) -> Result<(), Refusal> {
        let now = Utc::now();
        if now < self.not_before || now >= self.expires { return Err(Refusal::ApprovalExpired); }
        if identity.venue != crate::models::VenueId::PredictFun || identity.mode != crate::service::venue::AccountMode::PredictAccount
            || identity.chain_id != self.account.chain_id
            || !identity.trading_address.eq_ignore_ascii_case(&self.account.trading_address)
            || !identity.signer_address.eq_ignore_ascii_case(&self.account.signer_address) {
            return Err(Refusal::ApprovalDrift);
        }
        Ok(())
    }
}

async fn historical_anchor(chain: &ChainRead<'_>, height: u64) -> anyhow::Result<(CashAnchor, B256, Vec<B256>)> {
    let raw = chain.trader.rpc("eth_getBlockByNumber", json!([format!("{height:#x}"), false])).await?;
    let number = number(&raw["number"]).map_err(proof_error)?;
    let hash = field::<B256>(&raw["hash"], "HEADER_HASH").map_err(proof_error)?;
    let parent = field::<B256>(&raw["parentHash"], "HEADER_PARENT").map_err(proof_error)?;
    let timestamp = rpc_quantity(&raw["timestamp"])?;
    let txs: Vec<B256> = field(&raw["transactions"], "HEADER_TRANSACTIONS").map_err(proof_error)?;
    if number != height || hash == B256::ZERO || height > super::number(&json!(chain.block)).map_err(proof_error)?
        || timestamp > chain.timestamp { return Err(conflict("HISTORICAL_HEADER")); }
    let historical = ChainRead { trader: chain.trader, block: format!("{height:#x}"), hash, timestamp };
    let (usdt, _, _) = assets(56, false, false);
    let collateral = historical.call(usdt, TokenRead::balanceOfCall { owner: chain.trader.trading_address() }).await?._0;
    Ok((CashAnchor { number, hash, timestamp, collateral, identity: chain.trader.identity() }, parent, txs))
}

fn anchor_json(anchor: &CashAnchor) -> anyhow::Result<Value> {
    let timestamp = u64::try_from(anchor.timestamp).map_err(|_| conflict("TIMESTAMP_OVERFLOW"))?;
    Ok(json!({"block_number":anchor.number,"block_hash":anchor.hash,
        "timestamp":timestamp,"collateral_atoms":anchor.collateral.to_string()}))
}

fn check_paid(entry: &Entry, leg: Option<&FillCashLeg>, txs: &[B256]) -> anyhow::Result<()> {
    let leg = leg.ok_or_else(|| incomplete("STARTUP_PAYOUT_MISSING"))?;
    if leg.tx != entry.tx || leg.block_hash != entry.hash || leg.block_number != U256::from(entry.height)
        || leg.log_index != U256::from(entry.log_index) || !leg.incoming || leg.atoms != entry.target.payout
        || usize::try_from(entry.tx_index).ok().and_then(|index| txs.get(index)) != Some(&entry.tx) {
        return Err(conflict("STARTUP_PAYOUT_LOCATOR"));
    }
    Ok(())
}

/// Each cold consumer independently obtains real historical balances and invokes
/// the original private census/redemption algorithm. No receipt is trusted from input.
pub(in crate::service::predict_fun::account) async fn verify_startup_settlements(
    chain: &ChainRead<'_>, request: &ValidatedStartupSettlements,
    history: &HashMap<String, U256>, explanation: &ExplainedPositions,
) -> anyhow::Result<VerifiedStartupSettlements> {
    if active() { return Err(conflict("NESTED_STARTUP_PROOF")); }
    STARTUP_PROOF_BUDGET.scope(RefCell::new(Budget { counters: Counters::default(), started: Instant::now() }), async {
        tokio::time::timeout(Duration::from_secs(60), verify_inner(chain, request, history, explanation))
            .await.map_err(|_| incomplete("STARTUP_PROOF_TIMEOUT"))?
    }).await
}

async fn verify_inner(chain: &ChainRead<'_>, request: &ValidatedStartupSettlements,
    history: &HashMap<String, U256>, explanation: &ExplainedPositions,
) -> anyhow::Result<VerifiedStartupSettlements> {
    request.check_current(chain)?;
    let mut nonzero: Vec<_> = history.iter().filter(|(_, quantity)| !quantity.is_zero()).collect();
    nonzero.sort_by_key(|(token, _)| token.parse::<U256>().ok());
    if nonzero.len() > 32 { return Err(incomplete("STARTUP_TOKEN_BUDGET")); }
    let mut positive = Vec::new();
    let mut zeros = Vec::new();
    for (token, quantity) in nonzero {
        let official = explanation.official.get(token).ok_or_else(|| incomplete("OFFICIAL_RESULT"))?;
        let market = chain.trader.client.market_for_token(token)?;
        if market.is_neg_risk || market.is_yield_bearing { return Err(incomplete("REDEMPTION_ROUTE")); }
        let parsed = token.parse::<U256>().map_err(|_| conflict("TOKEN"))?;
        chain.token_identity(&market, parsed).await?;
        let inventory = chain.position_balance(&market, token).await?;
        if official.payout == 0.0 {
            if !inventory.is_zero() && inventory != *quantity { return Err(conflict("ZERO_INVENTORY")); }
            let zero = official.settled_zero(token);
            zeros.push(json!({"market_id":zero.market_id,"token":token,"inventory_atoms":quantity.to_string(),
                "payout_millionths":0,"chain_inventory_atoms":inventory.to_string(),"oracle_status":zero.oracle_status,
                "trading_status":zero.trading_status,"outcome_status":zero.outcome_status}));
        } else {
            let claim = official.claimed_win(token, *quantity).ok_or_else(|| incomplete("OFFICIAL_PAYOUT"))?;
            let entry = request.entries.iter().find(|entry| entry.target.token == parsed)
                .ok_or_else(|| conflict("STARTUP_PAYMENT_SET"))?;
            if !inventory.is_zero() || market.id != entry.market || market.condition_id != Some(entry.condition)
                || market.is_neg_risk || market.is_yield_bearing || market.outcomes.len() != 2
                || market.outcomes[0].on_chain_id != entry.yes.to_string() || market.outcomes[1].on_chain_id != entry.no.to_string()
                || claim.market_id != entry.market || claim.inventory_atoms != entry.target.quantity
                || claim.claim_atoms != entry.target.payout || u64::from(claim.payout_millionths) != entry.millionths {
                return Err(conflict("STARTUP_PAYMENT_BINDING"));
            }
            positive.push((entry, claim));
        }
    }
    if positive.len() != request.entries.len() { return Err(conflict("STARTUP_PAYMENT_SET")); }
    let mut groups: BTreeMap<u64, Vec<&Entry>> = BTreeMap::new();
    for (entry, _) in &positive { groups.entry(entry.height).or_default().push(entry); }
    let mut paid = Vec::new();
    for (height, entries) in groups {
        let (right, parent, txs) = historical_anchor(chain, height).await?;
        let (left, _, _) = historical_anchor(chain, height - 1).await?;
        if left.hash != parent || right.timestamp < left.timestamp || entries.iter().any(|entry| entry.hash != right.hash) {
            return Err(conflict("HISTORICAL_HEADER_PARENT"));
        }
        bind_block(height, txs.len())?;
        let mut markets = HashSet::new();
        if entries.iter().any(|entry| !markets.insert(entry.market)) { return Err(conflict("DUPLICATE_CLAIM_BINDING")); }
        let claims: Vec<_> = entries.iter().skip(1).map(|entry| (entry.market, entry.target.clone())).collect();
        let proof = tokio::time::timeout(Duration::from_secs(20), chain.prove_cash(
            &left, &right, &entries[0].target, &[], &claims, entries.len() - 1,
        )).await.map_err(|_| incomplete("CENSUS_TIMEOUT"))?.map_err(proof_error)?;
        if proof.claims.len() != claims.len() { return Err(conflict("STARTUP_PAYMENT_SET")); }
        for (index, entry) in entries.iter().enumerate() {
            check_paid(entry, if index == 0 { proof.payout.as_ref() } else { proof.claims.get(&entry.market) }, &txs)?;
            let claim = &positive.iter().find(|(found, _)| *found == *entry).unwrap().1;
            paid.push(json!({"market_id":entry.market,"condition_id":entry.condition,"yes_token":entry.yes.to_string(),
                "no_token":entry.no.to_string(),"token":entry.target.token.to_string(),"inventory_atoms":entry.target.quantity.to_string(),
                "payout_millionths":entry.millionths,"payout_atoms":entry.target.payout.to_string(),"oracle_status":claim.oracle_status,
                "trading_status":claim.trading_status,"outcome_status":claim.outcome_status,"tx_hash":entry.tx,
                "block_number":entry.height,"block_hash":entry.hash,"transaction_index":entry.tx_index,"cash_log_index":entry.log_index,
                "left_anchor":anchor_json(&left)?,"right_anchor":anchor_json(&right)?}));
        }
        let (left_again, _, _) = historical_anchor(chain, height - 1).await?;
        let (right_again, parent_again, _) = historical_anchor(chain, height).await?;
        if left != left_again || right != right_again || parent_again != left.hash { return Err(conflict("PAYOUT_REORG")); }
    }
    paid.sort_by_key(|item| item["token"].as_str().unwrap().parse::<U256>().unwrap());
    let facts = json!({"schema_version":"btc5m-startup-settlement-facts/1","settlement_set_sha256":request.set_sha,
        "binding":request.binding,"old_target":request.old_target,"paid":paid,"zero":zeros});
    if canonical_lf(&facts)?.len() > SET_BYTES { return Err(incomplete("STARTUP_FACTS_BUDGET")); }
    let facts_sha = sha(&facts)?;
    if let ProofPhase::Final(expected) = &request.phase {
        if expected != &facts_sha { return Err(Refusal::ApprovalDrift.into()); }
    }
    request.check_current(chain)?;
    Ok(VerifiedStartupSettlements { facts, facts_sha, set_sha: request.set_sha.clone() })
}

#[cfg(test)]
mod tests;

fn context_request(trader: &PredictFunTrader) -> Option<ValidatedStartupSettlements> {
    trader.run_context.read().as_ref().and_then(|context| context.restart_approval.as_ref()
        .and_then(|approval| approval.startup_settlements())
        .or_else(|| context.restart_observation.as_ref().and_then(|observation| observation.settlements()))).cloned()
}

pub(in crate::service::predict_fun::account) fn cold_proof_required(trader: &PredictFunTrader) -> anyhow::Result<bool> {
    let Some(request) = context_request(trader) else { return Ok(false); };
    trader.startup_proof_required(request.binding["run_id"].as_str().unwrap(),
        request.binding["risk_window_id"].as_str().unwrap())
}

tokio::task_local! { static STARTUP_RECEIPT: RefCell<Option<VerifiedStartupSettlements>>; }

pub(in crate::service::predict_fun::account) async fn qualify_cold_read(
    chain: &ChainRead<'_>, history: &HashMap<String, U256>, explanation: &mut ExplainedPositions,
    positions: &[(String, U256)], open_orders: &[String], collateral: U256,
) -> anyhow::Result<()> {
    if !cold_proof_required(chain.trader)? { return Ok(()); }
    let request = context_request(chain.trader).ok_or(Refusal::ApprovalRequired)?;
    {
        let context = chain.trader.run_context.read();
        let context = context.as_ref().ok_or(Refusal::ApprovalRequired)?;
        if let Some(approval) = &context.restart_approval { approval.check_declaration(&context.reconciled_orders)?; }
    }
    let verified = verify_startup_settlements(chain, &request, history, explanation).await?;
    if context_request(chain.trader).as_ref() != Some(&request) || !cold_proof_required(chain.trader)? {
        return Err(Refusal::ApprovalDrift.into());
    }
    let context = chain.trader.run_context.read();
    let context = context.as_ref().ok_or(Refusal::ApprovalRequired)?;
    if let Some(observation) = &context.restart_observation {
        observation.check(&chain.trader.identity(), context)?;
    } else {
        let approval = context.restart_approval.as_ref().ok_or(Refusal::ApprovalRequired)?;
        approval.bind(&super::super::manual_restart_1d6a::Opening {
            identity: &chain.trader.identity(), budget: context.budget_atoms.ok_or(Refusal::ApprovalDrift)?,
            collateral, now: Utc::now(),
        })?;
    }
    explanation.explained = positions.is_empty() && open_orders.is_empty();
    if explanation.explained {
        let _ = STARTUP_RECEIPT.try_with(|slot| *slot.borrow_mut() = Some(verified));
    }
    Ok(())
}

pub(in crate::service::predict_fun::account) async fn capture_startup_settlement_receipt<T>(
    read: impl Future<Output = T>,
) -> (T, Option<VerifiedStartupSettlements>) {
    STARTUP_RECEIPT.scope(RefCell::new(None), async {
        let result = read.await;
        (result, STARTUP_RECEIPT.with(|slot| slot.borrow_mut().take()))
    }).await
}

impl VerifiedStartupSettlements {
    pub(in crate::service::predict_fun::account) fn preparation(self, mut fields: Value) -> Value {
        fields["settlement_set_sha256"] = json!(self.set_sha);
        fields["settlement_facts_sha256"] = json!(self.facts_sha);
        fields["settlement_facts"] = self.facts;
        fields
    }
}
