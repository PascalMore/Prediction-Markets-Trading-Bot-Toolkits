//! Verify the native checkpoint receipt before consuming its witness.
use super::{
    data, exact_fields, fixed, lower_hex, quantity, read_slot_input, Address, Block, CallKey,
    DeclaredReceipts, StatePlan, Value,
};
use crate::service::clob::sha256;
use anyhow::{anyhow, ensure, Result};
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::json;
use std::collections::HashMap;
use std::path::Path;

fn digest(bytes: &[u8]) -> String {
    hex::encode(sha256(bytes))
}

/// The digest and binding must come from the already checked slot input or
/// protected controller context, not from the receipt being opened.
// A slot-2 caller must supply the same checked F1 and complete slot-1 digest
// used for its stdin, not reconstruct them from the returned receipt.
#[cfg(target_os = "linux")]
pub(in crate::service::predict_fun::account) fn read_receipt(
    config: &Path, expected_sha: &str, binding: &Value, finalized: &Value, anchor: Block,
    previous: Option<(&Value, Block, DateTime<Utc>)>,
) -> Result<(Value, Block, DateTime<Utc>)> {
    let (name, slot) = if previous.is_some() {
        ("reconciliation-pass-2.json", 2)
    } else {
        ("reconciliation-pass-1.json", 1)
    };
    let raw = read_slot_input(&config.with_file_name(name), 1024 * 1024, false)?;
    ensure!(digest(&raw) == expected_sha, "CHECKPOINT_RECEIPT_DIGEST");
    let receipt: Value = serde_json::from_slice(&raw)?;
    // Exact producer encoding rejects duplicate keys at any depth and makes
    // the EOF and trailing-LF boundary unambiguous without a second parser.
    let mut encoded = serde_json::to_vec_pretty(&receipt)?;
    encoded.push(b'\n');
    let mut fields = vec!["schema_version", "read_only", "binding", "slot", "input_sha256",
        "account", "reconciliation", "observation", "proof"];
    if previous.is_some() { fields.push("previous"); }
    exact_fields(&receipt, &fields)?;
    ensure!(raw == encoded && receipt["schema_version"] == "btc5m-reconciliation-1d6a.v1"
        && receipt["read_only"] == true && receipt["slot"] == slot && receipt["binding"] == *binding
        && receipt["input_sha256"].as_str().is_some_and(|sha| sha.len() == 64 && lower_hex(sha)),
        "CHECKPOINT_RECEIPT_BINDING");
    let observation = &receipt["observation"];
    let proof = &receipt["proof"];
    let account = &receipt["account"];
    let reconciliation = &receipt["reconciliation"];
    exact_fields(observation, &["started_at", "finished_at", "finalized"])?;
    exact_fields(account, &["collateral_atoms", "gas_atoms", "positions", "open_orders",
        "positions_explained", "settled_zero", "claimed_win", "pagination_complete"])?;
    exact_fields(reconciliation, &["declared_orders", "positions_match_history", "complete"])?;
    exact_fields(proof, &["cash_F", "legs", "state", "declared_receipts", "legs_sha256", "witness_sha256"])?;
    ensure!(observation["finalized"] == *finalized && account["positions"] == json!([])
        && account["open_orders"] == json!([]) && account["positions_explained"] == true
        && account["pagination_complete"] == true && reconciliation["declared_orders"] == binding["declared_orders"]
        && reconciliation["positions_match_history"] == true && reconciliation["complete"] == true
        && proof["cash_F"].is_string() && proof["cash_F"] == account["collateral_atoms"]
        && proof["legs"].is_array() && proof["state"].is_array() && proof["declared_receipts"].is_array(),
        "CHECKPOINT_RECEIPT_PROJECTION");
    let witness = json!({"finalized":finalized,"state":proof["state"],"declared_receipts":proof["declared_receipts"]});
    ensure!(proof["legs_sha256"] == digest(&serde_json::to_vec(&proof["legs"])?)
        && proof["witness_sha256"] == digest(&serde_json::to_vec(&witness)?), "CHECKPOINT_RECEIPT_WITNESS");
    exact_fields(finalized, &["number", "hash", "timestamp"])?;
    let invalid = || anyhow!("CHECKPOINT_RECEIPT_TIME");
    let block = Block {
        number: finalized["number"].as_u64().ok_or_else(invalid)?,
        hash: super::wire_hash(finalized["hash"].as_str().ok_or_else(invalid)?)?,
        timestamp: finalized["timestamp"].as_u64().ok_or_else(invalid)?,
    };
    let time = |key: &str| -> Result<DateTime<Utc>> {
        let value = observation[key].as_str().filter(|s| s.ends_with('Z')).ok_or_else(invalid)?;
        Ok(DateTime::parse_from_rfc3339(value)?.to_utc())
    };
    let (started, finished, now) = (time("started_at")?, time("finished_at")?, Utc::now());
    ensure!(now - TimeDelta::seconds(900) <= started && started <= finished && finished <= now
        && block.timestamp <= u64::try_from(finished.timestamp())? && block.timestamp >= anchor.timestamp
        && block.number.checked_sub(anchor.number).is_some_and(|span| span <= 96)
        && (block.number != anchor.number || block == anchor), "CHECKPOINT_RECEIPT_TIME");
    if let Some((expected, first, first_finished)) = previous {
        ensure!(receipt["previous"] == *expected && first_finished <= started
            && block.number >= first.number && block.timestamp >= first.timestamp
            && (block.number != first.number || block == first), "CHECKPOINT_RECEIPT_PREVIOUS");
    }
    Ok((receipt, block, finished))
}

pub(crate) const COMPANION: &str = "checkpoint-1d6a-handoff.json";

pub(in crate::service::predict_fun::account) fn takeover_ref(raw: &[u8]) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut result = String::from("1d6a-cp-");
    let mut bits = 0;
    let mut buffer = 0u16;
    for byte in sha256(raw) {
        buffer = (buffer << 8) | u16::from(byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            result.push(ALPHABET[usize::from((buffer >> bits) & 31)] as char);
        }
    }
    if bits != 0 { result.push(ALPHABET[usize::from((buffer << (5 - bits)) & 31)] as char); }
    result
}

pub(in crate::service::predict_fun::account) fn read_companion(path: &Path, reference: &str) -> Result<Value> {
    let raw = read_slot_input(path, 65536, false).map_err(|_| anyhow!("CHECKPOINT_HANDOFF_REQUIRED"))?;
    ensure!(reference == takeover_ref(&raw), "CHECKPOINT_HANDOFF_DIGEST");
    let record: Value = serde_json::from_slice(&raw)?;
    let mut expected = serde_json::to_vec(&record)?;
    expected.push(b'\n');
    exact_fields(&record, &["schema_version", "binding", "first", "second", "cash_F", "witness_sha256"])?;
    ensure!(expected == raw && record["schema_version"] == "btc5m-checkpoint-1d6a-handoff.v1",
        "CHECKPOINT_HANDOFF_BINDING");
    for key in ["first", "second"] {
        exact_fields(&record[key], &["receipt_sha256", "finalized", "legs_sha256"])?;
    }
    Ok(record)
}

pub(in crate::service::predict_fun::account) fn check_pair(
    config: &Path, companion: &Value, anchor: Block,
) -> Result<(Value, Block)> {
    let first = &companion["first"];
    let second = &companion["second"];
    let binding = &companion["binding"];
    let invalid = || anyhow!("CHECKPOINT_HANDOFF_BINDING");
    let first_sha = first["receipt_sha256"].as_str().ok_or_else(invalid)?;
    let second_sha = second["receipt_sha256"].as_str().ok_or_else(invalid)?;
    let (first_receipt, first_block, first_finished) = read_receipt(config, first_sha, binding,
        &first["finalized"], anchor, None)?;
    let previous = json!({"receipt_sha256": first_sha, "finalized":first["finalized"]});
    let (second_receipt, finalized, _) = read_receipt(config, second_sha, binding, &second["finalized"],
        anchor, Some((&previous, first_block, first_finished)))?;
    ensure!(first_receipt["proof"]["legs_sha256"] == first["legs_sha256"]
        && second_receipt["proof"]["legs_sha256"] == second["legs_sha256"]
        && second_receipt["proof"]["cash_F"] == companion["cash_F"]
        && second_receipt["proof"]["witness_sha256"] == companion["witness_sha256"],
        "CHECKPOINT_HANDOFF_BINDING");
    Ok((second_receipt, finalized))
}

/// In-process capability; no deserialization or public constructor.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct StartupHandoff {
    binding: super::super::CheckpointBinding,
    manifest: Value,
    published_config: Vec<u8>,
    anchor: Block,
    finalized: Block,
    receipt: Value,
}

tokio::task_local! {
    pub(in crate::service::predict_fun::account) static STARTUP_HANDOFF: std::sync::Arc<StartupHandoff>;
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static FIXTURE_STATE: Box<dyn Fn(&str, &Value) -> Result<Value> + Send + Sync>;
}

impl StartupHandoff {
    pub(in crate::service::predict_fun::account) fn new(
        binding: super::super::CheckpointBinding, manifest: &[u8], published_config: Vec<u8>,
        anchor: Block, finalized: Block, receipt: Value,
    ) -> Result<Self> {
        Ok(Self { binding, manifest: serde_json::from_slice(manifest)?, published_config, anchor, finalized, receipt })
    }

    pub(crate) fn raw_config(&self) -> &[u8] { &self.published_config }

    pub(crate) async fn startup_snapshot(
        self: &std::sync::Arc<Self>, venue: &dyn crate::service::venue::OrderVenue,
        run: &str, window: &str, authorization: &str,
    ) -> Result<super::super::AccountSnapshot> {
        ensure!(self.binding.run_id == run && self.binding.risk_window_id == window
            && self.binding.authorization_ref == authorization, "CHECKPOINT_SEED_BINDING");
        let snapshot = STARTUP_HANDOFF.scope(self.clone(), venue.account_snapshot()).await?;
        self.check_snapshot(&snapshot)?;
        Ok(snapshot)
    }

    pub(in crate::service::predict_fun::account) async fn observe(
        &self, trader: &super::super::PredictFunTrader,
    ) -> Result<super::super::AccountSnapshot> {
        use super::{SignedExpiries, Transport};
        use super::super::{AccountMode, U256};
        use std::sync::Arc;
        let identity = trader.identity();
        let approved = &self.binding.account_identity;
        let orders = &self.binding.declared_orders;
        ensure!(approved.venue == "PREDICT_FUN" && approved.account_mode == "predict-account"
            && identity.chain_id == 56 && identity.chain_id == approved.chain_id
            && identity.mode == AccountMode::PredictAccount
            && identity.trading_address.eq_ignore_ascii_case(&approved.trading_address)
            && identity.signer_address.eq_ignore_ascii_case(&approved.signer_address), "CHECKPOINT_ACCOUNT_BINDING");
        {
            let context = trader.run_context.read();
            ensure!(context.as_ref().is_some_and(|context| &context.reconciled_orders == orders
                && context.budget_atoms == U256::from_str_radix(&self.binding.budget_atoms, 10).ok()),
                "CHECKPOINT_SEED_BINDING");
        }
        let source = self.manifest["coverage"]["evidence_sha256"].as_str()
            .filter(|sha| sha.len() == 64 && lower_hex(sha))
            .ok_or_else(|| anyhow!("CHECKPOINT_DECLARED_RECEIPT_BINDING"))?;
        let mut declared = DeclaredReceipts::parse(self.manifest["declared_receipts"].clone(), orders, source, self.anchor)?;
        let plan = StatePlan::parse(trader, self.manifest["state_keys"].clone(), orders)?;
        let expiries = SignedExpiries::parse(self.manifest["signed_expiries"].clone(), orders, trader)?;
        let proof = &self.receipt["proof"];
        let (calls, gas) = decode_state(&plan, &proof["state"])?;
        let tail = decode_tail_receipts(proof["declared_receipts"].clone(), orders, self.anchor, self.finalized)?;
        for (tx, row) in tail.0 {
            ensure!(declared.0.insert(tx, row).is_none(), "CHECKPOINT_DECLARED_TX_DUPLICATE");
        }
        let finalized = self.finalized;
        let chain = async move {
            let result: Result<_> = async {
                let transport = Transport::new(tokio::time::Instant::now() + std::time::Duration::from_secs(20))?;
                let view = plan.freeze(&transport, finalized, declared, expiries).await?;
                ensure!(view.calls == calls && view.gas.1 == gas, "CHECKPOINT_F2_STATE_CHANGED");
                Ok(Arc::new(view))
            }.await;
            result.map_err(|error| super::super::read_error(&error.to_string()))
        };
        let view = chain.await?;
        let pending = futures_util::FutureExt::shared(futures_util::FutureExt::boxed(futures_util::future::ready(Ok(view))));
        let native: futures_util::future::BoxFuture<'_, Result<_>> = Box::pin(trader.read_runtime_account_observation(None));
        Ok(super::FROZEN_READ.scope(pending, native).await?.snapshot)
    }

    fn check_snapshot(&self, snapshot: &super::super::AccountSnapshot) -> Result<()> {
        let account = &self.receipt["account"];
        let zero = snapshot.settled_zero.iter().map(|item| json!({
            "token":item.token,"market_id":item.market_id,"oracle_status":item.oracle_status,
            "trading_status":item.trading_status,"outcome_status":item.outcome_status,
            "payout_millionths":item.payout_millionths,
        })).collect::<Vec<_>>();
        let wins = snapshot.claimed_win.iter().map(|item| json!({
            "token":item.token,"market_id":item.market_id,"oracle_status":item.oracle_status,
            "trading_status":item.trading_status,"outcome_status":item.outcome_status,
            "payout_millionths":item.payout_millionths,"inventory_atoms":item.inventory_atoms.to_string(),
            "claim_atoms":item.claim_atoms.to_string(),
        })).collect::<Vec<_>>();
        ensure!(snapshot.complete && snapshot.positions_explained && snapshot.positions.is_empty()
            && snapshot.open_orders.is_empty() && account["collateral_atoms"] == json!(snapshot.collateral_atoms.map(|a| a.to_string()))
            && account["gas_atoms"] == json!(snapshot.gas_atoms.map(|a| a.to_string()))
            && account["settled_zero"] == json!(zero) && account["claimed_win"] == json!(wins),
            "CHECKPOINT_F2_ACCOUNT_CHANGED");
        Ok(())
    }
}

/// Decode only the keys and ABI results allowed by the protected state plan.
/// Callers must still compare these values to a fresh read pinned to F2.
#[allow(dead_code)] // Controller remains closed until the entire handoff is wired.
pub(in crate::service::predict_fun::account) fn decode_state(
    plan: &StatePlan, rows: &Value,
) -> Result<(HashMap<CallKey, Value>, Value)> {
    let invalid = || anyhow!("CHECKPOINT_HANDOFF_STATE");
    let rows = rows.as_array().ok_or_else(invalid)?;
    ensure!(rows.len() == plan.calls.len() + 1, "CHECKPOINT_HANDOFF_STATE");
    let mut previous = None;
    let mut calls = HashMap::with_capacity(plan.calls.len());
    let mut gas = None;
    for row in rows {
        exact_fields(row, &["method", "address", "data", "result"])?;
        let method = row["method"].as_str().ok_or_else(invalid)?;
        let address_text = row["address"].as_str().ok_or_else(invalid)?;
        let address = Address::from(fixed::<20>(&row["address"])?);
        let calldata = row["data"].as_str();
        let key = (method, address_text, calldata);
        ensure!(previous.is_none_or(|prior| prior < key), "CHECKPOINT_HANDOFF_STATE_ORDER");
        previous = Some(key);
        let result = &row["result"];
        match method {
            "eth_call" => {
                let call = (address, data(&row["data"], None)?);
                let decode = plan.calls.get(&call).ok_or_else(invalid)?;
                decode(result)?;
                ensure!(calls.insert(call, result.clone()).is_none(), "CHECKPOINT_HANDOFF_STATE");
            }
            "eth_getBalance" if address == plan.signer && row["data"].is_null() => {
                quantity(result)?;
                ensure!(gas.replace(result.clone()).is_none(), "CHECKPOINT_HANDOFF_STATE");
            }
            _ => return Err(invalid()),
        }
    }
    ensure!(calls.len() == plan.calls.len(), "CHECKPOINT_HANDOFF_STATE");
    Ok((calls, gas.ok_or_else(invalid)?))
}

/// Only for slices from a slot-2 receipt authenticated by the handoff.
/// Prefix slices must still be loaded from the independently approved manifest.
#[allow(dead_code)] // Controller remains closed until the entire handoff is wired.
pub(in crate::service::predict_fun::account) fn decode_tail_receipts(
    rows: Value, declared: &[String], anchor: Block, finalized: Block,
) -> Result<DeclaredReceipts> {
    DeclaredReceipts::parse_bound(rows, declared, finalized, |row| {
        Ok(row.block_number > anchor.number
            && row.source_evidence_sha256 == digest(&serde_json::to_vec(&row.receipt)?))
    })
}
