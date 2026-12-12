//! Current cold qualification at the original account-read boundary.
use super::*;
#[cfg(test)]
#[path = "current_takeover/tests.rs"]
pub(in crate::service::predict_fun::account) mod tests;
use super::super::manual_restart_1d6a::{current_takeover::ValidatedCurrentTakeover, Refusal};
use serde_json::{json, Value};
use std::{cell::RefCell, future::Future};
use chrono::Utc;
use super::super::startup_history::ExplainedPositions;

pub(in crate::service::predict_fun::account) fn context_request(trader: &PredictFunTrader) -> Option<ValidatedCurrentTakeover> {
    trader.run_context.read().as_ref().and_then(|context| context.restart_approval.as_ref()
        .and_then(|approval| approval.current_takeover())
        .or_else(|| context.restart_observation.as_ref().and_then(|observation| observation.current_takeover()))).cloned()
}

pub(in crate::service::predict_fun::account) fn cold_required(trader: &PredictFunTrader) -> anyhow::Result<bool> {
    let Some(request) = context_request(trader) else { return Ok(false); };
    trader.startup_proof_required(request.run(), request.window())
}

tokio::task_local! { static RECEIPT: RefCell<Option<Value>>; }

/// Borrow only the trader and scope value, never a lock across an await.
/// Each successful layer disarms itself; an outer late failure still cleans up.
pub(in crate::service::predict_fun::account) struct RecoveryGuard<'a> {
    trader: &'a PredictFunTrader,
    scope: Option<super::super::startup_history::HistoryScope>,
}
impl<'a> RecoveryGuard<'a> {
    pub(in crate::service::predict_fun::account) fn new(trader: &'a PredictFunTrader, enabled: bool) -> Self {
        Self { trader, scope: enabled.then(|| trader.recovery_history_scope()).flatten() }
    }
    pub(in crate::service::predict_fun::account) fn for_context(trader: &'a PredictFunTrader) -> Self {
        Self::new(trader, context_request(trader).is_some_and(|request| request.recovery().is_some()))
    }
    pub(in crate::service::predict_fun::account) fn disarm(&mut self) { self.scope = None; }
}
impl Drop for RecoveryGuard<'_> {
    fn drop(&mut self) {
        if self.scope.as_ref().is_some_and(|scope| self.trader.discard_recovery_history(scope)) {
            let _ = RECEIPT.try_with(|slot| *slot.borrow_mut() = None);
        }
    }
}

use super::super::manual_restart_1d6a::current_takeover::{RecoveryConstraints, recovery_facts, recovery_sha};
use super::super::startup_history::RecoveryOrder;

type RecoverySlot<'a> = (&'a RecoveryConstraints, &'a [RecoveryOrder], &'a str, &'a str);

/// Open only the bounded relative source and compare descriptor/path identity.
/// No cache, environment path fallback, subprocess, or network read is used.
fn read_recovery_source(base: &std::path::Path, relative: &str, expected: &str, limit: usize) -> anyhow::Result<Vec<u8>> {
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    unsafe extern "C" { fn geteuid() -> u32; }
    if relative.is_empty() || relative.len() > 240 || relative.contains(['\\', '\0'])
        || relative.split('/').any(|part| part.is_empty() || part == "." || part == "..") {
        return Err(Refusal::ApprovalDrift.into());
    }
    let path = base.join(relative);
    let verify_path = || -> anyhow::Result<std::fs::Metadata> {
        let mut current = base.to_path_buf();
        if std::fs::symlink_metadata(&current)?.file_type().is_symlink() { return Err(Refusal::ApprovalDrift.into()); }
        for component in relative.split('/') {
            current.push(component);
            if std::fs::symlink_metadata(&current)?.file_type().is_symlink() { return Err(Refusal::ApprovalDrift.into()); }
        }
        Ok(std::fs::symlink_metadata(&path)?)
    };
    let before = verify_path()?;
    if !before.is_file() || before.nlink() != 1 || before.len() > limit as u64 {
        return Err(Refusal::ApprovalDrift.into());
    }
    // Linux O_NOFOLLOW | O_NONBLOCK, also refusing a raced special file without blocking.
    let mut file = std::fs::OpenOptions::new().read(true).custom_flags(0x20000 | 0x800).open(&path)?;
    let opened = file.metadata()?;
    let identity = |metadata: &std::fs::Metadata| (metadata.dev(), metadata.ino(), metadata.uid(), metadata.nlink(),
        metadata.len(), metadata.mtime(), metadata.mtime_nsec(), metadata.ctime(), metadata.ctime_nsec());
    // SAFETY: geteuid has no arguments or side effects; it reads the process owner.
    let owner = unsafe { geteuid() };
    if !opened.is_file() || opened.uid() != owner || opened.nlink() != 1 || opened.len() > limit as u64
        || identity(&before) != identity(&opened) { return Err(Refusal::ApprovalDrift.into()); }
    let mut bytes = Vec::new();
    (&mut file).take(limit as u64 + 1).read_to_end(&mut bytes)?;
    let after = file.metadata()?;
    let named_after = verify_path()?;
    if bytes.len() > limit || bytes.len() as u64 != opened.len() || identity(&opened) != identity(&after)
        || identity(&after) != identity(&named_after)
        || super::super::manual_restart_1d6a::sha256_hex(&bytes) != expected {
        return Err(Refusal::ApprovalDrift.into());
    }
    Ok(bytes)
}

/// Reopen the I and S3 union once in this slot, preserving original bytes.
/// This only establishes file identity, not predecessor semantics or eligibility.
fn reopen_recovery_sources(request: &ValidatedCurrentTakeover, reports: &std::path::Path)
    -> anyhow::Result<std::collections::BTreeMap<String, Vec<u8>>> {
    let recovery = request.recovery().ok_or(Refusal::ApprovalDrift)?;
    let root = recovery.input["source_root"].as_str().ok_or(Refusal::ApprovalDrift)?;
    let mut specifications = std::collections::BTreeMap::<String, (String, usize)>::new();
    let mut roles = std::collections::BTreeMap::new();
    for row in recovery.input["sources"].as_array().ok_or(Refusal::ApprovalDrift)? {
        let role = row["role"].as_str().ok_or(Refusal::ApprovalDrift)?;
        let path = row["path"].as_str().ok_or(Refusal::ApprovalDrift)?.to_owned();
        let sha = row["sha256"].as_str().ok_or(Refusal::ApprovalDrift)?.to_owned();
        let limit = if ["live_context", "ended", "old_activation"].contains(&role) { 65536 } else { 1048576 };
        if let Some((previous_sha, previous_limit)) = specifications.get_mut(&path) {
            if *previous_sha != sha { return Err(Refusal::ApprovalDrift.into()); }
            *previous_limit = (*previous_limit).min(limit);
        } else { specifications.insert(path.clone(), (sha, limit)); }
        roles.insert(role.to_owned(), path);
    }
    for row in request.safety()["source_evidence_sha256"].as_array().ok_or(Refusal::ApprovalDrift)? {
        let relative = row["path"].as_str().ok_or(Refusal::ApprovalDrift)?;
        let path = format!("{root}/{relative}");
        let sha = row["sha256"].as_str().ok_or(Refusal::ApprovalDrift)?.to_owned();
        if let Some((previous, _)) = specifications.get(&path) {
            if previous != &sha { return Err(Refusal::ApprovalDrift.into()); }
        } else { specifications.insert(path, (sha, 1048576)); }
    }
    if specifications.len() > 16 { return Err(Refusal::ApprovalDrift.into()); }
    let mut read = std::collections::BTreeMap::new();
    let mut total = 0usize;
    for (path, (sha, limit)) in specifications {
        let bytes = read_recovery_source(reports, &path, &sha, limit)?;
        total = total.checked_add(bytes.len()).ok_or(Refusal::ApprovalDrift)?;
        if total > 4194304 { return Err(Refusal::ApprovalDrift.into()); }
        read.insert(path, bytes);
    }
    // Keep path-keyed union bytes for S3 validation as well as the role view.
    // The input path grammar forbids an empty root, so full source paths cannot
    // alias the fixed, slash-free role names.
    let mut result = read.clone();
    for (role, path) in roles {
        result.insert(role, read.get(&path).ok_or(Refusal::ApprovalDrift)?.clone());
    }
    Ok(result)
}

/// Reopen and validate the same source union for history and Current, never a cache.
pub(in crate::service::predict_fun::account) fn verified_recovery_request(
    trader: &super::super::PredictFunTrader,
) -> anyhow::Result<Option<ValidatedCurrentTakeover>> {
    let mut guard = RecoveryGuard::for_context(trader);
    if !cold_required(trader)? { return Ok(None); }
    let Some(request) = context_request(trader) else { return Ok(None); };
    if request.recovery().is_none() { return Ok(None); }
    request.check_identity(&trader.identity(), Utc::now())?;
    let reports = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(5)
        .ok_or(Refusal::ApprovalDrift)?.join("data/reports");
    let sources = reopen_recovery_sources(&request, &reports)?;
    request.check_recovery_sources(&sources)?;
    guard.disarm();
    Ok(Some(request))
}

pub(super) async fn qualify(
    chain: &ChainRead<'_>, history: &HashMap<String, U256>, recovery_orders: &[RecoveryOrder], explanation: &mut ExplainedPositions,
    positions: &[(String, U256)], orders: &[String], collateral: U256, gas: U256,
) -> anyhow::Result<()> {
    let mut guard = RecoveryGuard::for_context(chain.trader);
    if !cold_required(chain.trader)? { return Ok(()); }
    let request = context_request(chain.trader).ok_or(Refusal::ApprovalRequired)?;
    let verified = verified_recovery_request(chain.trader)?;
    let context = chain.trader.run_context.read().clone().ok_or(Refusal::ApprovalRequired)?;
    let input_sha = verified.as_ref().and_then(ValidatedCurrentTakeover::recovery)
        .map(|binding| recovery_sha(&binding.input)).transpose()?;
    let phase = if context.restart_observation.is_some() { "OBSERVATION" }
        else if RECEIPT.try_with(|_| ()).is_ok() { "FINAL" } else { "SEED" }; #[cfg(test)] rr27_witness_phase(chain.trader, phase, verified.is_some());
    let recovery = verified.as_ref().and_then(ValidatedCurrentTakeover::recovery)
        .zip(input_sha.as_deref()).map(|(binding, sha)| (&binding.constraints, recovery_orders, sha, phase));
    qualify_business(request, chain, history, explanation, positions, orders, collateral, gas, recovery).await?;
    guard.disarm();
    Ok(())
}

/// Shared business predicate after the original request-selection/cold gate.
async fn qualify_business(
    request: ValidatedCurrentTakeover, chain: &ChainRead<'_>, history: &HashMap<String, U256>,
    explanation: &mut ExplainedPositions, positions: &[(String, U256)], orders: &[String],
    collateral: U256, gas: U256, recovery: Option<RecoverySlot<'_>>,
) -> anyhow::Result<()> {
    let mut guard = RecoveryGuard::new(chain.trader, recovery.is_some() || request.recovery().is_some());
    request.check_identity(&chain.trader.identity(), super::super::manual_restart_1d6a::restart_utc_now())?;
    if !positions.is_empty() || !orders.is_empty() || gas.is_zero() || history.len() > request.declared_order_count() {
        return Err(Refusal::UnknownOccupancy.into());
    }
    let mut zeros = Vec::new();
    let mut retired = Vec::new();
    let mut tokens: Vec<_> = history.iter().collect();
    tokens.sort_by_key(|(token, _)| token.parse::<U256>().unwrap_or(U256::MAX));
    for (token, quantity) in tokens {
        if quantity.is_zero() { return Err(Refusal::UnknownOccupancy.into()); }
        let market = chain.trader.client.market_for_token(token)?;
        chain.token_identity(&market, token.parse().map_err(|_| Refusal::ApprovalDrift)?).await?;
        let condition = market.condition_id.ok_or(Refusal::UnknownOccupancy)?;
        let official = explanation.official.get(token).ok_or(Refusal::UnknownOccupancy)?;
        let inventory = chain.position_balance(&market, token).await?;
        let zero = official.settled_zero(token);
        let mut row = json!({"token":token,"market_id":official.market_id,"condition_id":format!("{condition:#x}"),
            "yes_token":market.outcomes.first().ok_or(Refusal::UnknownOccupancy)?.on_chain_id,
            "no_token":market.outcomes.get(1).ok_or(Refusal::UnknownOccupancy)?.on_chain_id,
            "inventory_atoms":quantity.to_string(),"chain_inventory_atoms":inventory.to_string(),
            "oracle_status":zero.oracle_status,"trading_status":zero.trading_status,"outcome_status":zero.outcome_status,
            "payout_millionths":0});
        if official.payout == 0.0 {
            if !inventory.is_zero() && inventory != *quantity { return Err(Refusal::UnknownOccupancy.into()); }
            zeros.push(row);
        } else {
            if !inventory.is_zero() { return Err(Refusal::UnknownOccupancy.into()); }
            let claim = official.claimed_win(token, *quantity).ok_or(Refusal::UnknownOccupancy)?;
            row["payout_millionths"] = json!(claim.payout_millionths);
            row["claim_atoms"] = json!(claim.claim_atoms.to_string());
            retired.push(row);
        }
    }
    if context_request(chain.trader).as_ref() != Some(&request) || !cold_required(chain.trader)? {
        return Err(Refusal::ApprovalDrift.into());
    }
    let context = chain.trader.run_context.read();
    let context = context.as_ref().ok_or(Refusal::ApprovalRequired)?;
    request.check_declaration(&context.reconciled_orders)?;
    if let Some(observation) = &context.restart_observation {
        observation.check(&chain.trader.identity(), context)?;
    } else {
        context.restart_approval.as_ref().ok_or(Refusal::ApprovalRequired)?.bind(
            &super::super::manual_restart_1d6a::Opening { identity:&chain.trader.identity(),
                budget:context.budget_atoms.ok_or(Refusal::ApprovalDrift)?, collateral,
                now:super::super::manual_restart_1d6a::restart_utc_now() })?;
    }
    let facts = request.facts(json!({"collateral_atoms":collateral.to_string(),"gas_atoms":gas.to_string(),
        "positions":[],"positions_explained":true,"settled_zero":zeros,"retired_history_claims":retired,"open_orders":[]}))?;
    let recovery = if let Some((constraints, records, input_sha, phase)) = recovery {
        constraints.check_declaration(&context.reconciled_orders)?;
        for record in records {
            if record.snapshot.identity.account != chain.trader.identity() { return Err(Refusal::ApprovalDrift.into()); }
        }
        if let Some(binding) = request.recovery() {
            if &binding.constraints != constraints || recovery_sha(&binding.input)? != input_sha {
                return Err(Refusal::ApprovalDrift.into());
            }
        }
        let (business, _, result) = recovery_facts(constraints, records, input_sha, &facts, phase)?;
        if request.recovery().is_some() { request.check_recovery_facts(&business)?; }
        Some(result)
    } else {
        if request.recovery().is_some() { return Err(Refusal::ApprovalDrift.into()); }
        None
    };
    explanation.explained = true; #[cfg(test)] rr27_witness_success(chain.trader, &facts, recovery.is_some());
    let _ = RECEIPT.try_with(|slot| *slot.borrow_mut() = Some(json!({"facts":facts,"recovery":recovery})));
    guard.disarm();
    Ok(())
}

pub(in crate::service::predict_fun::account) async fn capture<T>(
    current: bool, read: impl Future<Output = T>, mut fields: Value,
) -> (T, Option<Value>) {
    if !current {
        let (result, receipt) = startup_settlement::capture_startup_settlement_receipt(read).await;
        return (result, receipt.map(|receipt| receipt.preparation(fields)));
    }
    RECEIPT.scope(RefCell::new(None), async {
        let result = read.await;
        let receipt = RECEIPT.with(|slot| slot.borrow_mut().take());
        let preparation = receipt.and_then(|receipt| {
            let facts = &receipt["facts"];
            let bytes = startup_settlement::canonical_lf(facts).ok()?;
            fields["current_takeover_facts_sha256"] = json!(super::super::manual_restart_1d6a::sha256_hex(&bytes));
            fields["current_takeover_facts"] = facts.clone();
            if !receipt["recovery"].is_null() {
                fields["schema_version"] = json!("btc5m-unknown-recovery-preparation/1");
                fields["recovery_result_sha256"] = json!(recovery_sha(&receipt["recovery"]).ok()?);
                fields["recovery_result"] = receipt["recovery"].clone();
            }
            Some(fields)
        });
        (result, preparation)
    }).await
}

// Test-only passive witness: never opens RECEIPT or participates in qualification.
#[cfg(test)]
tokio::task_local! { static RR27_WITNESS: RefCell<Value>; }
#[cfg(test)]
impl PredictFunTrader {
    pub(crate) async fn rr27_seed_witness<T>(&self, read: impl Future<Output = T>) -> (T, Value) {
        RR27_WITNESS.scope(RefCell::new(json!({
            "instance":self as *const Self as usize,"qualify_calls":0,"success_calls":0,
            "context_before":self.rr27_seed_consumer_context(),"same_instance":true
        })), async {
            let result = read.await;
            let mut witness = RR27_WITNESS.with(|slot| slot.borrow().clone());
            witness.as_object_mut().unwrap().remove("instance");
            (result, witness)
        }).await
    }
}

#[cfg(test)]
fn rr27_witness_phase(trader: &PredictFunTrader, phase: &str, recovery: bool) {
    let _ = RR27_WITNESS.try_with(|slot| {
        let mut value = slot.borrow_mut();
        let same = value["instance"].as_u64() == Some(trader as *const _ as u64);
        value["same_instance"] = json!(same && value["same_instance"] == true);
        value["qualify_calls"] = json!(value["qualify_calls"].as_u64().unwrap_or(0) + 1);
        value["phase"] = json!(phase);
        value["recovery"] = json!(recovery);
        value["receipt_scope"] = json!(RECEIPT.try_with(|_| ()).is_ok());
    });
}

#[cfg(test)]
fn rr27_witness_success(trader: &PredictFunTrader, facts: &Value, recovery: bool) {
    let _ = RR27_WITNESS.try_with(|slot| {
        let mut value = slot.borrow_mut();
        value["success_calls"] = json!(value["success_calls"].as_u64().unwrap_or(0) + 1);
        value["success_same_instance"] = json!(value["instance"].as_u64() == Some(trader as *const _ as u64));
        value["context_success"] = trader.rr27_seed_consumer_context();
        value["success_recovery"] = json!(recovery);
        if let Ok(bytes) = startup_settlement::canonical_lf(facts) {
            value["seed_preparation"] = json!({"current_takeover_facts":facts,
                "current_takeover_facts_sha256":super::super::manual_restart_1d6a::sha256_hex(&bytes)});
        }
    });
}
