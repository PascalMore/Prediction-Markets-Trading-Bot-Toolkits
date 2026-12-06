//! Current cold qualification at the original account-read boundary.
use super::*;
#[cfg(test)]
#[path = "current_takeover/tests.rs"]
mod tests;
use super::super::manual_restart_1d6a::{current_takeover::ValidatedCurrentTakeover, Refusal};
use serde_json::{json, Value};
use std::{cell::RefCell, future::Future};
use chrono::Utc;
use super::super::startup_history::ExplainedPositions;

fn context_request(trader: &PredictFunTrader) -> Option<ValidatedCurrentTakeover> {
    trader.run_context.read().as_ref().and_then(|context| context.restart_approval.as_ref()
        .and_then(|approval| approval.current_takeover())
        .or_else(|| context.restart_observation.as_ref().and_then(|observation| observation.current_takeover()))).cloned()
}

pub(in crate::service::predict_fun::account) fn cold_required(trader: &PredictFunTrader) -> anyhow::Result<bool> {
    let Some(request) = context_request(trader) else { return Ok(false); };
    trader.startup_proof_required(request.run(), request.window())
}

tokio::task_local! { static RECEIPT: RefCell<Option<Value>>; }

pub(super) async fn qualify(
    chain: &ChainRead<'_>, history: &HashMap<String, U256>, explanation: &mut ExplainedPositions,
    positions: &[(String, U256)], orders: &[String], collateral: U256, gas: U256,
) -> anyhow::Result<()> {
    if !cold_required(chain.trader)? { return Ok(()); }
    let request = context_request(chain.trader).ok_or(Refusal::ApprovalRequired)?;
    request.check_identity(&chain.trader.identity(), Utc::now())?;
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
                budget:context.budget_atoms.ok_or(Refusal::ApprovalDrift)?, collateral, now:Utc::now() })?;
    }
    let facts = request.facts(json!({"collateral_atoms":collateral.to_string(),"gas_atoms":gas.to_string(),
        "positions":[],"positions_explained":true,"settled_zero":zeros,"retired_history_claims":retired,"open_orders":[]}))?;
    explanation.explained = true;
    let _ = RECEIPT.try_with(|slot| *slot.borrow_mut() = Some(facts));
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
        let preparation = receipt.and_then(|facts| {
            let bytes = startup_settlement::canonical_lf(&facts).ok()?;
            fields["current_takeover_facts_sha256"] = json!(super::super::manual_restart_1d6a::sha256_hex(&bytes));
            fields["current_takeover_facts"] = facts;
            Some(fields)
        });
        (result, preparation)
    }).await
}
