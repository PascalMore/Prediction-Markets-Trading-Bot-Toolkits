//! Historical order contributions and the startup-only cleared explanation.
use super::*;
use crate::models::Side;
use crate::service::predict_fun::{decimal_to_wei_exact, ApiMatch, ApiOrderData};
use crate::service::venue::{AttemptRecord, ExecutionSnapshot, OrderIdentity, Submission};
use super::manual_restart_1d6a::current_takeover::{RecoveryConstraints, check_recovery_bound, check_recovery_execution};
use super::manual_restart_1d6a::current_takeover::{IncidentHistory, recovery_sha};
use super::runtime_claims::current_takeover::{context_request, verified_sources};
use std::collections::BTreeMap;

/// Slot-local verified records, never a serializable permit or cross-slot cache.
pub(in crate::service::predict_fun::account) struct RecoveryOrder {
    pub(in crate::service::predict_fun::account) old: serde_json::Value,
    pub(in crate::service::predict_fun::account) bound: serde_json::Value,
    pub(in crate::service::predict_fun::account) snapshot: ExecutionSnapshot,
    pub(in crate::service::predict_fun::account) economic_legs: serde_json::Value,
}

/// Instance-local only. Nothing here is serialized or transferred to another trader.
#[derive(Default)]
pub(in crate::service::predict_fun) struct StartupHistory {
    scope: Option<HistoryScope>,
    incident_input: Option<String>,
    pending: Option<ClearedHistory>,
    committed: Option<ClearedHistory>,
    conflict: bool,
}
#[derive(Clone, PartialEq, Eq)]
pub(in crate::service::predict_fun::account) struct HistoryScope {
    run: String,
    window: String,
    account: AccountIdentity,
    deployment: (u64, &'static str, [Address; 4]),
}
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MarketBinding {
    id: u64,
    pair: Vec<String>,
    condition: Option<B256>,
    neg: bool,
    yield_bearing: bool,
    exchange: Address,
    assets: (Address, Address, Option<Address>),
}
impl MarketBinding {
    // Original official market responses can omit the condition already proved
    // by matches/receipts. An absent optional value is not a revised identity.
    fn matches_known(&self, proved: &Self) -> bool {
        self.id == proved.id
            && self.pair == proved.pair
            && self
                .condition
                .is_none_or(|condition| Some(condition) == proved.condition)
            && self.neg == proved.neg
            && self.yield_bearing == proved.yield_bearing
            && self.exchange == proved.exchange
            && self.assets == proved.assets
    }
    fn new(trader: &PredictFunTrader, market: &ApiMarket) -> Self {
        Self {
            id: market.id,
            pair: market
                .outcomes
                .iter()
                .map(|o| o.on_chain_id.clone())
                .collect(),
            condition: market.condition_id,
            neg: market.is_neg_risk,
            yield_bearing: market.is_yield_bearing,
            exchange: trader
                .client
                .deployment
                .exchange(market.is_neg_risk, market.is_yield_bearing),
            assets: assets(
                trader.identity().chain_id,
                market.is_neg_risk,
                market.is_yield_bearing,
            ),
        }
    }
}
/// Account-owned leg only; exact numbers and absent fees stay distinct.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct EconomicLeg {
    counterparties: Vec<String>,
    market: MarketBinding,
    hash: String,
    signer: String,
    token: String,
    quote: String,
    amount: U256,
    price: U256,
    fee: Option<(String, U256)>,
    transaction: Option<String>,
    executed: String,
    maker: bool,
}
#[derive(Default)]
pub(super) struct HistoryRead {
    pub(super) live: BTreeMap<String, Vec<super::super::fills::OwnLeg>>,
    pub(super) incident: Option<IncidentHistory>,
    pub(super) markets: std::collections::BTreeMap<u64, (ApiMarket, crate::service::venue::TradableMarket,
        super::runtime_claims::NativeSettlementMarket)>,
    pub(super) totals: HashMap<String, U256>,
    legs: HashMap<String, Vec<EconomicLeg>>,
    pub(in crate::service::predict_fun::account) recovery_orders: Vec<RecoveryOrder>,
}
impl HistoryRead {
    /// Indexed by declaration and sorted leg, not the incidental page order.
    pub(super) fn incident_fees(&self) -> anyhow::Result<Value> {
        let proof = self.incident.as_ref().ok_or_else(history_conflict)?;
        let mut fees = Vec::new();
        for (index, hash) in proof.batch["D"].as_array().ok_or_else(history_conflict)?.iter().enumerate() {
            let legs = self.legs.get(hash.as_str().ok_or_else(history_conflict)?).ok_or_else(history_conflict)?;
            for (part, leg) in legs.iter().enumerate() {
                let (kind, amount) = leg.fee.as_ref().ok_or_else(history_conflict)?;
                fees.push(json!([index, part, kind, amount.to_string()]));
            }
        }
        Ok(Value::Array(fees))
    }

    pub(super) fn matches_market(&self, trader: &PredictFunTrader, market: &ApiMarket) -> bool {
        let binding = MarketBinding::new(trader, market);
        self.legs.values().flatten().all(|leg| leg.market.id != market.id || leg.market == binding)
    }

    /// Preserve empty rows, multiplicity, payer and maker/taker role, not page order.
    pub(super) fn visible_sha(&self) -> anyhow::Result<String> {
        use serde_json::json;
        let proof = self.incident.as_ref().ok_or_else(history_conflict)?;
        if !self.recovery_orders.is_empty() { return Err(history_conflict()); }
        let mut visible = Vec::new();
        for hash in proof.batch["D"].as_array().ok_or_else(history_conflict)? {
            let rows = self.legs.get(hash.as_str().ok_or_else(history_conflict)?).ok_or_else(history_conflict)?;
            let values: Vec<_> = rows.iter().map(|leg|json!([
                leg.market.id,leg.market.condition,leg.market.pair,leg.market.neg,leg.market.yield_bearing,
                leg.market.exchange,leg.market.assets,leg.signer,leg.token,leg.quote,leg.amount.to_string(),
                leg.price.to_string(),leg.fee.as_ref().map(|(kind,amount)|(kind,amount.to_string())),
                leg.transaction,leg.executed,leg.maker,leg.counterparties
            ])).collect();
            visible.push(json!([hash,values]));
        }
        Ok(recovery_sha(&json!(visible))?)
    }
}

#[derive(Clone)]
struct ClearedToken {
    amount: U256,
    binding: MarketBinding,
    official: OfficialSettlement,
}
#[derive(Clone)]
struct ClearedHistory {
    incident: Option<(IncidentHistory, HashMap<String, Vec<EconomicLeg>>)>,
    snapshot: AccountSnapshot,
    tokens: HashMap<String, ClearedToken>,
    orders: HashMap<String, (ProvenHistoryOrder, Vec<EconomicLeg>)>,
}
fn incident_error(reason: &'static str) -> VenueError {
    VenueError::new(VenueErrorCode::ReconciliationRequired, "MATCHES", reason)
}

/// Necessary LEGACY checks only. A valid quote is not a settlement receipt.
fn check_incident_fee(leg: &super::super::ApiLeg, maker: bool) -> anyhow::Result<()> {
    let invalid = || incident_error("R28_LEG_FEE");
    let fee = leg.fee.as_ref().ok_or_else(invalid)?;
    let atoms = |raw: &str| {
        if raw.is_empty() || !raw.bytes().all(|c| c.is_ascii_digit()) { return Err(invalid()); }
        decimal_to_wei_exact(raw).map_err(|_| invalid())
    };
    let paid = atoms(&fee.amount)?;
    let quantity = atoms(&leg.amount)?;
    let price = atoms(&leg.price)?;
    let unit = U256::from(crate::service::predict_fun::WEI);
    if quantity.is_zero() || price.is_zero() || price > unit
        || !matches!(leg.quote_type.as_str(), "Bid" | "Ask")
        || !matches!(fee.fee_type.as_str(), "SHARES" | "COLLATERAL") {
        return Err(invalid().into());
    }
    let valid = if maker {
        paid.is_zero()
    } else if leg.quote_type == "Bid" {
        fee.fee_type == "SHARES" && paid <= quantity
    } else {
        use alloy_primitives::U512;
        fee.fee_type == "COLLATERAL"
            && U512::from(paid) <= U512::from(quantity) * U512::from(price) / U512::from(unit)
    };
    if !valid { return Err(invalid().into()); }
    Ok(())
}

/// Project Q1 once. Visible matches are evidence, never an additional balance.
fn incident_totals(proof: &IncidentHistory, legs: &HashMap<String,Vec<EconomicLeg>>)
    -> anyhow::Result<HashMap<String,U256>> {
    let batch = &proof.batch;
    let mut totals = HashMap::new();
    let mut markets = HashMap::new();
    for group in ["settled_zero","retired_history_claims"] {
        for row in batch["contributions"][group].as_array().ok_or_else(history_conflict)? {
            let token = row["token"].as_str().ok_or_else(history_conflict)?;
            let quantity = decimal_to_wei_exact(row["inventory_atoms"].as_str().ok_or_else(history_conflict)?)?;
            if totals.insert(token.to_owned(),quantity).is_some() { return Err(history_conflict()); }
            markets.insert(token,row);
        }
    }
    let time = |value: &serde_json::Value| -> anyhow::Result<_> {
        Ok(chrono::DateTime::parse_from_rfc3339(value.as_str().ok_or_else(history_conflict)?)?)
    };
    let first_start = time(&batch["reads"][0]["started_at"])?;
    let first_end = time(&batch["reads"][0]["finished_at"])?;
    let second_start = time(&batch["reads"][1]["started_at"])?;
    let second_end = time(&batch["cut"]["read_finished_at"])?;
    let accepted = time(&batch["cut"]["event_time"])?;
    let mut visible = HashMap::new();
    if legs.len()!=51 { return Err(history_conflict()); }
    for hash in batch["D"].as_array().ok_or_else(history_conflict)? {
        let rows = legs.get(hash.as_str().ok_or_else(history_conflict)?).ok_or_else(history_conflict)?;
        if &batch["A"]["signed_hash"] == hash && !rows.is_empty() { return Err(history_conflict()); }
        for leg in rows {
            let row = markets.get(leg.token.as_str()).ok_or_else(history_conflict)?;
            let tx = leg.transaction.as_deref().ok_or_else(history_conflict)?;
            validate_order_hash(tx)?;
            if rows[0].token != leg.token || rows[0].market != leg.market || rows[0].quote != leg.quote
                || row["market_id"]!=leg.market.id || leg.market.pair.len()!=2
                || row["yes_token"]!=leg.market.pair[0] || row["no_token"]!=leg.market.pair[1]
                || leg.market.condition.is_none_or(|id| row["condition_id"]!=format!("{id:#x}"))
            {
                return Err(history_conflict());
            }
            // Neither read is a per-leg disclosure watermark. In particular, the
            // later accounting event cannot extend the scope of either read.
            let executed = chrono::DateTime::parse_from_rfc3339(&leg.executed)?;
            if executed >= first_start {
                let reason = if executed >= accepted { "R28_AT_OR_AFTER_ACCEPTED" }
                    else if executed >= second_end { "R28_AFTER_DUAL_READ" }
                    else if executed >= second_start { "R28_SECOND_READ_OVERLAP" }
                    else if executed > first_end { "R28_BETWEEN_READS" }
                    else { "R28_FIRST_READ_OVERLAP" };
                return Err(incident_error(reason).into());
            }
            let (_, fee) = leg.fee.as_ref().ok_or_else(history_conflict)?;
            let (side, inventory) = if leg.quote == "Bid" {
                (Side::Buy, leg.amount.checked_sub(*fee).ok_or_else(history_conflict)?)
            } else {
                (Side::Sell, leg.amount)
            };
            add_history_total(&mut visible, &leg.token, side, inventory)?;
        }
    }
    // Compare only represented tokens. Missing visibility is not evidence of zero;
    // equality here cannot discharge the separate receipt/coverage gate.
    for (token, (bought, sold)) in visible {
        if bought.checked_sub(sold).as_ref() != totals.get(&token) {
            return Err(incident_error("R28_VISIBLE_NET_DRIFT").into());
        }
    }
    Ok(totals)
}

fn history_conflict() -> anyhow::Error {
    VenueError::new(
        VenueErrorCode::ReconciliationRequired,
        "startup_history",
        "STARTUP_HISTORY_CONFLICT",
    )
    .into()
}
impl PredictFunTrader {
    fn incident_input(&self) -> anyhow::Result<Option<String>> {
        let Some(request) = context_request(self).filter(|r| r.safety()["schema_version"] == "btc5m-restart-safety-facts/4") else {
            return Ok(None);
        };
        let binding = request.recovery().ok_or_else(history_conflict)?;
        Ok(Some(recovery_sha(&binding.input)?))
    }

    pub(super) fn incident_required(&self) -> anyhow::Result<bool> {
        let input = self.incident_input()?;
        let state = self.startup_history.read();
        if state.incident_input != input { return Err(history_conflict()); }
        Ok(input.is_some())
    }

    pub(super) fn check_incident_binding(&self, history: &HistoryRead, pending: bool) -> anyhow::Result<()> {
        self.check_history_scope()?;
        let request = context_request(self).ok_or_else(history_conflict)?;
        let proof = history.incident.as_ref().ok_or_else(history_conflict)?;
        let scope = self.history_scope(request.run(),request.window());
        let state = self.startup_history.read();
        let saved = if pending { &state.pending } else { &state.committed };
        if state.scope.as_ref()!=Some(&scope) || state.conflict || state.incident_input.as_ref()!=Some(&proof.input_sha)
            || request.incident_final().is_none() || proof.first_coverage.is_none() || proof.first_changes.is_none()
            || saved.as_ref().and_then(|s|s.incident.as_ref()).is_none_or(|(p,legs)|p!=proof || legs!=&history.legs) {
            return Err(history_conflict());
        }
        Ok(())
    }

    pub(super) fn startup_proof_required(&self, run: &str, window: &str) -> anyhow::Result<bool> {
        self.check_history_scope()?;
        let state = self.startup_history.read();
        if let Some(scope) = &state.scope {
            if scope.run != run || scope.window != window { return Err(mismatch("STARTUP_SCOPE").into()); }
        }
        Ok(state.committed.is_none())
    }

    fn history_scope(&self, run: &str, window: &str) -> HistoryScope {
        let d = self.client.deployment;
        HistoryScope {
            run: run.into(),
            window: window.into(),
            account: self.identity(),
            deployment: (
                d.chain_id,
                d.api_base,
                [
                    d.ctf_exchange,
                    d.neg_risk_exchange,
                    d.yield_ctf_exchange,
                    d.yield_neg_risk_exchange,
                ],
            ),
        }
    }
}

impl super::manual_restart_1d6a::RestartApproval {
    pub(crate) fn incident_seed(&self) -> bool {
        self.current_takeover().is_some_and(|request| request.incident_final().is_some())
    }

    pub(crate) fn incident_control(&self) -> anyhow::Result<(std::fs::File, chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)> {
        super::runtime_claims::current_takeover::incident_control(
            self.current_takeover().ok_or_else(history_conflict)?)
    }
}

// Only the synchronous Drop call can carry this capability. Ordinary begins,
// including Reader calls on the same thread, do not inherit it across awaits.
tokio::task_local! {
    static FAILED_SEED: (usize, bool);
}

impl PredictFunTrader {
    pub(crate) fn abort_seed_history(
        venue: &dyn crate::service::venue::OrderVenue,
        run: &str,
        window: &str,
        held: &tokio::sync::MutexGuard<'_, ()>,
        current: Option<&tokio::sync::Mutex<()>>,
    ) {
        let exclusive = current.is_some_and(|lane| {
            std::ptr::eq(lane, tokio::sync::MutexGuard::mutex(held))
        });
        let instance = std::ptr::from_ref(venue).cast::<()>() as usize;
        FAILED_SEED.sync_scope((instance, exclusive), || {
            let _ = venue.begin_startup_history(run, window);
        });
    }

    pub(in crate::service::predict_fun) fn begin_history(
        &self,
        run: &str,
        window: &str,
    ) -> anyhow::Result<()> {
        if run.is_empty() || window.is_empty() {
            return Err(VenueError::new(
                VenueErrorCode::FactIncomplete,
                "startup_history",
                "STARTUP_SCOPE",
            )
            .into());
        }
        if let Ok((instance, exclusive)) = FAILED_SEED.try_with(|key| *key) {
            if instance != std::ptr::from_ref(self) as usize { return Err(history_conflict()); }
            let input = self.incident_input();
            let scope = self.history_scope(run, window);
            let mut state = self.startup_history.write();
            if state.committed.is_some() || state.incident_input.is_none() {
                return Err(history_conflict());
            }
            // Keep the original scope/input as a tombstone, even on mismatch.
            state.conflict = true;
            if !exclusive || state.scope.as_ref() != Some(&scope) || input? != state.incident_input {
                return Err(history_conflict());
            }
            state.pending = None;
            self.history_proven.write().clear();
            return Ok(());
        }
        let incident_input = self.incident_input()?;
        let scope = self.history_scope(run, window);
        let mut state = self.startup_history.write();
        if state.incident_input.is_some() || (incident_input.is_some() && (state.scope.is_some()
            || state.pending.is_some() || state.committed.is_some() || state.conflict
            || !self.history_proven.read().is_empty())) {
            return Err(history_conflict());
        }
        *state = StartupHistory {
            scope: Some(scope),
            incident_input,
            ..Default::default()
        };
        drop(state);
        self.history_proven.write().clear();
        Ok(())
    }
    pub(in crate::service::predict_fun) fn commit_history(
        &self,
        run: &str,
        window: &str,
        snapshot: &AccountSnapshot,
    ) -> anyhow::Result<()> {
        let scope = self.history_scope(run, window);
        let input = self.incident_input()?;
        let mut state = if input.is_some() {
            self.startup_history.try_write().ok_or_else(history_conflict)?
        } else { self.startup_history.write() };
        if state.conflict || state.incident_input != input {
            return Err(history_conflict());
        }
        if state.scope.as_ref() != Some(&scope) {
            return Err(mismatch("STARTUP_SCOPE").into());
        }
        if let Some(committed) = &state.committed {
            return if committed.snapshot == *snapshot {
                Ok(())
            } else {
                Err(history_conflict())
            };
        }
        let pending = state.pending.as_ref().ok_or_else(|| {
            VenueError::new(
                VenueErrorCode::FactIncomplete,
                "startup_history",
                "STARTUP_AUDIT",
            )
        })?;
        if pending.incident.as_ref().map(|(proof,_)| &proof.input_sha) != input.as_ref()
            || pending.snapshot != *snapshot || !snapshot.complete || !snapshot.positions_explained {
            return Err(VenueError::new(
                VenueErrorCode::ReconciliationRequired,
                "startup_history",
                "STARTUP_INPUT",
            )
            .into());
        }
        state.committed = state.pending.take();
        Ok(())
    }
    pub(super) fn check_history_scope(&self) -> anyhow::Result<()> {
        let mut state = self.startup_history.write();
        if state.conflict {
            return Err(history_conflict());
        }
        if let Some(scope) = &state.scope {
            if *scope != self.history_scope(&scope.run, &scope.window) {
                state.conflict = true;
                return Err(mismatch("STARTUP_SCOPE").into());
            }
        }
        Ok(())
    }
    /// Check before remember_market can overwrite the binding we proved.
    pub(super) fn check_history_market(&self, market: &ApiMarket) -> anyhow::Result<()> {
        self.check_history_scope()?;
        let binding = MarketBinding::new(self, market);
        let mut state = self.startup_history.write();
        let Some(committed) = &state.committed else {
            return Ok(());
        };
        for (id, token) in &committed.tokens {
            let known = self.client.market_for_token(id)?;
            let incoming = (binding.id == token.binding.id
                || binding.pair.iter().any(|t| token.binding.pair.contains(t)))
            .then_some(market);
            // A slim fresh row cannot erase an already observed contradictory
            // binding/result installed by another original market consumer.
            for (index, market) in std::iter::once(&known).chain(incoming).enumerate() {
                let binding = MarketBinding::new(self, market);
                // Slim API matches do not contain round prices; missing optional
                // official fields aren't revisions. Explicit contradictory statuses are.
                let result_conflict = (!market.status.is_empty()
                    && market.status != "RESOLVED"
                    && market.status != "REGISTERED")
                    || market.outcomes.iter().any(|o| {
                        token.binding.pair.first() == Some(&o.on_chain_id)
                            && o.status.as_ref().is_some_and(|s| {
                                token.official.facts.yes_status.as_ref() != Some(s)
                            })
                    })
                    || market.outcomes.iter().any(|o| {
                        token.binding.pair.get(1) == Some(&o.on_chain_id)
                            && o.status
                                .as_ref()
                                .is_some_and(|s| token.official.facts.no_status.as_ref() != Some(s))
                    });
                let same_binding = if index == 0 {
                    binding.matches_known(&token.binding)
                } else {
                    binding == token.binding
                };
                if !same_binding || result_conflict {
                    state.conflict = true;
                    return Err(history_conflict());
                }
            }
        }
        Ok(())
    }
    fn check_history_legs(&self, legs: &HashMap<String, Vec<EconomicLeg>>) -> anyhow::Result<()> {
        let mut state = self.startup_history.write();
        if state.conflict {
            return Err(history_conflict());
        }
        if let Some(committed) = &state.committed {
            if committed.incident.as_ref().is_some_and(|(_,old)| old != legs) || committed
                .orders
                .iter()
                .any(|(hash, (_, old))| legs.get(hash).cloned().unwrap_or_default() != *old)
            {
                state.conflict = true;
                return Err(history_conflict());
            }
        }
        Ok(())
    }
    pub(super) fn stage_history(
        &self,
        snapshot: &AccountSnapshot,
        history: &HistoryRead,
        official: HashMap<String, OfficialSettlement>,
    ) -> anyhow::Result<()> {
        self.check_history_scope()?;
        let input = self.incident_input()?;
        let mut state = self.startup_history.write();
        if state.incident_input != input || history.incident.as_ref().map(|p| &p.input_sha) != input.as_ref() {
            state.pending = None;
            return Err(history_conflict());
        }
        if state.scope.is_none() || state.committed.is_some() {
            return Ok(());
        }
        state.pending = None;
        if !snapshot.complete || !snapshot.positions_explained {
            return Ok(());
        }
        let proven = self.history_proven.read();
        let mut tokens = HashMap::new();
        let mut orders = HashMap::new();
        for (token, official) in official {
            if !official.baseline_eligible() {
                continue;
            }
            let amount = history.totals[&token];
            let contributions: Vec<_> = proven.iter().filter(|(_, p)| p.token == token).collect();
            // The binding comes from the proved account legs, not a potentially
            // slimmer official market response that just refreshed the cache.
            let Some(binding) = contributions.iter().find_map(|(hash, _)| {
                history
                    .legs
                    .get(*hash)
                    .and_then(|l| l.first())
                    .map(|l| l.market.clone())
            }) else {
                continue;
            };
            for (hash, order) in contributions {
                orders.insert(
                    hash.clone(),
                    (
                        order.clone(),
                        history.legs.get(hash).cloned().unwrap_or_default(),
                    ),
                );
            }
            tokens.insert(
                token,
                ClearedToken {
                    amount,
                    binding,
                    official,
                },
            );
        }
        state.pending = Some(ClearedHistory {
            incident: history.incident.clone().map(|proof| (proof,history.legs.clone())),
            snapshot: snapshot.clone(),
            tokens,
            orders,
        });
        Ok(())
    }
    pub(super) fn recovery_history_scope(&self) -> Option<HistoryScope> {
        let state = self.startup_history.read();
        state.scope.clone().filter(|scope| state.committed.is_none()
            && *scope == self.history_scope(&scope.run, &scope.window))
    }

    /// Clear only this uncommitted cold scope; never restore an earlier proof.
    pub(super) fn discard_recovery_history(&self, scope: &HistoryScope) -> bool {
        let mut state = self.startup_history.write();
        if state.scope.as_ref() != Some(scope) || state.committed.is_some()
            || *scope != self.history_scope(&scope.run, &scope.window) {
            return false;
        }
        state.pending = None;
        self.history_proven.write().clear();
        true
    }

    pub(super) fn discard_pending_history(&self) {
        self.startup_history.write().pending = None;
    }

    #[cfg(test)]
    pub(crate) fn seed_history_status(&self) -> (bool, usize, bool, bool) {
        let state = self.startup_history.read();
        (state.pending.is_some(), self.history_proven.read().len(),
            state.committed.is_some(), state.conflict)
    }

    #[cfg(test)]
    pub(super) fn has_staged_history(&self) -> bool {
        self.startup_history.read().pending.is_some()
    }
    fn cleared_history(
        &self,
        history: &HashMap<String, U256>,
        observed: &HashMap<String, U256>,
    ) -> anyhow::Result<HashMap<String, ClearedToken>> {
        self.check_history_scope()?;
        let tokens = self
            .startup_history
            .read()
            .committed
            .as_ref()
            .map(|c| c.tokens.clone())
            .unwrap_or_default();
        for (token, basis) in &tokens {
            // Verify current bindings without accepting a new overwritten cache entry.
            self.check_history_market(&self.client.market_for_token(token)?)?;
            if history.get(token) != Some(&basis.amount) || observed.contains_key(token) {
                self.startup_history.write().conflict = true;
                return Err(history_conflict());
            }
        }
        Ok(tokens)
    }
}

/// Evidence is retained even when exact cash has not yet explained a claim.
#[derive(Debug, Default)]
pub(super) struct ExplainedPositions {
    pub(super) settled_zero: Vec<SettledZero>,
    pub(super) claimed_win: Vec<ClaimedWin>,
    pub(super) explained: bool,
    pub(super) official: HashMap<String, OfficialSettlement>,
}

/// One confirmed official result, bound by the original strict reader.
#[derive(Debug, Clone)]
pub(super) struct OfficialSettlement {
    pub(super) market_id: u64,
    oracle_status: String,
    trading_status: String,
    outcome_status: String,
    pub(super) payout: f64,
    facts: crate::service::venue::RoundFacts,
    prices: (f64, f64),
    variant: String,
    feed_symbol: Option<String>,
    window: Option<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)>,
}
impl OfficialSettlement {
    // Additional reuse eligibility, not an admission rule for the original reader.
    fn baseline_eligible(&self) -> bool {
        self.variant == "CRYPTO_UP_DOWN"
            && self.feed_symbol.as_deref() == Some("BTCUSDT")
            && self.facts.price_feed_provider.as_deref() == Some("CHAINLINK")
            && self
                .window
                .is_some_and(|(start, end)| end - start == chrono::Duration::seconds(300))
    }
    pub(super) fn settled_zero(&self, token: &str) -> SettledZero {
        SettledZero {
            token: token.to_string(),
            market_id: self.market_id,
            oracle_status: self.oracle_status.clone(),
            trading_status: self.trading_status.clone(),
            outcome_status: self.outcome_status.clone(),
            payout_millionths: 0,
        }
    }
    pub(super) fn claimed_win(&self, token: &str, inventory: U256) -> Option<ClaimedWin> {
        if inventory.is_zero() || !(self.payout > 0.0) {
            return None;
        }
        let millionths = (self.payout * 1_000_000.0).round();
        if millionths != 500_000.0 && millionths != 1_000_000.0 {
            return None;
        }
        let claim_atoms =
            crate::bot::runtime::live_accounting::exact_floor_mul(inventory, self.payout)?;
        if claim_atoms.is_zero() {
            return None;
        }
        Some(ClaimedWin {
            token: token.to_string(),
            market_id: self.market_id,
            oracle_status: self.oracle_status.clone(),
            trading_status: self.trading_status.clone(),
            outcome_status: self.outcome_status.clone(),
            payout_millionths: millionths as u32,
            inventory_atoms: inventory,
            claim_atoms,
        })
    }
}

/// The original final, completely accounted order's net contribution.
#[derive(Debug, Clone)]
pub(crate) struct ProvenHistoryOrder {
    pub token: String,
    pub side: Side,
    pub net_inventory: U256,
}
fn add_history_total(
    totals: &mut HashMap<String, (U256, U256)>,
    token: &str,
    side: Side,
    net_inventory: U256,
) -> anyhow::Result<()> {
    let (bought, sold) = totals.entry(token.to_string()).or_default();
    let total = if side == Side::Buy { bought } else { sold };
    *total = total
        .checked_add(net_inventory)
        .ok_or_else(|| anyhow::anyhow!("HISTORICAL_INVENTORY_OVERFLOW"))?;
    Ok(())
}

impl PredictFunTrader {
    pub(super) async fn explain_positions_mode(
        &self,
        history: &HashMap<String, U256>,
        observed: &HashMap<String, U256>,
        collateral_atoms: U256,
        read: manual_restart_1d6a::PositionRead,
    ) -> anyhow::Result<ExplainedPositions> {
        let current_cold = read == manual_restart_1d6a::PositionRead::Startup
            && runtime_claims::current_takeover::cold_required(self)?;
        let cleared = if current_cold { HashMap::new() } else { self.cleared_history(history, observed)? };
        if observed
            .iter()
            .any(|(token, amount)| history.get(token) != Some(amount))
        {
            return Ok(ExplainedPositions::default());
        }
        let mut settled_zero = Vec::new();
        let mut claimed_win = Vec::new();
        let mut official = HashMap::new();
        for (token, amount) in history {
            match observed.get(token) {
                Some(held) if held == amount => {}
                Some(_) => return Ok(ExplainedPositions::default()),
                None => {
                    let settlement = match cleared.get(token) {
                        Some(basis) => Some(basis.official.clone()),
                        None => self.official_settlement(token).await?,
                    };
                    match settlement {
                        Some(settlement) if settlement.payout == 0.0 => {
                            settled_zero.push(settlement.settled_zero(token));
                            official.insert(token.clone(), settlement);
                        }
                        Some(settlement) => match settlement.claimed_win(token, *amount) {
                            Some(basis) => {
                                claimed_win.push(basis);
                                official.insert(token.clone(), settlement);
                            }
                            None => return Ok(ExplainedPositions::default()),
                        },
                        None => return Ok(ExplainedPositions::default()),
                    }
                }
            }
        }
        // Old cleared claims are already in the broker's opening cash. Current
        // cash may legitimately change; only unqualified claims still need C0.
        let explained = (read != manual_restart_1d6a::PositionRead::Startup
            || !runtime_claims::startup_settlement::cold_proof_required(self)?) && (claimed_win
            .iter()
            .all(|claim| cleared.contains_key(&claim.token))
            || (read == manual_restart_1d6a::PositionRead::Startup
                && self.claimed_cash_matches(collateral_atoms, &claimed_win)));
        Ok(ExplainedPositions {
            settled_zero,
            claimed_win,
            explained,
            official,
        })
    }

    /// The opening cash rule, delegated to the restart leaf: the old rule is
    /// the declared budget plus the claims the read explained; an approved
    /// restart is its approved cash `K` alone, because the old payouts already
    /// landed inside it.
    fn claimed_cash_matches(&self, collateral_atoms: U256, claims: &[ClaimedWin]) -> bool {
        let context = self.run_context.read();
        let Some(context) = context.as_ref() else { return false };
        manual_restart_1d6a::opening_cash_matches(
            context.restart_approval.as_ref(), context.budget_atoms, &self.identity(),
            claims, collateral_atoms, super::manual_restart_1d6a::restart_utc_now())
    }

    pub(super) async fn official_settlement(
        &self,
        token: &str,
    ) -> anyhow::Result<Option<OfficialSettlement>> {
        use crate::service::venue::MarketData;
        let known = self.client.market_for_token(token)?;
        let market = self.client.settlement_market(known.id).await?;
        Self::settlement_from_market(token, &known, market)
    }

    pub(super) fn settlement_from_market(
        token: &str, known: &ApiMarket, market: crate::service::venue::TradableMarket,
    ) -> anyhow::Result<Option<OfficialSettlement>> {
        use crate::bot::runtime::paper::{settle_from_facts, settlement_payout, Settlement};
        let known_yes = known
            .outcomes
            .first()
            .map(|outcome| outcome.on_chain_id.as_str());
        let known_no = known
            .outcomes
            .get(1)
            .map(|outcome| outcome.on_chain_id.as_str());
        if market.id != known.id
            || known.outcomes.len() != 2
            || market.yes_token.is_empty()
            || market.no_token.is_empty()
            || market.yes_token == market.no_token
            || known_yes != Some(market.yes_token.as_str())
            || known_no != Some(market.no_token.as_str())
            || (token != market.yes_token && token != market.no_token)
        {
            return Ok(None);
        }
        let (Some(facts), Some((start, end))) = (
            market.round_facts.as_ref(),
            market.start_price.zip(market.end_price),
        ) else {
            return Ok(None);
        };
        if settle_from_facts(&market, facts, start, end) != Settlement::Confirmed {
            return Ok(None);
        }
        let Some(up_payout) = settlement_payout(&market, start, end) else {
            return Ok(None);
        };
        let yes = market.is_yes(token);
        let payout = if yes { up_payout } else { 1.0 - up_payout };
        let status = if yes {
            &facts.yes_status
        } else {
            &facts.no_status
        };
        Ok(Some(OfficialSettlement {
            market_id: market.id,
            oracle_status: facts.oracle_status.clone().unwrap_or_default(),
            trading_status: facts.trading_status.clone().unwrap_or_default(),
            outcome_status: status.clone().unwrap_or_default(),
            payout,
            facts: facts.clone(),
            prices: (start, end),
            variant: market.variant.clone(),
            feed_symbol: market.feed_symbol.clone(),
            window: market.starts_at.zip(market.ends_at),
        }))
    }

    /// Read the complete account history; only Final, accounted orders may be remembered.
    pub(super) async fn reconcile_account_history(&self) -> anyhow::Result<HistoryRead> {
        let mut guard = super::runtime_claims::current_takeover::RecoveryGuard::for_context(self);
        let (request, cold) = verified_sources(self)?;
        let history = if self.incident_required()? {
            let incident = cold.or_else(|| self.startup_history.read().committed.as_ref()
                .and_then(|c| c.incident.as_ref().map(|(proof,_)|proof.clone())))
                .ok_or_else(history_conflict)?;
            Box::pin(self.read_partition(None,Some(incident))).await?
        } else {
            if cold.is_some() { return Err(history_conflict()); }
            self.reconcile_recovery_constraints(request.as_ref().and_then(|request|
                request.recovery().map(|binding| &binding.constraints))).await?
        };
        guard.disarm();
        Ok(history)
    }

    pub(in crate::service::predict_fun::account) async fn reconcile_recovery_constraints(
        &self, recovery: Option<&RecoveryConstraints>,
    ) -> anyhow::Result<HistoryRead> {
        if self.incident_required()? { return Err(history_conflict()); }
        self.read_partition(recovery,None).await
    }

    async fn read_partition(&self, recovery: Option<&RecoveryConstraints>, incident: Option<IncidentHistory>)
        -> anyhow::Result<HistoryRead> {
        let mut guard = super::runtime_claims::current_takeover::RecoveryGuard::new(self, recovery.is_some());
        if let Some(recovery) = recovery {
            if super::runtime_claims::current_takeover::context_request(self)
                .and_then(|request| request.recovery().map(|binding| binding.constraints.clone()))
                .is_some_and(|bound| &bound != recovery) {
                return Err(super::manual_restart_1d6a::Refusal::ApprovalDrift.into());
            }
        }
        self.check_history_scope()?;
        let project = self.startup_history.read().scope.is_some();
        let mut legs: HashMap<String, Vec<EconomicLeg>> = HashMap::new();
        let identity = self.identity();
        let declared = self
            .run_context
            .read()
            .as_ref()
            .map(|context| context.reconciled_orders.clone())
            .unwrap_or_default();
        if let Some(recovery) = recovery { recovery.check_declaration(&declared)?; }
        let mut markets = std::collections::BTreeMap::new();
        let mut live = BTreeMap::new();
        if let Some(proof) = &incident {
            if !project || recovery.is_some() || self.incident_input()?.as_ref()!=Some(&proof.input_sha)
                || proof.batch["D"]!=serde_json::json!(declared) || !self.history_proven.read().is_empty()
                || declared.iter().any(|hash| self.bound_orders.read().contains_key(hash)) {
                return Err(history_conflict());
            }
            for hash in &declared { legs.insert(hash.clone(),Vec::new()); }
            // Determine the applicable protocol before using signerAddress or legacy fees.
            let order = &proof.batch["A"];
            let target = order["market_id"].as_str().ok_or_else(history_conflict)?.parse::<u64>()?;
            let groups = &proof.batch["contributions"];
            let ids = ["settled_zero", "retired_history_claims"].into_iter()
                .flat_map(|name| groups[name].as_array().into_iter().flatten())
                .map(|row| row["market_id"].as_u64().ok_or_else(history_conflict));
            let mut bound_markets = std::collections::BTreeSet::new();
            for (hash, bound) in self.bound_orders.read().iter() {
                let record = bound.handle.lock();
                if record.identity.account != identity || record.identity.signed_hash.as_ref()!=Some(hash)
                    || record.identity.market_id!=bound.market.id || ["settled_zero","retired_history_claims"].iter()
                        .flat_map(|name|groups[*name].as_array().into_iter().flatten())
                        .any(|row|row["token"]==record.identity.token_id) {
                    return Err(history_conflict());
                }
                live.insert(hash.clone(), Vec::new());
                bound_markets.insert(bound.market.id);
            }
            for id in std::iter::once(Ok(target)).chain(ids).chain(bound_markets.into_iter().map(Ok)) {
                let id = id?;
                if markets.contains_key(&id) { continue; }
                let (response, native) = super::runtime_claims::capture_native_market(
                    Box::pin(self.client.market_response(id, true, true))).await;
                let (market, projection) = response?;
                let native = native.ok_or_else(|| incident_error("R28_RETIREMENT_MARKET"))?;
                if ["settled_zero", "retired_history_claims"].iter().flat_map(|name|
                    groups[*name].as_array().into_iter().flatten()).any(|row| row["market_id"] == id
                        && (row["yes_token"] != native.tokens[0] || row["no_token"] != native.tokens[1])) {
                    anyhow::bail!("FACT_INCOMPLETE:MARKET_TOKEN_IDENTITY");
                }
                if id == target && !native.tokens.iter().any(|token| order["token"] == *token) {
                    return Err(incident_error("R28_TARGET_TOKEN").into());
                }
                self.check_history_market(&market)?;
                markets.insert(id, (market, projection, native));
            }
            // An unfilled order also needs a verified route before any legacy query.
            for bound in self.bound_orders.read().values() {
                let (route,_,native)=markets.get(&bound.market.id).ok_or_else(history_conflict)?;
                if MarketBinding::new(self,route)!=MarketBinding::new(self,&bound.market)
                    || route.category_slug!=bound.market.category_slug
                    || !native.tokens.contains(&bound.handle.lock().identity.token_id) {
                    return Err(incident_error("R28_BOUND_MARKET").into());
                }
            }
        }
        let mut recovery_orders = Vec::new();
        let mut recovery_proven = Vec::new();
        let mut hashes = std::collections::HashSet::new();
        let mut cursor: Option<String> = None;
        let mut cursors = std::collections::HashSet::new();
        let mut fingerprints = std::collections::HashSet::new();
        let mut complete = false;
        for _ in 0..crate::service::predict_fun::fills::MAX_PAGES {
            let mut url = url::Url::parse("https://synthetic.invalid/orders/matches").unwrap();
            {
                let mut query = url.query_pairs_mut();
                query
                    .append_pair("first", "100")
                    .append_pair("signerAddress", &identity.trading_address);
                if let Some(cursor) = &cursor {
                    query.append_pair("after", cursor);
                }
            }
            let path = format!("{}?{}", url.path(), url.query().unwrap());
            let page = if incident.is_some() { self.incident_get::<Vec<ApiMatch>>(&path).await }
                else { self.authed::<Vec<ApiMatch>>(reqwest::Method::GET, &path, None).await }
                .map_err(|error| {
                    crate::service::predict_fun::request::account_read_error(error, "MATCHES")
                })?;
            for event in page.data {
                if !fingerprints.insert(format!("{event:?}")) {
                    anyhow::bail!("FACT_INCOMPLETE:AMBIGUOUS_MATCH_DUPLICATE");
                }
                self.check_history_market(&event.market)?;
                if incident.is_some() {
                    let (route, _, _) = markets.get(&event.market.id)
                        .ok_or_else(|| incident_error("R28_UNBOUND_MARKET"))?;
                    if MarketBinding::new(self, route) != MarketBinding::new(self, &event.market)
                        || event.market.category_slug.as_ref().is_some_and(|slug| Some(slug) != route.category_slug.as_ref()) {
                        return Err(incident_error("R28_RETIREMENT_MARKET").into());
                    }
                } else { self.client.remember_market(&event.market); }
                let mut owned = std::collections::HashSet::new();
                let mut counterparties = Vec::new();
                if incident.is_some() {
                    for (index,leg) in std::iter::once(&event.taker).chain(&event.makers).enumerate() {
                        check_incident_fee(leg, index != 0)?;
                        if leg.signer.eq_ignore_ascii_case(&identity.trading_address) { continue; }
                        validate_order_hash(&leg.hash)?;
                        let signer = leg.signer.parse::<Address>().map_err(|_|history_conflict())?;
                        let fee = leg.fee.as_ref().ok_or_else(history_conflict)?;
                        let amount = decimal_to_wei_exact(&leg.amount)?;
                        let price = decimal_to_wei_exact(&leg.price)?;
                        if signer.is_zero() || !event.market.outcomes.iter().any(|o|o.on_chain_id==leg.outcome.on_chain_id) {
                            return Err(history_conflict());
                        }
                        counterparties.push(serde_json::json!([signer,leg.hash,leg.outcome.on_chain_id,leg.quote_type,
                            amount.to_string(),price.to_string(),
                            fee.fee_type,decimal_to_wei_exact(&fee.amount)?.to_string(),index!=0]).to_string());
                    }
                    counterparties.sort();
                }
                for (index, leg) in std::iter::once(&event.taker)
                    .chain(event.makers.iter())
                    .enumerate()
                {
                    let own = leg.signer.eq_ignore_ascii_case(&identity.trading_address);
                    if incident.is_some() {
                        if !own && (leg.signer.eq_ignore_ascii_case(&identity.signer_address)
                            || declared.iter().chain(live.keys()).any(|h|h.eq_ignore_ascii_case(&leg.hash))) {
                            return Err(history_conflict());
                        }
                        if own && !owned.insert(leg.hash.to_ascii_lowercase()) { return Err(history_conflict()); }
                    }
                    if own {
                        validate_order_hash(&leg.hash)?;
                        hashes.insert(leg.hash.clone());
                        if let Some(current) = live.get_mut(&leg.hash) {
                            let bound = self.bound_orders.read().get(&leg.hash).cloned().ok_or_else(history_conflict)?;
                            let record = bound.handle.lock();
                            let executed = chrono::DateTime::parse_from_rfc3339(&event.executed_at)?;
                            if record.identity.token_id!=leg.outcome.on_chain_id
                                || MarketBinding::new(self,&event.market)!=MarketBinding::new(self,&bound.market)
                                || leg.quote_type!=if record.identity.side==Side::Buy {"Bid"} else {"Ask"}
                                || executed.timestamp()>=bound.expiration || executed>chrono::Utc::now()
                                || event.transaction_hash.is_none() { return Err(history_conflict()); }
                            current.extend(super::super::fills::own_legs(std::slice::from_ref(&event),
                                &leg.hash,&identity.trading_address)?);
                        }
                        if project && declared.iter().any(|d| d.eq_ignore_ascii_case(&leg.hash)) {
                            legs.entry(leg.hash.clone()).or_default().push(EconomicLeg {
                                counterparties: counterparties.clone(),
                                market: MarketBinding::new(self, &event.market),
                                hash: leg.hash.clone(),
                                signer: leg.signer.to_ascii_lowercase(),
                                token: leg.outcome.on_chain_id.clone(),
                                quote: leg.quote_type.clone(),
                                amount: decimal_to_wei_exact(&leg.amount)?,
                                price: decimal_to_wei_exact(&leg.price)?,
                                fee: leg
                                    .fee
                                    .as_ref()
                                    .map(|f| {
                                        Ok::<_, anyhow::Error>((
                                            f.fee_type.clone(),
                                            decimal_to_wei_exact(&f.amount)?,
                                        ))
                                    })
                                    .transpose()?,
                                transaction: event.transaction_hash.clone(),
                                executed: event.executed_at.clone(),
                                maker: index != 0,
                            });
                        }
                    }
                }
                if incident.is_some() && owned.is_empty() { return Err(history_conflict()); }
            }
            if incident.is_some() && page.cursor.as_ref().is_some_and(|s| s.is_empty() || s.len() > 1024) {
                return Err(incident_error("R28_SLOT_MATCHES_FEES_ASOF_COVERAGE_UNKNOWN").into());
            }
            match page.cursor.filter(|c| !c.is_empty()) {
                None => {
                    complete = true;
                    break;
                }
                Some(next) => {
                    if !cursors.insert(next.clone()) {
                        anyhow::bail!("READ_UNAVAILABLE:PAGINATION_LOOP");
                    }
                    cursor = Some(next);
                }
            }
        }
        if !complete {
            anyhow::bail!("READ_UNAVAILABLE:PAGE_CAP");
        }
        hashes.extend(declared.iter().cloned());
        if hashes.iter().any(|hash| {
            !self.bound_orders.read().contains_key(hash)
                && !declared.iter().any(|d| d.eq_ignore_ascii_case(hash))
        }) {
            anyhow::bail!("RECONCILIATION_REQUIRED:UNEXPLAINED_HISTORY");
        }
        for values in legs.values_mut() {
            values.sort();
        }
        self.check_history_legs(&legs)?;
        if let Some(proof) = incident {
            // D is exactly H+A. Only live bound orders can remain outside D. Never
            // convert inherited declarations to BoundOrder or history_proven.
            if hashes.iter().any(|hash| !legs.contains_key(hash) && !live.contains_key(hash))
                || self.incident_input()?.as_ref() != Some(&proof.input_sha) || !self.incident_required()? {
                return Err(history_conflict());
            }
            let totals = incident_totals(&proof,&legs)?;
            let history = HistoryRead { totals, legs, incident:Some(proof), recovery_orders, markets, live };
            if let Some(expected) = history.incident.as_ref().and_then(|p|p.first_visible.as_ref()) {
                if &history.visible_sha()? != expected { return Err(history_conflict()); }
            }
            return Ok(history);
        }
        let mut totals: HashMap<String, (U256, U256)> = HashMap::new();
        for hash in hashes {
            if recovery.is_none() && self.bound_orders.read().contains_key(&hash) {
                continue;
            }
            if !declared
                .iter()
                .any(|declared| declared.eq_ignore_ascii_case(&hash))
            {
                anyhow::bail!("RECONCILIATION_REQUIRED:UNEXPLAINED_HISTORY");
            }
            if let Some(proven) = self.history_proven.read().get(&hash).filter(|_| recovery.is_none()).cloned() {
                add_history_total(
                    &mut totals,
                    &proven.token,
                    proven.side,
                    proven.net_inventory,
                )?;
                continue;
            }
            use super::history_diagnostics::{attach, CheckTriple, DiagnosticV1, OrderReadNotes};
            let mut notes = OrderReadNotes::default();
            let read: anyhow::Result<_> = async {
            let data = self
                .authed::<ApiOrderData>(reqwest::Method::GET, &format!("/orders/{hash}"), None)
                .await
                .map_err(|error| {
                    notes.error(&error, false);
                    crate::service::predict_fun::request::account_read_error(error, "HISTORY_ORDER")
                })?
                .data;
            let contract = data
                .order
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("FACT_INCOMPLETE:MISSING_CONTRACT_ORDER"))?;
            let token = contract
                .token_id
                .clone()
                .ok_or_else(|| anyhow::anyhow!("FACT_INCOMPLETE:MISSING_TOKEN"))?;
            // Zero-fill declared orders have no positions or matches to seed the cache.
            let market = match self.client.market_for_token(&token) {
                Ok(market) => market,
                Err(_) => {
                    self.client
                        .get::<ApiMarket>(&format!("/markets/{}", data.market_id))
                        .await
                        .map_err(|error| {
                            notes.error(&error, false);
                            crate::service::predict_fun::request::account_read_error(
                                error,
                                "HISTORY_ORDER",
                            )
                        })?
                        .data
                }
            };
            if market.id != data.market_id
                || market.outcomes.len() != 2
                || market.outcomes[0].on_chain_id == market.outcomes[1].on_chain_id
                || !market
                    .outcomes
                    .iter()
                    .any(|outcome| outcome.on_chain_id == token)
                || self.client.markets.read().values().any(|known| {
                    (known.id == market.id
                        || known.outcomes.iter().any(|old| {
                            market
                                .outcomes
                                .iter()
                                .any(|fresh| old.on_chain_id == fresh.on_chain_id)
                        }))
                        && (known.id != market.id
                            || known.outcomes.len() != 2
                            || known
                                .outcomes
                                .iter()
                                .zip(&market.outcomes)
                                .any(|(old, fresh)| old.on_chain_id != fresh.on_chain_id))
                })
            {
                return Err(mismatch("TOKEN_MISMATCH").into());
            }
            self.client.remember_market(&market);
            let side = match contract.side {
                Some(0) => Side::Buy,
                Some(1) => Side::Sell,
                _ => anyhow::bail!("FACT_INCOMPLETE:SIDE"),
            };
            let maker = decimal_to_wei_exact(
                contract
                    .maker_amount
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("FACT_INCOMPLETE:AMOUNT"))?,
            )?;
            let taker = decimal_to_wei_exact(
                contract
                    .taker_amount
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("FACT_INCOMPLETE:AMOUNT"))?,
            )?;
            let requested = if side == Side::Buy { taker } else { maker };
            let bound = crate::service::predict_fun::fills::BoundOrder {
                handle: Arc::new(parking_lot::Mutex::new(AttemptRecord {
                    identity: OrderIdentity {
                        local_attempt_id: 0,
                        signed_hash: Some(hash.clone()),
                        venue_order_id: Some(data.id.clone()),
                        market_id: data.market_id,
                        token_id: token,
                        side,
                        account: identity.clone(),
                    },
                    request_gross_atoms: requested,
                    r0: maker,
                    reserved_sell: U256::ZERO,
                    phase: AttemptPhase::Submitted,
                    submission: Submission::Unknown,
                    last_reason: None,
                })),
                market,
                requested,
                maker_amount: maker,
                taker_amount: taker,
                expiration: contract
                    .expiration
                    .ok_or_else(|| anyhow::anyhow!("FACT_INCOMPLETE:EXPIRATION"))?,
            };
            if let Some(row) = recovery.and_then(|recovery| recovery.row(&hash)) {
                check_recovery_bound(row, &bound)?;
            }
            let bound_facts = serde_json::json!({"maker_amount_atoms": bound.maker_amount.to_string(),
                "taker_amount_atoms": bound.taker_amount.to_string(), "requested_atoms": bound.requested.to_string(),
                "expiration": bound.expiration,
                "market_binding":{"market_id":bound.market.id,
                    "condition_id":bound.market.condition_id.map(|value|format!("{value:#x}")),
                    "yes_token":bound.market.outcomes.first().map(|outcome| &outcome.on_chain_id),
                    "no_token":bound.market.outcomes.get(1).map(|outcome| &outcome.on_chain_id),
                    "neg_risk":bound.market.is_neg_risk,"yield_bearing":bound.market.is_yield_bearing}});
            let snapshot = self
                .read_order_execution_observed(&hash, &bound, &mut notes)
                .await
                .map_err(|error| {
                    notes.error(&error, false);
                    crate::service::predict_fun::request::account_read_error(error, "HISTORY_ORDER")
                })?;
            Ok((snapshot, side, bound_facts))
            }.await;
            let (snapshot, side, bound_facts) = match read {
                Ok(value) => value,
                Err(error) => {
                    if notes.reasons.is_empty() { notes.error(&error, true); }
                    return Err(attach(error, DiagnosticV1::new(&hash, None, &notes)));
                }
            };
            if !CheckTriple::snapshot(&snapshot).complete() {
                return Err(attach(anyhow::anyhow!("RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED"),
                    DiagnosticV1::new(&hash, Some(&snapshot), &notes)));
            }
            if let Some(row) = recovery.and_then(|recovery| recovery.row(&hash)) {
                check_recovery_execution(row, &snapshot)?;
            }
            if let Some(old) = recovery.and_then(|recovery| recovery.row(&hash)) {
                let economic_legs: Vec<_> = legs.get(&hash).into_iter().flatten().map(|leg| serde_json::json!({
                    "market_binding":{"market_id":leg.market.id,
                        "condition_id":leg.market.condition.map(|value| format!("{value:#x}")),
                        "yes_token":leg.market.pair.first(),"no_token":leg.market.pair.get(1),
                        "neg_risk":leg.market.neg,"yield_bearing":leg.market.yield_bearing},
                    "hash":leg.hash,"signer":leg.signer,"token":leg.token,"quote":leg.quote,
                    "amount":leg.amount.to_string(),"price":leg.price.to_string(),
                    "fee":leg.fee.as_ref().map(|(kind, amount)|serde_json::json!({"type":kind,"amount":amount.to_string()})),
                    "transaction":leg.transaction,"executed":leg.executed,"maker":leg.maker,
                })).collect();
                recovery_orders.push(RecoveryOrder {
                    old: old.clone(), bound: bound_facts, snapshot: snapshot.clone(),
                    economic_legs: serde_json::json!(economic_legs),
                });
            }
            let (bought, sold) = totals
                .entry(snapshot.identity.token_id.clone())
                .or_default();
            let total = if side == Side::Buy { bought } else { sold };
            let net_inventory = *snapshot.accounting.net_inventory.value().unwrap();
            *total = total
                .checked_add(net_inventory)
                .ok_or_else(|| anyhow::anyhow!("HISTORICAL_INVENTORY_OVERFLOW"))?;
            let proven = ProvenHistoryOrder {
                token: snapshot.identity.token_id.clone(), side, net_inventory,
            };
            if recovery.is_some() { recovery_proven.push((hash, proven)); }
            else { self.history_proven.write().insert(hash, proven); }
        }
        let totals = totals
            .into_iter()
            .filter(|(_, (bought, sold))| bought != sold)
            .map(|(token, (bought, sold))| {
                Ok((
                    token,
                    bought
                        .checked_sub(sold)
                        .ok_or_else(|| anyhow::anyhow!("HISTORICAL_INVENTORY_CONFLICT"))?,
                ))
            })
            .collect::<anyhow::Result<_>>()?;
        if let Some(recovery) = recovery {
            if recovery_proven.len() != declared.len() || recovery_orders.len() != recovery.rows().len()
                || recovery.rows().iter().any(|row|
                recovery_orders.iter().filter(|order| order.old == *row).count() != 1) {
                return Err(super::manual_restart_1d6a::Refusal::ApprovalDrift.into());
            }
            recovery_orders.sort_by(|left, right| left.snapshot.identity.signed_hash.cmp(&right.snapshot.identity.signed_hash));
            self.history_proven.write().extend(recovery_proven);
        }
        guard.disarm();
        Ok(HistoryRead { totals, legs, recovery_orders, incident:None, markets, live })
    }
}
