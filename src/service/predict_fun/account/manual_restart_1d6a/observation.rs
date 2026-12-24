//! First-slot-only, opaque observation capability. It cannot become an approval.
use super::*;
use super::super::runtime_claims::startup_settlement::{self, ValidatedStartupSettlements};
use super::super::{run_confirmation_slot, RunContext};
use crate::config::{startup_observation::RestartReadSettings, Credentials};
use crate::service::predict_fun::{PredictFunClient, PredictFunTrader};
use crate::service::venue::AccountSnapshot;
use alloy_signer_local::PrivateKeySigner;
use serde_json::{json, Value};
use std::{path::Path, str::FromStr};

fn exact(value: &Value, keys: &[&str]) -> Result<(), Refusal> {
    let object = value.as_object().ok_or(Refusal::ApprovalDrift)?;
    if object.len() != keys.len() || keys.iter().any(|key| !object.contains_key(*key)) { return Err(Refusal::ApprovalDrift); }
    Ok(())
}

/// A readonly request; neither serde nor a public field can construct it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartObservation {
    request: Qualification,
    intent_sha: String,
    context_sha: String,
    safety_sha: String,
    declared: Vec<String>,
}

impl RestartObservation {
    /// Parse the bounded stdin frame only at the fixed first-slot paths.
    pub fn from_frame(raw: &str, frame: &[u8], declared: &[String], config: &Path,
        output: &Path, now: DateTime<Utc>) -> Result<Self, Refusal> {
        if frame.len() > 65536 || raw.len() > 131072
            || config.file_name().and_then(|name| name.to_str()) != Some("account-read-config.json")
            || output.file_name().and_then(|name| name.to_str()) != Some("reconciliation-pass-1.json")
            || config.parent() != output.parent() {
            return Err(Refusal::ApprovalDrift);
        }
        let settings = RestartReadSettings::from_raw(raw).map_err(|_| Refusal::ApprovalDrift)?;
        let text = std::str::from_utf8(frame).map_err(|_| Refusal::ApprovalDrift)?;
        let value = crate::config::run_parameters::strict_value(text).map_err(|_| Refusal::ApprovalDrift)?;
        let kind = value["kind"].as_str().ok_or(Refusal::ApprovalDrift)?;
        let safety_version = value["safety_facts"]["schema_version"].as_str().ok_or(Refusal::ApprovalDrift)?;
        let recovery_version = value.get("recovery_input").map(|input|
            input["schema_version"].as_str().ok_or(Refusal::ApprovalDrift)).transpose()?;
        super::current_takeover::check_private_versions(kind, safety_version, recovery_version)?;
        let recovery = matches!(kind, "btc5m-startup-observation/3" | "btc5m-startup-observation/4");

        if recovery {
            exact(&value, &["kind", "intent_sha256", "safety_facts_sha256", "safety_facts", "binding", "recovery_input"])?;
        } else {
            exact(&value, &["kind", "intent_sha256", "safety_facts_sha256", "safety_facts", "binding"])?;
        }
        let canonical = if recovery { super::current_takeover::recovery_canonical(&value)? }
            else { startup_settlement::canonical_lf(&value)? };
        let current = recovery || value["kind"] == "btc5m-startup-observation/2";

        if frame != canonical || (!current && value["kind"] != "btc5m-startup-observation/1")
            || value["intent_sha256"] != sha256_hex(raw.as_bytes()) { return Err(Refusal::ApprovalDrift); }
        let safety = &value["safety_facts"];
        if current {
            let request = super::current_takeover::bind(safety, &value["binding"], None, now)?;

            let request = if recovery { request.bind_recovery(&value["recovery_input"], None)? } else { request };
            if kind == "btc5m-startup-observation/4" {
                let approval = &safety["read_approval"];
                let intent = settings.intent();
                if approval["intent_sha256"] != sha256_hex(raw.as_bytes())
                    || approval["budget_atoms"] != intent.budget.to_string()
                    || approval["operations_mode"] != intent.operations_mode.as_str()
                    || approval["duration_seconds"].as_u64() != Some(intent.duration_seconds)
                    || intent.bps != 2000 {
                    return Err(Refusal::ApprovalDrift);
                }
            }
            request.check_declaration(declared)?;
            let safety_sha = if kind == "btc5m-startup-observation/4" {
                super::current_takeover::recovery_sha(safety)?
            } else { sha256_hex(&startup_settlement::canonical_lf(safety)?) };
            if value["safety_facts_sha256"] != safety_sha { return Err(Refusal::ApprovalDrift); }
            return Ok(Self { request: Qualification::Current(request), intent_sha: sha256_hex(raw.as_bytes()),
                context_sha: sha256_hex(frame), safety_sha, declared: declared.to_vec() });
        }
        exact(safety, &["schema_version", "takeover_ref", "old_run_id", "old_risk_window_id", "old_authorization_ref",
            "old_candidate_digest", "old_activation_sha256", "account_identity", "deployment_id", "asset", "declared_orders",
            "not_before", "expires_at", "known_entrances_not_concurrent", "old_loss_latched", "other_hard_stop",
            "occupancy_known_clear", "funds_ownership_confirmed", "source_evidence_sha256", "startup_settlement_evidence"])?;
        let safety_bytes = startup_settlement::canonical_lf(safety)?;
        if safety_bytes.len() > 49152 || value["safety_facts_sha256"] != sha256_hex(&safety_bytes)
            || safety["schema_version"] != "btc5m-restart-safety-facts/2"
            || safety["declared_orders"] != json!(declared) || !valid_public_id(safety["takeover_ref"].as_str().unwrap_or("")) {
            return Err(Refusal::ApprovalDrift);
        }
        for (key, expected) in [("known_entrances_not_concurrent", true), ("occupancy_known_clear", true),
            ("funds_ownership_confirmed", true), ("old_loss_latched", false), ("other_hard_stop", false)] {
            if safety[key] != json!(expected) { return Err(Refusal::UnknownOccupancy); }
        }
        let asset: AssetWire = serde_json::from_value(safety["asset"].clone()).map_err(|_| Refusal::ApprovalDrift)?;
        if asset.collateral_symbol != "USDT" || asset.collateral_decimals != 18 || asset.chain_id != 56 { return Err(Refusal::ApprovalDrift); }
        if now < time(safety["not_before"].as_str().ok_or(Refusal::ApprovalDrift)?)?
            || now >= time(safety["expires_at"].as_str().ok_or(Refusal::ApprovalDrift)?)? { return Err(Refusal::ApprovalExpired); }
        let sources = safety["source_evidence_sha256"].as_array().filter(|sources| !sources.is_empty() && sources.len() <= 16)
            .ok_or(Refusal::ApprovalDrift)?;
        let mut paths = std::collections::HashSet::new();
        for source in sources {
            exact(source, &["path", "sha256"])?;
            let path = source["path"].as_str().ok_or(Refusal::ApprovalDrift)?;
            if path.is_empty() || path.len() > 240 || path.starts_with('/') || path.contains('\\') || path.contains('\0')
                || path.split('/').any(|part| part.is_empty() || part == "." || part == "..") || !paths.insert(path)
                || !valid_digest(source["sha256"].as_str().unwrap_or("")) { return Err(Refusal::ApprovalDrift); }
        }
        for hash in declared { super::super::validate_order_hash(hash).map_err(|_| Refusal::ApprovalDrift)?; }
        let unique: std::collections::HashSet<_> = declared.iter().collect();
        if unique.len() != declared.len() { return Err(Refusal::ApprovalDrift); }
        let request = startup_settlement::bind_startup_settlements(safety, &value["binding"], None)?;
        Ok(Self { request: Qualification::Strict(request), intent_sha: sha256_hex(raw.as_bytes()), context_sha: sha256_hex(frame),
            safety_sha: sha256_hex(&safety_bytes), declared: declared.to_vec() })
    }

    pub(in crate::service::predict_fun::account) fn settlements(&self) -> Option<&ValidatedStartupSettlements> { self.request.strict() }

    pub(in crate::service::predict_fun::account) fn current_takeover(&self) -> Option<&super::current_takeover::ValidatedCurrentTakeover> { self.request.current() }

    pub(in crate::service::predict_fun::account) fn check(&self, identity: &AccountIdentity, context: &RunContext) -> Result<(), Refusal> {
        if context.confirmation.is_some() || context.restart_approval.is_some() || context.reconciled_orders != self.declared {
            return Err(Refusal::ApprovalDrift);
        }
        self.request.check_identity(identity)
    }
}

/// A result with the required one-read native receipt, not a reusable permit.
pub struct RestartReconcileRead {
    snapshot: AccountSnapshot,
    preparation: Value,
}
impl RestartReconcileRead {
    pub fn snapshot(&self) -> &AccountSnapshot { &self.snapshot }
    pub fn preparation(&self) -> &Value { &self.preparation }
}

/// The first-slot factory exposes no trader, signer, venue or send method.
pub struct ReadOnlyRestartReader {
    trader: PredictFunTrader,
    observation: RestartObservation,
}
fn begin_incident_read(trader: &PredictFunTrader, expected: Option<&super::current_takeover::ValidatedCurrentTakeover>) -> anyhow::Result<()> {
    let installed = super::super::runtime_claims::current_takeover::context_request(trader);
    let incident = |request: &super::current_takeover::ValidatedCurrentTakeover|
        request.safety()["schema_version"] == "btc5m-restart-safety-facts/4";
    if expected.is_some_and(incident) || installed.as_ref().is_some_and(incident) {
        let request = expected.ok_or(Refusal::ApprovalDrift)?;
        if installed.as_ref() != Some(request) { return Err(Refusal::ApprovalDrift.into()); }
        trader.begin_history(request.run(), request.window())?;
    }
    Ok(())
}

impl ReadOnlyRestartReader {
    #[cfg(test)]
    pub(crate) fn from_fixture(settings: RestartReadSettings, observation: RestartObservation,
        trader: PredictFunTrader, context: RunContext) -> anyhow::Result<Self> {
        let slot = super::super::ConfirmationSlot::new();
        slot.install_context(context);
        let context = slot.claim_context(&trader.identity())?.ok_or(Refusal::ApprovalRequired)?;
        observation.check(&trader.identity(), &context)?;
        if context.budget_atoms != Some(settings.intent().budget)
            || context.restart_observation.as_ref() != Some(&observation) { return Err(Refusal::ApprovalDrift.into()); }
        *trader.run_context.write() = Some(context);
        Ok(Self { trader, observation })
    }

    /// Consume the original one-shot slot with no confirmation or final approval.
    pub fn new(settings: RestartReadSettings, observation: RestartObservation, credentials: Credentials) -> anyhow::Result<Self> {
        let client = PredictFunClient::client_from_read_inputs(settings.network(), credentials.predict_api_key)?;
        let key = credentials.private_key.trim().trim_start_matches("0x");
        if key.is_empty() { anyhow::bail!("CONTEXT_MISSING"); }
        let signer = PrivateKeySigner::from_str(key)?;
        let account = credentials.predict_account.as_deref().map(str::parse).transpose()?;
        let trader = PredictFunTrader::trader_from_read_inputs(client, signer, account, None);
        let context = run_confirmation_slot().claim_context(&trader.identity())?.ok_or(Refusal::ApprovalRequired)?;
        observation.check(&trader.identity(), &context)?;
        if context.restart_observation.as_ref() != Some(&observation) || context.budget_atoms != Some(settings.intent().budget) {
            return Err(Refusal::ApprovalDrift.into());
        }
        *trader.run_context.write() = Some(context);
        Ok(Self { trader, observation })
    }

    pub fn identity(&self) -> AccountIdentity { self.trader.identity() }

    /// Run one original account/history observation and demand its own proof output.
    pub async fn observe(&self) -> anyhow::Result<RestartReconcileRead> {
        begin_incident_read(&self.trader, self.observation.current_takeover())?;
        let fields = json!({"phase":"OBSERVATION", "approval_cash_checked":false,
            "intent_sha256":self.observation.intent_sha,"context_sha256":self.observation.context_sha,
            "safety_facts_sha256":self.observation.safety_sha});
        let (snapshot, facts) = super::super::runtime_claims::current_takeover::capture(
            self.observation.current_takeover().is_some(), Box::pin(self.trader.read_account_snapshot()), fields).await;
        let snapshot = snapshot?;
        let facts = facts.ok_or(Refusal::ApprovalDrift)?;
        Ok(RestartReconcileRead { snapshot, preparation: facts })
    }
}

impl RestartApproval {
    /// Reconcile final with a fresh cold proof and an explicit exact K comparison.
    pub async fn read_for_reconcile(&self, trader: &PredictFunTrader) -> anyhow::Result<RestartReconcileRead> {
        if self.startup_settlements().is_none() && self.current_takeover().is_none() { return Err(Refusal::ApprovalDrift.into()); }
        begin_incident_read(trader, self.current_takeover())?;
        let fields = json!({"phase":"FINAL", "approval_cash_checked":true,
            "verified_evidence_sha256":self.verified_evidence_sha256,"public_config_sha256":self.public_config_sha256});
        let (snapshot, facts) = super::super::runtime_claims::current_takeover::capture(
            self.current_takeover().is_some(), trader.read_account_snapshot(), fields).await;
        let snapshot = snapshot?;
        let budget = trader.run_context.read().as_ref().and_then(|context| context.budget_atoms).ok_or(Refusal::ApprovalDrift)?;
        self.bind(&Opening { identity: &snapshot.identity, budget,
            collateral: snapshot.collateral_atoms.ok_or(Refusal::OpeningCash)?, now: super::restart_utc_now() })?;
        let facts = facts.ok_or(Refusal::ApprovalDrift)?;
        Ok(RestartReconcileRead { snapshot, preparation: facts })
    }
}
