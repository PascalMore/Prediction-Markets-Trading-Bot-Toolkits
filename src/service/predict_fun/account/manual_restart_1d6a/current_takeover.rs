//! Current terminal qualification requests, not historical payment proofs.
use super::*;
use super::super::runtime_claims::startup_settlement::{canonical_lf, ValidatedStartupSettlements};
use serde_json::{json, Value};

const OLD: &[&str] = &["old_run_id", "old_risk_window_id", "old_authorization_ref", "old_candidate_digest", "old_activation_sha256"];
const SAFETY: &[&str] = &["schema_version", "takeover_ref", "old_run_id", "old_risk_window_id", "old_authorization_ref",
    "old_candidate_digest", "old_activation_sha256", "account_identity", "deployment_id", "asset", "declared_orders",
    "not_before", "expires_at", "known_entrances_not_concurrent", "old_loss_latched", "other_hard_stop",
    "occupancy_known_clear", "funds_ownership_confirmed", "source_evidence_sha256", "operator_confirmation"];
const BINDING: &[&str] = &["run_id", "risk_window_id", "authorization_ref", "attempt_id", "candidate_identity"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::service::predict_fun::account) enum Qualification {
    Strict(ValidatedStartupSettlements),
    Current(ValidatedCurrentTakeover),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Phase { Observation, Final(String) }

/// No caller can supply a machine qualification or a paid flag here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::service::predict_fun::account) struct ValidatedCurrentTakeover {
    safety: Value,
    binding: Value,
    phase: Phase,
}

fn exact(value: &Value, keys: &[&str]) -> Result<(), Refusal> {
    let object = value.as_object().ok_or(Refusal::ApprovalDrift)?;
    if object.len() != keys.len() || keys.iter().any(|key| !object.contains_key(*key)) { return Err(Refusal::ApprovalDrift); }
    Ok(())
}
fn id(value: &Value) -> Result<(), Refusal> {
    if !valid_public_id(value.as_str().unwrap_or("")) { return Err(Refusal::ApprovalDrift); }
    Ok(())
}
fn digest(value: &Value) -> Result<(), Refusal> {
    if !valid_digest(value.as_str().unwrap_or("")) { return Err(Refusal::ApprovalDrift); }
    Ok(())
}
fn utc(value: &Value) -> Result<DateTime<Utc>, Refusal> {
    let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
    let parsed = DateTime::parse_from_rfc3339(text).map_err(|_| Refusal::ApprovalDrift)?;
    if parsed.offset().local_minus_utc() != 0 { return Err(Refusal::ApprovalDrift); }
    Ok(parsed.with_timezone(&Utc))
}
fn decimal(value: &Value) -> Result<U256, Refusal> {
    let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
    if text.len() > 1 && text.starts_with('0') { return Err(Refusal::ApprovalDrift); }
    atoms(text)
}

impl Qualification {
    pub(in crate::service::predict_fun::account) fn strict(&self) -> Option<&ValidatedStartupSettlements> {
        match self { Self::Strict(request) => Some(request), Self::Current(_) => None }
    }
    pub(in crate::service::predict_fun::account) fn current(&self) -> Option<&ValidatedCurrentTakeover> {
        match self { Self::Current(request) => Some(request), Self::Strict(_) => None }
    }
    pub(in crate::service::predict_fun::account) fn check_identity(&self, identity: &AccountIdentity) -> Result<(), Refusal> {
        match self {
            Self::Strict(request) => request.check_identity(identity),
            Self::Current(request) => request.check_identity(identity, Utc::now()),
        }
    }
}

/// Bind S3 to F2, or the same full S3 to A3. Errors never select the old branch.
pub(in crate::service::predict_fun::account) fn bind(
    outer: &Value, binding: &Value, expected: Option<&Value>, now: DateTime<Utc>,
) -> Result<ValidatedCurrentTakeover, Refusal> {
    let safety = if let Some(expected) = expected {
        if outer["schema_version"] != "btc5m-manual-restart/3" { return Err(Refusal::ApprovalDrift); }
        digest(expected)?;
        for key in ["cash_atoms", "budget_atoms", "remaining_loss_atoms"] { decimal(&outer[key])?; }
        let safety = &outer["current_takeover_evidence"];
        for key in SAFETY.iter().filter(|key| !["schema_version", "takeover_ref", "funds_ownership_confirmed",
            "source_evidence_sha256", "operator_confirmation"].contains(key)) {
            if outer[*key] != safety[*key] { return Err(Refusal::ApprovalDrift); }
        }
        safety
    } else { outer };
    exact(safety, SAFETY)?;
    if safety["schema_version"] != "btc5m-restart-safety-facts/3" || canonical_lf(safety)?.len() > 49152 {
        return Err(Refusal::ApprovalDrift);
    }
    exact(binding, BINDING)?;
    for key in ["run_id", "risk_window_id", "authorization_ref", "attempt_id"] { id(&binding[key])?; }
    exact(&binding["candidate_identity"], &["binary_sha256"])?;
    digest(&binding["candidate_identity"]["binary_sha256"])?;
    if binding["attempt_id"] != binding["run_id"] { return Err(Refusal::ApprovalDrift); }
    for key in ["run_id", "risk_window_id", "authorization_ref"] {
        if binding[key] == safety[format!("old_{key}")] { return Err(Refusal::ApprovalReplayed); }
    }
    for key in ["old_run_id", "old_risk_window_id", "old_authorization_ref", "deployment_id", "takeover_ref"] { id(&safety[key])?; }
    for key in ["old_candidate_digest", "old_activation_sha256"] { digest(&safety[key])?; }
    let account: ActivationAccountIdentity = serde_json::from_value(safety["account_identity"].clone()).map_err(|_| Refusal::ApprovalDrift)?;
    account.check().map_err(|_| Refusal::ApprovalDrift)?;
    let asset: AssetWire = serde_json::from_value(safety["asset"].clone()).map_err(|_| Refusal::ApprovalDrift)?;
    if asset.collateral_symbol != "USDT" || asset.collateral_decimals != 18 || asset.chain_id != 56 { return Err(Refusal::ApprovalDrift); }
    let orders = safety["declared_orders"].as_array().filter(|orders| !orders.is_empty()).ok_or(Refusal::ApprovalDrift)?;
    let mut unique = std::collections::HashSet::new();
    for order in orders {
        let text = order.as_str().ok_or(Refusal::ApprovalDrift)?;
        super::super::validate_order_hash(text).map_err(|_| Refusal::ApprovalDrift)?;
        if !unique.insert(text) { return Err(Refusal::ApprovalDrift); }
    }
    for (key, expected) in [("known_entrances_not_concurrent", true), ("occupancy_known_clear", true),
        ("funds_ownership_confirmed", true), ("old_loss_latched", false), ("other_hard_stop", false)] {
        if safety[key] != json!(expected) { return Err(Refusal::UnknownOccupancy); }
    }
    let sources = safety["source_evidence_sha256"].as_array().filter(|sources| !sources.is_empty() && sources.len() <= 16).ok_or(Refusal::ApprovalDrift)?;
    let mut paths = std::collections::HashSet::new();
    for source in sources {
        exact(source, &["path", "sha256"])?;
        let path = source["path"].as_str().ok_or(Refusal::ApprovalDrift)?;
        if path.is_empty() || path.len() > 240 || path.starts_with('/') || path.contains('\\') || path.contains('\0')
            || path.split('/').any(|part| part.is_empty() || part == "." || part == "..") || !paths.insert(path) {
            return Err(Refusal::ApprovalDrift);
        }
        digest(&source["sha256"])?;
    }
    let confirmation = &safety["operator_confirmation"];
    exact(confirmation, &["subject", "confirmed_at", "scope"])?;
    id(&confirmation["subject"])?;
    let confirmed = utc(&confirmation["confirmed_at"])?;
    if confirmation["confirmed_at"] != confirmed.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        || confirmation["scope"] != "CURRENT_FUNDS_KNOWN_ENTRANCES_TERMINAL_OBLIGATIONS" { return Err(Refusal::ApprovalDrift); }
    let request = ValidatedCurrentTakeover { safety: safety.clone(), binding: binding.clone(),
        phase: match expected { Some(value) => Phase::Final(value.as_str().unwrap().to_owned()), None => Phase::Observation } };
    request.check_time(now)?;
    Ok(request)
}

impl ValidatedCurrentTakeover {
    /// Compare the outer approval with the same validated, opaque Current OLD tuple.
    pub(in crate::service::predict_fun::account) fn matches_predecessor(
        &self, run: &str, window: &str, authorization: &str, candidate: &str, activation: &str,
    ) -> bool {
        ["old_run_id", "old_risk_window_id", "old_authorization_ref",
            "old_candidate_digest", "old_activation_sha256"]
            .into_iter().zip([run, window, authorization, candidate, activation])
            .all(|(key, expected)| self.safety[key].as_str() == Some(expected))
    }
    /// Capacity is derived only from the complete S3 declaration verified by bind.
    pub(in crate::service::predict_fun::account) fn declared_order_count(&self) -> usize {
        self.safety["declared_orders"].as_array().expect("validated S3 declaration").len()
    }
    fn check_time(&self, now: DateTime<Utc>) -> Result<(), Refusal> {
        let before = utc(&self.safety["not_before"])?;
        let expires = utc(&self.safety["expires_at"])?;
        let confirmed = utc(&self.safety["operator_confirmation"]["confirmed_at"])?;
        if before > confirmed || confirmed > now || now >= expires { return Err(Refusal::ApprovalExpired); }
        Ok(())
    }
    pub(in crate::service::predict_fun::account) fn check_identity(&self, identity: &AccountIdentity, now: DateTime<Utc>) -> Result<(), Refusal> {
        self.check_time(now)?;
        let account: ActivationAccountIdentity = serde_json::from_value(self.safety["account_identity"].clone()).map_err(|_| Refusal::ApprovalDrift)?;
        if identity.venue != crate::models::VenueId::PredictFun || identity.mode != crate::service::venue::AccountMode::PredictAccount
            || identity.chain_id != account.chain_id || !identity.trading_address.eq_ignore_ascii_case(&account.trading_address)
            || !identity.signer_address.eq_ignore_ascii_case(&account.signer_address) { return Err(Refusal::ApprovalDrift); }
        Ok(())
    }
    pub(in crate::service::predict_fun::account) fn run(&self) -> &str { self.binding["run_id"].as_str().unwrap() }
    pub(in crate::service::predict_fun::account) fn window(&self) -> &str { self.binding["risk_window_id"].as_str().unwrap() }
    pub(in crate::service::predict_fun::account) fn check_declaration(&self, declared: &[String]) -> Result<(), Refusal> {
        if self.safety["declared_orders"] != json!(declared) { return Err(Refusal::ApprovalDrift); }
        Ok(())
    }
    pub(in crate::service::predict_fun::account) fn facts(&self, account: Value) -> Result<Value, Refusal> {
        let mut old = json!({});
        for key in OLD { old[*key] = self.safety[*key].clone(); }
        let facts = json!({"schema_version":"btc5m-current-takeover-facts/1", "binding":self.binding,
            "old_target":old, "safety_facts_sha256":sha256_hex(&canonical_lf(&self.safety)?), "account_facts":account});
        let bytes = canonical_lf(&facts)?;
        if bytes.len() > 32768 { return Err(Refusal::ApprovalDrift); }
        if let Phase::Final(expected) = &self.phase {
            if expected != &sha256_hex(&bytes) { return Err(Refusal::ApprovalDrift); }
        }
        Ok(facts)
    }
}

#[cfg(test)]
#[path = "current_takeover/tests.rs"]
pub(crate) mod tests;
