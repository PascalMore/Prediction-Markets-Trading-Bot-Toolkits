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
    incident_final: Option<Value>,
    recovery: Option<RecoveryBinding>,
}

/// This is a strict untrusted request, never proof that source bytes were checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::service::predict_fun::account) struct RecoveryBinding {
    pub(in crate::service::predict_fun::account) input: Value,
    pub(in crate::service::predict_fun::account) constraints: RecoveryConstraints,
    expected_business_sha256: Option<String>,
}

/// Select only a complete private input family, never a fallback after decode failure.
/// A recognized version is not source authority or permission to read an account.
pub(in crate::service::predict_fun::account) fn check_private_versions(
    observation: &str, safety: &str, recovery: Option<&str>,
) -> Result<(), Refusal> {
    match (observation, safety, recovery) {
        ("btc5m-startup-observation/1", "btc5m-restart-safety-facts/2", None)
        | ("btc5m-startup-observation/2", "btc5m-restart-safety-facts/3", None)
        | ("btc5m-startup-observation/3", "btc5m-restart-safety-facts/3", Some("btc5m-unknown-recovery-input/1"))
        | ("btc5m-startup-observation/4", "btc5m-restart-safety-facts/4", Some("btc5m-unknown-recovery-input/2")) => Ok(()),
        _ => Err(Refusal::ApprovalDrift),
    }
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
/// The only relative path grammar used by the recovery request domain.
fn recovery_path(path: &str) -> Result<(), Refusal> {
    if path.is_empty() || path.len() > 240 || path.starts_with('/') || path.contains('\\') || path.contains('\0')
        || path.split('/').any(|part| part.is_empty() || part == "." || part == "..") {
        return Err(Refusal::ApprovalDrift);
    }
    Ok(())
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
            Self::Current(request) => request.check_identity(identity, super::restart_utc_now()),
        }
    }
}

/// Bind S3 to F2, or the same full S3 to A3. Errors never select the old branch.
pub(in crate::service::predict_fun::account) fn bind(
    outer: &Value, binding: &Value, expected: Option<&Value>, now: DateTime<Utc>,
) -> Result<ValidatedCurrentTakeover, Refusal> {
    let safety = if let Some(expected) = expected {
        if !matches!(outer["schema_version"].as_str(), Some("btc5m-manual-restart/3" | "btc5m-manual-restart/4" | "btc5m-manual-restart/5")) { return Err(Refusal::ApprovalDrift); }
        digest(expected)?;
        for key in ["cash_atoms", "budget_atoms", "remaining_loss_atoms"] { decimal(&outer[key])?; }
        let safety = &outer["current_takeover_evidence"];
        for key in SAFETY.iter().filter(|key| !["schema_version", "takeover_ref", "funds_ownership_confirmed",
            "source_evidence_sha256", "operator_confirmation"].contains(key)) {
            if outer[*key] != safety[*key] { return Err(Refusal::ApprovalDrift); }
        }
        safety
    } else { outer };
    let read_only = safety["schema_version"] == "btc5m-restart-safety-facts/4";
    let keys: Vec<_> = SAFETY.iter().map(|key| if read_only && *key == "operator_confirmation" {
        "read_approval"
    } else { *key }).collect();
    exact(safety, &keys)?;
    let incident_final = expected.is_some() && outer["schema_version"] == "btc5m-manual-restart/5";
    if (expected.is_some() && read_only != incident_final) || (!read_only && safety["schema_version"] != "btc5m-restart-safety-facts/3")
        || (if read_only { recovery_canonical(safety)? } else { canonical_lf(safety)? }).len() > 49152 {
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
    if read_only {
        check_read_approval(safety, binding)?;
        if incident_final {
            for key in ["confirmation_sha256","launch_permission_sha256","verified_evidence_sha256",
                "recovery_input_sha256","recovery_facts_sha256","current_takeover_facts_sha256"] { digest(&outer[key])?; }
            if outer["max_loss_bps"] != 2000 || outer["loss_policy"] != "startup_equity_percent_v1"
                || outer["confirmation_sha256"] == outer["launch_permission_sha256"]
                || outer["recovery_input_sha256"] != recovery_sha(&outer["recovery_input"])?
                || ["budget_atoms","operations_mode","duration_seconds"].iter().any(|key| outer[*key]!=safety["read_approval"][*key])
                || now < utc(&outer["started_at"])? || now >= utc(&outer["deadline_at"])? {
                return Err(Refusal::ApprovalDrift);
            }
        }
    } else {
        let confirmation = &safety["operator_confirmation"];
        exact(confirmation, &["subject", "confirmed_at", "scope"])?;
        id(&confirmation["subject"])?;
        let confirmed = utc(&confirmation["confirmed_at"])?;
        if confirmation["confirmed_at"] != confirmed.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
            || confirmation["scope"] != "CURRENT_FUNDS_KNOWN_ENTRANCES_TERMINAL_OBLIGATIONS" { return Err(Refusal::ApprovalDrift); }
    }
    let request = ValidatedCurrentTakeover { safety: safety.clone(), binding: binding.clone(), recovery: None,
        incident_final: incident_final.then(||outer.clone()),
        phase: match expected { Some(value) => Phase::Final(value.as_str().unwrap().to_owned()), None => Phase::Observation } };
    request.check_time(now)?;
    Ok(request)
}

/// Validate read authority as a different purpose, never terminal-funds confirmation.
fn check_read_approval(safety: &Value, binding: &Value) -> Result<(), Refusal> {
    let approval = &safety["read_approval"];
    exact(approval, &["subject","authority_ref","scope","binding","old_target","old_guard_sha256",
        "account_identity","deployment_id","asset","source_root","intent_sha256","pre_read_identity_sha256",
        "reader_sha256","batch_sha256","budget_atoms","operations_mode","duration_seconds","not_before","expires_at"])?;
    for key in ["subject","authority_ref"] { id(&approval[key])?; }
    exact(&approval["old_target"], OLD)?;
    for key in OLD { if approval["old_target"][*key] != safety[*key] { return Err(Refusal::ApprovalDrift); } }
    for key in ["account_identity","deployment_id","asset","not_before","expires_at"] {
        if approval[key] != safety[key] { return Err(Refusal::ApprovalDrift); }
    }
    for key in ["old_guard_sha256","intent_sha256","pre_read_identity_sha256","reader_sha256","batch_sha256"] {
        digest(&approval[key])?;
    }
    recovery_path(approval["source_root"].as_str().ok_or(Refusal::ApprovalDrift)?)?;
    if approval["binding"] != *binding || approval["scope"] != "INCIDENT_ONCE_READ_ONLY_EVIDENCE"
        || approval["operations_mode"] != "supervised" || decimal(&approval["budget_atoms"])?.is_zero()
        || approval["duration_seconds"].as_u64().is_none_or(|seconds| seconds == 0)
        || utc(&approval["not_before"])? >= utc(&approval["expires_at"])? {
        return Err(Refusal::ApprovalDrift);
    }
    let sources = safety["source_evidence_sha256"].as_array().ok_or(Refusal::ApprovalDrift)?;
    if sources.len() != 2 || !["old-activation.json","operator.json"].iter().all(|path|
        sources.iter().any(|source| source["path"] == *path)) {
        return Err(Refusal::ApprovalDrift);
    }
    Ok(())
}

/// Local deployment, not an assertion of venue-wide API coverage.
pub(in crate::service::predict_fun::account) fn incident_route(d: &crate::service::predict_fun::Deployment) -> Value {
    let routes = [(false,false),(true,false),(false,true),(true,true)].map(|(neg,yielding)| {
        let (usdt,ctf,adapter) = super::super::assets(d.chain_id,neg,yielding);
        json!({"neg_risk":neg,"yield_bearing":yielding,"exchange":d.exchange(neg,yielding),
            "collateral":usdt,"ctf":ctf,"adapter":adapter})
    });
    json!({"chain_id":d.chain_id,"api_base":d.api_base,"routes":routes})
}

/// A source-bound partition only; it grants neither a receipt nor a FINAL order.
#[derive(Clone,PartialEq,Eq)]
pub(in crate::service::predict_fun::account) struct IncidentHistory {
    pub(in crate::service::predict_fun::account) old_cash: U256,
    pub(in crate::service::predict_fun::account) last_observed: DateTime<Utc>,
    pub(in crate::service::predict_fun::account) first_changes: Option<Value>,
    pub(in crate::service::predict_fun::account) first_coverage: Option<Value>,
    pub(in crate::service::predict_fun::account) first_visible: Option<String>,
    pub(in crate::service::predict_fun::account) input_sha: String,
    pub(in crate::service::predict_fun::account) batch: Value,
}

impl IncidentHistory {
    /// Compare independently measured cash with the verified movement totals.
    /// Never assign the opening balance from historical rows or the reservation.
    pub(in crate::service::predict_fun::account) fn check_cash_changes(
        &self, changes: &Value, measured: U256,
    ) -> Result<(), Refusal> {
        let mut incoming = self.old_cash;
        let mut outgoing = measured;
        for row in changes.as_array().ok_or(Refusal::ApprovalDrift)? {
            let total = match row["direction"].as_str() {
                Some("IN") => &mut incoming,
                Some("OUT") => &mut outgoing,
                _ => return Err(Refusal::ApprovalDrift),
            };
            *total = total.checked_add(decimal(&row["amount"])?).ok_or(Refusal::ApprovalDrift)?;
        }
        if incoming != outgoing { return Err(Refusal::ApprovalDrift); }
        Ok(())
    }
    /// Expiration only ends executability. It cannot establish absence of earlier fills.
    pub(in crate::service::predict_fun::account) fn check_execution_boundary(
        &self, timestamp: U256, now: DateTime<Utc>,
    ) -> Result<(),Refusal> {
        let order = &self.batch["A"];
        let expiry = utc(&order["expires_at"])?;
        if expiry.timestamp() <= 0 || expiry.timestamp_subsec_nanos() != 0
            || timestamp <= U256::from(expiry.timestamp() as u64)
            || timestamp > U256::from(now.timestamp().max(0) as u64)
            || order.get("removal_locked_until") != Some(&Value::Null)
            || order["known_execution"] != json!([]) || order["accounting"]["loss_latched"] != false {
            return Err(Refusal::UnknownOccupancy);
        }
        Ok(())
    }
}

fn check_review_binding(batch: &Value, started: &Value, events: &[Value]) -> Result<(),Refusal> {
    let producer=&batch["producer"];
    exact(producer,&["candidate_identity","reader_sha256","artifacts_sha256"])?;
    digest(&producer["reader_sha256"])?;
    let sources=&batch["sources"];
    if producer["candidate_identity"]!=started["candidate_identity"] || producer["artifacts_sha256"]!=sources[13]["sha256"]
        || batch["route"]!=incident_route(&crate::service::predict_fun::MAINNET) {
        return Err(Refusal::ApprovalDrift);
    }
    let reads=batch["reads"].as_array().filter(|rows|rows.len()==2).ok_or(Refusal::ApprovalDrift)?;
    let contribution_sha=recovery_sha(&batch["contributions"])?;
    for (index,read) in reads.iter().enumerate() {
        exact(read,&["started_at","finished_at","raw_sha256","business_facts_sha256","contributions_sha256"])?;
        digest(&read["business_facts_sha256"])?;
        if read["raw_sha256"]!=sources[8+index*2]["sha256"] || read["contributions_sha256"]!=contribution_sha
            || utc(&read["started_at"])? >= utc(&read["finished_at"])? {
            return Err(Refusal::ApprovalDrift);
        }
    }
    let event=events.get(81).ok_or(Refusal::ApprovalDrift)?;
    if utc(&reads[0]["finished_at"])? >= utc(&reads[1]["started_at"])?
        // Reservation follows observe and precedes verify; dispatch is later.
        || utc(&reads[0]["finished_at"])? > utc(&started["started_at"])?
        || utc(&reads[1]["started_at"])? < utc(&started["started_at"])?
        || utc(&reads[1]["finished_at"])? > utc(&events[0]["event_time"])?
        || reads[0]["started_at"] != "2026-12-08T15:28:29.295Z" || reads[0]["finished_at"] != "2026-12-08T15:30:02.080Z"
        || reads[1]["started_at"] != "2026-12-08T15:30:02.747Z" || reads[1]["finished_at"] != "2026-12-08T15:31:21.810Z"
        || reads[0]["business_facts_sha256"]!=reads[1]["business_facts_sha256"]
        || batch["cut"]!=json!({"accepted_seq":82,"event_time":event["event_time"],
            "accounting":event["accounting"],"read_finished_at":reads[1]["finished_at"]}) {
        return Err(Refusal::ApprovalDrift);
    }
    Ok(())
}

/// Compare the independent declaration and event reconstruction, never a prefix by count alone.
pub(in crate::service::predict_fun::account) fn check_incident_partition(
    batch: &Value, historical: &[String], declared: &[String], unresolved: &Value,
) -> Result<(), Refusal> {
    let [incident] = unresolved.as_array().ok_or(Refusal::ApprovalDrift)?.as_slice() else {
        return Err(Refusal::ApprovalDrift);
    };
    let (last, prefix) = declared.split_last().ok_or(Refusal::ApprovalDrift)?;
    if historical.len() != 50 || historical != prefix || batch["H"] != json!(historical)
        || batch["D"] != json!(declared) || batch["A"] != *incident
        || incident["signed_hash"] != last.as_str() || incident["send_permit_seq"] != 87
        || incident["known_execution"] != json!([]) || incident["accounting"]["loss_latched"] != false {
        return Err(Refusal::ApprovalDrift);
    }
    let mut seen = std::collections::HashSet::new();
    for hash in declared {
        super::super::validate_order_hash(hash).map_err(|_| Refusal::ApprovalDrift)?;
        if !seen.insert(hash.to_ascii_lowercase()) { return Err(Refusal::ApprovalDrift); }
    }
    Ok(())
}

/// Recheck the two historical Q1 groups without attributing token balances to individual orders.
pub(in crate::service::predict_fun::account) fn check_historical_contributions(
    contributions: &Value,
) -> Result<(), Refusal> {
    exact(contributions, &["settled_zero", "retired_history_claims"])?;
    let mut seen = std::collections::HashSet::new();
    for (key, count) in [("settled_zero", 27), ("retired_history_claims", 13)] {
        let rows = contributions[key].as_array().filter(|rows| rows.len() == count)
            .ok_or(Refusal::ApprovalDrift)?;
        let mut keys = vec!["token", "market_id", "condition_id", "yes_token", "no_token",
            "inventory_atoms", "chain_inventory_atoms", "oracle_status", "trading_status",
            "outcome_status", "payout_millionths"];
        let claimed = key == "retired_history_claims";
        if claimed { keys.push("claim_atoms"); }
        let mut previous = None;
        for row in rows {
            exact(row, &keys)?;
            let token = decimal(&row["token"])?;
            let yes = decimal(&row["yes_token"])?;
            let no = decimal(&row["no_token"])?;
            let quantity = decimal(&row["inventory_atoms"])?;
            let chain = decimal(&row["chain_inventory_atoms"])?;
            let payout = row["payout_millionths"].as_u64().ok_or(Refusal::ApprovalDrift)?;
            let condition = row["condition_id"].as_str().and_then(|v| v.strip_prefix("0x"))
                .ok_or(Refusal::ApprovalDrift)?;
            if previous.is_some_and(|value| value >= token) || !seen.insert(token)
                || yes == no || (token != yes && token != no) || quantity.is_zero()
                || !valid_digest(condition) || condition.bytes().all(|byte| byte == b'0')
                || row["market_id"].as_u64().unwrap_or_default() == 0
                || row["oracle_status"] != "RESOLVED" || row["trading_status"] != "CLOSED"
                || !matches!(row["outcome_status"].as_str(), Some("WON" | "LOST")) {
                return Err(Refusal::ApprovalDrift);
            }
            previous = Some(token);
            if claimed {
                let expected = match payout {
                    500000 => quantity / U256::from(2),
                    1000000 if row["outcome_status"] == "WON" => quantity,
                    _ => return Err(Refusal::ApprovalDrift),
                };
                if !chain.is_zero() || decimal(&row["claim_atoms"])? != expected {
                    return Err(Refusal::ApprovalDrift);
                }
            } else if payout != 0 || row["outcome_status"] != "LOST" || (!chain.is_zero() && chain != quantity) {
                return Err(Refusal::ApprovalDrift);
            }
        }
    }
    Ok(())
}

impl ValidatedCurrentTakeover {
    /// Decode I without granting source authority; native must still reopen all sources.
    pub(in crate::service::predict_fun::account) fn bind_recovery(
        mut self, input: &Value, expected_business: Option<&Value>,
    ) -> Result<Self, Refusal> {
        exact(input, &["schema_version", "safety_facts_sha256", "binding", "candidate_identity",
            "predecessor", "source_root", "sources", "accepted_seq", "unresolved"])?;

        let read_only = self.safety["schema_version"] == "btc5m-restart-safety-facts/4";
        if read_only && (self.incident_final.is_some() != expected_business.is_some()
            || self.incident_final.as_ref().is_some_and(|outer| outer["recovery_input"] != *input
                || Some(&outer["recovery_facts_sha256"]) != expected_business)) { return Err(Refusal::ApprovalDrift); }
        let version = if read_only { "btc5m-unknown-recovery-input/2" } else { "btc5m-unknown-recovery-input/1" };
        if input["schema_version"] != version
            || recovery_canonical(input)?.len() > 32768 || input["binding"] != self.binding
            || input["safety_facts_sha256"] != recovery_sha(&self.safety)? {
            return Err(Refusal::ApprovalDrift);
        }
        let predecessor = &input["predecessor"];
        exact(predecessor, &["old_run_id", "old_risk_window_id", "old_authorization_ref",
            "old_candidate_digest", "old_activation_sha256", "old_guard_sha256"])?;
        for key in OLD { if predecessor[*key] != self.safety[*key] { return Err(Refusal::ApprovalDrift); } }
        digest(&predecessor["old_guard_sha256"])?;
        let candidate = &input["candidate_identity"];

        exact(candidate, &["main_head", "bot_head", "binary_sha256", "files"])?;
        for key in ["main_head", "bot_head"] {
            let head = candidate[key].as_str().ok_or(Refusal::ApprovalDrift)?;
            if head.len() != 40 || !head.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
                return Err(Refusal::ApprovalDrift);
            }
        }
        digest(&candidate["binary_sha256"])?;
        if candidate["binary_sha256"] != self.binding["candidate_identity"]["binary_sha256"] {
            return Err(Refusal::ApprovalDrift);
        }
        let files = candidate["files"].as_object().filter(|files| !files.is_empty()).ok_or(Refusal::ApprovalDrift)?;
        for (path, sha) in files { recovery_path(path)?; digest(sha)?; }
        recovery_path(input["source_root"].as_str().ok_or(Refusal::ApprovalDrift)?)?;
        if read_only {
            let approval = &self.safety["read_approval"];
            if approval["pre_read_identity_sha256"] != sha256_hex(&old_recovery_source_canonical(candidate)?)
                || approval["source_root"] != input["source_root"]
                || approval["old_guard_sha256"] != predecessor["old_guard_sha256"] {
                return Err(Refusal::ApprovalDrift);
            }
        }
        let sources = input["sources"].as_array().filter(|sources| sources.len() == 8).ok_or(Refusal::ApprovalDrift)?;

        let mut roles = std::collections::HashSet::new();
        for source in sources {
            exact(source, &["role", "path", "sha256"])?;
            let role = source["role"].as_str().ok_or(Refusal::ApprovalDrift)?;
            if !["started", "public_config", "live_context", "ended", "events", "stop_output", "source_pins", "old_activation"].contains(&role)
                || !roles.insert(role) { return Err(Refusal::ApprovalDrift); }
            recovery_path(source["path"].as_str().ok_or(Refusal::ApprovalDrift)?)?;
            digest(&source["sha256"])?;
        }
        let declared = self.safety["declared_orders"].as_array().unwrap().iter()
            .map(|value| value.as_str().unwrap().to_owned()).collect::<Vec<_>>();
        let constraints = RecoveryConstraints::from_rows(&input["unresolved"], &declared,
            input["accepted_seq"].as_u64().ok_or(Refusal::ApprovalDrift)?)?;
        if let Some(expected) = expected_business { digest(expected)?; }
        self.recovery = Some(RecoveryBinding { input: input.clone(), constraints,
            expected_business_sha256: expected_business.map(|value| value.as_str().unwrap().to_owned()) });
        Ok(self)
    }

    pub(in crate::service::predict_fun::account) fn recovery(&self) -> Option<&RecoveryBinding> { self.recovery.as_ref() }
    pub(in crate::service::predict_fun::account) fn safety(&self) -> &Value { &self.safety }

    /// Verify S4's reopened 08/20 bytes and the received C, not caller-asserted equality.
    /// This does not qualify the batch, read a guard DB, or grant startup authority.
    pub(in crate::service::predict_fun::account) fn check_read_approval_sources(
        &self, sources: &std::collections::BTreeMap<String, Vec<u8>>,
    ) -> Result<Value, Refusal> {
        if self.safety["schema_version"] != "btc5m-restart-safety-facts/4" { return Err(Refusal::ApprovalDrift); }
        check_read_approval(&self.safety, &self.binding)?;
        let recovery = self.recovery.as_ref().ok_or(Refusal::ApprovalDrift)?;
        let input = &recovery.input;
        let root = input["source_root"].as_str().ok_or(Refusal::ApprovalDrift)?;
        let approval = &self.safety["read_approval"];
        if input["schema_version"] != "btc5m-unknown-recovery-input/2"
            || input["binding"] != self.binding || input["safety_facts_sha256"] != recovery_sha(&self.safety)?
            || approval["pre_read_identity_sha256"] != sha256_hex(&old_recovery_source_canonical(&input["candidate_identity"])?)
            || approval["source_root"] != root || approval["old_guard_sha256"] != input["predecessor"]["old_guard_sha256"] {
            return Err(Refusal::ApprovalDrift);
        }
        for row in input["sources"].as_array().ok_or(Refusal::ApprovalDrift)? {
            let role = row["role"].as_str().ok_or(Refusal::ApprovalDrift)?;
            let bytes = sources.get(role).ok_or(Refusal::ApprovalDrift)?;
            let path = row["path"].as_str().ok_or(Refusal::ApprovalDrift)?;
            let limit = if ["live_context","ended","old_activation"].contains(&role) { 65536 } else { 1048576 };
            if bytes.len() > limit || sources.get(path) != Some(bytes) || sha256_hex(bytes) != row["sha256"] {
                return Err(Refusal::ApprovalDrift);
            }
        }
        for row in self.safety["source_evidence_sha256"].as_array().ok_or(Refusal::ApprovalDrift)? {
            let path = format!("{root}/{}", row["path"].as_str().ok_or(Refusal::ApprovalDrift)?);
            let bytes = sources.get(&path).ok_or(Refusal::ApprovalDrift)?;
            let limit = if row["path"] == "old-activation.json" { 65536 } else { 1048576 };
            if bytes.len() > limit || sha256_hex(bytes) != row["sha256"] { return Err(Refusal::ApprovalDrift); }
        }
        let activation = sources.get(&format!("{root}/old-activation.json")).ok_or(Refusal::ApprovalDrift)?;
        let activation_row = input["sources"].as_array().ok_or(Refusal::ApprovalDrift)?.iter()
            .find(|row| row["role"] == "old_activation").ok_or(Refusal::ApprovalDrift)?;
        if activation_row["path"] != format!("{root}/old-activation.json")
            || sources.get("old_activation") != Some(activation)
            || sha256_hex(activation) != self.safety["old_activation_sha256"] {
            return Err(Refusal::ApprovalDrift);
        }
        let operator = sources.get(&format!("{root}/operator.json")).ok_or(Refusal::ApprovalDrift)?;
        let text = std::str::from_utf8(operator).map_err(|_| Refusal::ApprovalDrift)?;
        let operator = crate::config::run_parameters::strict_value(text).map_err(|_| Refusal::ApprovalDrift)?;
        exact(&operator, &["read_approval","batch"])?;
        if operator["read_approval"] != *approval || recovery_sha(&operator["batch"])? != approval["batch_sha256"]
            || recovery_canonical(&operator)? != text.as_bytes() {
            return Err(Refusal::ApprovalDrift);
        }
        Ok(operator["batch"].clone())
    }

    /// 01–07 are direct reads; 09–19 are bound by the independent review, never reopened here.
    pub(in crate::service::predict_fun::account) fn check_batch_sources(
        &self, batch: &Value, sources: &std::collections::BTreeMap<String, Vec<u8>>,
    )
        -> Result<(), Refusal> {
        exact(batch, &["old_target", "producer", "account_identity", "deployment_id", "asset", "route",
            "sources", "reads", "H", "contributions", "cut", "D", "A"])?;
        let input = &self.recovery.as_ref().ok_or(Refusal::ApprovalDrift)?.input;
        let old = &batch["old_target"];
        exact(old, &OLD[..4])?;
        if OLD[..4].iter().any(|key| old[*key] != self.safety[*key])
            || ["account_identity", "deployment_id", "asset"].iter().any(|key| batch[*key] != self.safety[*key])
            || old["old_run_id"] != "btc5m-live-20261208-232827" || input["accepted_seq"] != 87 {
            return Err(Refusal::ApprovalDrift);
        }
        let base = "2026-12-08-btc5m-controlled-paper/evidence";
        let run = "btc5m-live-20261208-232827";
        let launch = format!("{base}/launch-attempts/{run}");
        let paths = [
            format!("{base}/{run}/started.json"), format!("{base}/{run}/public-config.json"),
            format!("{base}/{run}/live-context.json"), format!("{base}/{run}/ended.json"),
            format!("{base}/{run}/events.jsonl"), format!("{base}/{run}/stop-output.json"),
            format!("{base}/232827-root-cause-reviewed-source-pins.json"),
            format!("{launch}/account-read-config.json"), format!("{launch}/reconciliation-pass-1.json"),
            format!("{launch}/attempt-reserved.json"), format!("{launch}/reconciliation-pass-2.json"),
            format!("{launch}/reconciliation.json"), format!("{base}/{run}-takeover/monitor-153204624408.json"),
            "2026-12-08-btc5m-reusable-restart/evidence/artifacts.json".to_owned(),
            format!("{launch}/launch-dispatch.json"), format!("{launch}/barrier-before-rotation.json"),
            format!("{launch}/superseded-activation.json"), format!("{launch}/barrier-rotation.json"),
        ];
        let rows = batch["sources"].as_array().filter(|rows| rows.len() == paths.len())
            .ok_or(Refusal::ApprovalDrift)?;
        let root = input["source_root"].as_str().ok_or(Refusal::ApprovalDrift)?;
        let direct = input["sources"].as_array().ok_or(Refusal::ApprovalDrift)?;
        let mut total = 0u64;
        for name in ["old-activation.json", "operator.json"] {
            let path = format!("{root}/{name}");
            recovery_path(&path)?;
            total += sources.get(&path).ok_or(Refusal::ApprovalDrift)?.len() as u64;
        }
        let mut roles = std::collections::HashSet::new();
        let direct_roles = ["started", "public_config", "live_context", "ended", "events", "stop_output", "source_pins"];
        for (index, (row, path)) in rows.iter().zip(paths).enumerate() {
            exact(row, &["role", "path", "sha256", "bytes"])?;
            digest(&row["sha256"])?;
            let role = row["role"].as_str().filter(|s| !s.is_empty()).ok_or(Refusal::ApprovalDrift)?;
            let length = row["bytes"].as_u64().ok_or(Refusal::ApprovalDrift)?;
            let limit = match index {
                1 | 7 | 13 => 131072,
                2 | 3 | 9 | 14..=17 => 65536,
                _ => 1048576,
            };
            if row["path"] != path || !roles.insert(role) || !(1..=limit).contains(&length) {
                return Err(Refusal::ApprovalDrift);
            }
            total = total.checked_add(length).filter(|sum| *sum <= 4194304).ok_or(Refusal::ApprovalDrift)?;
            if let Some(expected) = direct_roles.get(index) {
                if role != *expected { return Err(Refusal::ApprovalDrift); }
                let source = direct.iter().find(|source| source["role"] == role).ok_or(Refusal::ApprovalDrift)?;
                if source["path"] != path || source["sha256"] != row["sha256"]
                    || sources.get(&path).is_none_or(|bytes| bytes.len() as u64 != length) {
                    return Err(Refusal::ApprovalDrift);
                }
            }
        }
        let reviewed = ["account-read-config.json", "reconciliation-pass-1.json", "attempt-reserved.json",
            "reconciliation-pass-2.json", "reconciliation.json", "monitor", "artifacts", "launch-dispatch.json",
            "barrier-before-rotation.json", "superseded-activation.json", "barrier-rotation.json"];
        let lengths = [2415,49501,1155,49416,38107,4253,18720,5835,628,1068,130];
        for ((row,role),length) in rows[7..].iter().zip(reviewed).zip(lengths) {
            if row["role"]!=role || row["bytes"]!=length { return Err(Refusal::ApprovalDrift); }
        }
        if rows[12]["sha256"] != "586d46d31b8a1eb20940d6cbb2f528a403c9ba0cd667a2281e1a12736fedbe9d"
            || rows[13]["sha256"] != "d37bcc7890cf362becd47b45bf11685ce802a3afce96e77a9515b6d0e963ef5d" {
            return Err(Refusal::ApprovalDrift);
        }
        Ok(())
    }

    /// Re-derive the bounded predecessor facts from reopened, raw source bytes.
    /// The guard digest remains a locked Python/CAS fact, not a claimed DB read here.
    pub(in crate::service::predict_fun::account) fn check_recovery_sources(
        &self, sources: &std::collections::BTreeMap<String, Vec<u8>>,
    ) -> Result<Option<IncidentHistory>, Refusal> {
        let binding = self.recovery.as_ref().ok_or(Refusal::ApprovalDrift)?;
        let input = &binding.input;
        let read_only = self.safety["schema_version"] == "btc5m-restart-safety-facts/4";
        let batch = if read_only {
            let batch = self.check_read_approval_sources(sources)?;
            self.check_batch_sources(&batch, sources)?;
            Some(batch)
        } else { None };
        let parse = |bytes: &[u8]| -> Result<Value, Refusal> {
            let text = std::str::from_utf8(bytes).map_err(|_| Refusal::ApprovalDrift)?;
            crate::config::run_parameters::strict_value(text).map_err(|_| Refusal::ApprovalDrift)
        };
        let role = |name: &str| -> Result<Value, Refusal> {
            parse(sources.get(name).ok_or(Refusal::ApprovalDrift)?)
        };
        let started = role("started")?;
        let public = role("public_config")?;
        let context = role("live_context")?;
        let ended = role("ended")?;
        let activation = role("old_activation")?;
        exact(&started, &["schema_version", "strategy_contract", "run_id", "risk_window_id", "authorization_ref",
            "account_identity", "asset_units", "started_at", "deadline_at", "operations_mode",
            "recovery_policy", "cash_recovery_policy", "candidate_identity", "public_config_identity"])?;
        exact(&context, &["schema_version", "run_id", "risk_window_id", "authorization_ref",
            "account_identity", "asset_units", "started_at", "deadline_at", "operations_mode",
            "candidate_digest", "gas_policy", "recovery_policy", "cash_recovery_policy"])?;
        let digest = verify_recovery_producer(&started, &role("source_pins")?)?;

        let old_run = self.safety["old_run_id"].as_str().ok_or(Refusal::ApprovalDrift)?;
        if started["run_id"] != old_run || ended["run_id"] != old_run
            || started["account_identity"] != self.safety["account_identity"]
            || context["candidate_digest"] != digest || self.safety["old_candidate_digest"] != digest
            || started["asset_units"]["collateral_symbol"] != self.safety["asset"]["collateral_symbol"]
            || started["asset_units"]["collateral_decimals"] != self.safety["asset"]["collateral_decimals"]
            || started["account_identity"]["chain_id"] != self.safety["asset"]["chain_id"] {
            return Err(Refusal::ApprovalDrift);
        }
        for key in ["run_id", "risk_window_id", "authorization_ref"] {
            if started[key] != self.safety[format!("old_{key}")] || context[key] != started[key] {
                return Err(Refusal::ApprovalDrift);
            }
        }
        for key in ["account_identity", "asset_units", "started_at", "deadline_at", "operations_mode",
            "recovery_policy", "cash_recovery_policy"] {
            if context[key] != started[key] { return Err(Refusal::ApprovalDrift); }
        }
        if started["schema_version"] != "btc5m-controlled-live.v1"
            || started["strategy_contract"] != "phase1_net_shares"
            || context["schema_version"] != "btc5m-live-context/1"
            || context["recovery_policy"] != "COLD_START_REFUSE" || context["cash_recovery_policy"] != "MANUAL_PAUSE" {
            return Err(Refusal::ApprovalDrift);
        }
        let identity = &started["public_config_identity"];


        exact(identity, &["sha256", "initial_cash", "max_order_usd", "max_market_usd", "max_total_usd", "max_loss_usd"])?;

        if identity["sha256"] != sha256_hex(&old_recovery_source_canonical(&public)?)
            || identity["initial_cash"] != public["controlled_run"]["budget_usdt"] {
            return Err(Refusal::ApprovalDrift);
        }
        for key in ["max_order_usd", "max_market_usd", "max_total_usd", "max_loss_usd"] {

            if identity[key] != public["strategies"]["limits"][key] { return Err(Refusal::ApprovalDrift); }
        }
        exact(&activation, &["schema_version", "authorization_ref", "risk_window_id", "operations_mode",
            "account_identity", "not_before", "deadline_at", "candidate_digest", "storage_binding", "gas_policy", "takeover_ref"])?;
        if activation["schema_version"] != "btc5m-live-activation/1"
            || activation["storage_binding"]["deployment_id"] != self.safety["deployment_id"] {
            return Err(Refusal::ApprovalDrift);
        }
        id(&activation["takeover_ref"])?;
        let storage = &activation["storage_binding"];
        exact(storage, &["deployment_id", "database", "collection", "credential_env", "endpoint_id"])?;
        exact(&storage["endpoint_id"], &["scheme", "hosts", "replica_set", "tls"])?;
        if storage["database"] != "tradingagents" || storage["collection"] != "07_trading_btc5m_live_guard"
            || storage["credential_env"] != "YQUANT_BTC5M_GUARD_MONGO_URI"
            || !["mongodb", "mongodb+srv"].iter().any(|scheme| storage["endpoint_id"]["scheme"] == *scheme)
            || storage["endpoint_id"]["tls"].as_bool().is_none()
            || storage["endpoint_id"]["hosts"].as_array().is_none_or(|hosts| hosts.is_empty()
                || hosts.iter().any(|host| host.as_str().is_none_or(|host| host.is_empty() || host.contains('@')))) {
            return Err(Refusal::ApprovalDrift);
        }
        for key in ["authorization_ref", "risk_window_id", "operations_mode", "account_identity",
            "deadline_at", "candidate_digest", "gas_policy"] {
            if activation[key] != context[key] { return Err(Refusal::ApprovalDrift); }
        }
        let start = utc(&started["started_at"])?;
        let deadline = utc(&activation["deadline_at"])?;
        if utc(&activation["not_before"])? > start || start >= deadline
            || public["controlled_run"]["duration_seconds"].as_i64() != Some((deadline-start).num_seconds()) {
            return Err(Refusal::ApprovalDrift);
        }
        let rows = input["sources"].as_array().ok_or(Refusal::ApprovalDrift)?;


        let root = input["source_root"].as_str().ok_or(Refusal::ApprovalDrift)?;
        let mut directory = None;
        for (name, filename) in [("started","started.json"),("public_config","public-config.json"),
            ("live_context","live-context.json"),("ended","ended.json"),("events","events.jsonl")] {
            let row = rows.iter().find(|row| row["role"] == name).ok_or(Refusal::ApprovalDrift)?;
            let path = std::path::Path::new(row["path"].as_str().ok_or(Refusal::ApprovalDrift)?);
            let parent = path.parent().ok_or(Refusal::ApprovalDrift)?;
            if path.file_name().and_then(|name| name.to_str()) != Some(filename)
                || parent.file_name().and_then(|name| name.to_str()) != Some(old_run)
                || directory.as_ref().is_some_and(|expected| expected != parent) {
                return Err(Refusal::ApprovalDrift);
            }
            directory = Some(parent.to_path_buf());
        }
        let directory = directory.ok_or(Refusal::ApprovalDrift)?;
        for (name, expected) in [("stop_output", directory.join("stop-output.json")),
            ("source_pins", directory.parent().ok_or(Refusal::ApprovalDrift)?.join("232827-root-cause-reviewed-source-pins.json")),
            ("old_activation", std::path::Path::new(root).join("old-activation.json"))] {
            let row = rows.iter().find(|row| row["role"] == name).ok_or(Refusal::ApprovalDrift)?;
            if row["path"].as_str() != expected.to_str() { return Err(Refusal::ApprovalDrift); }
        }
        let activation_bytes = sources.get("old_activation").ok_or(Refusal::ApprovalDrift)?;


        if sha256_hex(activation_bytes) != self.safety["old_activation_sha256"] { return Err(Refusal::ApprovalDrift); }
        let mut activation_in_safety = false;
        for source in self.safety["source_evidence_sha256"].as_array().ok_or(Refusal::ApprovalDrift)? {
            let path = format!("{root}/{}", source["path"].as_str().ok_or(Refusal::ApprovalDrift)?);
            let bytes = sources.get(&path).ok_or(Refusal::ApprovalDrift)?;
            if sha256_hex(bytes) != source["sha256"] { return Err(Refusal::ApprovalDrift); }
            activation_in_safety |= path == format!("{root}/old-activation.json");
        }
        if !activation_in_safety { return Err(Refusal::ApprovalDrift); }
        let events_bytes = sources.get("events").ok_or(Refusal::ApprovalDrift)?;


        if !events_bytes.ends_with(b"\n") { return Err(Refusal::ApprovalDrift); }
        let events = events_bytes.split_inclusive(|byte| *byte == b'\n').map(|line| {
            if line.len() + "BTC5M_EVENT ".len() > 65536 { return Err(Refusal::ApprovalDrift); }
            parse(line)
        }).collect::<Result<Vec<_>,_>>()?;
        if events.len() as u64 != input["accepted_seq"].as_u64().ok_or(Refusal::ApprovalDrift)?
            || events.iter().any(|event| utc(&event["event_time"]).map_or(true, |time| time < start)) {
            return Err(Refusal::ApprovalDrift);
        }
        let historical: Vec<String> = serde_json::from_value(public["manual_restart_1d6a"]["declared_orders"].clone())
            .map_err(|_| Refusal::ApprovalDrift)?;
        let (declared, unresolved) = derive_recovery_constraints(&events, &role("stop_output")?, &ended, &historical)?;
        if json!(declared) != self.safety["declared_orders"] || unresolved != input["unresolved"] {
            return Err(Refusal::ApprovalDrift);
        }
        if let Some(batch) = batch {

            check_incident_partition(&batch, &historical, &declared, &unresolved)?;
            check_historical_contributions(&batch["contributions"])?;
            check_review_binding(&batch,&started,&events)?;
            // The dual read measured collateral. A reservation or accounting.cash is
            // not an observed transfer. No accepted execution can bridge a mismatch.
            let old_cash = decimal(&public["manual_restart_1d6a"]["cash_atoms"])?;
            let mut last_observed = utc(&batch["reads"][1]["finished_at"])?;
            for event in &events {
                let accounting = &event["accounting"];
                if accounting["status"] == "COMPLETE" {
                    let amount = |key: &str| -> Result<i128, Refusal> {
                        let raw = accounting[key].as_str().ok_or(Refusal::ApprovalDrift)?;
                        raw.parse::<i128>().ok().filter(|n| n.to_string() == raw).ok_or(Refusal::ApprovalDrift)
                    };
                    let cash = amount("cash")?;
                    let reserved = amount("reserved")?;
                    let cost = amount("cost")?;
                    let realized = amount("realized")?;
                    let pnl = amount("net_pnl")?;
                    let base = cash.checked_sub(realized).and_then(|v| v.checked_add(cost)).ok_or(Refusal::ApprovalDrift)?;
                    if base <= 0 || reserved < 0 || cost < 0 || amount("available")? < 0
                        || amount("available")? > cash.checked_sub(reserved).ok_or(Refusal::ApprovalDrift)?.max(0)
                        || realized.checked_add(amount("unrealized")?) != Some(pnl)
                        || base.checked_add(pnl) != Some(amount("nav")?) {
                        return Err(Refusal::UnknownOccupancy);
                    }
                }
                if event["event_kind"] != "reconciliation" { continue; }
                let measured = &event["payload"];
                let at = utc(&measured["checked_at"])?;
                if measured["complete"] != true || measured["foreign_risk"] != false
                    || measured["open_hashes"] != json!([]) || measured["positions"] != json!([])
                    || decimal(&measured["collateral_atoms"])? != old_cash || at < last_observed
                    || at > utc(&event["event_time"])? {
                    return Err(Refusal::UnknownOccupancy);
                }
                last_observed = at;
            }
            return Ok(Some(IncidentHistory { input_sha: recovery_sha(input)?, batch, first_visible: None,
                old_cash, last_observed, first_changes: None, first_coverage: None }));
        }
        Ok(None)
    }

    pub(in crate::service::predict_fun::account) fn incident_final(&self) -> Option<&Value> {
        self.incident_final.as_ref()
    }

    /// A single declaration covers both known facts and bounded residual risk.
    /// It is never a replacement for a missing native read or an authority lookup.
    pub(in crate::service::predict_fun::account) fn check_confirmation(
        &self, confirmation: &Value, permission: &Value, first_sha: &str,
        finished: DateTime<Utc>, changes: &Value, now: DateTime<Utc>,
    ) -> Result<(),Refusal> {
        let outer = self.incident_final().ok_or(Refusal::ApprovalDrift)?;
        let input = &self.recovery().ok_or(Refusal::ApprovalDrift)?.input;
        let read = &self.safety["read_approval"];
        exact(confirmation,&["subject","authority_ref","binding","input_sha256","first_read_sha256",
            "facts_sha256","cash_atoms","budget_atoms","loss_policy","known_operations","no_known_obligations",
            "accepted_risks","confirmed_at","expires_at"])?;
        exact(permission,&["subject","authority_ref","binding","input_sha256","first_read_sha256",
            "confirmation_sha256","scope","not_before","expires_at"])?;
        for item in [confirmation,permission] {
            id(&item["subject"])?;
            id(&item["authority_ref"])?;
            digest(&item["first_read_sha256"])?;
            if item["binding"] != self.binding || item["input_sha256"] != recovery_sha(input)?
                || item["first_read_sha256"] != first_sha { return Err(Refusal::ApprovalDrift); }
            if now >= utc(&item["expires_at"])? { return Err(Refusal::ApprovalExpired); }
        }
        let confirmed = utc(&confirmation["confirmed_at"])?;
        let authorized = utc(&permission["not_before"])?;
        let start = utc(&outer["started_at"])?;
        self.check_time(now)?;
        if finished < utc(&read["not_before"])? || finished > confirmed || confirmed > authorized
            || authorized > start || start > now || now >= utc(&outer["deadline_at"])? {
            return Err(Refusal::ApprovalExpired);
        }
        if confirmation["facts_sha256"] != outer["recovery_facts_sha256"]
            || ["cash_atoms","budget_atoms","loss_policy"].iter().any(|k|confirmation[*k]!=outer[*k])
            || !changes.is_array() || confirmation["known_operations"] != *changes
            || confirmation["no_known_obligations"] != true
            || permission["scope"] != "ONE_FINAL_VERIFY_AND_SINGLE_DISPATCH"
            || permission["confirmation_sha256"] != outer["confirmation_sha256"]
            || recovery_sha(confirmation)? != outer["confirmation_sha256"]
            || recovery_sha(permission)? != outer["launch_permission_sha256"] {
            return Err(Refusal::ApprovalDrift);
        }
        let risks = &confirmation["accepted_risks"];
        if risks != &json!({"account_identity":self.safety["account_identity"],"batch_sha256":read["batch_sha256"],
            "risk_window_id":self.binding["risk_window_id"],"window_only":true,"not_exhaustive":true,
            "nonzero_loss_possible":true,"reserve_and_stop_not_loss_caps":true,"stop_and_escalate":true,
            "available_discrepancy":"REDUCED_SPENDABLE","hidden_freeze_or_settlement":"FUNDS_UNAVAILABLE",
            "late_h_a_fill_fee_or_settlement":"CASH_OR_INVENTORY_CHANGE"}) {
            return Err(Refusal::ApprovalDrift);
        }
        Ok(())
    }

    /// Validate the embedded first-slot details, not just a caller's result hashes.
    pub(in crate::service::predict_fun::account) fn check_first_preparation(
        &self, first:&Value, attempt:&Value, proof:&IncidentHistory,
    ) -> Result<(),Refusal> {
        let outer=self.incident_final().ok_or(Refusal::ApprovalDrift)?;
        let prep=&first["restart_preparation"];
        exact(first,&["schema_version","read_only","venue","account_identity","account","reconciliation","observation","restart_preparation"])?;
        exact(&first["reconciliation"],&["declared_orders","positions_match_history","complete"])?;
        exact(&first["account"],&["collateral_atoms","gas_atoms","positions","open_orders","positions_explained",
            "settled_zero","claimed_win","pagination_complete"])?;
        let identity=&first["account_identity"];
        exact(identity,&["chain_id","account_mode","trading_address","signer_address"])?;
        if first["schema_version"]!="btc5m-reconciliation-read.v2" || first["read_only"]!=true
            || first["venue"]!="predict_fun" || identity["chain_id"]!=56 || identity["account_mode"]!="predict-account"
            || ["trading_address","signer_address"].iter().any(|&key|identity[key].as_str().is_none_or(|address|
                !address.eq_ignore_ascii_case(self.safety["account_identity"][key].as_str().unwrap_or_default()))) {
            return Err(Refusal::ApprovalDrift);
        }
        let record=&attempt["restart_preparation"];
        exact(prep,&["schema_version","phase","approval_cash_checked","intent_sha256","context_sha256",
            "safety_facts_sha256","current_takeover_facts","current_takeover_facts_sha256","recovery_result",
            "recovery_result_sha256","business_facts","observation_evidence"])?;
        exact(record,&["schema_version","intent_sha256","context_sha256","safety_facts_sha256","source_evidence_sha256",
            "first_read_sha256","current_takeover_facts_sha256","candidate_identity","old_guard_sha256","old_activation_sha256",
            "recovery_input_sha256","recovery_facts_sha256","recovery_result_sha256","confirmation_sha256",
            "launch_permission_sha256","confirmation_file"])?;
        exact(&record["confirmation_file"],&["dev","ino"])?;
        let partition: Vec<_> = proof.batch["D"].as_array().ok_or(Refusal::ApprovalDrift)?
            .iter().enumerate().map(|(index,hash)| json!([hash,if index<50 {"H"} else {"A"}])).collect();
        let business=&prep["business_facts"];
        let evidence=&prep["observation_evidence"];
        let result=&prep["recovery_result"];
        let facts=&prep["current_takeover_facts"];
        let context=json!({"kind":"btc5m-startup-observation/4","intent_sha256":self.safety["read_approval"]["intent_sha256"],
            "binding":self.binding,"safety_facts":self.safety,"safety_facts_sha256":recovery_sha(&self.safety)?,
            "recovery_input":outer["recovery_input"]});
        if attempt["run_id"]!=self.run() || attempt["automatic_retry"]!=false || attempt["maximum_controller_invocations"]!=1
            || record["old_guard_sha256"]!=self.safety["read_approval"]["old_guard_sha256"]
            || record["source_evidence_sha256"]!=self.safety["source_evidence_sha256"]
            || ["old_activation_sha256","candidate_identity","recovery_input_sha256","recovery_facts_sha256",
                "confirmation_sha256","launch_permission_sha256","current_takeover_facts_sha256"].iter().any(|k|record[*k]!=outer[*k])
            || ["schema_version","intent_sha256","context_sha256","safety_facts_sha256","current_takeover_facts_sha256",
                "recovery_result_sha256"].iter().any(|k|record[*k]!=prep[*k])
            || prep["schema_version"]!="btc5m-unknown-recovery-preparation/2" || prep["phase"]!="OBSERVATION"
            || prep["approval_cash_checked"]!=false || prep["intent_sha256"]!=context["intent_sha256"]
            || prep["context_sha256"]!=recovery_sha(&context)? || prep["safety_facts_sha256"]!=context["safety_facts_sha256"]
            || recovery_canonical(prep)?.len()>65536 || recovery_canonical(&context)?.len()>65536
            || recovery_canonical(result)?.len()>4096 || recovery_canonical(business)?.len()>32768
            || recovery_canonical(evidence)?.len()>32768 || first["account"]["pagination_complete"]!=true
            || first["reconciliation"]["complete"]!=true || first["reconciliation"]["positions_match_history"]!=true
            || first["reconciliation"]["declared_orders"]!=proof.batch["D"]
            || first["account"]["collateral_atoms"]!=outer["cash_atoms"]
            || facts["account_facts"]["collateral_atoms"]!=outer["cash_atoms"]
            || self.facts(facts["account_facts"].clone())? != *facts || recovery_sha(facts)?!=prep["current_takeover_facts_sha256"] {
            return Err(Refusal::ApprovalDrift);
        }
        self.check_recovery_facts(business)?;
        self.check_incident_evidence(evidence,business,proof)?;
        proof.check_cash_changes(&business["changes"],decimal(&first["account"]["collateral_atoms"])?)?;
        let observation = &first["observation"];
        let anchor = &evidence["block"];
        let number = anchor["number"].as_u64().ok_or(Refusal::ApprovalDrift)?;
        exact(observation,&["started_at","finished_at","chain_id","block_before","block_after","anchor_semantics"])?;
        let stamp = anchor["timestamp"].as_i64().ok_or(Refusal::ApprovalDrift)?;
        if observation["anchor_semantics"]!="NATIVE_FIXED_BLOCK_WITHIN_OBSERVED_RANGE" || observation["chain_id"]!=56
            || utc(&observation["started_at"])?<utc(&self.safety["not_before"])?
            || utc(&observation["finished_at"])?>=utc(&self.safety["expires_at"])? { return Err(Refusal::ApprovalDrift); }
        for key in ["block_before","block_after"] {
            let head = &observation[key];
            exact(head,&["number","hash","time_utc"])?;
            let time = utc(&head["time_utc"])?;
            if time.timestamp_subsec_nanos()!=0 || head["number"].as_u64().unwrap_or_default()==0
                || head["hash"].as_str().and_then(|s|s.parse::<alloy_primitives::B256>().ok()).is_none_or(|h|h.is_zero())
                || (head["number"]==number && time.timestamp()!=stamp)
                || (key=="block_before" && time.timestamp()>stamp) || (key=="block_after" && time.timestamp()<stamp) {
                return Err(Refusal::ApprovalDrift);
            }
        }
        if evidence["interval"]["start_ms"].as_i64().ok_or(Refusal::ApprovalDrift)? < utc(&observation["started_at"])?.timestamp_millis()
            || evidence["interval"]["end_ms"].as_i64().ok_or(Refusal::ApprovalDrift)? > utc(&observation["finished_at"])?.timestamp_millis()
            || number < observation["block_before"]["number"].as_u64().ok_or(Refusal::ApprovalDrift)?
            || number > observation["block_after"]["number"].as_u64().ok_or(Refusal::ApprovalDrift)?
            || ["block_before","block_after"].iter().any(|key| observation[*key]["number"]==number
                && observation[*key]["hash"]!=anchor["hash"]) { return Err(Refusal::ApprovalDrift); }
        let account = &facts["account_facts"];
        exact(account,&["gas_atoms","collateral_atoms","positions","open_orders","positions_explained","settled_zero","retired_history_claims"])?;
        if decimal(&account["gas_atoms"])?.is_zero() || decimal(&account["collateral_atoms"])?.is_zero()
            || account["positions_explained"]!=true || account["positions"]!=json!([]) || account["open_orders"]!=json!([]) {
            return Err(Refusal::ApprovalDrift);
        }
        for key in ["gas_atoms","positions","open_orders","positions_explained"] {
            if account[key] != first["account"][key] { return Err(Refusal::ApprovalDrift); }
        }
        for (key,projected) in [("settled_zero","settled_zero"),("retired_history_claims","claimed_win")] {
            if account[key]!=proof.batch["contributions"][key] { return Err(Refusal::ApprovalDrift); }
            let rows = account[key].as_array().ok_or(Refusal::ApprovalDrift)?;
            let values = first["account"][projected].as_array().ok_or(Refusal::ApprovalDrift)?;
            if rows.len()!=values.len() { return Err(Refusal::ApprovalDrift); }
            for (row,value) in rows.iter().zip(values) {
                let mut fields = vec!["token","market_id","oracle_status","trading_status","outcome_status","payout_millionths"];
                if projected=="claimed_win" { fields.extend(["inventory_atoms","claim_atoms"]); }
                exact(value,&fields)?;
                if fields.iter().any(|&key|row[key]!=value[key]) { return Err(Refusal::ApprovalDrift); }
            }
        }
        if evidence["phase"]!="OBSERVATION"
            || business["partition_sha256"]!=recovery_sha(&json!(partition))?
            || business["contributions_sha256"]!=recovery_sha(&proof.batch["contributions"])?
            || business["current_takeover_facts_sha256"]!=recovery_sha(facts)?
            || result!=&json!({"schema_version":"btc5m-unknown-recovery-result/2","input_sha256":proof.input_sha,
                "business_facts_sha256":recovery_sha(business)?,"current_takeover_facts_sha256":recovery_sha(facts)?,
                "observation_evidence_sha256":recovery_sha(evidence)?}) || recovery_sha(result)?!=prep["recovery_result_sha256"] {
            return Err(Refusal::ApprovalDrift);
        }
        Ok(())
    }

    /// Check the same ordered REST trace at production and when reopening slot one.
    pub(in crate::service::predict_fun::account) fn check_incident_evidence(&self, evidence:&Value,
        business:&Value, proof:&IncidentHistory) -> Result<(),Refusal> {
        let drift = Refusal::ApprovalDrift;
        let interval = &evidence["interval"];
        exact(evidence,&["schema_version","phase","input_sha256","business_facts_sha256","interval","block","requests","watermarks","sources"])?;
        if evidence["schema_version"]!="btc5m-unknown-recovery-observation/2"
            || !matches!(evidence["phase"].as_str(),Some("OBSERVATION"|"FINAL"|"SEED"))
            || (proof.first_changes.is_none() != (evidence["phase"]=="OBSERVATION"))
            || evidence["input_sha256"]!=proof.input_sha || evidence["business_facts_sha256"]!=recovery_sha(business)? {
            return Err(drift);
        }
        exact(interval,&["start_ms","end_ms"])?;
        let mut time = interval["start_ms"].as_i64().ok_or(Refusal::ApprovalDrift)?;
        let end = interval["end_ms"].as_i64().ok_or(Refusal::ApprovalDrift)?;
        let block = &evidence["block"];
        exact(block,&["number","hash","timestamp"])?;
        let stamp = block["timestamp"].as_u64().ok_or(Refusal::ApprovalDrift)?;
        let marks = &evidence["watermarks"];
        exact(marks,&["chain","activity_query","rest","rpc"])?;
        let query = &marks["activity_query"];
        exact(query,&["occurredAfter","occurredBefore"])?;
        let upper = query["occurredBefore"].as_i64().ok_or(Refusal::ApprovalDrift)?;
        if block["number"].as_u64().unwrap_or_default()==0 || block["hash"].as_str().and_then(|s|s.parse::<alloy_primitives::B256>().ok()).is_none_or(|v|v.is_zero())
            || stamp==0 || stamp>u64::try_from(end/1000).map_err(|_|Refusal::ApprovalDrift)?
            || marks["chain"]!=block["number"] || marks["rest"]!="NO_DISCLOSED_FINAL_WATERMARK"
            || query["occurredAfter"]!=proof.last_observed.timestamp_millis()-1 || upper<=time || upper>end.saturating_add(1) {
            return Err(drift);
        }
        let requests = evidence["requests"].as_array().ok_or(Refusal::ApprovalDrift)?;
        let sources = evidence["sources"].as_array().ok_or(Refusal::ApprovalDrift)?;
        let markets = business["coverage"]["scope"]["markets"].as_array().ok_or(Refusal::ApprovalDrift)?;
        if requests.len()!=sources.len() || markets.is_empty() { return Err(drift); }
        let scope = &business["coverage"]["scope"];
        let target = recovery_id(&proof.batch["A"]["market_id"])?;
        let mut ids = vec![target];
        for key in ["settled_zero","retired_history_claims"] {
            for row in proof.batch["contributions"][key].as_array().ok_or(Refusal::ApprovalDrift)? {
                let id = row["market_id"].as_u64().ok_or(Refusal::ApprovalDrift)?;
                if !ids.contains(&id) { ids.push(id); }
            }
        }
        if markets.len()!=ids.len() || scope["deployment"]!=proof.batch["route"] { return Err(drift); }
        let mut routes = std::collections::BTreeMap::new();
        for entry in markets {
            let id = entry[0].as_u64().ok_or(Refusal::ApprovalDrift)?;
            if entry.as_array().is_none_or(|row|row.len()!=5) || entry[1].as_i64().unwrap_or_default()<=0
                || entry[2].as_str().is_none_or(str::is_empty) || !entry[3].is_boolean() || !entry[4].is_boolean()
                || !ids.contains(&id) || routes.insert(id,entry).is_some() { return Err(drift); }
        }
        let route = routes[&target];
        let asset = proof.batch["route"]["routes"].as_array().ok_or(Refusal::ApprovalDrift)?.iter()
            .find(|r|r["neg_risk"]==route[3] && r["yield_bearing"]==route[4]).ok_or(Refusal::ApprovalDrift)?;
        let allowance = &business["coverage"]["measured"]["allowance"];
        let owner = &self.safety["account_identity"]["trading_address"];
        if allowance["owner"].as_str().is_none_or(|s|!s.eq_ignore_ascii_case(owner.as_str().unwrap_or_default()))
            || allowance["asset"]!=asset["collateral"] || allowance["spender"]!=asset["exchange"]
            || decimal(&allowance["allowance_atoms"])?<decimal(&allowance["required_atoms"])? { return Err(drift); }
        let mut seen = std::collections::HashSet::new();
        let mut last_change = None;
        for change in business["changes"].as_array().ok_or(Refusal::ApprovalDrift)? {
            exact(change,&["transaction_hash","log_index","block_hash","block_number","timestamp_seconds","kind",
                "owner","from","to","asset","direction","amount","unit","fee_atoms","settlement","reflection"])?;
            let height = change["block_number"].as_u64().ok_or(Refusal::ApprovalDrift)?;
            let at = change["timestamp_seconds"].as_u64().ok_or(Refusal::ApprovalDrift)?;
            let tx = change["transaction_hash"].as_str().ok_or(Refusal::ApprovalDrift)?;
            let key = (at,tx,change["log_index"].as_u64().ok_or(Refusal::ApprovalDrift)?);
            let incoming = change["to"]==allowance["owner"];
            if change["owner"]!=allowance["owner"] || incoming==(change["from"]==change["owner"])
                || change["direction"]!=if incoming {"IN"} else {"OUT"} || change["asset"]!=asset["collateral"]
                || change["kind"]!="TRANSFER" || change["settlement"]!="SUCCESS" || change["unit"]!="USDT_ATOMS_18"
                || change["reflection"]!="RECEIPT_AND_BALANCE_DELTA" || change["fee_atoms"]!="0" || decimal(&change["amount"])?.is_zero()
                || height==0 || block["number"].as_u64().and_then(|n|n.checked_sub(height)).is_none_or(|gap|
                    gap>=96 && (evidence["phase"]=="OBSERVATION" || proof.first_changes.as_ref()!=Some(&business["changes"])))
                || at>stamp || at<=proof.last_observed.timestamp().max(0) as u64
                || (height==block["number"] && (change["block_hash"]!=block["hash"] || at!=stamp))
                || ["from","to"].iter().any(|&k|change[k].as_str().and_then(|v|v.parse::<alloy_primitives::Address>().ok()).is_none_or(|v|v.is_zero()))
                || ["transaction_hash","block_hash"].iter().any(|&k|change[k].as_str().and_then(|v|v.parse::<alloy_primitives::B256>().ok()).is_none_or(|v|v.is_zero()))
                || !seen.insert(tx) || last_change.is_some_and(|prior|prior>=key) { return Err(drift); }
            last_change=Some(key);
        }
        let rpc = &marks["rpc"];
        exact(rpc,&["calls","params_sha256","results_sha256"])?;
        digest(&rpc["params_sha256"])?;
        digest(&rpc["results_sha256"])?;
        let calls = rpc["calls"].as_array().ok_or(Refusal::ApprovalDrift)?;
        let mut finished = vec![None;calls.len()];
        let mut previous = (0,time);
        for call in calls {
            let count = call[1].as_u64().ok_or(Refusal::ApprovalDrift)? as usize;
            let sent = call[2].as_i64().ok_or(Refusal::ApprovalDrift)?;
            let done = call[3].as_i64().filter(|&v|v>=0).and_then(|v|sent.checked_add(v)).ok_or(Refusal::ApprovalDrift)?;
            let ordinal = call[4].as_u64().ok_or(Refusal::ApprovalDrift)? as usize;
            if call.as_array().is_none_or(|row|row.len()!=5)
                || !matches!(call[0].as_str(),Some("I"|"B"|"C"|"G"|"T"|"R"))
                || count<previous.0 || count>requests.len() || sent<previous.1 || done>end
                || ordinal>=calls.len() || finished[ordinal].replace(done).is_some() { return Err(drift); }
            previous=(count,sent);
        }
        let contributions=&proof.batch["contributions"];
        let inventory_count=contributions["settled_zero"].as_array().ok_or(Refusal::ApprovalDrift)?.len()
            + contributions["retired_history_claims"].as_array().ok_or(Refusal::ApprovalDrift)?.len();
        if calls.last().is_none_or(|row|row[0]!="B" || row[1]!=requests.len() || row[4]!=calls.len()-1)
            || calls.iter().filter(|row|row[0]=="B").count()<2
            || calls.iter().filter(|row|row[0]=="C").count()<2*inventory_count
            || (!seen.is_empty() && (!calls.iter().any(|row|row[0]=="R")
                || calls.iter().filter(|row|row[0]=="T").count()<2*seen.len()))
            || !finished.is_sorted() || ["I","B","C","G"].iter().any(|&code| !calls.iter().any(|row|row[0]==code)) {
            return Err(drift);
        }
        let required = ["/orders/matches","/account","/orders","/account/activity","/positions"];
        let mut next = 0;
        let mut cursors = std::collections::HashSet::new();
        for (index,(row,source)) in requests.iter().zip(sources).enumerate() {
            if row.as_array().is_none_or(|a|a.len()!=5) { return Err(drift); }
            let endpoint = row[0].as_str().ok_or(Refusal::ApprovalDrift)?;
            digest(&row[1])?;
            digest(source)?;
            let observed = row[2].as_i64().ok_or(Refusal::ApprovalDrift)?;
            let sent = row[4].as_i64().ok_or(Refusal::ApprovalDrift)?;
            if sent<time || observed<sent || observed>end { return Err(drift); }
            time=observed;
            if index<markets.len()*2 {
                let id = ids[index/2];
                let path = if index%2==0 {format!("/markets/{id}")} else {format!("/categories/{}",routes[&id][2].as_str().unwrap())};
                if endpoint!=path || !row[3].is_null() || row[1]!=sha256_hex(endpoint.as_bytes()) { return Err(drift); }
            } else {
                if required.get(next).copied()!=Some(endpoint) { return Err(drift); }
                if row[3].is_null() { next+=1; cursors.clear(); }
                else {
                    digest(&row[3])?;
                    if endpoint=="/account" || !cursors.insert(&row[3]) { return Err(drift); }
                }
            }
        }
        if next!=required.len() { return Err(drift); }
        // Bind each RPC group to the last completed REST page. An extra block
        // read cannot stand in for a missing validator, allowance or token read.
        let after = |endpoint:&str| -> Result<Vec<&str>,Refusal> {
            let count=requests.iter().rposition(|row|row[0]==endpoint).ok_or(Refusal::ApprovalDrift)?+1;
            calls.iter().filter(|row|row[1]==count).map(|row|row[0].as_str().ok_or(Refusal::ApprovalDrift)).collect()
        };
        let chain=after("/orders/matches")?;
        let balances=after("/account")?;
        let authorization=after("/orders")?;
        let positions=after("/positions")?;
        let route_calls=if route[3]==true {7} else {4};
        if chain.len()!=2 || !chain.contains(&"I") || !chain.contains(&"B")
            || balances.len()!=5 || !balances.contains(&"G") || balances.iter().filter(|&&code|code=="C").count()!=4
            || authorization.len()!=route_calls || authorization.iter().any(|&code|code!="C")
            || positions.len()<=2*inventory_count || positions[..2*inventory_count].iter().any(|&code|code!="C")
            || chain.len()+balances.len()+authorization.len()+positions.len()!=calls.len()
            || (seen.is_empty() && positions.len()!=2*inventory_count+1) {
            return Err(Refusal::ApprovalDrift);
        }
        Ok(())
    }

    /// Use the same definition at capture and when strictly reopening the first observation.
    pub(in crate::service::predict_fun::account) fn incident_scope(&self, deployment:&Value, markets:&Value) -> Value {
        json!({"protocol":"LEGACY","definition":"Predict REST v1 1.0.0",
            "mode":"predict-account","account":self.safety["account_identity"],"deployment":deployment,
            "markets":markets,"positions":"includeLost,includeHidden; LEGACY chain inventory checked per Q1 token",
            "activity":"authenticated after seal through query; not a transfer ledger",
            "matches":"all signerAddress pages; fee wei by payer and asset; not settlement",
            "balances":"fixed block USDT atoms 18, signer gas wei, allowance USDT atoms 18"})
    }

    pub(in crate::service::predict_fun::account) fn incident_unknown(&self) -> Value {
        json!({"available":"AccountData: no spendable balance; total may not be usable",
            "frozen":"AccountData: no frozen amount; hidden holds may reduce availability",
            "late":"H/A: matches and activity have no final watermark; delayed fees, fills or settlement may cause loss",
            "pending":"AccountData: no pending amount; settlement may change equity",
            "transfers":"AccountData: no transfer total; bounded receipt checks are not a full ledger"})
    }

    /// Check the newly computed stable S before publishing a receipt or seed facts.
    pub(in crate::service::predict_fun::account) fn check_recovery_facts(&self, business: &Value) -> Result<(), Refusal> {
        let recovery = self.recovery.as_ref().ok_or(Refusal::ApprovalDrift)?;
        if self.safety["schema_version"] == "btc5m-restart-safety-facts/4" {
            exact(business,&["schema_version","input_sha256","current_takeover_facts_sha256","partition_sha256",
                "contributions_sha256","incident","visible_sha256","coverage","changes"])?;
            for key in ["partition_sha256","contributions_sha256","visible_sha256","current_takeover_facts_sha256"] { digest(&business[key])?; }
            let coverage=&business["coverage"];
            exact(coverage,&["scope","measured","unknown"])?;
            exact(&coverage["scope"],&["protocol","definition","mode","account","deployment","markets","positions","activity","matches","balances"])?;
            exact(&coverage["unknown"],&["available","frozen","late","pending","transfers"])?;
            let measured=&coverage["measured"];
            exact(measured,&["account_facts_sha256","activity","fees","allowance","open_orders","visible_sha256"])?;
            let a = &recovery.input["unresolved"][0];
            if measured["activity"]!=json!([]) && measured["activity"]!=json!([["EXPIRED",recovery_id(&a["market_id"])?,a["token"],a["expires_at"]]]) {
                return Err(Refusal::ApprovalDrift);
            }
            let mut last = None;
            for fee in measured["fees"].as_array().ok_or(Refusal::ApprovalDrift)? {
                let index = fee[0].as_u64().filter(|n|*n<50).ok_or(Refusal::ApprovalDrift)?;
                let part = fee[1].as_u64().ok_or(Refusal::ApprovalDrift)?;
                if fee.as_array().is_none_or(|v|v.len()!=4) || !matches!(fee[2].as_str(),Some("SHARES"|"COLLATERAL"))
                    || fee[3]!=decimal(&fee[3])?.to_string() || last.is_some_and(|(i,_)|i>index)
                    || part!=last.filter(|(i,_)|*i==index).map_or(0,|(_,p)|p+1) { return Err(Refusal::ApprovalDrift); }
                last = Some((index,part));
            }
            exact(&measured["allowance"],&["owner","asset","spender","required_atoms","allowance_atoms"])?;
            if coverage["scope"]!=self.incident_scope(&coverage["scope"]["deployment"],&coverage["scope"]["markets"])
                || coverage["unknown"]!=self.incident_unknown()
                || measured["open_orders"]!=json!([])
                || measured["visible_sha256"]!=business["visible_sha256"] || measured["account_facts_sha256"]!=business["current_takeover_facts_sha256"]
                || measured["allowance"]["required_atoms"]!=self.safety["read_approval"]["budget_atoms"] { return Err(Refusal::ApprovalDrift); }
            if business["schema_version"]!="btc5m-unknown-recovery-business/2" || !business["changes"].is_array()
                || business["coverage"].as_object().is_none_or(|v|v.is_empty())
                || business["incident"]!=json!({"constraints_sha256":recovery_sha(&recovery.input["unresolved"][0])?,
                    "status":"UNKNOWN","execution_boundary_passed":true,"historical_writeoff":true}) {
                return Err(Refusal::ApprovalDrift);
            }
        } else {
            exact(business, &["schema_version", "input_sha256", "orders", "current_takeover_facts_sha256"])?;
            if business["schema_version"] != "btc5m-unknown-recovery-business/1" { return Err(Refusal::ApprovalDrift); }
        }
        if business["input_sha256"] != recovery_sha(&recovery.input)?
            || recovery.expected_business_sha256.as_ref().is_some_and(|expected|
                recovery_sha(business).as_ref() != Ok(expected)) { return Err(Refusal::ApprovalDrift); }
        Ok(())
    }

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
        if self.safety["schema_version"] == "btc5m-restart-safety-facts/4" {
            if now < before || now >= expires { return Err(Refusal::ApprovalExpired); }
        } else {
            let confirmed = utc(&self.safety["operator_confirmation"]["confirmed_at"])?;
            if before > confirmed || confirmed > now || now >= expires { return Err(Refusal::ApprovalExpired); }
        }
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
        let safety_sha = if self.safety["schema_version"] == "btc5m-restart-safety-facts/4" {
            recovery_sha(&self.safety)?
        } else { sha256_hex(&canonical_lf(&self.safety)?) };
        let facts = json!({"schema_version":"btc5m-current-takeover-facts/1", "binding":self.binding,
            "old_target":old, "safety_facts_sha256":safety_sha, "account_facts":account});
        let bytes = canonical_lf(&facts)?;
        if bytes.len() > 32768 { return Err(Refusal::ApprovalDrift); }
        if let Phase::Final(expected) = &self.phase {
            if expected != &sha256_hex(&bytes) { return Err(Refusal::ApprovalDrift); }
        }
        Ok(facts)
    }
}

/// Untrusted old constraints, not source authority or a Current qualification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::service::predict_fun::account) struct RecoveryConstraints {
    rows: Vec<Value>,
    declared: Vec<String>,
}

const CONSTRAINT_KEYS: &[&str] = &["candidate_id", "attempt_id", "signed_hash", "market_id", "token",
    "prepared_seq", "send_permit_seq", "request_gross_atoms", "max_cash_atoms", "min_net_shares_atoms",
    "expires_at", "removal_locked_until", "accounting", "known_execution"];

impl RecoveryConstraints {
    /// Decode only pending constraints; the caller must separately prove their sources.
    pub(in crate::service::predict_fun::account) fn from_rows(
        rows: &Value, declared: &[String], accepted: u64,
    ) -> Result<Self, Refusal> {
        let rows = rows.as_array().filter(|rows| !rows.is_empty()).ok_or(Refusal::ApprovalDrift)?;
        if accepted == 0 || accepted > 16384 || canonical_lf(&json!(rows))?.len() > 32768 {
            return Err(Refusal::ApprovalDrift);
        }
        let mut declared_hashes = std::collections::HashSet::new();
        for hash in declared {
            super::super::validate_order_hash(hash).map_err(|_| Refusal::ApprovalDrift)?;
            if !declared_hashes.insert(hash.to_ascii_lowercase()) { return Err(Refusal::ApprovalDrift); }
        }
        let mut hashes = std::collections::HashSet::new();
        let mut owners = std::collections::HashSet::new();
        let mut previous: Option<&str> = None;
        for row in rows {
            exact(row, CONSTRAINT_KEYS)?;
            let hash = row["signed_hash"].as_str().ok_or(Refusal::ApprovalDrift)?;
            super::super::validate_order_hash(hash).map_err(|_| Refusal::ApprovalDrift)?;
            if !declared.iter().any(|declared| declared == hash) || !hashes.insert(hash.to_ascii_lowercase())
                || previous.is_some_and(|previous| previous >= hash) { return Err(Refusal::ApprovalDrift); }
            previous = Some(hash);
            for key in ["candidate_id", "attempt_id", "market_id"] {
                id(&row[key])?;
                recovery_id(&row[key])?;
            }
            if decimal(&row["token"])?.is_zero() { return Err(Refusal::ApprovalDrift); }
            if !owners.insert((row["candidate_id"].as_str(), row["attempt_id"].as_str())) {
                return Err(Refusal::ApprovalDrift);
            }
            let prepared = row["prepared_seq"].as_u64().ok_or(Refusal::ApprovalDrift)?;
            let sent = row["send_permit_seq"].as_u64().ok_or(Refusal::ApprovalDrift)?;
            if prepared == 0 || prepared >= sent || sent > accepted { return Err(Refusal::ApprovalDrift); }
            for key in ["request_gross_atoms", "max_cash_atoms", "min_net_shares_atoms"] {
                if decimal(&row[key])?.is_zero() { return Err(Refusal::ApprovalDrift); }
            }
            let expiry = utc(&row["expires_at"])?;
            if row["expires_at"] != expiry.to_rfc3339_opts(chrono::SecondsFormat::Millis, true) {
                return Err(Refusal::ApprovalDrift);
            }
            if !row["removal_locked_until"].is_null() {
                let removal = utc(&row["removal_locked_until"])?;
                if row["removal_locked_until"] != removal.to_rfc3339_opts(chrono::SecondsFormat::Millis, true) {
                    return Err(Refusal::ApprovalDrift);
                }
            }
            let accounting = &row["accounting"];
            exact(accounting, &["cash", "available", "reserved", "cost", "realized", "unrealized", "nav",
                "net_pnl", "loss_latched", "status", "reason", "mark_time", "pending_claim_value", "gas_status", "gas_paid_atoms"])?;
            if accounting["loss_latched"] != false || !["COMPLETE", "INCOMPLETE"].contains(&accounting["status"].as_str().unwrap_or(""))
                || accounting["reason"].as_str().is_none_or(|reason| reason.is_empty() || reason == "FACT_CONFLICT") {
                return Err(Refusal::UnknownOccupancy);
            }
            for key in ["cash", "available", "reserved", "cost", "pending_claim_value", "gas_paid_atoms"] {
                if !accounting[key].is_null() { decimal(&accounting[key])?; }
            }
            for key in ["realized", "unrealized", "nav", "net_pnl"] {
                if !accounting[key].is_null() {
                    let value = accounting[key].as_str().ok_or(Refusal::ApprovalDrift)?;
                    let unsigned = value.strip_prefix('-').unwrap_or(value);
                    if value == "-0" { return Err(Refusal::ApprovalDrift); }
                    decimal(&json!(unsigned))?;
                }
            }
            if !accounting["mark_time"].is_null() { utc(&accounting["mark_time"])?; }
            if !["NOT_MEASURED", "KNOWN", "UNAVAILABLE"].contains(&accounting["gas_status"].as_str().unwrap_or("")) {
                return Err(Refusal::ApprovalDrift);
            }
            let known = row["known_execution"].as_array().filter(|known| known.len() <= accepted as usize)
                .ok_or(Refusal::ApprovalDrift)?;
            for event in known {
                if event["event_kind"] != "execution" || event["payload"]["signed_hash"] != row["signed_hash"]
                    || event["payload"]["attempt_id"] != row["attempt_id"]
                    || event["event_seq"].as_u64().filter(|seq| *seq > 0 && *seq <= accepted).is_none() {
                    return Err(Refusal::ApprovalDrift);
                }
            }
            recovery_fee_rate(row)?;
        }
        Ok(Self { rows: rows.clone(), declared: declared.to_vec() })
    }

    pub(in crate::service::predict_fun::account) fn check_declaration(&self, declared: &[String]) -> Result<(), Refusal> {
        if self.declared != declared { return Err(Refusal::ApprovalDrift); }
        Ok(())
    }

    pub(in crate::service::predict_fun::account) fn rows(&self) -> &[Value] { &self.rows }

    pub(in crate::service::predict_fun::account) fn row(&self, hash: &str) -> Option<&Value> {
        self.rows.iter().find(|row| row["signed_hash"].as_str().is_some_and(|old| old.eq_ignore_ascii_case(hash)))
    }
}

/// Decode the archived event's decimal string ID only at the machine boundary.
fn recovery_id(value: &Value) -> Result<u64, Refusal> {
    let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) { return Err(Refusal::ApprovalDrift); }
    text.parse::<u64>().ok().filter(|id| *id > 0).ok_or(Refusal::ApprovalDrift)
}

/// Invert only the frozen controlled BUY algorithm; ambiguity is not a fee proof.
fn recovery_fee_rate(row: &Value) -> Result<u32, Refusal> {
    let gross = decimal(&row["request_gross_atoms"])?;
    let minimum = decimal(&row["min_net_shares_atoms"])?;
    let rates: Vec<_> = (0..=crate::service::predict_fun::controlled::MAX_SIGNED_FEE_BPS)
        .filter(|rate| crate::bot::runtime::live_accounting::minimum_net_shares(gross, *rate) == Some(minimum))
        .collect();
    if rates.len() != 1 { return Err(Refusal::ApprovalDrift); }
    Ok(rates[0])
}

/// Compare old exact BUY constraints before the original execution reader runs.
pub(in crate::service::predict_fun::account) fn check_recovery_bound(
    row: &Value, bound: &crate::service::predict_fun::fills::BoundOrder,
) -> Result<(), Refusal> {
    let identity = &bound.handle.lock().identity;
    if identity.signed_hash.as_deref() != row["signed_hash"].as_str()
        || identity.market_id != recovery_id(&row["market_id"])?
        || Some(identity.token_id.as_str()) != row["token"].as_str()
        || identity.side != crate::models::Side::Buy
        || bound.requested != decimal(&row["request_gross_atoms"])?
        || bound.taker_amount != bound.requested
        || bound.maker_amount != decimal(&row["max_cash_atoms"])?
        || utc(&row["expires_at"])?.timestamp() < 0
        || bound.expiration != utc(&row["expires_at"])?.timestamp() {
        return Err(Refusal::ApprovalDrift);
    }
    recovery_fee_rate(row)?;
    // No source for a non-null old removal lock is available on this bounded path.
    if !row["removal_locked_until"].is_null() { return Err(Refusal::UnknownOccupancy); }
    Ok(())
}

/// Check fully accounted FINAL facts without changing the shared execution policy.
pub(in crate::service::predict_fun::account) fn check_recovery_execution(
    row: &Value, snapshot: &crate::service::venue::ExecutionSnapshot,
) -> Result<(), Refusal> {
    use crate::service::venue::Closure;
    let gross = decimal(&row["request_gross_atoms"])?;
    let quantity = snapshot.gross_q().ok_or(Refusal::UnknownOccupancy)?;
    let Closure::Final { evidence, final_gross_q } = &snapshot.closure else { return Err(Refusal::UnknownOccupancy); };
    if !evidence.starts_with("RPC_FIXED_BLOCK:") || *final_gross_q != quantity
        || !snapshot.pages_complete || !snapshot.accounting_complete()
        || snapshot.accounting_gross_q != Some(quantity) || snapshot.gross_q_before != quantity
        || snapshot.gross_q_after != quantity || quantity > gross {
        return Err(Refusal::UnknownOccupancy);
    }
    let accounting = &snapshot.accounting;
    let cash = *accounting.gross_cash.value().ok_or(Refusal::UnknownOccupancy)?;
    let collateral_fee = *accounting.collateral_fee.value().ok_or(Refusal::UnknownOccupancy)?;
    let shares_fee = *accounting.share_fee.value().ok_or(Refusal::UnknownOccupancy)?;
    let net_cash = *accounting.net_cash.value().ok_or(Refusal::UnknownOccupancy)?;
    let net_inventory = *accounting.net_inventory.value().ok_or(Refusal::UnknownOccupancy)?;
    let minimum = crate::bot::runtime::live_accounting::minimum_net_shares(quantity, recovery_fee_rate(row)?)
        .ok_or(Refusal::ApprovalDrift)?;
    if cash.checked_add(collateral_fee) != Some(net_cash)
        || quantity.checked_sub(shares_fee) != Some(net_inventory) || net_inventory < minimum
        || net_cash > decimal(&row["max_cash_atoms"])?
        || (quantity.is_zero() && [cash, collateral_fee, shares_fee, net_cash, net_inventory].iter().any(|value| !value.is_zero())) {
        return Err(Refusal::UnknownOccupancy);
    }
    for event in row["known_execution"].as_array().ok_or(Refusal::ApprovalDrift)? {
        let payload = &event["payload"];
        if !payload["gross_q_atoms"].is_null() && decimal(&payload["gross_q_atoms"])? > quantity {
            return Err(Refusal::ApprovalDrift);
        }
        for (key, current) in [("gross_cash", cash), ("collateral_fee", collateral_fee),
            ("share_fee", shares_fee), ("net_cash", net_cash), ("net_inventory", net_inventory)] {
            let fact = &payload["facts"][key];
            if fact["status"] == "KNOWN" {
                let old = decimal(&fact["atoms"])?;
                let covered = decimal(&fact["coverage_gross_atoms"])?;
                if covered > quantity || old > current || (covered == quantity && old != current) {
                    return Err(Refusal::ApprovalDrift);
                }
            } else if !["UNKNOWN", "NOT_APPLICABLE"].contains(&fact["status"].as_str().unwrap_or("")) {
                return Err(Refusal::ApprovalDrift);
            }
        }
    }
    Ok(())
}

/// Canonical new recovery domain: Python-compatible ASCII JSON and exactly one LF.
/// This is deliberately separate from legacy candidate/guard no-LF digests.
pub(in crate::service::predict_fun::account) fn recovery_canonical(value: &Value) -> Result<Vec<u8>, Refusal> {
    fn check(value: &Value) -> Result<(), Refusal> {
        match value {
            Value::Number(number) if !number.is_i64() && !number.is_u64() => Err(Refusal::ApprovalDrift),
            Value::Array(values) => values.iter().try_for_each(check),
            Value::Object(values) => values.values().try_for_each(check),
            _ => Ok(()),
        }
    }
    check(value)?;
    let mut bytes = old_recovery_source_canonical(value)?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Existing predecessor identity domain; never use this for I, S, E or R.
/// The finite supported producer's actual archived digests are checked separately.
pub(in crate::service::predict_fun::account) fn old_recovery_source_canonical(value: &Value) -> Result<Vec<u8>, Refusal> {
    fn encode(value: &Value, text: &mut String) -> Result<(), Refusal> {
        match value {
            Value::Array(values) => {
                text.push('[');
                for (index, value) in values.iter().enumerate() {
                    if index > 0 { text.push(','); }
                    encode(value, text)?;
                }
                text.push(']');
            },
            Value::Object(values) => {
                text.push('{');
                for (index, (key, value)) in values.iter().enumerate() {
                    if index > 0 { text.push(','); }
                    text.push_str(&serde_json::to_string(key).map_err(|_| Refusal::ApprovalDrift)?);
                    text.push(':');
                    encode(value, text)?;
                }
                text.push('}');
            },
            Value::Number(number) if number.is_f64() => {
                // Public config retains legacy Python float spelling, including
                // exponent sign and two-digit exponent. New I/S/E/R forbid floats.
                let repr = format!("{:?}", number.as_f64().ok_or(Refusal::ApprovalDrift)?);
                if let Some((mantissa, exponent)) = repr.split_once('e') {
                    let exponent = exponent.parse::<i32>().map_err(|_| Refusal::ApprovalDrift)?;
                    use std::fmt::Write;
                    write!(text, "{mantissa}e{exponent:+03}").map_err(|_| Refusal::ApprovalDrift)?;
                } else { text.push_str(&repr); }
            },
            _ => text.push_str(&serde_json::to_string(value).map_err(|_| Refusal::ApprovalDrift)?),
        }
        Ok(())
    }
    let mut text = String::new();
    encode(value, &mut text)?;
    let mut ascii = String::with_capacity(text.len() + 1);
    for character in text.chars() {
        if character.is_ascii() && character != '\u{7f}' { ascii.push(character); }
        else {
            for unit in character.encode_utf16(&mut [0; 2]) {
                use std::fmt::Write;
                write!(ascii, "\\u{unit:04x}").map_err(|_| Refusal::ApprovalDrift)?;
            }
        }
    }
    Ok(ascii.into_bytes())
}

/// Recognize only the frozen predecessor semantics; wrapper/index booleans prove nothing.
pub(in crate::service::predict_fun::account) fn verify_recovery_producer(started: &Value, pins: &Value) -> Result<String, Refusal> {
    let candidate = &started["candidate_identity"];
    exact(candidate, &["main_head", "bot_head", "binary_sha256", "files"])?;
    if candidate["main_head"] != "8d43df86426412f5c255e7f5efc2e5c40f2855a6"
        || candidate["bot_head"] != "618b99d74540dc2f4f219eb58137d055c4f8d701"
        || candidate["binary_sha256"] != "660e28a8d3ad83d6dbc60092f96fdf931ad05921f6a4e4a283a736dd936455db" {
        return Err(Refusal::ApprovalDrift);
    }
    let semantic = [
        ("src/service/predict_fun/controlled.rs", "eb85d5a4a5b44ab078c09864d9b6ca9da0238708dc606b9ae4669b7e8eb96abc"),
        ("src/bot/runtime/live_accounting.rs", "b2913ddf83dd52c4494f3215a9ffe8f777af501f9281f9a9f8d5e1ff443e4a89"),
        ("src/bot/runtime/live_control.rs", "a2b657ab92bea5472807ddde5987f70b1a3050734ed31c3f38e71479e80422b8"),
        ("src/bot/runtime/live_events.rs", "eac8542874744704b12d365d5188c8f578bc2e7cbcb022176f7a36dd56f85521"),
        ("src/bot/runtime/live/order_wait.rs", "2999aea83f287678661e5e2e9a8300fba9e64e17a25480a39fcae3174ea84214"),
        ("src/bin/btc5m_reconcile.rs", "03b0443f91400f9544a0ac13942df4b51cab9b1fd0d1f0a96ed2c94dd3d55c5f"),
        ("tools/predictfun/btc5m_live_events.py", "3f6364c6ba1f78746e44b7fcdac956b285f977664c98055afee5dab77a11bc66"),
        // These two are recorded wrappers, not algorithm proofs.
        ("tools/predictfun/btc5m_control.py", "48ef5d62ff5614811241dc016097008faca008ff61a80f3b74dd4e5310e62be3"),
        ("tools/predictfun/btc5m_launch.py", "6b11f58b6190e18c27537e90076161c54d3f67cd9787fc413c8c3f8f45f6b5a1"),
    ];
    for (path, sha) in semantic {
        if candidate["files"][path] != sha { return Err(Refusal::ApprovalDrift); }
    }
    let indexes = ["src/bot/runtime/live_control.rs", "src/bot/runtime/live_events.rs",
        "src/bot/runtime/live/order_wait.rs", "tools/predictfun/btc5m_live_events.py",
        "tools/predictfun/btc5m_control.py", "src/bot/runtime/live_control/tests.rs",
        "src/bot/runtime/live_control/tests/r16_diagnostics.rs", "tools/predictfun/tests/test_btc5m_r16_integrated.py"];
    let rows = pins["files"].as_array().filter(|rows| rows.len() == indexes.len()).ok_or(Refusal::ApprovalDrift)?;
    let mut paths = std::collections::HashSet::new();
    for row in rows {
        let path = row["path"].as_str().ok_or(Refusal::ApprovalDrift)?;
        if !indexes.contains(&path) || !paths.insert(path) { return Err(Refusal::ApprovalDrift); }
        digest(&candidate["files"][path])?;
    }
    let digest = sha256_hex(&old_recovery_source_canonical(&json!({"candidate_identity":candidate,
        "public_config_identity":started["public_config_identity"]}))?);
    if digest != "c3d5f7c8263c93c96e56dba7806954280baf772dab2acebb38531de99c9f1d48" { return Err(Refusal::ApprovalDrift); }
    Ok(digest)
}

/// Cross-check accepted producers before projecting any unresolved constraint.
/// Explicit null removal is preserved; missing fields never compare as null.
pub(in crate::service::predict_fun::account) fn check_prepared_permit(
    prepared: &Value, permit: &Value,
) -> Result<(), Refusal> {
    for key in ["run_id", "risk_window_id", "market_id", "token"] {
        if prepared.get(key).is_none() || prepared[key].is_null() || prepared.get(key) != permit.get(key) {
            return Err(Refusal::ApprovalDrift);
        }
    }
    let prepared_payload = prepared["payload"].as_object().ok_or(Refusal::ApprovalDrift)?;
    let permit_payload = permit["payload"].as_object().ok_or(Refusal::ApprovalDrift)?;
    for key in ["candidate_id", "attempt_id", "signed_hash", "request_gross_atoms", "max_cash_atoms",
        "min_net_shares_atoms", "expires_at", "removal_locked_until"] {
        if !prepared_payload.contains_key(key) || prepared_payload.get(key) != permit_payload.get(key)
            || (key != "removal_locked_until" && prepared_payload[key].is_null()) {
            return Err(Refusal::ApprovalDrift);
        }
    }
    let prepared_seq = prepared["event_seq"].as_u64().ok_or(Refusal::ApprovalDrift)?;
    let permit_seq = permit["event_seq"].as_u64().ok_or(Refusal::ApprovalDrift)?;
    if prepared_seq == 0 || prepared_seq >= permit_seq || utc(&prepared["event_time"])? > utc(&permit["event_time"])? {
        return Err(Refusal::ApprovalDrift);
    }
    Ok(())
}

/// Finite accepted-bound joins and rejected diagnostic reconstruction.
/// Python still owns the full LiveRelations replay; this is not another state engine.
pub(in crate::service::predict_fun::account) fn derive_recovery_constraints(
    events: &[Value], stop: &Value, ended: &Value, historical: &[String],
) -> Result<(Vec<String>, Value), Refusal> {
    let first = events.first().ok_or(Refusal::ApprovalDrift)?;
    if events.len() > 16384 { return Err(Refusal::ApprovalDrift); }
    let mut declared = historical.to_vec();
    let mut seen = std::collections::HashSet::new();
    for hash in historical {
        super::super::validate_order_hash(hash).map_err(|_| Refusal::ApprovalDrift)?;
        if !seen.insert(hash.to_ascii_lowercase()) { return Err(Refusal::ApprovalDrift); }
    }
    let event_id = |value: &Value| -> Result<u64, Refusal> {
        let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
        let number = text.parse::<u64>().map_err(|_| Refusal::ApprovalDrift)?;
        if number == 0 || number.to_string() != text { return Err(Refusal::ApprovalDrift); }
        Ok(number)
    };
    let mut owners = std::collections::HashMap::new();
    let mut prepared = std::collections::BTreeMap::new();
    let mut permits = std::collections::BTreeMap::new();
    let mut latest = std::collections::BTreeMap::new();
    let mut executions = std::collections::BTreeMap::<u64, Vec<Value>>::new();
    let mut closed = std::collections::HashSet::new();
    for (index, event) in events.iter().enumerate() {

        if event["event_seq"].as_u64() != Some(index as u64 + 1)
            || event["run_id"] != first["run_id"] || event["risk_window_id"] != first["risk_window_id"]
            || ["stop", "loss_latch", "final"].contains(&event["event_kind"].as_str().unwrap_or(""))
            || event["accounting"]["loss_latched"] != false || event["accounting"]["reason"] == "FACT_CONFLICT" {
            return Err(Refusal::UnknownOccupancy);
        }
        utc(&event["event_time"])?;
        let payload = &event["payload"];
        if !["order", "execution"].contains(&event["event_kind"].as_str().unwrap_or("")) { continue; }
        let attempt = event_id(&payload["attempt_id"])?;
        if let Some(hash) = payload["signed_hash"].as_str() {
            super::super::validate_order_hash(hash).map_err(|_| Refusal::ApprovalDrift)?;
            let identity = json!([hash,payload["candidate_id"],attempt,event["market_id"],event["token"]]);
            if let Some(previous) = owners.insert(hash.to_ascii_lowercase(), identity.clone()) {
                if previous != identity { return Err(Refusal::ApprovalDrift); }
            }
            if seen.insert(hash.to_ascii_lowercase()) { declared.push(hash.to_owned()); }
        }
        if event["event_kind"] == "order" {
            latest.insert(attempt, event);
            if payload["attempt_phase"] == "PREPARED" && payload["signed_hash"].is_string() { prepared.insert(attempt, event); }
            if payload["attempt_phase"] == "MAY_HAVE_SUBMITTED" && payload["submission"] == "UNKNOWN"
                && payload["reason"] == "NONE" && payload["diagnostic"]["stage"] == "SEND_PERMIT"
                && payload["diagnostic"]["detail"] == "NONE" { permits.insert(attempt, event); }
            if payload["attempt_phase"] == "CLOSED" && ["NOT_SUBMITTED", "REJECTED_FINAL"].contains(&payload["submission"].as_str().unwrap_or("")) {
                closed.insert(attempt);
            }
        } else {
            executions.entry(attempt).or_default().push(event.clone());
            let gross = &payload["gross_q_atoms"];
            if payload["closure"] == "FINAL" && payload["pages_complete"] == true && gross.is_string()
                && &payload["accounting_gross_q_atoms"] == gross
                && payload["facts"].as_object().is_some_and(|facts| !facts.is_empty() && facts.values().all(|fact|
                    &fact["coverage_gross_atoms"] == gross && fact["status"] != "UNKNOWN")) { closed.insert(attempt); }
        }
    }

    if ended["run_id"] != first["run_id"] || ended["incomplete_reason"] != "AUDIT_UNAVAILABLE"
        || ended["takeover_required"] != true
        || ["audit_complete", "cash_complete", "execution_complete"].iter().any(|key| ended[*key] != false)
        || ["final_accounting", "final_event_seq", "incomplete_detail"].iter().any(|key| !ended[*key].is_null())
        || ended["exit_facts"] != json!({"stop_reason":"OUTPUT_INVALID","launcher_exit":1,
            "child_returncode":0,"child_signal":null,"forced_cleanup":false}) { return Err(Refusal::ApprovalDrift); }
    exact(stop, &["schema_version", "run_id", "bytes", "child_returncode", "newline_terminated", "occurred_at", "stream", "text", "truncated"])?;
    if stop["schema_version"] != "btc5m-stop-output/1" || stop["run_id"] != first["run_id"]
        || stop["stream"] != "stdout" || stop["truncated"] != false || stop["newline_terminated"] != true
        || stop["child_returncode"] != 0 { return Err(Refusal::ApprovalDrift); }
    utc(&stop["occurred_at"])?;
    let text = stop["text"].as_str().ok_or(Refusal::ApprovalDrift)?;
    if text.matches("<REDACTED>").count() != 1 || text.matches('\n').count() != 1 || !text.ends_with('\n') {
        return Err(Refusal::ApprovalDrift);
    }
    let frame = text.strip_prefix("BTC5M_EVENT ").and_then(|text| text.strip_suffix('\n')).ok_or(Refusal::ApprovalDrift)?;
    let parse = |text: &str| crate::config::run_parameters::strict_value(text).map_err(|_| Refusal::ApprovalDrift);
    let mut rejected = parse(&frame.replace("<REDACTED>", "\"rr27-redacted-token\""))?;
    if rejected["token"] != "rr27-redacted-token" { return Err(Refusal::ApprovalDrift); }
    let mut tokens = std::collections::HashSet::new();
    for event in events {
        if event["event_kind"] == "order" && ["run_id", "risk_window_id", "market_id"].iter().all(|key| event[*key] == rejected[*key])
            && ["candidate_id", "attempt_id", "signed_hash"].iter().all(|key| event["payload"][*key] == rejected["payload"][*key]) {
            tokens.insert(event["token"].as_str().ok_or(Refusal::ApprovalDrift)?);
        }
    }
    if tokens.len() != 1 { return Err(Refusal::ApprovalDrift); }
    let token = tokens.into_iter().next().unwrap();
    let restored = text.replace("<REDACTED>", &serde_json::to_string(token).map_err(|_| Refusal::ApprovalDrift)?);
    if stop["bytes"].as_u64() != Some(restored.len() as u64) { return Err(Refusal::ApprovalDrift); }
    rejected["token"] = json!(token);
    let attempt = event_id(&rejected["payload"]["attempt_id"])?;
    let before = *latest.get(&attempt).ok_or(Refusal::ApprovalDrift)?;
    let old = &before["payload"];
    let new = &rejected["payload"];
    let a = &old["diagnostic"];
    let b = &new["diagnostic"];
    if rejected["event_seq"].as_u64() != Some(events.len() as u64 + 1)
        || old["signed_hash"].as_str().is_none_or(str::is_empty) || !old["venue_order_id"].is_null()
        || !new["venue_order_id"].is_null() || old["attempt_phase"] != "MAY_HAVE_SUBMITTED"
        || old["submission"] != "UNKNOWN" || old["reason"] != "NONE"
        || a["stage"] != "SEND_PERMIT" || a["detail"] != "NONE"
        || new["reason"] != "FACT_INCOMPLETE" || b["stage"] != "POST" || b["detail"] != "SUBMISSION_UNKNOWN"
        || ["run_id", "risk_window_id", "market_id", "token", "accounting"].iter().any(|key| rejected[*key] != before[*key])
        || old.as_object().ok_or(Refusal::ApprovalDrift)?.iter().any(|(key,value)|
            !["reason", "diagnostic"].contains(&key.as_str()) && &new[key] != value)
        || old.as_object().map(|value| value.len()) != new.as_object().map(|value| value.len())
        || utc(&rejected["event_time"])? < utc(&before["event_time"])?
        || utc(&b["checked_at"])? < utc(&a["checked_at"])?
        || b["checked_elapsed_ms"].as_u64().ok_or(Refusal::ApprovalDrift)? < a["checked_elapsed_ms"].as_u64().ok_or(Refusal::ApprovalDrift)?
        || b["tick_started_elapsed_ms"] != a["tick_started_elapsed_ms"]
        || executions.get(&attempt).is_some_and(|rows| !rows.is_empty()) { return Err(Refusal::ApprovalDrift); }

    let bound_keys = ["request_gross_atoms", "max_cash_atoms", "min_net_shares_atoms", "expires_at", "removal_locked_until"];
    let mut rows = Vec::new();
    for (attempt, latest) in latest {
        if closed.contains(&attempt) { continue; }
        let prepared = *prepared.get(&attempt).ok_or(Refusal::ApprovalDrift)?;
        let permit = *permits.get(&attempt).ok_or(Refusal::ApprovalDrift)?;
        check_prepared_permit(prepared, permit)?;
        if latest["payload"]["signed_hash"] != permit["payload"]["signed_hash"] {
            return Err(Refusal::ApprovalDrift);
        }
        let mut row = json!({"candidate_id":permit["payload"]["candidate_id"],"attempt_id":permit["payload"]["attempt_id"],
            "signed_hash":permit["payload"]["signed_hash"],"market_id":permit["market_id"],"token":permit["token"],
            "prepared_seq":prepared["event_seq"],"send_permit_seq":permit["event_seq"],
            "accounting":permit["accounting"],"known_execution":executions.get(&attempt).cloned().unwrap_or_default()});
        for key in bound_keys { row[key] = permit["payload"][key].clone(); }
        rows.push(row);
    }
    rows.sort_by(|left,right| left["signed_hash"].as_str().cmp(&right["signed_hash"].as_str()));
    let rows = json!(rows);
    RecoveryConstraints::from_rows(&rows, &declared, events.len() as u64)?;
    Ok((declared, rows))
}

pub(in crate::service::predict_fun::account) fn recovery_sha(value: &Value) -> Result<String, Refusal> {
    Ok(sha256_hex(&recovery_canonical(value)?))
}

/// Project already-checked, slot-local history into stable S and volatile E.
/// No source authority or Current success can be supplied by this projection.
pub(in crate::service::predict_fun::account) fn recovery_facts(
    constraints: &RecoveryConstraints, records: &[super::super::startup_history::RecoveryOrder],
    input_sha: &str, current_facts: &Value, phase: &str,
) -> Result<(Value, Value, Value), Refusal> {
    digest(&json!(input_sha))?;
    if !["OBSERVATION", "FINAL", "SEED"].contains(&phase) || records.len() != constraints.rows().len() {
        return Err(Refusal::ApprovalDrift);
    }
    let mut orders = Vec::new();
    let mut observations = Vec::new();
    for (old, record) in constraints.rows().iter().zip(records) {
        let snapshot = &record.snapshot;
        if old != &record.old || snapshot.identity.signed_hash.as_deref() != old["signed_hash"].as_str()
            || snapshot.identity.account.venue != crate::models::VenueId::PredictFun
            || snapshot.identity.account.mode != crate::service::venue::AccountMode::PredictAccount {
            return Err(Refusal::ApprovalDrift);
        }
        check_recovery_execution(old, snapshot)?;
        exact(&record.bound, &["requested_atoms", "maker_amount_atoms", "taker_amount_atoms", "expiration", "market_binding"])?;
        let market = &record.bound["market_binding"];
        exact(market, &["market_id", "condition_id", "yes_token", "no_token", "neg_risk", "yield_bearing"])?;
        if market["condition_id"].as_str().is_none() || market["yes_token"].as_str().is_none()
            || market["no_token"].as_str().is_none() { return Err(Refusal::UnknownOccupancy); }
        let mut legs = record.economic_legs.as_array().ok_or(Refusal::ApprovalDrift)?.iter()
            .map(|leg| Ok((recovery_canonical(leg)?, leg.clone())))
            .collect::<Result<Vec<_>, Refusal>>()?;
        legs.sort_by(|left, right| left.0.cmp(&right.0));
        let legs: Vec<_> = legs.into_iter().map(|(_, leg)| leg).collect();
        let quantity = snapshot.gross_q().ok_or(Refusal::UnknownOccupancy)?.to_string();
        let mut accounting = json!({});
        for (key, fact) in [("gross_cash", &snapshot.accounting.gross_cash),
            ("collateral_fee", &snapshot.accounting.collateral_fee), ("share_fee", &snapshot.accounting.share_fee),
            ("net_cash", &snapshot.accounting.net_cash), ("net_inventory", &snapshot.accounting.net_inventory)] {
            accounting[key] = json!(fact.value().ok_or(Refusal::UnknownOccupancy)?.to_string());
        }
        orders.push(json!({"signed_hash":old["signed_hash"],"old_constraint_sha256":recovery_sha(old)?,
            "identity":{"account_identity":{"venue":"PREDICT_FUN","account_mode":"predict-account","chain_id":snapshot.identity.account.chain_id,
                "trading_address":snapshot.identity.account.trading_address,"signer_address":snapshot.identity.account.signer_address},
                "market_id":snapshot.identity.market_id,"token":snapshot.identity.token_id,"side":"BUY"},
            "bound":record.bound,"quantity":{"gross_q_before":snapshot.gross_q_before.to_string(),
                "gross_q_after":snapshot.gross_q_after.to_string(),"accounting_gross_q":quantity,
                "final_gross_q":quantity,"pages_complete":true,"accounting_complete":true},
            "accounting":accounting,"closure":{"kind":"FINAL","proof_kind":"RPC_FIXED_BLOCK","final_gross_q":quantity},
            "economic_legs_sha256":recovery_sha(&json!(legs))?,
            "obligations":{"orders_clear":true,"positions_explained":true,"terminal_obligations_clear":true}}));
        let crate::service::venue::Closure::Final { evidence, .. } = &snapshot.closure else { return Err(Refusal::UnknownOccupancy); };
        observations.push(json!({"signed_hash":old["signed_hash"],"generation":snapshot.generation,
            "source":snapshot.source,"observed_at":snapshot.observed_at.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
            "tx_hash":snapshot.tx_hash,"closure_evidence":evidence}));
    }
    let current_sha = recovery_sha(current_facts)?;
    let business = json!({"schema_version":"btc5m-unknown-recovery-business/1","input_sha256":input_sha,
        "orders":orders,"current_takeover_facts_sha256":current_sha});
    let business_sha = recovery_sha(&business)?;
    let observation = json!({"schema_version":"btc5m-unknown-recovery-observation/1","input_sha256":input_sha,
        "business_facts_sha256":business_sha,"phase":phase,"orders":observations});
    if recovery_canonical(&business)?.len() > 32768 || recovery_canonical(&observation)?.len() > 32768 {
        return Err(Refusal::ApprovalDrift);
    }
    let result = json!({"schema_version":"btc5m-unknown-recovery-result/1","input_sha256":input_sha,
        "business_facts_sha256":business_sha,"current_takeover_facts_sha256":current_sha,
        "observation_evidence_sha256":recovery_sha(&observation)?});
    Ok((business, observation, result))
}

#[cfg(test)]
#[path = "current_takeover/tests.rs"]
pub(crate) mod tests;
