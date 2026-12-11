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
    recovery: Option<RecoveryBinding>,
}

/// This is a strict untrusted request, never proof that source bytes were checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::service::predict_fun::account) struct RecoveryBinding {
    pub(in crate::service::predict_fun::account) input: Value,
    pub(in crate::service::predict_fun::account) constraints: RecoveryConstraints,
    expected_business_sha256: Option<String>,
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
        if !matches!(outer["schema_version"].as_str(), Some("btc5m-manual-restart/3" | "btc5m-manual-restart/4")) { return Err(Refusal::ApprovalDrift); }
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
    let request = ValidatedCurrentTakeover { safety: safety.clone(), binding: binding.clone(), recovery: None,
        phase: match expected { Some(value) => Phase::Final(value.as_str().unwrap().to_owned()), None => Phase::Observation } };
    request.check_time(now)?;
    Ok(request)
}

impl ValidatedCurrentTakeover {
    /// Decode I without granting source authority; native must still reopen all sources.
    pub(in crate::service::predict_fun::account) fn bind_recovery(
        mut self, input: &Value, expected_business: Option<&Value>,
    ) -> Result<Self, Refusal> {
        exact(input, &["schema_version", "safety_facts_sha256", "binding", "candidate_identity",
            "predecessor", "source_root", "sources", "accepted_seq", "unresolved"])?;

        if input["schema_version"] != "btc5m-unknown-recovery-input/1"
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

    /// Re-derive the bounded predecessor facts from reopened, raw source bytes.
    /// The guard digest remains a locked Python/CAS fact, not a claimed DB read here.
    pub(in crate::service::predict_fun::account) fn check_recovery_sources(
        &self, sources: &std::collections::BTreeMap<String, Vec<u8>>,
    ) -> Result<(), Refusal> {
        let binding = self.recovery.as_ref().ok_or(Refusal::ApprovalDrift)?;
        let input = &binding.input;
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
        Ok(())
    }

    /// Check the newly computed stable S before publishing a receipt or seed facts.
    pub(in crate::service::predict_fun::account) fn check_recovery_facts(&self, business: &Value) -> Result<(), Refusal> {
        let recovery = self.recovery.as_ref().ok_or(Refusal::ApprovalDrift)?;
        exact(business, &["schema_version", "input_sha256", "orders", "current_takeover_facts_sha256"])?;
        if business["schema_version"] != "btc5m-unknown-recovery-business/1"
            || business["input_sha256"] != recovery_sha(&recovery.input)?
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
        if latest["payload"]["signed_hash"] != permit["payload"]["signed_hash"]
            || prepared["payload"]["signed_hash"] != permit["payload"]["signed_hash"]
            || bound_keys.iter().any(|key| prepared["payload"][*key] != permit["payload"][*key]) { return Err(Refusal::ApprovalDrift); }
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
