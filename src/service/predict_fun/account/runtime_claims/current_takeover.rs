//! Current cold qualification at the original account-read boundary.
use super::*;
#[cfg(test)]
#[path = "current_takeover/tests.rs"]
pub(in crate::service::predict_fun::account) mod tests;
use super::super::manual_restart_1d6a::{current_takeover::ValidatedCurrentTakeover, Refusal};
use super::super::manual_restart_1d6a::current_takeover::{incident_route, IncidentHistory};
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
tokio::task_local! { static CAPTURE_FIELDS: Value; }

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
    Ok(open_recovery_source(base,relative,expected,limit)?.0)
}

fn open_recovery_source(base: &std::path::Path, relative: &str, expected: &str, limit: usize)
    -> anyhow::Result<(Vec<u8>,std::fs::File)> {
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
    Ok((bytes,file))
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
        let limit = match role {
            "live_context" | "ended" | "old_activation" => 65536,
            "public_config" if request.safety()["schema_version"] == "btc5m-restart-safety-facts/4" => 131072,
            _ => 1048576,
        };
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

// Only synthetic parent files live on the test's private tmpfs. The source
// union and its eight role checks always use the original reports root.
#[cfg(test)]
tokio::task_local! { static TEST_PARENT_FILES: std::path::PathBuf; }

/// Reopen the immutable machine attempt and both authorizations, outside State.
/// The returned descriptor is independent of the parent's open file description.
pub(in crate::service::predict_fun::account) fn incident_control(request: &ValidatedCurrentTakeover)
    -> anyhow::Result<(std::fs::File, chrono::DateTime<Utc>, chrono::DateTime<Utc>)> {
    use chrono::DateTime;
    use std::os::unix::fs::MetadataExt;
    let reports = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(5)
        .ok_or(Refusal::ApprovalDrift)?.join("data/reports");
    #[cfg(test)]
    let reports = TEST_PARENT_FILES.try_with(Clone::clone).unwrap_or(reports);
    let outer = request.incident_final().ok_or(Refusal::ApprovalDrift)?;
    let read = &request.safety()["read_approval"];
    let root = read["source_root"].as_str().ok_or(Refusal::ApprovalDrift)?;
    let time = |v:&Value| -> anyhow::Result<DateTime<Utc>> {
        Ok(v.as_str().ok_or(Refusal::ApprovalDrift)?.parse()?)
    };
    let start = time(&outer["started_at"])?;
    let day = start.checked_add_signed(chrono::Duration::hours(8)).ok_or(Refusal::ApprovalDrift)?;
    let directory = format!("{}-btc5m-controlled-paper/evidence/launch-attempts/{}",day.format("%Y-%m-%d"),request.run());
    let load = |base:&str,name:&str,key:&str,limit| -> anyhow::Result<_> {
        let (bytes,file) = open_recovery_source(&reports,&format!("{base}/{name}.json"),
            outer[key].as_str().ok_or(Refusal::ApprovalDrift)?,limit)?;
        Ok((crate::config::run_parameters::strict_value(std::str::from_utf8(&bytes)?)?,file))
    };
    let (attempt,_) = load(&directory,"attempt-reserved","verified_evidence_sha256",65536)?;
    let (confirmation,file) = load(root,"confirmation","confirmation_sha256",1048576)?;
    let (permission,_) = load(root,"launch-permission","launch_permission_sha256",1048576)?;
    let record = &attempt["restart_preparation"];
    let meta = file.metadata()?;
    if record["confirmation_file"] != json!({"dev":meta.dev(),"ino":meta.ino()})
        || record["confirmation_sha256"] != outer["confirmation_sha256"]
        || record["launch_permission_sha256"] != outer["launch_permission_sha256"] {
        return Err(Refusal::ApprovalDrift.into());
    }
    let first_sha = record["first_read_sha256"].as_str().ok_or(Refusal::ApprovalDrift)?;
    let first = read_recovery_source(&reports,&format!("{directory}/reconciliation-pass-1.json"),first_sha,1048576)?;
    let first = crate::config::run_parameters::strict_value(std::str::from_utf8(&first)?)?;
    request.check_confirmation(&confirmation,&permission,first_sha,time(&first["observation"]["finished_at"])?,
        &first["restart_preparation"]["business_facts"]["changes"],Utc::now())?;
    Ok((file,start,time(&confirmation["expires_at"])?.min(time(&permission["expires_at"])? )
        .min(time(&read["expires_at"])?).min(time(&outer["deadline_at"])?)))
}

/// FINAL and seed independently reopen the parent's bound inputs before transport.
fn reopen_incident_final(request: &ValidatedCurrentTakeover, proof: &mut IncidentHistory,
    reports: &std::path::Path, sources:&std::collections::BTreeMap<String,Vec<u8>>) -> anyhow::Result<()> {
    use std::os::unix::fs::MetadataExt;
    use super::super::manual_restart_1d6a::current_takeover::recovery_canonical;
    let Some(outer) = request.incident_final() else { return Ok(()) };
    let read = &request.safety()["read_approval"];
    let root = read["source_root"].as_str().ok_or(Refusal::ApprovalDrift)?;
    let start = outer["started_at"].as_str().ok_or(Refusal::ApprovalDrift)?.parse::<chrono::DateTime<Utc>>()?;
    let day = start.checked_add_signed(chrono::Duration::hours(8)).ok_or(Refusal::ApprovalDrift)?;
    let directory = format!("{}-btc5m-controlled-paper/evidence/launch-attempts/{}", day.format("%Y-%m-%d"), request.run());
    let load = |base:&str, name:&str, sha:&Value, limit| {
        read_recovery_source(reports, &format!("{base}/{name}.json"), sha.as_str().ok_or(Refusal::ApprovalDrift)?, limit)
    };
    let decode = |bytes:&[u8]| -> anyhow::Result<Value> {
        crate::config::run_parameters::strict_value(std::str::from_utf8(bytes)?)
    };
    let attempt = decode(&load(&directory,"attempt-reserved",&outer["verified_evidence_sha256"],65536)?)?;
    let record = &attempt["restart_preparation"];
    let first_sha = &record["first_read_sha256"];
    let first_bytes = load(root,"reconciliation-pass-1",first_sha,1048576)?;
    if first_bytes != load(&directory,"reconciliation-pass-1",first_sha,1048576)?
        || load(root,"account-read-config",&read["intent_sha256"],131072)? != load(&directory,"account-read-config",&read["intent_sha256"],131072)? {
        return Err(Refusal::ApprovalDrift.into());
    }
    let first = decode(&first_bytes)?;
    let path = reports.join(root).join("confirmation.json");
    let check_inode = || -> anyhow::Result<()> {
        let meta = path.symlink_metadata()?;
        if record["confirmation_file"] != json!({"dev":meta.dev(),"ino":meta.ino()}) { return Err(Refusal::ApprovalDrift.into()); }
        Ok(())
    };
    check_inode()?;
    let mut total = 0u64;
    for row in proof.batch["sources"].as_array().ok_or(Refusal::ApprovalDrift)? {
        total = total.checked_add(row["bytes"].as_u64().ok_or(Refusal::ApprovalDrift)?).ok_or(Refusal::ApprovalDrift)?;
    }
    for name in ["old-activation.json","operator.json"] {
        let bytes = sources.get(&format!("{root}/{name}")).ok_or(Refusal::ApprovalDrift)?;
        total = total.checked_add(bytes.len() as u64).ok_or(Refusal::ApprovalDrift)?;
    }
    let mut document = |name,sha:&Value| -> anyhow::Result<Value> {
        let bytes = load(root,name,sha,1048576)?;
        total = total.checked_add(bytes.len() as u64).filter(|n| *n <= 4194304).ok_or(Refusal::ApprovalDrift)?;
        let value = decode(&bytes)?;
        if bytes != recovery_canonical(&value)? { return Err(Refusal::ApprovalDrift.into()); }
        Ok(value)
    };
    let confirmation = document("confirmation",&outer["confirmation_sha256"])?;
    let permission = document("launch-permission",&outer["launch_permission_sha256"])?;
    check_inode()?;
    let time = |v:&Value| -> anyhow::Result<chrono::DateTime<Utc>> {
        Ok(v.as_str().ok_or(Refusal::ApprovalDrift)?.parse()?)
    };
    let reserved = time(&attempt["reserved_utc"])?;
    if reserved > start || reserved < time(&permission["not_before"])? { return Err(Refusal::ApprovalDrift.into()); }
    request.check_first_preparation(&first,&attempt,proof)?;
    request.check_confirmation(&confirmation,&permission,first_sha.as_str().ok_or(Refusal::ApprovalDrift)?,
        time(&first["observation"]["finished_at"])?,&first["restart_preparation"]["business_facts"]["changes"],Utc::now())?;
    proof.first_changes = Some(first["restart_preparation"]["business_facts"]["changes"].clone());
    proof.first_coverage = Some(first["restart_preparation"]["business_facts"]["coverage"].clone());
    proof.first_visible = Some(first["restart_preparation"]["business_facts"]["visible_sha256"]
        .as_str().ok_or(Refusal::ApprovalDrift)?.to_owned());
    Ok(())
}

/// Reopen and validate the same source union for history and Current, never a cache.
pub(in crate::service::predict_fun::account) fn verified_recovery_request(
    trader: &super::super::PredictFunTrader,
) -> anyhow::Result<Option<ValidatedCurrentTakeover>> {
    let (request, incident) = verified_sources(trader)?;
    // Legacy consumers must not project an incident as per-order FINAL.
    if incident.is_some() { return Err(Refusal::UnknownOccupancy.into()); }
    Ok(request)
}

pub(in crate::service::predict_fun::account) fn verified_sources(
    trader: &PredictFunTrader,
) -> anyhow::Result<(Option<ValidatedCurrentTakeover>, Option<IncidentHistory>)> {
    let mut guard = RecoveryGuard::for_context(trader);
    if !cold_required(trader)? { return Ok((None,None)); }
    let Some(request) = context_request(trader) else { return Ok((None,None)); };
    if request.recovery().is_none() { return Ok((None,None)); }
    request.check_identity(&trader.identity(), Utc::now())?;
    let reports = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(5)
        .ok_or(Refusal::ApprovalDrift)?.join("data/reports");
    let sources = reopen_recovery_sources(&request, &reports)?;
    let mut incident = request.check_recovery_sources(&sources)?;
    if incident.as_ref().is_some_and(|proof| proof.batch["route"] != incident_route(trader.client.deployment)) {
        return Err(Refusal::ApprovalDrift.into());
    }
    #[cfg(test)]
    let reports = TEST_PARENT_FILES.try_with(Clone::clone).unwrap_or(reports);
    if let Some(proof) = &mut incident { reopen_incident_final(&request,proof,&reports,&sources)?; }
    guard.disarm();
    Ok((Some(request),incident))
}

/// Check the incident's actual BUY route at the approved budget, never a zero probe.
pub(super) async fn check_incident_route(chain: &ChainRead<'_>, history: &startup_history::HistoryRead,
    request: &ValidatedCurrentTakeover) -> anyhow::Result<Value> {
    let proof = history.incident.as_ref().ok_or(Refusal::ApprovalDrift)?;
    let order = &proof.batch["A"];
    let id = order["market_id"].as_str().ok_or(Refusal::ApprovalDrift)?.parse::<u64>()?;
    let token = order["token"].as_str().ok_or(Refusal::ApprovalDrift)?;
    let required = request.safety()["read_approval"]["budget_atoms"].as_str()
        .ok_or(Refusal::ApprovalDrift)?.parse::<U256>()?;
    if required.is_zero() { return Err(Refusal::ApprovalDrift.into()); }
    let (market, _, _) = history.markets.get(&id).ok_or(Refusal::ApprovalDrift)?;
    if market.id != id || market.outcomes.len()!=2 || !market.outcomes.iter().any(|o|o.on_chain_id==token) {
        return Err(Refusal::ApprovalDrift.into());
    }
    chain.trader.check_history_market(market)?;
    chain.authorization_read(market, token.parse()?, crate::models::Side::Buy, required).await?
        .ok_or_else(|| Refusal::ApprovalDrift.into())
}

fn incident_market_matches(row: &Value, market: &ApiMarket) -> bool {
    row["market_id"] == market.id && market.outcomes.len() == 2
        && row["yes_token"] == market.outcomes[0].on_chain_id
        && row["no_token"] == market.outcomes[1].on_chain_id
        && market.condition_id.is_some_and(|id| row["condition_id"] == format!("{id:#x}"))
}

/// Recheck every inherited result, including tokens absent from REST. Neither a
/// missing position nor a previously paid claim creates a new cash credit.
pub(super) async fn check_incident_retirements(
    chain: &ChainRead<'_>, history: &startup_history::HistoryRead,
    positions: Vec<(String, U256, ApiMarket)>,
) -> anyhow::Result<(ExplainedPositions, Value)> {
    let mut explanation = ExplainedPositions::default();
    let mut current = json!({"settled_zero":[],"retired_history_claims":[]});
    let refuse = |reason: &'static str| VenueError::new(VenueErrorCode::ReconciliationRequired, "POSITIONS", reason);
    let proof = history.incident.as_ref().ok_or(Refusal::ApprovalDrift)?;
    let groups = &proof.batch["contributions"];
    let zeros = groups["settled_zero"].as_array().ok_or(Refusal::ApprovalDrift)?;
    let claims = groups["retired_history_claims"].as_array().ok_or(Refusal::ApprovalDrift)?;
    let mut observed = HashMap::new();
    for (token, amount, market) in positions {
        let row = zeros.iter().chain(claims).find(|row| row["token"] == token)
            .ok_or_else(|| refuse("R28_UNEXPLAINED_INVENTORY"))?;
        if !incident_market_matches(row, &market)
            || row["trading_status"] != market.trading_status
            || (!market.status.is_empty() && row["oracle_status"] != market.status)
            || market.outcomes.iter().any(|outcome| outcome.on_chain_id == token
                && outcome.status.as_ref().is_some_and(|status| row["outcome_status"] != *status)) {
            return Err(refuse("R28_POSITION_MARKET").into());
        }
        if !amount.is_zero() {
            if row["payout_millionths"] != 0 { return Err(refuse("R28_CLAIM_POSITION").into()); }
            if history.totals.get(&token) != Some(&amount) {
                return Err(refuse("R28_UNEXPLAINED_INVENTORY").into());
            }
        }
        observed.insert(token, (amount, market));
    }
    let trader = chain.trader;
    for row in zeros.iter().chain(claims) {
        let token = row["token"].as_str().ok_or(Refusal::ApprovalDrift)?;
        let id = row["market_id"].as_u64().ok_or(Refusal::ApprovalDrift)?;
        let quantity = *history.totals.get(token).ok_or(Refusal::ApprovalDrift)?;
        // Use the very response whose category determined the protocol before matches.
        let (route, market, binding) = history.markets.get(&id).ok_or_else(|| refuse("R28_RETIREMENT_MARKET"))?;
        if !incident_market_matches(row, route) || binding.id != id || binding.condition != route.condition_id
            || binding.tokens[0] != route.outcomes[0].on_chain_id || binding.tokens[1] != route.outcomes[1].on_chain_id
            || binding.neg_risk != route.is_neg_risk || binding.yield_bearing != route.is_yield_bearing
            || !history.matches_market(trader, route) {
            return Err(refuse("R28_RETIREMENT_MARKET").into());
        }
        let position = observed.get(token);
        if position.is_some_and(|(_, held)| held.is_neg_risk != binding.neg_risk
            || held.is_yield_bearing != binding.yield_bearing) {
            return Err(refuse("R28_POSITION_MARKET").into());
        }
        let official = PredictFunTrader::settlement_from_market(token, route, market.clone())?
            .ok_or_else(|| refuse("R28_UNSETTLED"))?;
        let status = official.settled_zero(token);
        let claimed = row["payout_millionths"] != 0;
        if row["oracle_status"] != status.oracle_status || row["trading_status"] != status.trading_status
            || row["outcome_status"] != status.outcome_status || (!claimed && official.payout != 0.0)
            || (claimed && official.claimed_win(token, quantity).is_none_or(|claim|
                row["payout_millionths"] != claim.payout_millionths || row["claim_atoms"] != claim.claim_atoms.to_string())) {
            return Err(refuse("R28_SETTLEMENT_DRIFT").into());
        }
        chain.token_identity(route, token.parse()?).await?;
        let inventory = chain.position_balance(route, token).await?;
        if !inventory.is_zero() {
            if claimed { return Err(refuse("R28_PENDING_CLAIM").into()); }
            if inventory != quantity { return Err(refuse("R28_ZERO_INVENTORY").into()); }
        }
        if position.is_some_and(|(held, _)| *held != inventory) {
            return Err(refuse("R28_POSITION_BALANCE").into());
        }
        // REST omission is not a zero reading, even with both opt-ins set.
        if position.is_none() && !inventory.is_zero() {
            return Err(VenueError::new(VenueErrorCode::FactIncomplete, "POSITIONS",
                "R28_RETIRED_POSITION_EXCLUSION_UNKNOWN").into());
        }
        if row["chain_inventory_atoms"] != inventory.to_string() {
            return Err(refuse("R28_UNEXPLAINED_INVENTORY_CHANGE").into());
        }
        let group = if claimed {
            explanation.claimed_win.push(official.claimed_win(token, quantity).ok_or(Refusal::ApprovalDrift)?);
            "retired_history_claims"
        } else {
            explanation.settled_zero.push(status);
            "settled_zero"
        };
        let mut checked = row.clone();
        checked["chain_inventory_atoms"] = json!(inventory.to_string());
        current[group].as_array_mut().ok_or(Refusal::ApprovalDrift)?.push(checked);
        explanation.official.insert(token.to_owned(), official);
    }
    explanation.explained = true;
    Ok((explanation, current))
}

/// Bind this cold slot without converting the incident to an order FINAL.
pub(super) fn qualify_incident(
    request: &ValidatedCurrentTakeover, chain: &ChainRead<'_>, history: &startup_history::HistoryRead,
    snapshot: &AccountSnapshot, mut retired: Value, allowance: Value, changes: Value,
    activity: (Value,Value), started: i64,
) -> anyhow::Result<bool> {
    use super::super::manual_restart_1d6a::current_takeover::recovery_canonical;
    let trader = chain.trader;
    let proof = history.incident.as_ref().ok_or(Refusal::ApprovalDrift)?;
    let binding = request.recovery().ok_or(Refusal::ApprovalDrift)?;
    let cash = snapshot.collateral_atoms.ok_or(Refusal::OpeningCash)?;
    let gas = snapshot.gas_atoms.ok_or(Refusal::ApprovalDrift)?;
    if context_request(trader).as_ref()!=Some(request) || !cold_required(trader)?
        || !snapshot.positions_explained || !snapshot.complete || !snapshot.positions.is_empty()
        || !snapshot.open_orders.is_empty() || retired != proof.batch["contributions"]
        || proof.input_sha != recovery_sha(&binding.input)? {
        return Err(Refusal::ApprovalDrift.into());
    }
    let context = trader.run_context.read();
    let context = context.as_ref().ok_or(Refusal::ApprovalRequired)?;
    request.check_declaration(&context.reconciled_orders)?;
    binding.constraints.check_declaration(&context.reconciled_orders)?;
    let phase = if let Some(observation) = &context.restart_observation {
        observation.check(&snapshot.identity,context)?;
        "OBSERVATION"
    } else {
        context.restart_approval.as_ref().ok_or(Refusal::ApprovalRequired)?.bind(
            &super::super::manual_restart_1d6a::Opening { identity:&snapshot.identity,
                budget:context.budget_atoms.ok_or(Refusal::ApprovalDrift)?, collateral:cash,
                now:super::super::manual_restart_1d6a::restart_utc_now() })?;
        if RECEIPT.try_with(|_| ()).is_ok() { "FINAL" } else { "SEED" }
    };
    if phase != "SEED" && !CAPTURE_FIELDS.try_with(|fields| fields["phase"]==phase
        && fields["approval_cash_checked"]==(phase=="FINAL")).unwrap_or(false) {
        return Err(Refusal::ApprovalDrift.into());
    }
    retired["collateral_atoms"] = json!(cash.to_string());
    retired["gas_atoms"] = json!(gas.to_string());
    retired["positions_explained"] = json!(snapshot.positions_explained);
    retired["open_orders"] = json!(snapshot.open_orders);
    retired["positions"] = json!([]);
    let facts = request.facts(retired)?;
    let facts_sha = recovery_sha(&facts)?;
    let partition: Vec<_> = context.reconciled_orders.iter().enumerate()
        .map(|(index,hash)| json!([hash,if index<50 {"H"} else {"A"}])).collect();
    let pages = PAGES.with(|slot| slot.take());
    let mut markets = Vec::new();
    for (id,(market,_,_)) in &history.markets {
        let slug = market.category_slug.as_ref().ok_or(Refusal::ApprovalDrift)?;
        let category = pages.categories.get(slug).ok_or(Refusal::ApprovalDrift)?;
        markets.push(json!([id,category,slug,market.is_neg_risk,market.is_yield_bearing]));
    }
    let visible = history.visible_sha()?;
    let coverage = json!({"scope":request.incident_scope(&proof.batch["route"],&Value::Array(markets)),
        "measured":{"account_facts_sha256":facts_sha,"activity":activity.1,"fees":history.incident_fees()?,"allowance":allowance,
            "open_orders":snapshot.open_orders,"visible_sha256":visible},
        "unknown":request.incident_unknown()});
    let business = json!({"schema_version":"btc5m-unknown-recovery-business/2","input_sha256":proof.input_sha,
        "current_takeover_facts_sha256":facts_sha,"partition_sha256":recovery_sha(&json!(partition))?,
        "contributions_sha256":recovery_sha(&proof.batch["contributions"])?,"visible_sha256":visible,
        "incident":{"constraints_sha256":recovery_sha(&binding.input["unresolved"][0])?,"status":"UNKNOWN",
            "execution_boundary_passed":true,"historical_writeoff":true},"coverage":coverage,"changes":changes});
    request.check_recovery_facts(&business)?;
    let business_sha = recovery_sha(&business)?;
    let block = u64::from_str_radix(chain.block.trim_start_matches("0x"),16)?;
    let evidence = json!({"schema_version":"btc5m-unknown-recovery-observation/2","phase":phase,
        "input_sha256":proof.input_sha,"business_facts_sha256":business_sha,
        "interval":{"start_ms":started,"end_ms":Utc::now().timestamp_millis()},
        "block":{"number":block,"hash":chain.hash,"timestamp":u64::try_from(chain.timestamp)?},
        "requests":pages.requests,"sources":pages.sources,
        "watermarks":{"activity_query":activity.0,"rest":"NO_DISCLOSED_FINAL_WATERMARK","chain":block,
            "rpc":{"calls":pages.calls,"params_sha256":recovery_sha(&json!(pages.params))?,
                "results_sha256":recovery_sha(&json!(pages.results))?}}});
    request.check_incident_evidence(&evidence,&business,proof)?;
    proof.check_cash_changes(&business["changes"],cash)?;
    let result = json!({"schema_version":"btc5m-unknown-recovery-result/2","input_sha256":proof.input_sha,
        "business_facts_sha256":business_sha,"current_takeover_facts_sha256":facts_sha,
        "observation_evidence_sha256":recovery_sha(&evidence)?});
    if recovery_canonical(&business)?.len()>32768 || recovery_canonical(&evidence)?.len()>32768
        || recovery_canonical(&result)?.len()>4096 { return Err(Refusal::ApprovalDrift.into()); }
    request.check_identity(&snapshot.identity,Utc::now())?;
    if phase != "SEED" {
        RECEIPT.with(|slot| *slot.borrow_mut()=Some(json!({"facts":facts,"recovery":result,
            "business_facts":business,"observation_evidence":evidence})));
    }
    Ok(phase=="SEED")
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
        let result = CAPTURE_FIELDS.scope(fields.clone(), Box::pin(read)).await;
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
                if receipt["recovery"]["schema_version"] == "btc5m-unknown-recovery-result/2" {
                    use super::super::manual_restart_1d6a::current_takeover::recovery_canonical;
                    fields["schema_version"] = json!("btc5m-unknown-recovery-preparation/2");
                    fields["business_facts"] = receipt["business_facts"].clone();
                    fields["observation_evidence"] = receipt["observation_evidence"].clone();
                    if fields["current_takeover_facts_sha256"] != receipt["recovery"]["current_takeover_facts_sha256"]
                        || recovery_canonical(&fields).ok()?.len()>65536 { return None; }
                }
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
