//! The one-shot manual restart approval of the fixed old window (SPEC/RFC R24).
//!
//! This leaf holds the only place a restart window's opening cash, its old risk
//! and its fixed identity are decided. It is pure: it reads no file, no
//! network, no credential and no clock of its own. The caller hands it the same
//! public configuration text it already read and the facts it already has.
//!
//! Two rules live here and nowhere else:
//!
//! * the window budget `B` stays the configured budget; the approved cash `K`
//!   is a separate, exact opening baseline and is never used to resize `B`;
//! * payouts that already landed before the restart are part of `K`, so they
//!   are never added again as a new window's opening claim credit.

use alloy_primitives::U256;
use chrono::{DateTime, Utc};
use serde::Deserialize;

use crate::config::controlled_live::ActivationAccountIdentity;
use crate::service::venue::AccountIdentity;

/// The one old window this approval may take over.
pub const OLD_RUN_ID: &str = "btc5m-live-1d6a37813fbe4b7e";
/// The old window's total supervised loss threshold `L`, in collateral atoms.
pub const OLD_TOTAL_LOSS_ATOMS: u128 = 20_000_000_000_000_000_000;
/// The precision every public money token already has: six decimals.
pub const MONEY_PRECISION_ATOMS: u128 = 1_000_000_000_000;
/// The public key of the approval inside the one controlled public config.
pub const APPROVAL_KEY: &str = "manual_restart_1d6a";

/// Why a target window may not open. Closed: each variant is one refusal the
/// caller can classify without reading free text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The target marker is present but no approval was supplied.
    ApprovalRequired,
    /// The approval is not the one this account, chain or window is bound to.
    ApprovalDrift,
    /// The approval is outside its own validity window.
    ApprovalExpired,
    /// The approval was already spent by another attempt.
    ApprovalReplayed,
    /// Occupancy, entries or an existing hard stop are not proven clear.
    UnknownOccupancy,
    /// The observed opening cash is not the approved `K`.
    OpeningCash,
    /// The remaining loss allowance is not exactly expressible.
    RiskNotExpressible,
}

impl Refusal {
    /// The fixed public code of this refusal. It carries no free text.
    pub fn code(self) -> &'static str {
        match self {
            Refusal::ApprovalRequired => "RESTART_APPROVAL_REQUIRED",
            Refusal::ApprovalDrift => "RESTART_APPROVAL_DRIFT",
            Refusal::ApprovalExpired => "RESTART_APPROVAL_EXPIRED",
            Refusal::ApprovalReplayed => "RESTART_APPROVAL_REPLAYED",
            Refusal::UnknownOccupancy => "RESTART_OCCUPANCY_UNKNOWN",
            Refusal::OpeningCash => "CASH_BUDGET_MISMATCH",
            Refusal::RiskNotExpressible => "RESTART_RISK_NOT_EXPRESSIBLE",
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.code())
    }
}

impl std::error::Error for Refusal {}

/// The cash baseline one opening read is compared against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpeningCash {
    /// The old rule: the declared budget plus the claims the read explained.
    DeclaredBudget,
    /// The approved cash `K`, which already contains the old payouts.
    ApprovedK(U256),
}

/// One opening read's facts: everything the decision depends on, and nothing
/// the decision could fetch for itself.
pub struct Opening<'a> {
    pub identity: &'a AccountIdentity,
    pub budget: U256,
    pub collateral: U256,
    pub now: DateTime<Utc>,
}

/// Which read is asking. A runtime read sees a window that may legitimately
/// have changed its cash, so neither opening rule may explain it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PositionRead {
    /// The startup read that decides the window's opening cash.
    Startup,
    /// A read inside an already opened window.
    Runtime,
}

/// The closed replacement for the old `runtime: bool` argument.
pub fn read_scope(runtime: bool) -> PositionRead {
    if runtime {
        PositionRead::Runtime
    } else {
        PositionRead::Startup
    }
}

/// The restart approval an operator signed: one old window, one new attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestartApproval {
    old_run_id: String,
    old_risk_window_id: String,
    old_authorization_ref: String,
    old_candidate_digest: String,
    old_activation_sha256: String,
    account: ActivationAccountIdentity,
    deployment_id: String,
    candidate_binary_sha256: String,
    public_config_sha256: String,
    declared_orders: Vec<String>,
    run_id: String,
    risk_window_id: String,
    authorization_ref: String,
    attempt_id: String,
    not_before: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    verified_evidence_sha256: String,
    cash_atoms: U256,
    old_risk_atoms: U256,
    remaining_loss_atoms: U256,
}

/// The approval as the public configuration states it. Unknown members are a
/// refusal, never ignored: a typo may not silently drop a binding.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ApprovalWire {
    old_run_id: String,
    old_risk_window_id: String,
    old_authorization_ref: String,
    old_candidate_digest: String,
    old_activation_sha256: String,
    account_identity: ActivationAccountIdentity,
    deployment_id: String,
    asset: AssetWire,
    candidate_identity: CandidateWire,
    public_config_sha256: String,
    declared_orders: Vec<String>,
    run_id: String,
    risk_window_id: String,
    authorization_ref: String,
    attempt_id: String,
    not_before: String,
    expires_at: String,
    known_entrances_not_concurrent: bool,
    old_loss_latched: bool,
    other_hard_stop: bool,
    occupancy_known_clear: bool,
    verified_evidence_sha256: String,
    cash_atoms: String,
    old_risk_atoms: String,
    remaining_loss_atoms: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AssetWire {
    collateral_symbol: String,
    collateral_decimals: u32,
    chain_id: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CandidateWire {
    binary_sha256: String,
}

/// Whether a short public identifier is well formed.
fn valid_public_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
        && !value.starts_with('-')
}

/// Whether a value is a sixty-four character lowercase hex digest.
fn valid_digest(value: &str) -> bool {
    value.len() == 64 && value.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

/// The exact atoms of one decimal integer, without a sign or a fraction.
fn atoms(value: &str) -> Result<U256, Refusal> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Refusal::ApprovalDrift);
    }
    value.parse::<U256>().map_err(|_| Refusal::ApprovalDrift)
}

fn time(value: &str) -> Result<DateTime<Utc>, Refusal> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.with_timezone(&Utc))
        .map_err(|_| Refusal::ApprovalDrift)
}

/// Read the approval out of the already-read public configuration text.
///
/// A file without the section is not a restart window and keeps the old path.
/// A file with the section must state one complete, well-formed approval.
pub fn parse(raw: &str) -> Result<Option<RestartApproval>, Refusal> {
    let value: serde_json::Value =
        serde_json::from_str(raw).map_err(|_| Refusal::ApprovalDrift)?;
    let section = match value.get(APPROVAL_KEY) {
        None => return Ok(None),
        Some(serde_json::Value::Null) => return Err(Refusal::ApprovalRequired),
        Some(section) => section.clone(),
    };
    let wire: ApprovalWire =
        serde_json::from_value(section).map_err(|_| Refusal::ApprovalDrift)?;
    if !valid_public_id(&wire.old_run_id)
        || !valid_public_id(&wire.old_risk_window_id)
        || !valid_public_id(&wire.old_authorization_ref)
        || !valid_public_id(&wire.deployment_id)
        || !valid_public_id(&wire.run_id)
        || !valid_public_id(&wire.risk_window_id)
        || !valid_public_id(&wire.authorization_ref)
        || !valid_public_id(&wire.attempt_id)
    {
        return Err(Refusal::ApprovalDrift);
    }
    if !valid_digest(&wire.old_candidate_digest)
        || !valid_digest(&wire.old_activation_sha256)
        || !valid_digest(&wire.candidate_identity.binary_sha256)
        || !valid_digest(&wire.public_config_sha256)
        || !valid_digest(&wire.verified_evidence_sha256)
    {
        return Err(Refusal::ApprovalDrift);
    }
    if wire.asset.collateral_symbol != "USDT"
        || wire.asset.collateral_decimals != 18
        || wire.asset.chain_id != 56
    {
        return Err(Refusal::ApprovalDrift);
    }
    wire.account_identity
        .check()
        .map_err(|_| Refusal::ApprovalDrift)?;
    for order in &wire.declared_orders {
        if order.len() != 66
            || !order.starts_with("0x")
            || !order[2..].bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(Refusal::ApprovalDrift);
        }
    }
    if wire.declared_orders.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Refusal::ApprovalDrift);
    }
    if wire.old_loss_latched || wire.other_hard_stop {
        return Err(Refusal::UnknownOccupancy);
    }
    if !wire.known_entrances_not_concurrent || !wire.occupancy_known_clear {
        return Err(Refusal::UnknownOccupancy);
    }
    let not_before = time(&wire.not_before)?;
    let expires_at = time(&wire.expires_at)?;
    if expires_at <= not_before {
        return Err(Refusal::ApprovalDrift);
    }
    Ok(Some(RestartApproval {
        old_run_id: wire.old_run_id,
        old_risk_window_id: wire.old_risk_window_id,
        old_authorization_ref: wire.old_authorization_ref,
        old_candidate_digest: wire.old_candidate_digest,
        old_activation_sha256: wire.old_activation_sha256,
        account: wire.account_identity,
        deployment_id: wire.deployment_id,
        candidate_binary_sha256: wire.candidate_identity.binary_sha256,
        public_config_sha256: wire.public_config_sha256,
        declared_orders: wire.declared_orders,
        run_id: wire.run_id,
        risk_window_id: wire.risk_window_id,
        authorization_ref: wire.authorization_ref,
        attempt_id: wire.attempt_id,
        not_before,
        expires_at,
        verified_evidence_sha256: wire.verified_evidence_sha256,
        cash_atoms: atoms(&wire.cash_atoms)?,
        old_risk_atoms: atoms(&wire.old_risk_atoms)?,
        remaining_loss_atoms: atoms(&wire.remaining_loss_atoms)?,
    }))
}

/// The remaining loss allowance `R = floor(L - U)` at the existing precision.
///
/// `0 < U < L` and `0 < R <= L - U`: flooring only ever narrows the allowance,
/// and an unexpressible or zero allowance is a refusal, never a rounding up.
pub fn risk_allowance(old_risk_atoms: U256) -> Result<U256, Refusal> {
    let total = U256::from(OLD_TOTAL_LOSS_ATOMS);
    if old_risk_atoms.is_zero() || old_risk_atoms >= total {
        return Err(Refusal::RiskNotExpressible);
    }
    let remaining = total - old_risk_atoms;
    let precision = U256::from(MONEY_PRECISION_ATOMS);
    let allowance = remaining - (remaining % precision);
    if allowance.is_zero() || allowance > remaining {
        return Err(Refusal::RiskNotExpressible);
    }
    Ok(allowance)
}

impl RestartApproval {
    /// The approval's own internal consistency: old window, identity, validity
    /// and the risk arithmetic. It never compares cash; that is [`Self::bind`].
    pub fn check(&self, identity: &AccountIdentity, now: DateTime<Utc>) -> Result<(), Refusal> {
        if self.old_run_id != OLD_RUN_ID {
            return Err(Refusal::ApprovalDrift);
        }
        self.account.check().map_err(|_| Refusal::ApprovalDrift)?;
        if identity.venue != crate::models::VenueId::PredictFun
            || identity.mode != crate::service::venue::AccountMode::PredictAccount
            || identity.chain_id != self.account.chain_id
            || !identity
                .trading_address
                .eq_ignore_ascii_case(&self.account.trading_address)
            || !identity
                .signer_address
                .eq_ignore_ascii_case(&self.account.signer_address)
        {
            return Err(Refusal::ApprovalDrift);
        }
        if now < self.not_before || now >= self.expires_at {
            return Err(Refusal::ApprovalExpired);
        }
        if self.remaining_loss_atoms != risk_allowance(self.old_risk_atoms)? {
            return Err(Refusal::RiskNotExpressible);
        }
        Ok(())
    }

    /// The approval is bound to one attempt: the new run, window and
    /// authorization it names. Any other attempt is not this approval's.
    pub fn check_attempt(
        &self,
        run_id: &str,
        risk_window_id: &str,
        authorization_ref: &str,
    ) -> Result<(), Refusal> {
        if self.run_id == run_id
            && self.risk_window_id == risk_window_id
            && self.authorization_ref == authorization_ref
            && self.attempt_id == run_id
        {
            Ok(())
        } else {
            Err(Refusal::ApprovalReplayed)
        }
    }

    /// The operator's declared history must be this one, verbatim and in order.
    pub fn check_declaration(&self, declared_orders: &[String]) -> Result<(), Refusal> {
        if declared_orders == self.declared_orders.as_slice() {
            Ok(())
        } else {
            Err(Refusal::ApprovalDrift)
        }
    }

    /// Bind the approval to one opening read: identity and validity first, then
    /// the exact cash baseline. `K` must also cover the window budget `B`.
    pub fn bind(&self, opening: &Opening<'_>) -> Result<(), Refusal> {
        self.check(opening.identity, opening.now)?;
        if self.cash_atoms != opening.collateral {
            return Err(Refusal::OpeningCash);
        }
        if self.cash_atoms < opening.budget {
            return Err(Refusal::OpeningCash);
        }
        Ok(())
    }
}

/// Validate the original seed's cash without changing its ordering or baseline.
pub fn seed_cash(
    approval: Option<&RestartApproval>,
    budget: Option<U256>,
    identity: &AccountIdentity,
    snapshot: &crate::service::venue::AccountSnapshot,
    claim_cash: U256,
) -> Result<OpeningCash, Refusal> {
    let Some(budget) = budget else {
        return if approval.is_none() { Ok(OpeningCash::DeclaredBudget) }
            else { Err(Refusal::ApprovalDrift) };
    };
    let opening = Opening {
        identity, budget,
        collateral: snapshot.collateral_atoms.ok_or(Refusal::OpeningCash)?,
        now: Utc::now(),
    };
    let cash = opening_cash(approval, &opening)?;
    if !cash.matches(&opening, claim_cash) { return Err(Refusal::OpeningCash); }
    Ok(cash)
}

// Same dependency-free FIPS-180-4 primitive used by service/clob.rs; kept
// private here because that service's helper is private and dependencies frozen.
fn sha256_hex(input: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
        0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
        0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
        0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
        0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
        0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
        0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
        0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
    ];
    let mut h = [0x6a09e667u32, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
                 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
    let mut padded = input.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 { padded.push(0); }
    padded.extend_from_slice(&((input.len() as u64) * 8).to_be_bytes());
    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (index, word) in chunk.chunks_exact(4).enumerate() {
            w[index] = u32::from_be_bytes(word.try_into().unwrap());
        }
        for index in 16..64 {
            let s0 = w[index - 15].rotate_right(7) ^ w[index - 15].rotate_right(18) ^ (w[index - 15] >> 3);
            let s1 = w[index - 2].rotate_right(17) ^ w[index - 2].rotate_right(19) ^ (w[index - 2] >> 10);
            w[index] = w[index - 16].wrapping_add(s0).wrapping_add(w[index - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for index in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let first = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[index]).wrapping_add(w[index]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let second = s0.wrapping_add((a & b) ^ (a & c) ^ (b & c));
            hh = g; g = f; f = e; e = d.wrapping_add(first);
            d = c; c = b; b = a; a = first.wrapping_add(second);
        }
        for (old, value) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *old = old.wrapping_add(value);
        }
    }
    h.iter().map(|word| format!("{word:08x}")).collect()
}

/// Hash the canonical public JSON already emitted by the Python launcher,
/// excluding only this top-level section. Keep number tokens byte-for-byte:
/// reserializing f64 here would change Python's exponent spelling/round-trip.
fn public_digest(raw: &str) -> Result<String, Refusal> {
    
    let raw = raw.trim();
    let bytes = raw.as_bytes();
    let mut depth = 0usize;
    let mut quoted = false;
    let mut escaped = false;
    let mut start = 0usize;
    let mut member = None;
    for (index, byte) in bytes.iter().copied().enumerate() {
        if quoted {
            if escaped { escaped = false; }
            else if byte == b'\\' { escaped = true; }
            else if byte == b'"' {
                quoted = false;
                if depth == 1 && bytes.get(index + 1) == Some(&b':')
                    && &raw[start..=index] == "\"manual_restart_1d6a\"" {
                    member = Some(start);
                }
            }
            continue;
        }
        match byte {
            b'"' => { quoted = true; start = index; }
            b'{' | b'[' => depth += 1,
            b'}' | b']' => {
                depth = depth.checked_sub(1).ok_or(Refusal::ApprovalDrift)?;
                if depth == 0 {
                    if let Some(start) = member {
                        let begin = if start > 0 && bytes[start - 1] == b',' { start - 1 } else { start };
                        return Ok(sha256_hex(format!("{}{}", &raw[..begin], &raw[index..]).as_bytes()));
                    }
                }
            }
            b',' if depth == 1 => {
                if let Some(start) = member {
                    return Ok(sha256_hex(format!("{}{}", &raw[..start], &raw[index + 1..]).as_bytes()));
                }
            }
            _ => {}
        }
    }
    Err(Refusal::ApprovalDrift)
}

/// Bind the same public input to the native reader's declaration and risk.
pub fn for_native(raw: &str, declared: &[String]) -> Result<Option<RestartApproval>, Refusal> {
    let approval = parse(raw)?;
    if let Some(approval) = &approval {
        if public_digest(raw)? != approval.public_config_sha256 {
            return Err(Refusal::ApprovalDrift);
        }
        let params = crate::config::RunParameters::from_raw(raw)
            .map_err(|_| Refusal::ApprovalDrift)?;
        if params.budget != U256::from(66_872_000_000_000_000_002u128)
            || params.loss != approval.remaining_loss_atoms
            || approval.remaining_loss_atoms != risk_allowance(approval.old_risk_atoms)?
        { return Err(Refusal::RiskNotExpressible); }
        approval.check_declaration(declared)?;
    }
    Ok(approval)
}

/// Bind the live constructor to the very same approval and one attempt.
pub fn for_live(
    raw: &str, declared: &[String], run: &str, window: &str, authorization: &str,
) -> Result<Option<RestartApproval>, Refusal> {
    let approval = for_native(raw, declared)?;
    if let Some(approval) = &approval {
        approval.check_attempt(run, window, authorization)?;
    }
    Ok(approval)
}

/// The cash rule this opening read is judged by.
pub fn opening_cash(
    approval: Option<&RestartApproval>,
    opening: &Opening<'_>,
) -> Result<OpeningCash, Refusal> {
    match approval {
        None => Ok(OpeningCash::DeclaredBudget),
        Some(approval) => {
            approval.bind(opening)?;
            Ok(OpeningCash::ApprovedK(approval.cash_atoms))
        }
    }
}

impl OpeningCash {
    /// Whether the observed cash is the one this window accounts for.
    ///
    /// The old rule adds the claims the read explained to the declared budget;
    /// the approved rule compares the observed cash with `K` alone, because the
    /// old payouts already landed inside it.
    pub fn matches(self, opening: &Opening<'_>, claim_atoms: U256) -> bool {
        match self {
            OpeningCash::DeclaredBudget => {
                opening.budget.checked_add(claim_atoms) == Some(opening.collateral)
            }
            OpeningCash::ApprovedK(cash) => cash == opening.collateral,
        }
    }
}

/// The opening claim credit, in atoms.
///
/// An approved restart has no new opening claim credit: what it already holds
/// is the approved cash itself, so adding the old payouts again would count the
/// same money twice. Every other window keeps the original projection.
pub fn opening_claim_cash(opening: OpeningCash, explained_claim_atoms: U256) -> U256 {
    match opening {
        OpeningCash::DeclaredBudget => explained_claim_atoms,
        OpeningCash::ApprovedK(_) => U256::ZERO,
    }
}

/// Whether the observed cash is the one this read accounts for.
///
/// This is the one place the old `budget + claims == collateral` rule lives:
/// the entry points hand it the approval and the read's own facts, and it
/// decides without reading anything else.
pub fn opening_cash_matches(
    approval: Option<&RestartApproval>,
    budget: Option<U256>,
    identity: &AccountIdentity,
    claims: &[crate::service::venue::ClaimedWin],
    collateral: U256,
    now: DateTime<Utc>,
) -> bool {
    let Some(budget) = budget else { return false };
    let Some(claim_atoms) = claims
        .iter()
        .try_fold(U256::ZERO, |total, claim| total.checked_add(claim.claim_atoms))
    else {
        return false;
    };
    let opening = Opening {
        identity,
        budget,
        collateral,
        now,
    };
    match opening_cash(approval, &opening) {
        Ok(cash) => cash.matches(&opening, claim_atoms),
        Err(_) => false,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::config::controlled_live::ActivationAccountIdentity;
    use crate::models::VenueId;
    use crate::service::venue::AccountMode;

    fn identity() -> AccountIdentity {
        AccountIdentity {
            chain_id: 56,
            trading_address: format!("0x{}", "1".repeat(40)),
            mode: AccountMode::PredictAccount,
            signer_address: format!("0x{}", "2".repeat(40)),
            venue: VenueId::PredictFun,
        }
    }

    fn now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-03T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    /// One synthetic approval: no production K, U, account or authorization.
    pub(crate) fn approval() -> serde_json::Value {
        serde_json::json!({
            "old_run_id": OLD_RUN_ID,
            "old_risk_window_id": "synthetic-old-window",
            "old_authorization_ref": "synthetic-old-auth",
            "old_candidate_digest": "a".repeat(64),
            "old_activation_sha256": "c".repeat(64),
            "account_identity": {
                "venue": "PREDICT_FUN", "chain_id": 56,
                "account_mode": "predict-account",
                "trading_address": format!("0x{}", "1".repeat(40)),
                "signer_address": format!("0x{}", "2".repeat(40)),
            },
            "deployment_id": "synthetic-deployment",
            "asset": {"collateral_symbol": "USDT", "collateral_decimals": 18, "chain_id": 56},
            "candidate_identity": {"binary_sha256": "b".repeat(64)},
            "public_config_sha256": "f".repeat(64),
            "declared_orders": [format!("0x{}", "d".repeat(64))],
            "run_id": "synthetic-restart-run",
            "risk_window_id": "synthetic-restart-window",
            "authorization_ref": "synthetic-restart-auth",
            "attempt_id": "synthetic-restart-run",
            "not_before": "2026-12-03T11:59:00Z",
            "expires_at": "2026-12-03T12:05:00Z",
            "known_entrances_not_concurrent": true,
            "old_loss_latched": false,
            "other_hard_stop": false,
            "occupancy_known_clear": true,
            "verified_evidence_sha256": "e".repeat(64),
            "cash_atoms": "70000000000000000003",
            "old_risk_atoms": "6938200000000000000",
            "remaining_loss_atoms": "13061800000000000000",
        })
    }

    fn raw(section: Option<serde_json::Value>) -> String {
        let mut value = serde_json::json!({"controlled_run": {
            "budget_usdt": "66.872000000000000002",
            "duration_seconds": 86400,
            "operations_mode": "unattended",
        }});
        if let Some(section) = section {
            value[APPROVAL_KEY] = section;
        }
        value.to_string()
    }

    fn parsed() -> RestartApproval {
        parse(&raw(Some(approval()))).unwrap().unwrap()
    }

    /// The same synthetic approval, valid around the real clock `seed_cash` reads.
    fn live_valid() -> RestartApproval {
        let mut value = approval();
        let now = Utc::now();
        value["not_before"] =
            serde_json::json!((now - chrono::Duration::minutes(1)).to_rfc3339());
        value["expires_at"] =
            serde_json::json!((now + chrono::Duration::minutes(5)).to_rfc3339());
        parse(&raw(Some(value))).unwrap().unwrap()
    }

    fn opening_for<'a>(who: &'a AccountIdentity, cash: u128) -> Opening<'a> {
        Opening {
            identity: who,
            budget: U256::from(66_872_000_000_000_000_002u128),
            collateral: U256::from(cash),
            now: now(),
        }
    }

    /// One complete public configuration that needs the approval: same B and R.
    pub(crate) fn public_raw(approval: Option<serde_json::Value>, budget: &str, loss: f64) -> String {
        let mut value = serde_json::json!({
            "controlled_run": {
                "budget_usdt": budget,
                "duration_seconds": 86400,
                "operations_mode": "unattended",
            },
            "strategies": {
                "btc_arb": {"order_usd": 1},
                "limits": {"max_order_usd": 1, "max_market_usd": 1, "max_total_usd": 10,
                           "max_loss_usd": loss},
            },
        });
        if let Some(mut approval) = approval {
            
            approval["public_config_sha256"] = serde_json::json!(sha256_hex(value.to_string().as_bytes()));
            value[APPROVAL_KEY] = approval;
        }
        value.to_string()
    }

    const RESTART_BUDGET_TEXT: &str = "66.872000000000000002";
    const RESTART_LOSS: f64 = 13.0618;

    #[test]
    fn native_config_digest_preserves_python_tokens_and_rejects_drift() {
        assert_eq!(sha256_hex(b"abc"),
                   "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        let declared = vec![format!("0x{}", "d".repeat(64))];
        let raw = public_raw(Some(approval()), RESTART_BUDGET_TEXT, RESTART_LOSS);
        assert!(for_native(&(raw.clone() + "\n"), &declared).is_ok());
        let mut changed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        changed["strategies"]["limits"]["max_total_usd"] = serde_json::json!(11);
        assert_eq!(for_native(&changed.to_string(), &declared).unwrap_err(), Refusal::ApprovalDrift);
        // Python-style exponent and escaped unicode are hashed as emitted,
        // never rewritten through serde/f64 into another config identity.
        let public = r#"{"description":"\\u4e2d","vol":5e-05}"#;
        let raw = format!(r#"{{"description":"\\u4e2d","manual_restart_1d6a":{{}},"vol":5e-05}}"#);
        assert_eq!(public_digest(&raw).unwrap(), sha256_hex(public.as_bytes()));
    }

    #[test]
    fn the_native_binding_needs_the_budget_loss_and_declaration() {
        let declared = vec![format!("0x{}", "d".repeat(64))];
        let exact = public_raw(Some(approval()), RESTART_BUDGET_TEXT, RESTART_LOSS);
        let bound = for_native(&exact, &declared).unwrap();
        assert_eq!(bound.map(|value| value.cash_atoms), Some(parsed().cash_atoms));
        // A different B, R or history is not this window's approval.
        for raw in [public_raw(Some(approval()), "66.872000000000000003", RESTART_LOSS),
                    public_raw(Some(approval()), RESTART_BUDGET_TEXT, 12.0)] {
            assert_eq!(for_native(&raw, &declared).unwrap_err(), Refusal::RiskNotExpressible);
        }
        assert_eq!(for_native(&exact, &[]).unwrap_err(), Refusal::ApprovalDrift);
        // A file without the section keeps the old path, never a drifted one.
        let plain = public_raw(None, RESTART_BUDGET_TEXT, 20.0);
        assert_eq!(for_native(&plain, &declared).unwrap(), None);
    }

    #[test]
    fn the_seed_accepts_only_the_approved_cash_or_the_old_rule() {
        let approval = live_valid();
        let who = identity();
        let snapshot = |cash: Option<u128>| crate::service::venue::AccountSnapshot {
            identity: who.clone(),
            collateral_atoms: cash.map(U256::from),
            gas_atoms: None,
            positions: Vec::new(),
            positions_explained: true,
            settled_zero: Vec::new(),
            claimed_win: Vec::new(),
            open_orders: Vec::new(),
            complete: true,
        };
        let budget = Some(U256::from(66_872_000_000_000_000_002u128));
        let exact = snapshot(Some(70_000_000_000_000_000_003));
        assert_eq!(seed_cash(Some(&approval), budget, &who, &exact, U256::ZERO).unwrap(),
                   OpeningCash::ApprovedK(approval.cash_atoms));
        // Old payouts inside K are never added again: a nonzero explained claim
        // changes neither the decision nor the opening credit.
        let with_claim = U256::from(1_000_000_000_000_000_000u128);
        assert_eq!(seed_cash(Some(&approval), budget, &who, &exact, with_claim).unwrap(),
                   OpeningCash::ApprovedK(approval.cash_atoms));
        assert_eq!(opening_claim_cash(OpeningCash::ApprovedK(approval.cash_atoms), with_claim),
                   U256::ZERO);
        for cash in [70_000_000_000_000_000_002u128, 70_000_000_000_000_000_004u128] {
            assert_eq!(seed_cash(Some(&approval), budget, &who, &snapshot(Some(cash)),
                                 U256::ZERO).unwrap_err(), Refusal::OpeningCash);
        }
        // A read without cash cannot prove the approved baseline.
        assert_eq!(seed_cash(Some(&approval), budget, &who, &snapshot(None), U256::ZERO)
                       .unwrap_err(), Refusal::OpeningCash);
        // A window with no declared budget keeps the historical seed path.
        assert_eq!(seed_cash(None, None, &who, &snapshot(None), U256::ZERO).unwrap(),
                   OpeningCash::DeclaredBudget);
        assert_eq!(seed_cash(Some(&approval), None, &who, &exact, U256::ZERO).unwrap_err(),
                   Refusal::ApprovalDrift);
    }

    #[test]
    fn the_live_binding_is_one_attempt_only() {
        let declared = vec![format!("0x{}", "d".repeat(64))];
        let raw = public_raw(Some(approval()), RESTART_BUDGET_TEXT, RESTART_LOSS);
        assert!(for_live(&raw, &declared, "synthetic-restart-run", "synthetic-restart-window",
                         "synthetic-restart-auth").is_ok());
        assert_eq!(for_live(&raw, &declared, "synthetic-restart-run", "synthetic-restart-window",
                            "synthetic-restart-auth-2").unwrap_err(), Refusal::ApprovalReplayed);
    }

    #[test]
    fn a_file_without_the_section_keeps_the_old_path() {
        assert_eq!(parse(&raw(None)).unwrap(), None);
        assert_eq!(
            parse(&serde_json::json!({APPROVAL_KEY: null}).to_string()).unwrap_err(),
            Refusal::ApprovalRequired
        );
    }

    #[test]
    fn the_approved_cash_opens_the_window_and_keeps_the_budget() {
        let approval = parsed();
        let who = identity();
        let at = opening_for(&who, 70_000_000_000_000_000_003);
        assert_eq!(
            opening_cash(Some(&approval), &at).unwrap(),
            OpeningCash::ApprovedK(approval.cash_atoms)
        );
        // B is the declared budget, never the approved cash.
        assert_eq!(
            approval.cash_atoms,
            U256::from(70_000_000_000_000_000_003u128)
        );
        assert!(approval.cash_atoms > at.budget);
        assert_eq!(
            opening_claim_cash(OpeningCash::ApprovedK(approval.cash_atoms), U256::from(1u8)),
            U256::ZERO
        );
        assert_eq!(
            opening_claim_cash(OpeningCash::DeclaredBudget, U256::from(1u8)),
            U256::from(1u8)
        );
    }

    #[test]
    fn one_atom_of_cash_drift_is_refused() {
        let approval = parsed();
        let who = identity();
        for cash in [70_000_000_000_000_000_002u128, 70_000_000_000_000_000_004u128] {
            assert_eq!(
                opening_cash(Some(&approval), &opening_for(&who, cash)).unwrap_err(),
                Refusal::OpeningCash
            );
        }
    }

    #[test]
    fn the_old_rule_still_adds_the_claims() {
        let who = identity();
        let at = opening_for(&who, 66_872_000_000_000_000_002 + 1_000_000_000_000_000_000);
        let claims = U256::from(1_000_000_000_000_000_000u128);
        let cash = opening_cash(None, &at).unwrap();
        assert_eq!(cash, OpeningCash::DeclaredBudget);
        assert!(cash.matches(&at, claims));
        assert!(!cash.matches(&at, U256::ZERO));
    }

    #[test]
    fn a_drifted_identity_or_declaration_is_refused() {
        let approval = parsed();
        let other = AccountIdentity {
            trading_address: format!("0x{}", "9".repeat(40)),
            ..identity()
        };
        let at = opening_for(&other, 70_000_000_000_000_000_003);
        assert_eq!(
            opening_cash(Some(&approval), &at).unwrap_err(),
            Refusal::ApprovalDrift
        );
        assert_eq!(
            approval.check_declaration(&[format!("0x{}", "d".repeat(64))]),
            Ok(())
        );
        assert_eq!(
            approval.check_declaration(&[format!("0x{}", "e".repeat(64))]),
            Err(Refusal::ApprovalDrift)
        );
        // The order and length of the declaration are part of the binding.
        assert_eq!(approval.check_declaration(&[]), Err(Refusal::ApprovalDrift));
    }

    #[test]
    fn the_wrong_old_window_or_attempt_is_refused() {
        let mut drifted = approval();
        drifted["old_run_id"] = serde_json::json!("btc5m-live-other");
        let drifted = parse(&raw(Some(drifted))).unwrap().unwrap();
        let who = identity();
        assert_eq!(
            opening_cash(
                Some(&drifted),
                &opening_for(&who, 70_000_000_000_000_000_003)
            )
            .unwrap_err(),
            Refusal::ApprovalDrift
        );
        let approval = parsed();
        assert!(approval
            .check_attempt(
                "synthetic-restart-run",
                "synthetic-restart-window",
                "synthetic-restart-auth"
            )
            .is_ok());
        assert_eq!(
            approval.check_attempt(
                "synthetic-restart-run",
                "synthetic-restart-window",
                "synthetic-restart-auth-2"
            ),
            Err(Refusal::ApprovalReplayed)
        );
    }

    #[test]
    fn an_expired_or_unstarted_approval_is_refused() {
        let approval = parsed();
        let who = identity();
        let mut at = opening_for(&who, 70_000_000_000_000_000_003);
        at.now = approval.expires_at;
        assert_eq!(
            opening_cash(Some(&approval), &at).unwrap_err(),
            Refusal::ApprovalExpired
        );
        at.now = approval.not_before - chrono::Duration::seconds(1);
        assert_eq!(
            opening_cash(Some(&approval), &at).unwrap_err(),
            Refusal::ApprovalExpired
        );
        // The boundary itself is inside the approval.
        at.now = approval.not_before;
        assert!(opening_cash(Some(&approval), &at).is_ok());
    }

    #[test]
    fn the_remaining_allowance_is_floored_never_rounded_up() {
        let total = U256::from(OLD_TOTAL_LOSS_ATOMS);
        // R = floor(L - U) at the existing precision.
        assert_eq!(
            risk_allowance(U256::from(6_938_200_000_000_000_000u128)).unwrap(),
            U256::from(13_061_800_000_000_000_000u128)
        );
        // A remainder below one precision unit floors to zero: refused, never
        // rounded up into an allowance that does not exist.
        let below_one = total - U256::from(MONEY_PRECISION_ATOMS - 1);
        assert_eq!(
            risk_allowance(below_one).unwrap_err(),
            Refusal::RiskNotExpressible
        );
        // One atom of remainder over a whole unit floors down, never up.
        let floored = total - U256::from(MONEY_PRECISION_ATOMS * 5 + 1);
        assert_eq!(
            risk_allowance(floored).unwrap(),
            U256::from(MONEY_PRECISION_ATOMS * 5)
        );
        for unknown in [U256::ZERO, total, total + U256::from(1u8)] {
            assert_eq!(risk_allowance(unknown).unwrap_err(), Refusal::RiskNotExpressible);
        }
        // A ceiling tighter than the remainder is not the floor of it.
        let mut drifted = approval();
        drifted["remaining_loss_atoms"] = serde_json::json!("130618000000000000001");
        let drifted = parse(&raw(Some(drifted))).unwrap().unwrap();
        assert_eq!(
            drifted.check(&identity(), now()).unwrap_err(),
            Refusal::RiskNotExpressible
        );
    }

    #[test]
    fn an_unproven_occupancy_or_an_existing_stop_is_refused() {
        for key in ["old_loss_latched", "other_hard_stop"] {
            let mut latched = approval();
            latched[key] = serde_json::json!(true);
            assert_eq!(parse(&raw(Some(latched))).unwrap_err(), Refusal::UnknownOccupancy);
        }
        for key in ["known_entrances_not_concurrent", "occupancy_known_clear"] {
            let mut unknown = approval();
            unknown[key] = serde_json::json!(false);
            assert_eq!(parse(&raw(Some(unknown))).unwrap_err(), Refusal::UnknownOccupancy);
        }
    }

    #[test]
    fn a_malformed_or_unknown_member_is_a_refusal() {
        let mut broken = approval();
        broken["unexpected_member"] = serde_json::json!(1);
        assert_eq!(parse(&raw(Some(broken))).unwrap_err(), Refusal::ApprovalDrift);
        let mut broken = approval();
        broken["cash_atoms"] = serde_json::json!("70.000000000000000003");
        assert_eq!(parse(&raw(Some(broken))).unwrap_err(), Refusal::ApprovalDrift);
        let mut broken = approval();
        broken["asset"] = serde_json::json!({"collateral_symbol": "USDC", "collateral_decimals": 18, "chain_id": 56});
        assert_eq!(parse(&raw(Some(broken))).unwrap_err(), Refusal::ApprovalDrift);
        assert_eq!(parse("{").unwrap_err(), Refusal::ApprovalDrift);
    }
}

