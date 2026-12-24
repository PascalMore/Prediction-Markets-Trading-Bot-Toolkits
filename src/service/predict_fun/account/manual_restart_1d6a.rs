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

#[cfg(test)]
tokio::task_local! {
    static TEST_UTC: Option<DateTime<Utc>>;
}

/// Sample real UTC unless this test task explicitly owns a scoped sample.
pub(crate) fn restart_utc_now() -> DateTime<Utc> {
    #[cfg(test)]
    if let Ok(Some(now)) = TEST_UTC.try_with(|now| *now) {
        return now;
    }
    Utc::now()
}

/// Keep an offline sample local to this future; dropping it restores real UTC.
#[cfg(test)]
pub(crate) async fn with_restart_test_utc<F: std::future::Future>(
    now: Option<DateTime<Utc>>, future: F,
) -> F::Output {
    TEST_UTC.scope(now, future).await
}

#[path = "manual_restart_1d6a/percent.rs"]
mod percent;
use percent::RiskBasis;
#[path = "manual_restart_1d6a/current_takeover.rs"]
pub(in crate::service::predict_fun::account) mod current_takeover;

/// The child uses the original no-LF Python identity codec, not recovery JSON.
pub(crate) fn live_identity_digest(value: &serde_json::Value) -> Result<String, Refusal> {
    Ok(sha256_hex(&current_takeover::old_recovery_source_canonical(value)?))
}

pub(crate) fn live_image_digest(executable: &[u8]) -> String {
    sha256_hex(executable)
}
#[cfg(test)]
pub(crate) use current_takeover::tests::{current_group_fixture, capacity_fixture, n25_fault_trader, n25_on_block};
use current_takeover::Qualification;
#[path = "manual_restart_1d6a/observation.rs"]
mod observation;
pub use observation::{ReadOnlyRestartReader, RestartObservation, RestartReconcileRead};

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
    risk_basis: RiskBasis,
    remaining_loss_atoms: U256,
}

/// The approval as the public configuration states it. Unknown members are a
/// refusal, never ignored: a typo may not silently drop a binding.
#[derive(Debug, Deserialize)]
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
    remaining_loss_atoms: String,
    #[serde(flatten)]
    risk: serde_json::Map<String, serde_json::Value>,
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
    let value = crate::config::run_parameters::strict_value(raw)
        .map_err(|_| Refusal::ApprovalDrift)?;
    let section = match value.get(APPROVAL_KEY) {
        None => return Ok(None),
        Some(serde_json::Value::Null) => return Err(Refusal::ApprovalRequired),
        Some(section) => section.clone(),
    };
    let wire: ApprovalWire =
        serde_json::from_value(section).map_err(|_| Refusal::ApprovalDrift)?;
    let risk_basis = percent::parse_basis(raw, &wire.risk)?;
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
    let approval = RestartApproval {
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
        risk_basis,
        remaining_loss_atoms: atoms(&wire.remaining_loss_atoms)?,
    };
    approval.risk_basis.check_structure(&approval)?;
    Ok(Some(approval))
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
    /// Identify an already validated Current window without renewing its approval.
    pub(crate) fn is_planned_expiry_window(&self, run_id: &str,
        options: &crate::config::controlled_live::ControlledLiveOptions,
        identity: &AccountIdentity) -> bool {
        self.current_takeover().is_some_and(|current| current.recovery().is_none())
            && self.run_id == run_id && self.risk_window_id == options.risk_window_id
            && self.authorization_ref == options.authorization_ref
            && identity.chain_id == self.account.chain_id
            && identity.trading_address.eq_ignore_ascii_case(&self.account.trading_address)
            && identity.signer_address.eq_ignore_ascii_case(&self.account.signer_address)
            && matches!(&self.risk_basis, RiskBasis::StartupEquity { started, .. }
                if self.check_window(options.operations_mode.as_str(), options.budget_secs,
                    *started, options.deadline_at, &options.params).is_ok())
    }

    /// Bind the unchanged Broker options to the same final risk and fixed clocks.
    pub fn check_window(&self, mode: &str, duration: i64, started_at: DateTime<Utc>,
        deadline_at: DateTime<Utc>, params: &crate::config::RunParameters) -> Result<(), Refusal> {
        if let RiskBasis::StartupEquity { mode: expected_mode, duration: expected_duration,
            started, deadline, budget, .. } = &self.risk_basis {
            if mode != expected_mode || u64::try_from(duration).ok() != Some(*expected_duration)
                || started_at != *started || deadline_at != *deadline
                || params.budget != *budget || params.loss != self.remaining_loss_atoms {
                return Err(Refusal::ApprovalDrift);
            }
        }
        Ok(())
    }

    pub(in crate::service::predict_fun::account) fn startup_settlements(&self)
        -> Option<&super::runtime_claims::startup_settlement::ValidatedStartupSettlements> {
        match &self.risk_basis {
            RiskBasis::StartupEquity { settlements, .. } => settlements.strict(),
            RiskBasis::LegacyAbsolute { .. } => None,
        }
    }

    pub(in crate::service::predict_fun::account) fn current_takeover(&self)
        -> Option<&current_takeover::ValidatedCurrentTakeover> {
        match &self.risk_basis {
            RiskBasis::StartupEquity { settlements, .. } => settlements.current(),
            RiskBasis::LegacyAbsolute { .. } => None,
        }
    }

    /// The approval's own internal consistency: old window, identity, validity
    /// and the risk arithmetic. It never compares cash; that is [`Self::bind`].
    pub fn check(&self, identity: &AccountIdentity, now: DateTime<Utc>) -> Result<(), Refusal> {
        let predecessor_matches = match self.current_takeover() {
            Some(current) => current.matches_predecessor(
                &self.old_run_id, &self.old_risk_window_id, &self.old_authorization_ref,
                &self.old_candidate_digest, &self.old_activation_sha256,
            ),
            None => self.old_run_id == OLD_RUN_ID,
        };
        if !predecessor_matches {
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
        self.risk_basis.check(self, now)?;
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
        if matches!(self.risk_basis, RiskBasis::StartupEquity { .. }) {
            self.risk_basis.check_budget(opening.budget)?;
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
        now: restart_utc_now(),
    };
    let cash = opening_cash(approval, &opening)?;
    if !cash.matches(&opening, claim_cash) { return Err(Refusal::OpeningCash); }
    Ok(cash)
}

// Same dependency-free FIPS-180-4 primitive used by service/clob.rs; kept
// private here because that service's helper is private and dependencies frozen.
pub(in crate::service::predict_fun::account) fn sha256_hex(input: &[u8]) -> String {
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
        if params.loss != approval.remaining_loss_atoms
            || approval.remaining_loss_atoms != approval.risk_basis.allowance(approval.cash_atoms)?
        { return Err(Refusal::RiskNotExpressible); }
        approval.risk_basis.check_budget(params.budget)?;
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
#[path = "manual_restart_1d6a/tests.rs"]
pub(crate) mod tests;

