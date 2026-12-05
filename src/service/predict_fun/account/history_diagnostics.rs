//! Bounded observations for the original history failure, never account evidence.
use super::manual_restart_1d6a::sha256_hex;
use crate::service::venue::{Closure, ExecutionSnapshot, VenueError, VenueErrorCode};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeSet, HashSet};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(in crate::service::predict_fun) enum DiagnosticReason {
    AccountingNotComplete, ClosureNotFinal, CumulativeMismatch, FactInvalidOrMissing,
    IdentityConflict, MatchDuplicate, PagesNotComplete, PageCapReached, PaginationLoop,
    ReadDegraded, RpcReadUnavailable, SettlementUnproven, Unclassified, VenueReadUnavailable,
}

#[derive(Debug, Default)]
pub(in crate::service::predict_fun) struct OrderReadNotes {
    pub degraded: bool,
    pub reasons: BTreeSet<DiagnosticReason>,
}
impl OrderReadNotes {
    /// Classify only the typed boundary, or exact constants at a local producer.
    pub fn capture<T>(&mut self, result: anyhow::Result<T>, local: bool) -> anyhow::Result<T> {
        if let Err(error) = &result { self.error(error, local); }
        result
    }
    pub fn error(&mut self, error: &anyhow::Error, local: bool) {
        use DiagnosticReason::*;
        let reason = if let Some(venue) = error.downcast_ref::<VenueError>() {
            if venue.code == VenueErrorCode::AccountMismatch { IdentityConflict }
            else if venue.code == VenueErrorCode::ReadUnavailable && venue.step == "rpc"
                && matches!(venue.reason.as_str(), "RPC_TRANSPORT" | "RPC_HTTP" | "RPC_JSON") {
                RpcReadUnavailable
            } else { Unclassified }
        } else if error.is::<super::super::ApiError>() || error.is::<reqwest::Error>() {
            VenueReadUnavailable
        } else if error.is::<serde_json::Error>() { FactInvalidOrMissing }
        else if local {
            match error.to_string().as_str() {
                "READ_UNAVAILABLE:PAGE_CAP" => PageCapReached,
                "READ_UNAVAILABLE:PAGINATION_LOOP" => PaginationLoop,
                "FACT_INCOMPLETE:AMBIGUOUS_MATCH_DUPLICATE" => MatchDuplicate,
                "ACCOUNT_MISMATCH:MARKET_MISMATCH" | "ACCOUNT_MISMATCH:LEG_IDENTITY_MISMATCH" => IdentityConflict,
                "FACT_INCOMPLETE:MISSING_CONTRACT_ORDER" | "FACT_INCOMPLETE:MISSING_TOKEN"
                | "FACT_INCOMPLETE:SIDE" | "FACT_INCOMPLETE:AMOUNT"
                | "FACT_INCOMPLETE:EXPIRATION" | "FACT_INCOMPLETE:EXECUTED_AT" => FactInvalidOrMissing,
                _ => Unclassified,
            }
        } else { Unclassified };
        self.reasons.insert(reason);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(in crate::service::predict_fun) struct CheckTriple {
    pub pages_complete: Option<bool>,
    pub accounting_complete: Option<bool>,
    pub closure_final: Option<bool>,
}
impl CheckTriple {
    pub fn snapshot(snapshot: &ExecutionSnapshot) -> Self {
        Self { pages_complete: Some(snapshot.pages_complete),
            accounting_complete: Some(snapshot.accounting_complete()),
            closure_final: Some(matches!(snapshot.closure, Closure::Final { .. })) }
    }
    fn unknown() -> Self {
        Self { pages_complete: None, accounting_complete: None, closure_final: None }
    }
    pub fn complete(&self) -> bool {
        *self == Self { pages_complete: Some(true), accounting_complete: Some(true), closure_final: Some(true) }
    }
    fn values(self) -> [Option<bool>; 3] {
        [self.pages_complete, self.accounting_complete, self.closure_final]
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(in crate::service::predict_fun) enum SnapshotState { Returned, Degraded, Unavailable }

/// Immutable diagnostic; callers can only extract and validate its public projection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DiagnosticV1 {
    schema_version: &'static str,
    scope: &'static str,
    order_fingerprint: String,
    snapshot_state: SnapshotState,
    gate_checks: CheckTriple,
    observed_checks: CheckTriple,
    reasons: Vec<DiagnosticReason>,
}

pub(in crate::service::predict_fun) fn fingerprint(hash: &str) -> Option<String> {
    if !hash.starts_with("0x") || hash.len() != 66
        || !hash.as_bytes()[2..].iter().all(u8::is_ascii_hexdigit) { return None; }
    Some(sha256_hex(format!("btc5m-history-order-fingerprint/1\n{}\n", hash.to_ascii_lowercase()).as_bytes()))
}

// A dependency argument permits collision tests without claiming a real SHA collision.
pub(in crate::service::predict_fun) fn uniquely_declared(
    fingerprint_value: &str, declared: &[String], digest: impl Fn(&str) -> Option<String>,
) -> bool {
    let matches: HashSet<_> = declared.iter()
        .filter(|hash| digest(hash).as_deref() == Some(fingerprint_value))
        .map(|hash| hash.to_ascii_lowercase()).collect();
    matches.len() == 1
}

impl DiagnosticV1 {
    pub(in crate::service::predict_fun) fn new(
        hash: &str, snapshot: Option<&ExecutionSnapshot>, notes: &OrderReadNotes,
    ) -> Option<Self> {
        use DiagnosticReason::*;
        let mut reasons = notes.reasons.clone();
        let (state, gate, observed) = match snapshot {
            None => (SnapshotState::Unavailable, CheckTriple::unknown(), CheckTriple::unknown()),
            Some(snapshot) => {
                let gate = CheckTriple::snapshot(snapshot);
                if gate.complete() { return None; }
                if notes.degraded {
                    reasons.insert(ReadDegraded);
                    (SnapshotState::Degraded, gate, CheckTriple::unknown())
                } else {
                    for (check, reason) in gate.values().into_iter().zip([
                        PagesNotComplete, AccountingNotComplete, ClosureNotFinal,
                    ]) { if check == Some(false) { reasons.insert(reason); } }
                    (SnapshotState::Returned, gate, gate)
                }
            }
        };
        if reasons.is_empty() || (state == SnapshotState::Degraded && reasons.len() == 1) {
            reasons.insert(Unclassified);
        }
        let mut reasons: Vec<_> = reasons.into_iter().collect();
        reasons.sort_by_key(|reason| serde_json::to_string(reason).unwrap());
        Some(Self { schema_version: "btc5m-history-closure-diagnostic/1",
            scope: "FIRST_OBSERVED_HISTORY_ORDER_FAILURE", order_fingerprint: fingerprint(hash)?,
            snapshot_state: state, gate_checks: gate, observed_checks: observed, reasons })
    }

    /// Validate against this invocation's complete declaration before publishing.
    pub fn to_public_value(&self, declared_orders: &[String]) -> Option<Value> {
        use DiagnosticReason::*;
        if self.reasons.is_empty() || self.reasons.len() > 14
            || !uniquely_declared(&self.order_fingerprint, declared_orders, fingerprint) { return None; }
        let predicates = [PagesNotComplete, AccountingNotComplete, ClosureNotFinal];
        let valid = match self.snapshot_state {
            SnapshotState::Returned => self.gate_checks == self.observed_checks
                && self.gate_checks.values().iter().all(Option::is_some)
                && !self.gate_checks.complete() && !self.reasons.contains(&ReadDegraded)
                && self.gate_checks.values().into_iter().zip(predicates).all(|(check, reason)|
                    self.reasons.contains(&reason) == (check == Some(false))),
            SnapshotState::Degraded => self.gate_checks.values() == [Some(false); 3]
                && self.observed_checks == CheckTriple::unknown()
                && self.reasons.contains(&ReadDegraded) && self.reasons.len() >= 2
                && predicates.iter().all(|reason| !self.reasons.contains(reason)),
            SnapshotState::Unavailable => self.gate_checks == CheckTriple::unknown()
                && self.observed_checks == CheckTriple::unknown()
                && !self.reasons.contains(&ReadDegraded)
                && predicates.iter().all(|reason| !self.reasons.contains(reason)),
        };
        if !valid { return None; }
        let value = serde_json::to_value(self).ok()?;
        (serde_json::to_vec(&value).ok()?.len() <= 2048).then_some(value)
    }
}

struct HistoryFailureContext { diagnostic: DiagnosticV1, legacy_display: String }
impl fmt::Display for HistoryFailureContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.legacy_display)
    }
}
impl fmt::Debug for HistoryFailureContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("HistoryFailureContext")
    }
}

/// Borrow the original immutable attachment without formatting the error chain.
pub fn from_error(error: &anyhow::Error) -> Option<&DiagnosticV1> {
    error.downcast_ref::<HistoryFailureContext>().map(|context| &context.diagnostic)
}
pub(in crate::service::predict_fun) fn attach(
    error: anyhow::Error, diagnostic: Option<DiagnosticV1>,
) -> anyhow::Error {
    match diagnostic {
        Some(diagnostic) => {
            let legacy_display = error.to_string();
            error.context(HistoryFailureContext { diagnostic, legacy_display })
        }
        None => error,
    }
}
