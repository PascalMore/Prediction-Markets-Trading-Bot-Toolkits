//! R25's private risk basis; the public approval remains opaque.
use super::*;
use crate::config::run_parameters::{public_run_phase, startup_equity_loss, PublicRunPhase};
use serde_json::{Map, Value};
use super::super::runtime_claims::startup_settlement::{bind_startup_settlements, ValidatedStartupSettlements};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RiskBasis {
    LegacyAbsolute { old_risk: U256 },
    StartupEquity {
        bps: u64,
        budget: U256,
        mode: String,
        duration: u64,
        started: DateTime<Utc>,
        deadline: DateTime<Utc>,
        settlements: ValidatedStartupSettlements,
    },
}

fn exact_keys(value: &Map<String, Value>, keys: &[&str]) -> Result<(), Refusal> {
    if value.len() != keys.len() || keys.iter().any(|key| !value.contains_key(*key)) {
        return Err(Refusal::ApprovalDrift);
    }
    Ok(())
}

fn millis(value: &Value) -> Result<DateTime<Utc>, Refusal> {
    let text = value.as_str().ok_or(Refusal::ApprovalDrift)?;
    let parsed = time(text)?;
    if parsed.to_rfc3339_opts(chrono::SecondsFormat::Millis, true) != text {
        return Err(Refusal::ApprovalDrift);
    }
    Ok(parsed)
}

pub(super) fn parse_basis(raw: &str, risk: &Map<String, Value>) -> Result<RiskBasis, Refusal> {
    let phase = public_run_phase(raw).map_err(|_| Refusal::ApprovalDrift)?;
    if phase == PublicRunPhase::Legacy {
        exact_keys(risk, &["old_risk_atoms"])?;
        return Ok(RiskBasis::LegacyAbsolute {
            old_risk: atoms(risk["old_risk_atoms"].as_str().ok_or(Refusal::ApprovalDrift)?)?,
        });
    }
    if phase != PublicRunPhase::StartupEquityFinal {
        return Err(Refusal::ApprovalRequired);
    }
    exact_keys(risk, &[
        "schema_version", "loss_policy", "max_loss_bps", "budget_atoms",
        "operations_mode", "duration_seconds", "started_at", "deadline_at",
        "startup_settlement_evidence", "startup_settlement_facts_sha256",
    ])?;
    // This also checks the original integer tokens and all exact money mirrors.
    // It never calls back into this approval parser.
    let params = crate::config::RunParameters::from_raw(raw).map_err(|_| Refusal::ApprovalDrift)?;
    let started = millis(&risk["started_at"])?;
    let deadline = millis(&risk["deadline_at"])?;
    let duration = risk["duration_seconds"].as_u64().ok_or(Refusal::ApprovalDrift)?;
    if started.checked_add_signed(chrono::Duration::seconds(duration as i64)) != Some(deadline) {
        return Err(Refusal::ApprovalDrift);
    }
    let value = crate::config::run_parameters::strict_value(raw).map_err(|_| Refusal::ApprovalDrift)?;
    let outer = &value[APPROVAL_KEY];
    let binding = serde_json::json!({"run_id":outer["run_id"],"risk_window_id":outer["risk_window_id"],
        "authorization_ref":outer["authorization_ref"],"attempt_id":outer["attempt_id"],
        "candidate_identity":outer["candidate_identity"]});
    let settlements = bind_startup_settlements(outer, &binding, Some(&risk["startup_settlement_facts_sha256"]))?;
    Ok(RiskBasis::StartupEquity {
        bps: risk["max_loss_bps"].as_u64().ok_or(Refusal::ApprovalDrift)?,
        budget: params.budget,
        mode: risk["operations_mode"].as_str().ok_or(Refusal::ApprovalDrift)?.to_owned(),
        duration, started, deadline, settlements,
    })
}

impl RiskBasis {
    pub(super) fn allowance(&self, cash: U256) -> Result<U256, Refusal> {
        match self {
            Self::LegacyAbsolute { old_risk } => risk_allowance(*old_risk),
            Self::StartupEquity { bps, .. } => startup_equity_loss(cash, *bps)
                .map_err(|_| Refusal::RiskNotExpressible),
        }
    }

    pub(super) fn check_budget(&self, actual: U256) -> Result<(), Refusal> {
        let expected = match self {
            Self::LegacyAbsolute { .. } => U256::from(66_872_000_000_000_000_002u128),
            Self::StartupEquity { budget, .. } => *budget,
        };
        if actual != expected { return Err(Refusal::RiskNotExpressible); }
        Ok(())
    }

    pub(super) fn check(&self, approval: &RestartApproval, now: DateTime<Utc>) -> Result<(), Refusal> {
        if approval.remaining_loss_atoms != self.allowance(approval.cash_atoms)? {
            return Err(Refusal::RiskNotExpressible);
        }
        self.check_structure(approval)?;
        if let Self::StartupEquity { started, deadline, .. } = self {
            if now < *started || now >= *deadline { return Err(Refusal::ApprovalExpired); }
        }
        Ok(())
    }

    pub(super) fn check_structure(&self, approval: &RestartApproval) -> Result<(), Refusal> {
        if let Self::StartupEquity { budget, started, .. } = self {
            if budget.is_zero() || *budget > approval.cash_atoms
                || approval.run_id == approval.old_run_id
                || approval.risk_window_id == approval.old_risk_window_id
                || approval.authorization_ref == approval.old_authorization_ref
                || approval.attempt_id != approval.run_id
                || *started < approval.not_before || *started >= approval.expires_at {
                return Err(Refusal::ApprovalDrift);
            }
        }
        Ok(())
    }
}
