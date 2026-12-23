//! Frozen BTC5m public money and duration. No credentials, IO, or float-to-atoms conversion.
use alloy_primitives::U256;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Derive the percentage loss at the original micro-USDT precision.
/// Intermediate overflow is a refusal even if division would make it fit.
pub fn startup_equity_loss(cash: U256, bps: u64) -> Result<U256> {
    if cash.is_zero() || !(1..=10_000).contains(&bps) {
        bail!("RESTART_RISK_NOT_EXPRESSIBLE");
    }
    let quantum = U256::from(1_000_000_000_000u64);
    let product = cash.checked_mul(U256::from(bps))
        .ok_or_else(|| anyhow::anyhow!("RESTART_RISK_NOT_EXPRESSIBLE"))?;
    let result = (product / (U256::from(10_000) * quantum)).checked_mul(quantum)
        .ok_or_else(|| anyhow::anyhow!("RESTART_RISK_NOT_EXPRESSIBLE"))?;
    let ceiling = U256::from(1_000_000_000u64) * U256::from(1_000_000_000_000_000_000u128);
    if result.is_zero() || result > cash || result > ceiling || result % quantum != U256::ZERO {
        bail!("RESTART_RISK_NOT_EXPRESSIBLE");
    }
    Ok(result)
}

/// Opt-in public run settings; legacy modes have none.
///
/// `budget_usdt` may be a JSON number (up to six decimals) or a decimal string
/// with up to eighteen decimals. A string is the only way to state a budget at
/// atom precision (for example a post-claim balance of
/// `98.148096491228070176`), so the declared C0 can equal the observed
/// collateral atom-for-atom.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RunSettings {
    pub budget_usdt: serde_json::Value,
    pub duration_seconds: u64,
    pub operations_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_loss_bps: Option<u64>,
}

/// A closed phase; an observation intent is never a spendable parameter set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicRunPhase {
    Legacy,
    StartupEquityIntent,
    StartupEquityFinal,
}

/// The five non-loss amounts and fixed public intent, without K0 or approval.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupEquityIntent {
    pub budget: U256,
    pub target: U256,
    pub order: U256,
    pub market: U256,
    pub total: U256,
    pub bps: u64,
    pub operations_mode: String,
    pub duration_seconds: u64,
}

/// Parse without losing the existing duplicate-key protection.
pub(crate) fn strict_value(raw: &str) -> Result<serde_json::Value> {
    let strict: super::StrictJson = serde_json::from_str(raw)?;
    Ok(strict.0)
}

/// Classify exact new-policy shapes before loading any trading configuration.
pub fn public_run_phase(raw: &str) -> Result<PublicRunPhase> {
    let strict: super::StrictJson = serde_json::from_str(raw)?;
    let value = strict.0;
    let settings = value.get("controlled_run");
    let policy = settings.and_then(|s| s.get("loss_policy"));
    let bps = settings.and_then(|s| s.get("max_loss_bps"));
    let approval = value.get("manual_restart_1d6a");
    if let Some(approval) = approval {
        let incident = approval["schema_version"] == "btc5m-manual-restart/5";
        if incident != (approval["current_takeover_evidence"]["schema_version"] == "btc5m-restart-safety-facts/4")
            || incident != (approval["recovery_input"]["schema_version"] == "btc5m-unknown-recovery-input/2")
            || incident != approval.get("confirmation_sha256").is_some()
            || incident != approval.get("launch_permission_sha256").is_some()
            || (incident && (bps.and_then(|b| b.as_u64()) != Some(2000) || raw.len() > 131072)) {
            bail!("RESTART_APPROVAL_DRIFT");
        }
    }
    if policy.is_none() && bps.is_none() {
        if approval.is_some_and(|a| a.get("schema_version").is_some()) {
            bail!("RESTART_APPROVAL_DRIFT");
        }
        return Ok(PublicRunPhase::Legacy);
    }
    if policy.and_then(|p| p.as_str()) != Some("startup_equity_percent_v1") || bps.is_none() {
        bail!("PUBLIC_CONFIG: CONTROLLED_RUN");
    }
    StartupEquityIntent::from_value(raw, &value)?;
    let loss = value.pointer("/strategies/limits/max_loss_usd");
    match (loss.is_some(), approval.is_some()) {
        (false, false) => Ok(PublicRunPhase::StartupEquityIntent),
        (true, true) if matches!(approval.and_then(|a| a.get("schema_version")).and_then(|s| s.as_str()),
            Some("btc5m-manual-restart/2" | "btc5m-manual-restart/3" | "btc5m-manual-restart/4" | "btc5m-manual-restart/5")) => Ok(PublicRunPhase::StartupEquityFinal),
        _ => bail!("RESTART_APPROVAL_DRIFT"),
    }
}

fn integer_token(raw: &str, path: &str) -> Result<u64> {
    let mut tokens = HashMap::new();
    collect_tokens(raw.as_bytes(), &mut 0, "", &mut tokens)?;
    let token = tokens.get(path).ok_or_else(|| anyhow::anyhow!("PUBLIC_CONFIG: INTEGER"))?;
    if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_digit()) {
        bail!("PUBLIC_CONFIG: INTEGER");
    }
    Ok(token.parse()?)
}

impl StartupEquityIntent {
    /// Validate the read-only intent without synthesizing a loss value.
    pub fn from_raw(raw: &str) -> Result<Self> {
        if public_run_phase(raw)? != PublicRunPhase::StartupEquityIntent {
            bail!("RESTART_APPROVAL_DRIFT");
        }
        let strict: super::StrictJson = serde_json::from_str(raw)?;
        Self::from_value(raw, &strict.0)
    }

    fn from_value(raw: &str, value: &serde_json::Value) -> Result<Self> {
        let settings: RunSettings = serde_json::from_value(value["controlled_run"].clone())?;
        if value["controlled_run"].as_object().map(|s| s.len()) != Some(5) {
            bail!("PUBLIC_CONFIG: CONTROLLED_RUN");
        }
        let bps = integer_token(raw, "/controlled_run/max_loss_bps")?;
        let seconds = integer_token(raw, "/controlled_run/duration_seconds")?;
        if !(1..=10000).contains(&bps) || settings.max_loss_bps != Some(bps)
            || settings.loss_policy.as_deref() != Some("startup_equity_percent_v1")
            || seconds == 0 || seconds > match settings.operations_mode.as_str() {
                "supervised" => 21600, "unattended" => 86400,
                _ => bail!("PUBLIC_CONFIG: CONTROLLED_RUN"),
            }
        { bail!("PUBLIC_CONFIG: CONTROLLED_RUN"); }
        let mut tokens = HashMap::new();
        collect_tokens(raw.as_bytes(), &mut 0, "", &mut tokens)?;
        let amount = |path: &str| -> Result<U256> {
            money_atoms(tokens.get(path).ok_or_else(|| anyhow::anyhow!("PUBLIC_CONFIG: MONEY"))?)
        };
        let budget = match &settings.budget_usdt {
            serde_json::Value::String(text) => budget_atoms_text(text)?,
            _ => amount("/controlled_run/budget_usdt")?,
        };
        let result = Self { budget,
            target: amount("/strategies/btc_arb/order_usd")?,
            order: amount("/strategies/limits/max_order_usd")?,
            market: amount("/strategies/limits/max_market_usd")?,
            total: amount("/strategies/limits/max_total_usd")?,
            bps, operations_mode: settings.operations_mode, duration_seconds: seconds };
        if !(result.target <= result.order && result.order <= result.market
            && result.market <= result.total && result.total <= result.budget) {
            bail!("PUBLIC_CONFIG: MONEY_RELATION");
        }
        Ok(result)
    }
}

/// Check final money mirrors using parsed tokens, without calling the approval parser.
pub fn check_percent_parameters(raw: &str, params: &RunParameters) -> Result<()> {
    let strict: super::StrictJson = serde_json::from_str(raw)?;
    let value = strict.0;
    let intent = StartupEquityIntent::from_value(raw, &value)?;
    let approval = &value["manual_restart_1d6a"];
    let atom = |key: &str| -> Result<U256> {
        let token = approval[key].as_str().ok_or_else(|| anyhow::anyhow!("RESTART_APPROVAL_DRIFT"))?;
        if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) { bail!("RESTART_APPROVAL_DRIFT"); }
        Ok(token.parse()?)
    };
    let cash = atom("cash_atoms")?;
    let loss = startup_equity_loss(cash, intent.bps)?;
    if approval.get("old_risk_atoms").is_some()
        || !matches!(approval["schema_version"].as_str(), Some("btc5m-manual-restart/2" | "btc5m-manual-restart/3" | "btc5m-manual-restart/4" | "btc5m-manual-restart/5"))
        || approval["loss_policy"] != "startup_equity_percent_v1"
        || integer_token(raw, "/manual_restart_1d6a/max_loss_bps")? != intent.bps
        || integer_token(raw, "/manual_restart_1d6a/duration_seconds")? != intent.duration_seconds
        || approval["operations_mode"].as_str() != Some(intent.operations_mode.as_str())
        || atom("budget_atoms")? != intent.budget || params.budget != intent.budget
        || intent.budget > cash || atom("remaining_loss_atoms")? != loss || params.loss != loss {
        bail!("RESTART_APPROVAL_DRIFT");
    }
    Ok(())
}

impl RunSettings {
    /// The budget's exact atoms: a decimal string to eighteen places, or a
    /// number to the historical six.
    pub fn budget_atoms(&self) -> Result<U256> {
        match &self.budget_usdt {
            serde_json::Value::String(text) => budget_atoms_text(text),
            serde_json::Value::Number(_) => atoms_of_token(&self.budget_usdt.to_string()),
            _ => bail!("PUBLIC_CONFIG: MONEY"),
        }
    }
}

/// Exact original-token money, frozen for the lifetime of one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunParameters {
    pub budget: U256,
    pub target: U256,
    pub order: U256,
    pub market: U256,
    pub total: U256,
    pub loss: U256,
}

impl RunParameters {
    /// Historical fixture defaults only; new live entry points require public settings.
    pub fn legacy() -> Self {
        let unit = U256::from(1_000_000_000_000_000_000u128);
        Self { budget: unit * U256::from(98), target: unit, order: unit, market: unit,
            total: unit * U256::from(10), loss: unit * U256::from(20) }
    }

    /// Whether the public money relation holds: target≤order≤market≤total≤budget.
    pub fn ordered(&self) -> bool {
        self.target <= self.order && self.order <= self.market
            && self.market <= self.total && self.total <= self.budget
    }

    /// The public settings a file declares, when it is the parameterized entry.
    pub fn declared_settings(raw: &str) -> Result<Option<RunSettings>> {
        let value: serde_json::Value = serde_json::from_str(raw)?;
        match value.get("controlled_run") {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(_) => Ok(Some(serde_json::from_value(value["controlled_run"].clone())?)),
        }
    }

    /// Read the six money tokens at their exact JSON paths after strict JSON validation.
    pub fn from_raw(raw: &str) -> Result<Self> {
        let phase = public_run_phase(raw)?;
        if phase == PublicRunPhase::StartupEquityIntent { bail!("RESTART_APPROVAL_REQUIRED"); }
        let value: serde_json::Value = serde_json::from_str(raw)?;
        let settings: RunSettings = serde_json::from_value(value["controlled_run"].clone())?;
        let mode = match settings.operations_mode.as_str() {
            "supervised" => super::controlled_live::OperationsMode::Supervised,
            "unattended" => super::controlled_live::OperationsMode::Unattended,
            _ => bail!("PUBLIC_CONFIG: CONTROLLED_RUN"),
        };
        if settings.duration_seconds > 86_400 || !mode.allows_duration(
            chrono::Duration::seconds(settings.duration_seconds as i64)) {
            bail!("PUBLIC_CONFIG: DURATION");
        }
        let mut tokens = HashMap::new();
        collect_tokens(raw.as_bytes(), &mut 0, "", &mut tokens)?;
        let amount = |path: &str| -> Result<U256> {
            money_atoms(tokens.get(path).ok_or_else(|| anyhow::anyhow!("PUBLIC_CONFIG: MONEY"))?)
        };
        // A string budget is read exactly at up to eighteen decimals; a numeric
        // budget keeps the original token and the historical six-decimal cap.
        let budget = match &settings.budget_usdt {
            serde_json::Value::String(text) => budget_atoms_text(text)?,
            _ => amount("/controlled_run/budget_usdt")?,
        };
        let params = Self {
            budget,
            target: amount("/strategies/btc_arb/order_usd")?,
            order: amount("/strategies/limits/max_order_usd")?,
            market: amount("/strategies/limits/max_market_usd")?,
            total: amount("/strategies/limits/max_total_usd")?,
            loss: amount("/strategies/limits/max_loss_usd")?,
        };
        if !params.ordered() {
            bail!("PUBLIC_CONFIG: MONEY_RELATION");
        }
        if phase == PublicRunPhase::StartupEquityFinal { check_percent_parameters(raw, &params)?; }
        Ok(params)
    }
}

/// The atoms of a configuration float, only when its shortest round-trip
/// decimal text is itself an exact public token. This compares a parsed value
/// against a frozen amount; it never creates a spendable one.
pub fn atoms_of_float(value: f64) -> Result<U256> {
    if !value.is_finite() || value <= 0.0 { bail!("PUBLIC_CONFIG: MONEY"); }
    money_atoms(&format!("{value}"))
}

/// The atoms of one public JSON number token, read exactly.
pub fn atoms_of_token(token: &str) -> Result<U256> {
    money_atoms(token)
}

/// The atoms of a budget given as a plain decimal USDT string.
///
/// A budget may be stated to eighteen decimal places so it can equal the
/// observed collateral atom-for-atom (for example a claimed payout). Only a
/// plain `digits[.digits]` form is accepted: no sign, no exponent, no grouping.
/// More than eighteen fractional digits is a refusal, never a truncation.
pub fn budget_atoms_text(text: &str) -> Result<U256> {
    let invalid = || anyhow::anyhow!("PUBLIC_CONFIG: MONEY_PRECISION");
    if text.is_empty() {
        return Err(invalid());
    }
    let mut digits = String::with_capacity(text.len());
    let mut fraction = 0u32;
    let mut seen_dot = false;
    for ch in text.chars() {
        match ch {
            '0'..='9' => {
                digits.push(ch);
                if seen_dot {
                    fraction += 1;
                }
            }
            '.' if !seen_dot => seen_dot = true,
            _ => return Err(invalid()),
        }
    }
    if digits.is_empty() || fraction > 18 || (seen_dot && fraction == 0) {
        return Err(invalid());
    }
    let value: U256 = digits.parse().map_err(|_| invalid())?;
    let factor = U256::from(10u128.pow(18 - fraction));
    let atoms = value.checked_mul(factor).ok_or_else(invalid)?;
    // At most 1e9 USDT, the same public ceiling the numeric path enforces.
    if atoms.is_zero() || atoms > U256::from(1_000_000_000u128) * U256::from(1_000_000_000_000_000_000u128) {
        return Err(invalid());
    }
    Ok(atoms)
}

/// At most six decimal places and 1e9 USDT: micro-USDT stays distinguishable by
/// the existing float strategy inputs. Cash/risk atoms are derived only here.
fn money_atoms(token: &str) -> Result<U256> {
    let invalid = || anyhow::anyhow!("PUBLIC_CONFIG: MONEY_PRECISION");
    let (mantissa, exponent) = match token.find(['e', 'E']) {
        Some(index) => (&token[..index], token[index + 1..].parse::<i32>().map_err(|_| invalid())?),
        None => (token, 0),
    };
    if mantissa.starts_with('-') || exponent.abs() > 100 { return Err(invalid()); }
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let mut micros = digits.parse::<u128>().map_err(|_| invalid())?;
    let power = 6i32.checked_add(exponent).and_then(|n| n.checked_sub(fraction.len() as i32))
        .ok_or_else(invalid)?;
    if power >= 0 {
        micros = micros.checked_mul(10u128.checked_pow(power as u32).ok_or_else(invalid)?)
            .ok_or_else(invalid)?;
    } else {
        let divisor = 10u128.checked_pow(power.unsigned_abs()).ok_or_else(invalid)?;
        if micros % divisor != 0 { return Err(invalid()); }
        micros /= divisor;
    }
    if micros == 0 || micros > 1_000_000_000_000_000 { return Err(invalid()); }
    Ok(U256::from(micros) * U256::from(1_000_000_000_000u64))
}

// This small lexical walk only locates original numeric tokens. serde/StrictJson
// owns grammar, duplicates and types; keys are decoded by serde (including escapes).
fn collect_tokens(raw: &[u8], cursor: &mut usize, path: &str,
    tokens: &mut HashMap<String, String>) -> Result<()> {
    fn whitespace(raw: &[u8], cursor: &mut usize) {
        while raw.get(*cursor).is_some_and(u8::is_ascii_whitespace) { *cursor += 1; }
    }
    fn string(raw: &[u8], cursor: &mut usize) -> Result<String> {
        let start = *cursor;
        *cursor += 1;
        while *cursor < raw.len() {
            match raw[*cursor] {
                b'\\' => *cursor += 2,
                b'"' => { *cursor += 1; return Ok(serde_json::from_slice(&raw[start..*cursor])?); }
                _ => *cursor += 1,
            }
        }
        bail!("PUBLIC_CONFIG: JSON")
    }
    whitespace(raw, cursor);
    match raw.get(*cursor) {
        Some(b'{') => {
            *cursor += 1;
            loop {
                whitespace(raw, cursor);
                if raw.get(*cursor) == Some(&b'}') { *cursor += 1; break; }
                let key = string(raw, cursor)?;
                whitespace(raw, cursor);
                *cursor += 1; // colon, already checked by serde
                collect_tokens(raw, cursor, &format!("{path}/{key}"), tokens)?;
                whitespace(raw, cursor);
                if raw.get(*cursor) == Some(&b',') { *cursor += 1; }
            }
        }
        Some(b'[') => {
            *cursor += 1;
            loop {
                whitespace(raw, cursor);
                if raw.get(*cursor) == Some(&b']') { *cursor += 1; break; }
                collect_tokens(raw, cursor, &format!("{path}/[]"), tokens)?;
                whitespace(raw, cursor);
                if raw.get(*cursor) == Some(&b',') { *cursor += 1; }
            }
        }
        Some(b'"') => { string(raw, cursor)?; }
        Some(_) => {
            let start = *cursor;
            while raw.get(*cursor).is_some_and(|c| !c.is_ascii_whitespace() && !b",]}".contains(c)) {
                *cursor += 1;
            }
            let token = std::str::from_utf8(&raw[start..*cursor])?;
            if token.starts_with(|c: char| c.is_ascii_digit() || c == '-') {
                tokens.insert(path.to_owned(), token.to_owned());
            }
        }
        None => bail!("PUBLIC_CONFIG: JSON"),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
