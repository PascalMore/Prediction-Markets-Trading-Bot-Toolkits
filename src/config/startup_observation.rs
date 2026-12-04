//! Read-only R25 settings: deliberately no AppConfig, loss, or RunParameters.
use super::{ControlledInputStage, ControlledMode, PredictFunConfig, PredictNetwork, StrictJson};
use super::run_parameters::StartupEquityIntent;
use anyhow::{bail, Result};

/// Non-trading inputs for the bounded first reconcile slot.
#[derive(Debug, Clone)]
pub struct RestartReadSettings {
    network: PredictNetwork,
    intent: StartupEquityIntent,
}

impl RestartReadSettings {
    /// Validate the original public bytes without inventing a loss placeholder.
    pub fn from_raw(raw: &str) -> Result<Self> {
        if raw.len() > 131072 { bail!("PUBLIC_CONFIG"); }
        let intent = StartupEquityIntent::from_raw(raw)?;
        let strict: StrictJson = serde_json::from_str(raw)?;
        strict.check_controlled_inputs(ControlledMode::SignedFutureLive, ControlledInputStage::Observation)?;
        let inputs: PredictFunConfig = serde_json::from_value(strict.0["predict_fun"].clone())?;
        Ok(Self { network: inputs.network, intent })
    }

    pub(crate) fn network(&self) -> PredictNetwork { self.network }
    pub(crate) fn intent(&self) -> &StartupEquityIntent { &self.intent }
}
