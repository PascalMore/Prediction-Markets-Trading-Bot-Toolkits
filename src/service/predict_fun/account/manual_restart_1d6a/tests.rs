    use super::*;
    use crate::config::controlled_live::ActivationAccountIdentity;
    use crate::models::VenueId;
    use crate::service::venue::AccountMode;
    use serde_json::Value;
    use crate::service::predict_fun::PredictFunTrader;

// One signed synthetic dataset, never a cached qualification or read result.
struct Rr26History {
    inner: std::sync::Arc<dyn super::super::SyntheticTransport>,
    file: std::path::PathBuf,
    facts: std::sync::Mutex<Value>,
}
impl Rr26History {
    fn response(&self, kind: &str, key: String, observed: Option<Value>) -> Value {
        let mut facts = self.facts.lock().unwrap();
        if facts[kind].get(&key).is_none() {
            facts[kind][&key] = observed.expect("uncaptured synthetic transport query");
            std::fs::write(&self.file, serde_json::to_vec(&*facts).unwrap()).unwrap();
        }
        facts[kind][&key].clone()
    }
}
impl super::super::SyntheticTransport for Rr26History {
    fn auth_token(&self) -> String { self.inner.auth_token() }
    fn sign(&self, _: &crate::service::predict_fun::Order) -> anyhow::Result<(alloy_primitives::B256, String)> {
        panic!("RR26 signing sentinel");
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, crate::service::venue::VenueError> {
        Ok(self.response("rpc", format!("{method}:{params}"), self.inner.rpc(method, params).ok()))
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        assert_ne!((method.as_str(), path), ("POST", "/orders"), "RR26 POST sentinel");
        let observed = self.inner.rest(method, path, bearer, body).ok().map(Value::String);
        Ok(self.response("rest", format!("{method}:{path}:{body:?}"), observed).as_str().unwrap().into())
    }
}

pub(crate) fn rr26_history_transport(mut source: PredictFunTrader, hashes: Vec<String>) -> (PredictFunTrader, Vec<String>) {
    let file = std::path::PathBuf::from(std::env::var("RR26_SYNTHETIC_HISTORY").unwrap());
    let facts: Value = if file.exists() { serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap() }
        else { serde_json::json!({"orders":hashes,"rpc":{},"rest":{}}) };
    let hashes = serde_json::from_value(facts["orders"].clone()).unwrap();
    let inner = source.client.synthetic.as_ref().unwrap().clone();
    std::sync::Arc::get_mut(&mut source.client).unwrap().synthetic = Some(std::sync::Arc::new(Rr26History {
        inner, file, facts: std::sync::Mutex::new(facts),
    }));
    (source, hashes)
}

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

    pub(crate) fn r25_raw() -> String {
        let mut section = approval();
        section.as_object_mut().unwrap().remove("old_risk_atoms");
        let (usdt, ctf, _) = crate::service::predict_fun::account::assets(56, false, false);
        section["startup_settlement_evidence"] = serde_json::json!({
            "schema_version":"btc5m-startup-settlements/1","chain_id":56,
            "account_identity":section["account_identity"],"deployment_id":section["deployment_id"],
            "collateral_contract":usdt,"ctf_contract":ctf,"sources":[],"entries":[]});
        section["startup_settlement_facts_sha256"] = serde_json::json!("e".repeat(64));
        for (key, value) in serde_json::json!({
            "schema_version": "btc5m-manual-restart/2",
            "loss_policy": "startup_equity_percent_v1",
            "max_loss_bps": 2000,
            "budget_atoms": "66872000000000000002",
            "operations_mode": "supervised",
            "duration_seconds": 21600,
            "started_at": "2026-12-03T12:00:00.000Z",
            "deadline_at": "2026-12-03T18:00:00.000Z",
            "cash_atoms": "87644512986227323800",
            "remaining_loss_atoms": "17528902000000000000"
        }).as_object().unwrap() {
            section[key] = value.clone();
        }
        let base = public_raw(None, RESTART_BUDGET_TEXT, 17.528902);
        let mut value: serde_json::Value = serde_json::from_str(&base).unwrap();
        value["controlled_run"]["loss_policy"] = serde_json::json!("startup_equity_percent_v1");
        value["controlled_run"]["max_loss_bps"] = serde_json::json!(2000);
        value["controlled_run"]["operations_mode"] = serde_json::json!("supervised");
        value["controlled_run"]["duration_seconds"] = serde_json::json!(21600);
        section["public_config_sha256"] = serde_json::json!(sha256_hex(value.to_string().as_bytes()));
        value[APPROVAL_KEY] = section;
        value.to_string()
    }

    #[test]
    fn rr26_strict_old_scope_unchanged() {
        // A complete Strict /2 remains fixed to its historical predecessor.
        let declared = vec![format!("0x{}", "d".repeat(64))];
        let parsed = for_native(&r25_raw(), &declared).unwrap().unwrap();
        assert!(parsed.check(&identity(), now()).is_ok());
        let mut drifted = parsed.clone();
        drifted.old_run_id = "rr26-dynamic-predecessor-not-strict".into();
        assert_eq!(drifted.check(&identity(), now()), Err(Refusal::ApprovalDrift));
        // The legacy absolute-risk branch is equally unchanged.
        let mut legacy = self::parsed();
        legacy.old_run_id = "rr26-dynamic-predecessor-not-legacy".into();
        assert_eq!(legacy.check(&identity(), now()), Err(Refusal::ApprovalDrift));
    }

    #[test]
    fn r25_v2_bindings_reject_drift() {
        let raw = r25_raw();
        let declared = vec![format!("0x{}", "d".repeat(64))];
        let approval = for_native(&raw, &declared).unwrap().unwrap();
        let who = identity();
        let mut opening = opening_for(&who, 87_644_512_986_227_323_800);
        assert!(approval.bind(&opening).is_ok());
        for delta in [U256::from(1), U256::MAX] {
            opening.collateral = U256::from(87_644_512_986_227_323_800u128).wrapping_add(delta);
            assert_eq!(approval.bind(&opening), Err(Refusal::OpeningCash));
        }
        for (key, value) in [
            ("old_risk_atoms", serde_json::json!("0")),
            ("schema_version", serde_json::json!("btc5m-manual-restart/3")),
            ("duration_seconds", serde_json::json!(21601)),
            ("started_at", serde_json::json!("2026-12-03T12:00:00Z")),
            ("deadline_at", serde_json::json!("2026-12-03T18:00:01.000Z")),
            ("run_id", serde_json::json!(OLD_RUN_ID)),
            ("budget_atoms", serde_json::json!("66872000000000000003")),
            ("remaining_loss_atoms", serde_json::json!("17528902000000000001")),
        ] {
            let mut changed: serde_json::Value = serde_json::from_str(&raw).unwrap();
            changed[APPROVAL_KEY][key] = value;
            assert!(for_native(&changed.to_string(), &declared).is_err(), "{key}");
        }
    }

    #[test]
    fn r25_v2_never_falls_back_or_encodes_zero_old_risk() {
        let raw = r25_raw();
        assert!(!raw.contains("old_risk_atoms"));
        let parsed = parse(&raw).unwrap().unwrap();
        assert_eq!(parsed.remaining_loss_atoms, U256::from(17_528_902_000_000_000_000u128));
        let mut value: serde_json::Value = serde_json::from_str(&raw).unwrap();
        value["controlled_run"].as_object_mut().unwrap().remove("loss_policy");
        value["controlled_run"].as_object_mut().unwrap().remove("max_loss_bps");
        assert!(parse(&value.to_string()).is_err());
        let duplicate = raw.replacen("\"max_loss_bps\":2000", "\"max_loss_bps\":2000,\"max_loss_bps\":2000", 1);
        assert!(parse(&duplicate).is_err());
        for token in ["2000.0", "2e3", "true", "\"2000\""] {
            let changed = raw.replace("\"max_loss_bps\":2000", &format!("\"max_loss_bps\":{token}"));
            assert!(parse(&changed).is_err(), "{token}");
        }
    }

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
