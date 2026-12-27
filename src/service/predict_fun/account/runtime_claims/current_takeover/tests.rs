//! Malicious map injection is deliberately below full history member proof.

struct StageHook {
    action: Box<dyn FnOnce(&PredictFunTrader) + Send>,
    release: Option<tokio::sync::oneshot::Receiver<()>>,
}
tokio::task_local! { static STAGE_HOOK: RefCell<Option<StageHook>>; }

/// Consume the task-local action before awaiting; no lock or borrow spans the wait.
pub(in crate::service::predict_fun::account) async fn before_history_stage(trader: &PredictFunTrader) {
    let hook = STAGE_HOOK.try_with(|slot| slot.borrow_mut().take()).ok().flatten();
    if let Some(hook) = hook {
        (hook.action)(trader);
        if let Some(release) = hook.release { let _ = release.await; }
    }
}

fn r27_assert_real_stage_boundary(trader: &PredictFunTrader) {
    assert!(RECEIPT.with(|slot| slot.borrow().is_some()), "real Current receipt before stage");
    assert!(!trader.history_proven.read().is_empty(), "real history proof before stage");
    assert!(trader.run_context.read().as_ref().unwrap().reconciled_orders.iter()
        .all(|hash| trader.generations.read().get(hash).is_some_and(|value| *value > 0)));
}

#[tokio::test]
async fn rr27_full_runtime_receipt_then_real_stage_conflict() {
    let (trader, transport) = r27_runtime_fixture(true).await;
    let (warm, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
    let _snapshot = warm.unwrap().snapshot;
    assert!(receipt.is_some() && cold_required(&trader).unwrap());
    let before = transport.calls.lock().len();
    let (peer, _, _) = capacity_context(2, 1, "mixed").await.unwrap();
    assert_ne!(peer.identity(), trader.identity(), "independent synthetic identity");
    let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let called = reached.clone();
    let hook = StageHook { release: None, action: Box::new(move |owner| {
        r27_assert_real_stage_boundary(owner);
        // Move the opaque owner twice. No assertion, await or early return between swaps.
        {
            let mut owner_state = owner.startup_history.write();
            let mut peer_state = peer.startup_history.write();
            std::mem::swap(&mut *owner_state, &mut *peer_state);
        }
        let mismatch = peer.check_history_scope();
        {
            let mut owner_state = owner.startup_history.write();
            let mut peer_state = peer.startup_history.write();
            std::mem::swap(&mut *owner_state, &mut *peer_state);
        }
        assert!(mismatch.unwrap_err().to_string().contains("STARTUP_SCOPE"));
        called.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }) };
    let (result, receipt) = STAGE_HOOK.scope(RefCell::new(Some(hook)),
        capture(true, trader.read_runtime_account_observation(None), json!({}))).await;
    assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 1);
    let error = result.unwrap_err();
    assert!(error.to_string().contains("STARTUP_HISTORY_CONFLICT"), "original stage: {error}");
    assert!(transport.calls.lock().len() > before);
    assert!(receipt.is_none() && trader.history_proven.read().is_empty());
    assert!(trader.bound_orders.read().is_empty());
    assert!(trader.check_history_scope().unwrap_err().to_string().contains("STARTUP_HISTORY_CONFLICT"),
        "conflict is not erased by recovery cleanup");
    // Conflict itself rejects commit: pending cleanup is proved by the independent cancel test.
    assert!(cold_required(&trader).is_err(), "conflict still hard-stops baseline access");
    println!("RR27_FULL_RUNTIME_STAGE original_stage_conflict=true receipt=0 proof=0 orders=0 conflict_preserved=true");
}

#[tokio::test]
async fn rr27_full_runtime_receipt_cancel_and_single_use_release() {
    for release_read in [false, true] {
        let (trader, transport) = r27_runtime_fixture(true).await;
        let request = context_request(&trader).unwrap();
        let (warm, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
        let snapshot = warm.unwrap().snapshot;
        assert!(receipt.is_some() && cold_required(&trader).unwrap());
        let before = transport.calls.lock().len();
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let called = reached.clone();
        let (release, receiver) = tokio::sync::oneshot::channel();
        let hook = StageHook { release: Some(receiver), action: Box::new(move |owner| {
            r27_assert_real_stage_boundary(owner);
            called.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }) };
        let (result, receipt) = STAGE_HOOK.scope(RefCell::new(Some(hook)), capture(true, async {
            let mut read = Box::pin(trader.read_runtime_account_observation(None));
            for _ in 0..10000 {
                assert!(futures_util::poll!(read.as_mut()).is_pending(), "must reach original stage hook");
                if reached.load(std::sync::atomic::Ordering::SeqCst) == 1 { break; }
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert!(transport.calls.lock().len() > before);
            r27_assert_real_stage_boundary(&trader);
            assert!(STAGE_HOOK.with(|slot| slot.borrow().is_none()), "hook consumed before await");
            if !release_read {
                drop(read); // Receipt task-local remains live while the original guard drops.
                assert!(RECEIPT.with(|slot| slot.borrow().is_none()));
                assert!(trader.history_proven.read().is_empty());
                let error = trader.commit_history(request.run(), request.window(), &snapshot).unwrap_err();
                assert!(error.to_string().contains("STARTUP_AUDIT"), "old real pending cleared: {error}");
                assert!(cold_required(&trader).unwrap());
                return None;
            }
            release.send(()).unwrap();
            let observation = read.await.unwrap();
            assert!(RECEIPT.with(|slot| slot.borrow().is_some()));
            // A further complete read in the same scope must not consume or await this hook again.
            let next = trader.read_runtime_account_observation(None).await.unwrap();
            assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert!(observation.snapshot.complete && next.snapshot.complete);
            trader.commit_history(request.run(), request.window(), &next.snapshot).unwrap();
            assert!(!cold_required(&trader).unwrap());
            Some(next.snapshot)
        }, json!({}))).await;
        assert_eq!(result.is_some(), release_read);
        assert_eq!(receipt.is_some(), release_read);
        if release_read {
            let receipt = receipt.unwrap();
            assert_eq!(receipt["schema_version"], "btc5m-unknown-recovery-preparation/1");
            assert!(receipt["recovery_result"].is_object());
        }
        assert!(trader.bound_orders.read().is_empty());
        println!("RR27_FULL_RUNTIME_STAGE release={release_read} reached=1 single_use=true no_runtime_orders=true");
    }
}
use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::RecoveryConstraints;
use crate::service::predict_fun::{ApiOrderData, decimal_to_wei_exact};
use super::*;
use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::tests::capacity_tests::capacity_context;

#[tokio::test]
async fn r28_live_redemption_requires_exact_receipt_and_cash() {
    use crate::service::predict_fun::controlled::r16_fixture::{self, RedemptionFixture,
        RedemptionStage::{Before, Complete, Foreign}, REDEMPTION_ATOMS};
    use std::sync::atomic::Ordering;
    let (trader, transport, _, facts) = r16_fixture::trader();
    *facts.redemption.lock().unwrap() = Some(RedemptionFixture::new(Before));
    let before = trader.chain_read().await.unwrap();
    let opening = before.balances().await.unwrap().0;
    let left = before.cash_anchor(opening).unwrap();
    let atoms = U256::from(REDEMPTION_ATOMS);
    for (stage, extra) in [(Complete,0), (Complete,1), (Foreign,0)] {
        let fixture = RedemptionFixture::new(stage);
        let target = CashTarget { condition:fixture.condition, token:fixture.token, quantity:atoms, payout:atoms };
        *facts.redemption.lock().unwrap() = Some(fixture);
        *facts.cash_offset.lock().unwrap() = i128::from(REDEMPTION_ATOMS)+extra;
        let chain = trader.chain_read().await.unwrap();
        let cash = chain.balances().await.unwrap().0;
        let right = chain.cash_anchor(cash).unwrap();
        let (txs, short) = chain.cash_census(&left,&right).await.unwrap();
        assert!(!short && !txs.is_empty());
        let tx = txs[0].tx;
        let checked = chain.incident_redemption(tx,&target,left.timestamp,cash).await;
        if matches!(stage,Foreign) {
            assert!(matches!(checked,Err(Conflict(_))));
        } else {
            let leg = checked.unwrap();
            assert_eq!((leg.tx,leg.atoms,leg.log_index),(tx,atoms,U256::from(4)));
            let mut ledger = IncidentCash::new(opening,U256::ZERO);
            assert_eq!(ledger.reconcile(cash).unwrap_err().reason,"R28_LIVE_CASH");
            let token=target.token.to_string();
            ledger.credit(&token,leg.clone()).unwrap();
            assert!(ledger.credit(&token,leg.clone()).is_err());
            assert!(ledger.credit("other",leg).is_err());
            let segment=chain.prove_cash(&left,&right,&target,&[],&[],0).await;
            if extra==0 {
                ledger.reconcile(cash).unwrap();
                let segment=segment.unwrap();
                ledger.check_segment(&left,&target,&segment).unwrap();
                let mut drift=segment.clone();
                drift.payout.as_mut().unwrap().log_index+=U256::from(1);
                assert!(ledger.check_segment(&left,&target,&drift).is_err());
                drift.payout=None;
                assert!(ledger.check_segment(&left,&target,&drift).is_err());
                // An already booked leg is not counted again by a later segment.
                let later=chain.prove_cash(&right,&right,&target,&[],&[],0).await.unwrap();
                ledger.check_segment(&right,&target,&later).unwrap();
                assert!(ledger.check_segment(&right,&target,&segment).is_err());
            } else {
                assert_eq!(ledger.reconcile(cash).unwrap_err().reason,"R28_LIVE_CASH");
                assert_eq!(segment.unwrap_err(),Conflict("CASH_DELTA"));
            }
            let mut wrong=target.clone();
            wrong.quantity+=U256::from(1);
            assert!(chain.incident_redemption(tx,&wrong,left.timestamp,cash).await.is_err());
            assert_eq!(chain.incident_redemption(tx,&target,right.timestamp+U256::from(1),cash).await.unwrap_err(),
                Conflict("R28_REDEEM_BLOCK"));
        }
        assert!(trader.bound_orders.read().is_empty());
        assert!(trader.history_proven.read().is_empty());
    }
    assert_eq!(transport.signs.load(Ordering::SeqCst),0);
    assert_eq!(transport.posts.load(Ordering::SeqCst),0);
}

#[tokio::test]
async fn cap25_map_over_capacity_has_no_partial_receipt_or_clearance() {
    let (trader, context, _) = capacity_context(50, 40, "mixed").await.unwrap();
    *trader.run_context.write() = Some(context);
    assert!(cold_required(&trader).unwrap());
    let chain = trader.chain_read().await.unwrap();
    let history = (0..51).map(|index| ((1000 + index * 2).to_string(), U256::from(1))).collect();
    let mut explanation = ExplainedPositions::default();
    let (result, receipt) = capture(true,
        qualify(&chain, &history, &[], &mut explanation, &[], &[], U256::from(1), U256::from(1)), json!({})).await;
    assert_eq!(result.unwrap_err().to_string(), "RESTART_OCCUPANCY_UNKNOWN");
    assert!(receipt.is_none());
    assert!(!explanation.explained);
    assert!(cold_required(&trader).unwrap(), "no cleared stage/commit");
}

#[tokio::test]
async fn cap25_zero_quantity_map_has_no_partial_success() {
    let (trader, context, _) = capacity_context(50, 40, "mixed").await.unwrap();
    *trader.run_context.write() = Some(context);
    let chain = trader.chain_read().await.unwrap();
    let history = HashMap::from([("1000".to_string(), U256::ZERO)]);
    let mut explanation = ExplainedPositions::default();
    let (result, receipt) = capture(true,
        qualify(&chain, &history, &[], &mut explanation, &[], &[], U256::from(1), U256::from(1)), json!({})).await;
    assert_eq!(result.unwrap_err().to_string(), "RESTART_OCCUPANCY_UNKNOWN");
    assert!(receipt.is_none() && !explanation.explained && cold_required(&trader).unwrap());
}

/// Seven immutable archive inputs plus one disclosed TEST_FIXTURE activation.
/// This helper does not claim a verified current candidate or machine terminal.
pub(in crate::service::predict_fun::account) fn r27_archived_source_request() -> (ValidatedCurrentTakeover, std::path::PathBuf) {
    use crate::service::predict_fun::account::manual_restart_1d6a::{sha256_hex, current_takeover::{bind, derive_recovery_constraints, tests::inputs, old_recovery_source_canonical}};
    let reports = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(5).unwrap().join("data/reports");
    static CASE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let base = std::env::temp_dir().join(format!("rr27-archive-union-{}-{}",std::process::id(),
        CASE.fetch_add(1,std::sync::atomic::Ordering::SeqCst)));
    let prefix = "2026-12-08-btc5m-controlled-paper/evidence";
    let old_run = "btc5m-live-20261208-232827";
    let root = "rr27-fixture/evidence/rr27-l1-next-safety";
    std::fs::create_dir_all(base.join(prefix).join(old_run)).unwrap();
    std::fs::create_dir_all(base.join(root)).unwrap();
    let mut sources = Vec::new();
    let mut values = std::collections::BTreeMap::new();
    for (role, name, sha) in [
        ("started","started.json","53f50322cfd9872e553419f268d1bd5d4a76c92bd0ebb2e47fcefe616274b76b"),
        ("public_config","public-config.json","87f6fc727b63ea622b00106d922d7551122812c6a80a1bc9e1c6ad6b2af58a89"),
        ("live_context","live-context.json","2c1141a02376940584b118a3a1649cb2e9805577118672bbd3e0f931a773d9aa"),
        ("ended","ended.json","1fe065e0db2d3565029a43a8376cdc5d0c9e1c0f31b9ea89247b4cfea310381b"),
        ("events","events.jsonl","d730e7f254462826f0099d7044ac6ca09df99fc027528b49e70f773e8ee7ddde"),
        ("stop_output","stop-output.json","0e47ad4795d2c0924c41aff4a03b557ea92e5546ee509eda4bab50bea740f8ff"),
        ("source_pins","../232827-root-cause-reviewed-source-pins.json","b46296c8f1745b0528fb00eb3b9a24de32fff98f0705a1e7dd4428cf4c0bffe6")] {
        let path = if role == "source_pins" { format!("{prefix}/232827-root-cause-reviewed-source-pins.json") }
            else { format!("{prefix}/{old_run}/{name}") };
        let bytes = read_recovery_source(&reports,&path,sha,1048576).unwrap();
        std::fs::write(base.join(&path), &bytes).unwrap();
        if role != "events" { values.insert(role, crate::config::run_parameters::strict_value(std::str::from_utf8(&bytes).unwrap()).unwrap()); }
        else { values.insert(role, json!(std::str::from_utf8(&bytes).unwrap().lines().map(|line|
            crate::config::run_parameters::strict_value(line).unwrap()).collect::<Vec<_>>())); }
        sources.push(json!({"role":role,"path":path,"sha256":sha}));
    }
    let context = &values["live_context"];
    let mut activation = json!({"schema_version":"btc5m-live-activation/1","takeover_ref":"rr27-l1-predecessor",
        "not_before":context["started_at"],"storage_binding":{"deployment_id":"r27-fixture-dep",
        "database":"tradingagents","collection":"07_trading_btc5m_live_guard","credential_env":"YQUANT_BTC5M_GUARD_MONGO_URI",
        "endpoint_id":{"scheme":"mongodb","hosts":["127.0.0.1:27017"],"replica_set":null,"tls":false}}});
    for key in ["authorization_ref","risk_window_id","operations_mode","account_identity","deadline_at","candidate_digest","gas_policy"] {
        activation[key] = context[key].clone();
    }
    let mut activation_raw = old_recovery_source_canonical(&activation).unwrap(); activation_raw.push(b'\n');
    std::fs::write(base.join(root).join("old-activation.json"), &activation_raw).unwrap();
    let activation_sha = sha256_hex(&activation_raw);
    sources.push(json!({"role":"old_activation","path":format!("{root}/old-activation.json"),"sha256":activation_sha}));
    let historical = serde_json::from_value::<Vec<String>>(values["public_config"]["manual_restart_1d6a"]["declared_orders"].clone()).unwrap();
    let (declared, rows) = derive_recovery_constraints(values["events"].as_array().unwrap(),&values["stop_output"],&values["ended"],&historical).unwrap();
    let (mut safety, binding, _, _) = inputs();
    for key in ["run_id","risk_window_id","authorization_ref","candidate_digest"] { safety[format!("old_{key}")] = context[key].clone(); }
    safety["old_activation_sha256"] = json!(activation_sha);
    safety["account_identity"] = context["account_identity"].clone();
    safety["deployment_id"] = json!("r27-fixture-dep");
    safety["declared_orders"] = json!(declared);
    safety["source_evidence_sha256"] = json!([{"path":"old-activation.json","sha256":activation_sha}]);
    let request = bind(&safety,&binding,None,Utc::now()).unwrap();
    let mut input = r27_l2_unverified_input(&request,&rows);
    input["source_root"] = json!(root);
    input["sources"] = json!(sources);
    input["accepted_seq"] = json!(values["events"].as_array().unwrap().len());
    (request.bind_recovery(&input,None).unwrap(),base)
}

#[test]
fn rr27_source_semantics_archive_and_generation_binding() {
    let (request, base) = r27_archived_source_request();
    let sources = reopen_recovery_sources(&request,&base).unwrap();
    let parse = |name: &str| serde_json::from_slice::<Value>(&sources[name]).unwrap();
    let events: Vec<Value> = std::str::from_utf8(&sources["events"]).unwrap().lines()
        .map(|line| serde_json::from_str(line).unwrap()).collect();
    let historical: Vec<String> = serde_json::from_value(parse("public_config")["manual_restart_1d6a"]["declared_orders"].clone()).unwrap();
    let (declared, unresolved) = crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::derive_recovery_constraints(
        &events, &parse("stop_output"), &parse("ended"), &historical).unwrap();
    assert_eq!(json!(declared), request.safety()["declared_orders"]);
    assert_eq!(unresolved, request.recovery().unwrap().input["unresolved"]);
    let started = parse("started");
    let public = parse("public_config");
    let context = parse("live_context");
    let activation = parse("old_activation");
    assert_eq!(started["public_config_identity"]["sha256"], json!(crate::service::predict_fun::account::manual_restart_1d6a::sha256_hex(
        &crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::old_recovery_source_canonical(&public).unwrap())));
    assert_eq!(started["public_config_identity"]["initial_cash"], public["controlled_run"]["budget_usdt"]);
    for key in ["max_order_usd", "max_market_usd", "max_total_usd", "max_loss_usd"] {
        assert_eq!(started["public_config_identity"][key], public["strategies"]["limits"][key], "{key}");
    }
    for key in ["account_identity", "asset_units", "started_at", "deadline_at", "operations_mode", "recovery_policy", "cash_recovery_policy"] {
        assert_eq!(context[key], started[key], "{key}");
    }
    assert_eq!(activation["candidate_digest"], context["candidate_digest"]);
    request.check_recovery_sources(&sources).unwrap();
    for (role, key, wrong) in [("live_context","candidate_digest",json!("f".repeat(64))),
        ("live_context","authorization_ref",json!("ancestor-auth")),
        ("old_activation","risk_window_id",json!("ancestor-window")),
        ("old_activation","not_before",json!("2030-01-01T00:00:00.000Z")),
        ("public_config","manual_restart_1d6a",json!({"declared_orders":[]})),
        ("ended","audit_complete",json!(true))] {
        let mut broken = sources.clone();
        let mut value: Value = serde_json::from_slice(&broken[role]).unwrap();
        value[key] = wrong;
        broken.insert(role.to_owned(), serde_json::to_vec(&value).unwrap());
        assert!(request.check_recovery_sources(&broken).is_err(),"{role}/{key}");
    }
    let mut broken = sources.clone();
    let activation_path = format!("{}/old-activation.json",request.recovery().unwrap().input["source_root"].as_str().unwrap());
    broken.remove(&activation_path);
    assert!(request.check_recovery_sources(&broken).is_err(),"S3 union bytes are mandatory");
    let mut broken = sources.clone(); broken.get_mut("events").unwrap().pop();
    assert!(request.check_recovery_sources(&broken).is_err(),"missing final LF");
    std::fs::remove_dir_all(base).unwrap();
}

/// Old inputs are synthetic constraints; all current results must come from raw DTO/RPC.
async fn r27_constraint_fixture() -> (PredictFunTrader, Value, Vec<String>) {
    let (trader, context, _) = capacity_context(2, 1, "mixed").await.unwrap();
    let hashes = context.reconciled_orders.clone();
    *trader.run_context.write() = Some(context);
    let mut rows = Vec::new();
    for (index, hash) in hashes.iter().enumerate() {
        let raw: Value = serde_json::from_str(&trader.client.synthetic.as_ref().unwrap()
            .rest(&reqwest::Method::GET, &format!("/orders/{hash}"), None, None).unwrap()).unwrap();
        let data: ApiOrderData = serde_json::from_value(raw["data"].clone()).unwrap();
        let contract = data.order.unwrap();
        let gross = decimal_to_wei_exact(contract.taker_amount.as_deref().unwrap()).unwrap();
        let cash = decimal_to_wei_exact(contract.maker_amount.as_deref().unwrap()).unwrap();
        let minimum = crate::bot::runtime::live_accounting::minimum_net_shares(gross, 200).unwrap();
        let expires = chrono::DateTime::<Utc>::from_timestamp(contract.expiration.unwrap(), 0).unwrap();
        rows.push(json!({"candidate_id":(index+1).to_string(),"attempt_id":(index+1).to_string(),"signed_hash":hash,
            "market_id":data.market_id.to_string(),"token":contract.token_id.unwrap(),
            "prepared_seq":1,"send_permit_seq":2,"request_gross_atoms":gross.to_string(),
            "max_cash_atoms":cash.to_string(),"min_net_shares_atoms":minimum.to_string(),
            "expires_at":expires.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
            "removal_locked_until":null,"known_execution":[],
            "accounting":{"cash":"100","available":"0","reserved":"100","cost":"0","realized":"0",
                "unrealized":"0","nav":"100","net_pnl":"0","loss_latched":false,"status":"COMPLETE",
                "reason":"NONE","mark_time":null,"pending_claim_value":"0","gas_status":"KNOWN","gas_paid_atoms":"0"}}));
    }
    (trader, json!(rows), hashes)
}

#[tokio::test]
async fn rr27_recovery_history_uses_frozen_bound_keys_and_market_binding() {
    let (trader, rows, hashes) = r27_constraint_fixture().await;
    let constraints = RecoveryConstraints::from_rows(&rows, &hashes, 2).unwrap();
    let request = context_request(&trader).unwrap();
    trader.begin_history(request.run(), request.window()).unwrap();
    let history = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
    for order in &history.recovery_orders {
        let expected = ["requested_atoms", "maker_amount_atoms", "taker_amount_atoms", "expiration", "market_binding"];
        let actual = order.bound.as_object().unwrap();
        assert_eq!(actual.len(), expected.len());
        assert!(expected.iter().all(|key| actual.contains_key(*key)));
        assert_eq!(order.bound["requested_atoms"], order.old["request_gross_atoms"]);
        assert_eq!(order.bound["maker_amount_atoms"], order.old["max_cash_atoms"]);
        assert_eq!(order.bound["market_binding"]["market_id"].as_u64().unwrap().to_string(), order.old["market_id"].as_str().unwrap());
        assert!(order.bound["market_binding"]["condition_id"].as_str().is_some());
    }
}

#[tokio::test]
async fn rr27_shared_history_two_constraints_raw_filled_and_zero() {
    let (trader, rows, hashes) = r27_constraint_fixture().await;
    let constraints = RecoveryConstraints::from_rows(&rows, &hashes, 2).unwrap();
    let request = context_request(&trader).unwrap();
    trader.begin_history(request.run(), request.window()).unwrap();
    let history = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
    assert_eq!(history.recovery_orders.len(), 2);
    assert_eq!(history.recovery_orders.iter().map(|order| order.snapshot.identity.signed_hash.clone().unwrap()).collect::<Vec<_>>(), hashes);
    assert!(history.recovery_orders.iter().any(|order| order.snapshot.gross_q() == Some(U256::ZERO)));
    assert!(history.recovery_orders.iter().any(|order| order.snapshot.gross_q().is_some_and(|value| !value.is_zero())));
    for order in &history.recovery_orders {
        assert!(!order.old.is_null() && order.snapshot.pages_complete && order.snapshot.accounting_complete());
        assert_eq!(order.bound["requested_atoms"], order.old["request_gross_atoms"]);
        assert!(order.economic_legs.is_array());
    }
    assert_eq!(trader.history_proven.read().len(), 2);
    assert!(cold_required(&trader).unwrap(), "history proof is not Current clearance");
    assert!(trader.bound_orders.read().is_empty(), "no new runtime order");
    for order in &history.recovery_orders {
        let hash = order.snapshot.identity.signed_hash.as_ref().unwrap();
        assert_eq!(trader.generations.read().get(hash).copied(), Some(order.snapshot.generation),
            "the original history reader retains its actual read generation");
    }
    let second = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
    for (first, second) in history.recovery_orders.iter().zip(&second.recovery_orders) {
        assert_eq!(first.old, second.old);
        assert_eq!(first.bound, second.bound);
        assert_eq!(first.economic_legs, second.economic_legs);
        assert!(second.snapshot.generation > first.snapshot.generation,
            "a second cold slot must not use history_proven");
    }
}

#[tokio::test]
async fn rr27_two_constraints_original_current_business_and_capture() {
    let (trader, rows, hashes) = r27_constraint_fixture().await;
    let constraints = RecoveryConstraints::from_rows(&rows, &hashes, 2).unwrap();
    let request = context_request(&trader).unwrap();
    trader.begin_history(request.run(), request.window()).unwrap();
    let history = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
    let chain = trader.chain_read().await.unwrap();
    let (collateral, gas) = chain.balances().await.unwrap();
    let mut explanation = trader.explain_positions_mode(&history.totals, &HashMap::new(), collateral,
        crate::service::predict_fun::account::manual_restart_1d6a::read_scope(false)).await.unwrap();
    let (result, receipt) = capture(true, qualify_business(request, &chain, &history.totals,
        &mut explanation, &[], &[], collateral, gas, None), json!({})).await;
    result.unwrap();
    let receipt = receipt.expect("original native Current receipt, not a recovery P1");
    assert_eq!(receipt["current_takeover_facts"]["schema_version"], "btc5m-current-takeover-facts/1");
    assert!(explanation.explained && receipt.get("recovery_result").is_none());
    let account = &receipt["current_takeover_facts"]["account_facts"];
    assert_eq!(account["settled_zero"].as_array().unwrap().len()
        + account["retired_history_claims"].as_array().unwrap().len(), 1);
    assert_eq!(history.recovery_orders.len(), 2);
    assert!(cold_required(&trader).unwrap(), "no baseline/cleared-history commit");
}

/// D6.3 L2: full GroupTransport history with two unverified Buy constraints.
/// Does not validate archive provenance, F3 sources, writes or the seed baseline.
async fn r27_l2_group_fixture() -> (PredictFunTrader, Value, Vec<String>) {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::tests::{current_group_fixture, inputs};
    use crate::service::predict_fun::account::manual_restart_1d6a::{RestartObservation, sha256_hex};
    let (trader, _, _) = current_group_fixture().await;
    let declared = trader.run_context.read().as_ref().unwrap().reconciled_orders.clone();
    let (mut safety, binding, raw, _) = inputs();
    let identity = trader.identity();
    safety["account_identity"]["trading_address"] = json!(identity.trading_address);
    safety["account_identity"]["signer_address"] = json!(identity.signer_address);
    safety["declared_orders"] = json!(declared);
    let frame = json!({"kind":"btc5m-startup-observation/2", "intent_sha256":sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":sha256_hex(&startup_settlement::canonical_lf(&safety).unwrap()),
        "safety_facts":safety, "binding":binding});
    let observation = RestartObservation::from_frame(&raw, &startup_settlement::canonical_lf(&frame).unwrap(),
        &declared, std::path::Path::new("synthetic/account-read-config.json"),
        std::path::Path::new("synthetic/reconciliation-pass-1.json"), Utc::now()).unwrap();
    {
        let mut context = trader.run_context.write();
        let context = context.as_mut().unwrap();
        context.restart_approval = None;
        context.restart_observation = Some(observation);
    }
    let mut rows = Vec::new();
    let mut reserved = U256::ZERO;
    for index in 0..2 {
        let hash = &declared[index * 2];
        let raw: Value = serde_json::from_str(&trader.client.synthetic.as_ref().unwrap()
            .rest(&reqwest::Method::GET, &format!("/orders/{hash}"), None, None).unwrap()).unwrap();
        let data: ApiOrderData = serde_json::from_value(raw["data"].clone()).unwrap();
        let contract = data.order.unwrap();
        let gross = decimal_to_wei_exact(contract.taker_amount.as_deref().unwrap()).unwrap();
        let cash = decimal_to_wei_exact(contract.maker_amount.as_deref().unwrap()).unwrap();
        reserved += cash;
        let minimum = crate::bot::runtime::live_accounting::minimum_net_shares(gross, 200).unwrap();
        let expires = chrono::DateTime::<Utc>::from_timestamp(contract.expiration.unwrap(), 0).unwrap();
        rows.push(json!({"candidate_id":(index+1).to_string(),"attempt_id":(index+1).to_string(),"signed_hash":hash,
            "market_id":data.market_id.to_string(),"token":contract.token_id.unwrap(),
            "prepared_seq":4*index+1,"send_permit_seq":4*index+3,
            "request_gross_atoms":gross.to_string(),"max_cash_atoms":cash.to_string(),
            "min_net_shares_atoms":minimum.to_string(),
            "expires_at":expires.to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
            "removal_locked_until":null,"known_execution":[]}));
    }
    let accounting = json!({"cost":"0","reserved":reserved.to_string(),"status":"INCOMPLETE",
        "reason":"FACT_INCOMPLETE","gas_status":"NOT_MEASURED","loss_latched":false,
        "mark_time":Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true),
        "available":null,"cash":null,"gas_paid_atoms":null,"nav":null,"net_pnl":null,
        "pending_claim_value":null,"realized":null,"unrealized":null});
    for row in &mut rows { row["accounting"] = accounting.clone(); }
    let rows = json!(rows);
    let input = r27_l2_unverified_input(&context_request(&trader).unwrap(), &rows);
    let mut frame = frame;
    frame["kind"] = json!("btc5m-startup-observation/3");
    frame["recovery_input"] = input;
    let observation = RestartObservation::from_frame(&raw,
        &crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::recovery_canonical(&frame).unwrap(),
        &declared, std::path::Path::new("synthetic/account-read-config.json"),
        std::path::Path::new("synthetic/reconciliation-pass-1.json"), Utc::now()).unwrap();
    trader.run_context.write().as_mut().unwrap().restart_observation = Some(observation);
    (trader, rows, declared)
}

/// Version selection must be independent of source, cash and terminal claims.
/// These are decoder tests, not evidence that a native slot completed.
#[test]
fn r28_private_versions_are_a_closed_tuple() {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::check_private_versions;
    for (kind, safety, recovery) in [
        ("btc5m-startup-observation/1", "btc5m-restart-safety-facts/2", None),
        ("btc5m-startup-observation/2", "btc5m-restart-safety-facts/3", None),
        ("btc5m-startup-observation/3", "btc5m-restart-safety-facts/3", Some("btc5m-unknown-recovery-input/1")),
        ("btc5m-startup-observation/4", "btc5m-restart-safety-facts/4", Some("btc5m-unknown-recovery-input/2")),
    ] {
        assert!(check_private_versions(kind, safety, recovery).is_ok());
    }
    for (kind, safety, recovery) in [
        ("btc5m-startup-observation/4", "btc5m-restart-safety-facts/3", Some("btc5m-unknown-recovery-input/2")),
        ("btc5m-startup-observation/4", "btc5m-restart-safety-facts/4", Some("btc5m-unknown-recovery-input/1")),
        ("btc5m-startup-observation/3", "btc5m-restart-safety-facts/4", Some("btc5m-unknown-recovery-input/2")),
        ("btc5m-startup-observation/2", "btc5m-restart-safety-facts/4", None),
        ("btc5m-startup-observation/4", "btc5m-restart-safety-facts/4", None),
        ("btc5m-startup-observation/5", "btc5m-restart-safety-facts/4", Some("btc5m-unknown-recovery-input/2")),
        ("btc5m-startup-observation/1", "btc5m-restart-safety-facts/2", Some("btc5m-unknown-recovery-input/1")),
    ] {
        assert!(check_private_versions(kind, safety, recovery).is_err(), "{kind}/{safety}/{recovery:?}");
    }
}

#[tokio::test]
async fn r28_legacy_frame_does_not_accept_new_input_or_read_approval() {
    use crate::service::predict_fun::account::manual_restart_1d6a::{RestartObservation, sha256_hex};
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::{recovery_canonical, tests::inputs};
    let (trader, rows, declared) = r27_l2_group_fixture().await;
    let request = context_request(&trader).unwrap();
    let (_, binding, raw, _) = inputs();
    let safety = request.safety().clone();
    let input = r27_l2_unverified_input(&request, &rows);
    let original = json!({"kind":"btc5m-startup-observation/3", "intent_sha256":sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":recovery_sha(&safety).unwrap(), "safety_facts":safety,
        "binding":binding, "recovery_input":input});
    let parse = |frame: &Value| RestartObservation::from_frame(&raw, &recovery_canonical(frame).unwrap(),
        &declared, std::path::Path::new("synthetic/account-read-config.json"),
        std::path::Path::new("synthetic/reconciliation-pass-1.json"), Utc::now());
    assert!(parse(&original).is_ok(), "legal old frame must reach the native decoder");
    for (pointer, replacement) in [
        ("/kind", json!("btc5m-startup-observation/4")),
        ("/recovery_input/schema_version", json!("btc5m-unknown-recovery-input/2")),
        ("/safety_facts/schema_version", json!("btc5m-restart-safety-facts/4")),
    ] {
        let mut changed = original.clone();
        *changed.pointer_mut(pointer).unwrap() = replacement;
        // Recompute caller-owned digests: they cannot make a mixed tuple valid.
        changed["safety_facts_sha256"] = json!(recovery_sha(&changed["safety_facts"]).unwrap());
        changed["recovery_input"]["safety_facts_sha256"] = changed["safety_facts_sha256"].clone();
        assert!(parse(&changed).is_err(), "{pointer}");
    }
    let mut changed = original.clone();
    changed["safety_facts"]["read_approval"] = json!({"scope":"untrusted"});
    changed["safety_facts_sha256"] = json!(recovery_sha(&changed["safety_facts"]).unwrap());
    changed["recovery_input"]["safety_facts_sha256"] = changed["safety_facts_sha256"].clone();
    assert!(parse(&changed).is_err(), "old S3 never receives a new approval key");
    for key in ["binding", "candidate_identity", "sources", "accepted_seq", "unresolved"] {
        let mut missing = original.clone();
        missing["recovery_input"].as_object_mut().unwrap().remove(key);
        assert!(parse(&missing).is_err(), "missing recovery input {key}");
    }
    let mut extra = original.clone();
    extra["recovery_input"]["batch"] = json!({});
    assert!(parse(&extra).is_err(), "old I1 never receives a batch key");
    let canonical = recovery_canonical(&original).unwrap();
    let mut duplicated = b"{\"kind\":\"btc5m-startup-observation/3\",".to_vec();
    duplicated.extend_from_slice(&canonical[1..]);
    assert!(RestartObservation::from_frame(&raw, &duplicated, &declared,
        std::path::Path::new("synthetic/account-read-config.json"),
        std::path::Path::new("synthetic/reconciliation-pass-1.json"), Utc::now()).is_err(),
        "duplicate keys must fail before version selection");
    assert!(trader.bound_orders.read().is_empty());
    assert!(trader.history_proven.read().is_empty());
    assert!(cold_required(&trader).unwrap());
}

#[test]
fn r28_prepared_and_send_permit_must_name_the_same_execution() {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::check_prepared_permit;
    let prepared = json!({"run_id":"old-run", "risk_window_id":"old-window", "market_id":"11", "token":"12",
        "event_seq":4, "event_time":"2026-01-01T00:00:00.000Z",
        "payload":{"candidate_id":"1", "attempt_id":"2", "signed_hash":format!("0x{:064x}", 9),
            "request_gross_atoms":"100", "max_cash_atoms":"80", "min_net_shares_atoms":"90",
            "expires_at":"2026-01-01T00:01:00.000Z", "removal_locked_until":null}});
    let mut permit = prepared.clone();
    permit["event_seq"] = json!(5);
    permit["event_time"] = json!("2026-01-01T00:00:01.000Z");
    assert!(check_prepared_permit(&prepared, &permit).is_ok());
    for (pointer, wrong) in [
        ("/run_id", json!("other-run")), ("/risk_window_id", json!("other-window")),
        ("/market_id", json!("13")), ("/token", json!("14")),
        ("/payload/candidate_id", json!("3")), ("/payload/attempt_id", json!("4")),
        ("/payload/signed_hash", json!(format!("0x{:064x}", 10))),
        ("/payload/request_gross_atoms", json!("101")), ("/payload/max_cash_atoms", json!("81")),
        ("/payload/min_net_shares_atoms", json!("91")),
        ("/payload/expires_at", json!("2026-01-01T00:01:01.000Z")),
        ("/payload/removal_locked_until", json!("2026-01-01T00:01:00.000Z")),
        ("/event_seq", json!(4)), ("/event_time", json!("2025-12-31T23:59:59.999Z")),
    ] {
        let mut changed = permit.clone();
        *changed.pointer_mut(pointer).unwrap() = wrong;
        assert!(check_prepared_permit(&prepared, &changed).is_err(), "{pointer}");
    }
    let mut missing = prepared.clone();
    missing["payload"].as_object_mut().unwrap().remove("removal_locked_until");
    assert!(check_prepared_permit(&missing, &permit).is_err(), "missing is not explicit null");
}

/// Entirely synthetic input bytes; no archive, account, filesystem or receipt fixture.
fn r28_binding_fixture() -> (Value, Value, Value, std::collections::BTreeMap<String, Vec<u8>>) {
    use crate::service::predict_fun::account::manual_restart_1d6a::{sha256_hex,
        current_takeover::{old_recovery_source_canonical, recovery_canonical, tests::inputs}};
    let (mut safety, binding, raw, _) = inputs();
    safety["schema_version"] = json!("btc5m-restart-safety-facts/4");
    safety.as_object_mut().unwrap().remove("operator_confirmation");
    let hash = format!("0x{:064x}", 51);
    safety["declared_orders"] = json!([hash]);
    let candidate = json!({"main_head":"a".repeat(40),"bot_head":"b".repeat(40),
        "binary_sha256":binding["candidate_identity"]["binary_sha256"],
        "files":{"src/TEST_FIXTURE.rs":"c".repeat(64),"unicode/测试.rs":"e".repeat(64)}});
    let mut old = json!({});
    for key in ["old_run_id","old_risk_window_id","old_authorization_ref","old_candidate_digest","old_activation_sha256"] {
        old[key] = safety[key].clone();
    }
    let approval = json!({"subject":"fixture-operator","authority_ref":"fixture-read-authority",
        "scope":"INCIDENT_ONCE_READ_ONLY_EVIDENCE","binding":binding,"old_target":old,
        "old_guard_sha256":"d".repeat(64),"account_identity":safety["account_identity"],
        "deployment_id":safety["deployment_id"],"asset":safety["asset"],"source_root":"fixture/evidence/input",
        "intent_sha256":sha256_hex(raw.as_bytes()),
        "pre_read_identity_sha256":sha256_hex(&old_recovery_source_canonical(&candidate).unwrap()),
        "reader_sha256":"e".repeat(64),"batch_sha256":"f".repeat(64),"budget_atoms":"66872000000000000002",
        "operations_mode":"supervised","duration_seconds":21600,
        "not_before":safety["not_before"],"expires_at":safety["expires_at"]});
    safety["read_approval"] = approval.clone();
    let activation = b"{\"TEST_FIXTURE\":\"not a production activation\"}\n".to_vec();
    safety["old_activation_sha256"] = json!(sha256_hex(&activation));
    safety["read_approval"]["old_target"]["old_activation_sha256"] = safety["old_activation_sha256"].clone();
    let approval = safety["read_approval"].clone();
    // A deliberately unverified batch is enough to exercise binding, not historical qualification.
    let batch = json!({"TEST_FIXTURE":"not independently verified"});
    safety["read_approval"]["batch_sha256"] = json!(recovery_sha(&batch).unwrap());
    assert_ne!(recovery_sha(&batch).unwrap(),
        sha256_hex(&old_recovery_source_canonical(&batch).unwrap()));
    let operator = recovery_canonical(&json!({"read_approval":safety["read_approval"],"batch":batch})).unwrap();
    safety["source_evidence_sha256"] = json!([
        {"path":"old-activation.json","sha256":sha256_hex(&activation)},
        {"path":"operator.json","sha256":sha256_hex(&operator)}]);
    let accounting = json!({"cash":"1000000000000000000","available":"0","reserved":"1000000000000000000",
        "cost":"0","realized":"0","unrealized":"0","nav":"1000000000000000000","net_pnl":"0",
        "loss_latched":false,"status":"INCOMPLETE","reason":"FACT_INCOMPLETE","mark_time":null,
        "pending_claim_value":"0","gas_status":"NOT_MEASURED","gas_paid_atoms":null});
    let row = json!({"candidate_id":"1","attempt_id":"1","signed_hash":hash,"market_id":"11","token":"12",
        "prepared_seq":1,"send_permit_seq":2,"request_gross_atoms":"1000000000000000000",
        "max_cash_atoms":"1000000000000000000","min_net_shares_atoms":"980000000000000000",
        "expires_at":"2026-01-01T00:00:00.000Z","removal_locked_until":null,
        "accounting":accounting,"known_execution":[]});
    let mut predecessor = approval["old_target"].clone();
    predecessor["old_guard_sha256"] = approval["old_guard_sha256"].clone();
    let root = "fixture/evidence/input";
    let mut bytes = std::collections::BTreeMap::from([
        (format!("{root}/old-activation.json"),activation.clone()),
        (format!("{root}/operator.json"),operator), ("old_activation".to_owned(),activation)]);
    let sources: Vec<_> = ["started","public_config","live_context","ended","events","stop_output","source_pins","old_activation"]
        .into_iter().map(|role| {
            let data = bytes.get(role).cloned().unwrap_or_else(|| b"{}\n".to_vec());
            let path = if role == "old_activation" { format!("{root}/old-activation.json") }
                else { format!("fixture/evidence/old/{role}.json") };
            bytes.insert(role.to_owned(),data.clone());
            bytes.insert(path.clone(),data.clone());
            json!({"role":role,"path":path,"sha256":sha256_hex(&data)})
        }).collect();
    let input = json!({"schema_version":"btc5m-unknown-recovery-input/2","safety_facts_sha256":recovery_sha(&safety).unwrap(),
        "binding":binding,"candidate_identity":candidate,"predecessor":predecessor,"source_root":root,
        "sources":sources,"accepted_seq":2,"unresolved":[row]});
    (safety,binding,input,bytes)
}

fn r28_documents(s:&Value, b:&Value, input:&Value, first:&str, facts:&str,
    cash:&Value, changes:&Value, now:chrono::DateTime<Utc>) -> (Value,Value) {
    let read = &s["read_approval"];
    let input_sha = recovery_sha(input).unwrap();
    let confirmation = json!({"subject":"operator","authority_ref":"confirm-1","binding":b,
        "input_sha256":input_sha,"first_read_sha256":first,"facts_sha256":facts,
        "cash_atoms":cash,"budget_atoms":read["budget_atoms"],"loss_policy":"startup_equity_percent_v1",
        "known_operations":changes,"no_known_obligations":true,"confirmed_at":now,"expires_at":s["expires_at"],
        "accepted_risks":{"account_identity":s["account_identity"],"batch_sha256":read["batch_sha256"],
            "risk_window_id":b["risk_window_id"],"window_only":true,"not_exhaustive":true,
            "nonzero_loss_possible":true,"reserve_and_stop_not_loss_caps":true,"stop_and_escalate":true,
            "available_discrepancy":"REDUCED_SPENDABLE","hidden_freeze_or_settlement":"FUNDS_UNAVAILABLE",
            "late_h_a_fill_fee_or_settlement":"CASH_OR_INVENTORY_CHANGE"}});
    let permission = json!({"subject":"approver","authority_ref":"launch-1","binding":b,
        "input_sha256":input_sha,"first_read_sha256":first,"confirmation_sha256":recovery_sha(&confirmation).unwrap(),
        "scope":"ONE_FINAL_VERIFY_AND_SINGLE_DISPATCH","not_before":now,"expires_at":s["expires_at"]});
    (confirmation,permission)
}

#[test]
fn r28_final_binds_one_two_part_confirmation_and_separate_permission() {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::bind;
    let (s,b,input,_) = r28_binding_fixture();
    let read = &s["read_approval"];
    let now = Utc::now();
    let first = "1".repeat(64);
    let facts = "2".repeat(64);
    let input_sha = recovery_sha(&input).unwrap();
    let (confirmation,permission)=r28_documents(&s,&b,&input,&first,&facts,&json!("1000000000000000000"),&json!([]),now);
    // Private binding test only: no projected account, receipt or startup authority.
    let mut outer = s.clone();
    outer.as_object_mut().unwrap().extend(b.as_object().unwrap().clone());
    outer["schema_version"]=json!("btc5m-manual-restart/5");
    outer["current_takeover_evidence"]=s.clone();
    outer["recovery_input"]=input.clone();
    outer["recovery_input_sha256"]=json!(input_sha);
    outer["recovery_facts_sha256"]=json!(facts);
    outer["verified_evidence_sha256"]=json!("3".repeat(64));
    outer["current_takeover_facts_sha256"]=json!("4".repeat(64));
    outer["started_at"]=json!(now);
    outer["deadline_at"]=json!(now+chrono::Duration::hours(6));
    outer["remaining_loss_atoms"]=json!("200000000000000000");
    outer["max_loss_bps"]=json!(2000);
    for k in ["budget_atoms","duration_seconds","operations_mode"] { outer[k]=read[k].clone(); }
    for k in ["cash_atoms","loss_policy"] { outer[k]=confirmation[k].clone(); }
    let check = |outer:&Value,c:&Value,p:&Value| {
        let mut outer=outer.clone();
        let mut p=p.clone();
        p["confirmation_sha256"]=json!(recovery_sha(c).unwrap());
        outer["confirmation_sha256"]=p["confirmation_sha256"].clone();
        outer["launch_permission_sha256"]=json!(recovery_sha(&p).unwrap());
        bind(&outer,&b,Some(&outer["current_takeover_facts_sha256"]),now)?
            .bind_recovery(&input,Some(&outer["recovery_facts_sha256"]))?
            .check_confirmation(c,&p,&first,now,&json!([]),now)
    };
    check(&outer,&confirmation,&permission).unwrap();
    for path in ["/known_operations","/accepted_risks/nonzero_loss_possible","/accepted_risks/batch_sha256",
        "/no_known_obligations","/first_read_sha256","/facts_sha256","/binding/run_id","/cash_atoms"] {
        let mut changed=confirmation.clone();
        *changed.pointer_mut(path).unwrap()=Value::Null;
        assert!(check(&outer,&changed,&permission).is_err(),"{path}");
    }
    let mut changed=permission.clone();
    changed["scope"]=read["scope"].clone();
    assert!(check(&outer,&confirmation,&changed).is_err());
    changed=permission.clone(); changed["expires_at"]=json!(now);
    assert!(check(&outer,&confirmation,&changed).is_err());
    outer["schema_version"]=json!("btc5m-manual-restart/4");
    assert!(check(&outer,&confirmation,&permission).is_err());
}

#[tokio::test]
async fn r28_missing_source_rejects_before_any_runtime_transport_or_receipt() {
    use crate::service::predict_fun::account::manual_restart_1d6a::{RestartObservation, sha256_hex,
        current_takeover::{recovery_canonical, tests::inputs}};
    let (trader, transport) = r27_runtime_fixture(false).await;
    let (mut safety, binding, mut input, _) = r28_binding_fixture();
    let (_, _, raw, _) = inputs();
    let identity = trader.identity();
    safety["account_identity"]["trading_address"] = json!(identity.trading_address);
    safety["account_identity"]["signer_address"] = json!(identity.signer_address);
    safety["read_approval"]["account_identity"] = safety["account_identity"].clone();
    let declared = serde_json::from_value::<Vec<String>>(safety["declared_orders"].clone()).unwrap();
    input["safety_facts_sha256"] = json!(recovery_sha(&safety).unwrap());
    let frame = json!({"kind":"btc5m-startup-observation/4", "intent_sha256":sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":input["safety_facts_sha256"], "safety_facts":safety,
        "binding":binding, "recovery_input":input});
    let observation = RestartObservation::from_frame(&raw, &recovery_canonical(&frame).unwrap(), &declared,
        std::path::Path::new("synthetic/account-read-config.json"),
        std::path::Path::new("synthetic/reconciliation-pass-1.json"), Utc::now()).unwrap();
    {
        let mut context = trader.run_context.write();
        let context = context.as_mut().unwrap();
        context.restart_observation = Some(observation);
        context.restart_approval = None;
        context.reconciled_orders = declared;
    }
    let request = context_request(&trader).unwrap();
    request.check_identity(&identity, Utc::now()).unwrap();
    assert!(cold_required(&trader).unwrap());
    let (result, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
    assert!(result.is_err() && receipt.is_none());
    assert!(transport.calls.lock().is_empty());
    assert!(trader.history_proven.read().is_empty() && trader.bound_orders.read().is_empty());
}

#[test]
fn r28_reopened_manifest_binds_direct_lengths_but_cannot_replace_the_producer() {
    use crate::service::predict_fun::account::manual_restart_1d6a::{sha256_hex,
        current_takeover::{bind, recovery_canonical}};
    let (mut safety, binding, mut input, mut sources) = r28_binding_fixture();
    let base = "2026-12-08-btc5m-controlled-paper/evidence";
    let run = "btc5m-live-20261208-232827";
    let root = format!("{base}/launch-attempts/{run}");
    safety["old_run_id"] = json!(run);
    safety["read_approval"]["old_target"]["old_run_id"] = json!(run);
    input["predecessor"]["old_run_id"] = json!(run);
    input["accepted_seq"] = json!(87);
    let mut old = safety["read_approval"]["old_target"].clone();
    old.as_object_mut().unwrap().remove("old_activation_sha256");
    let mut rows = vec![];
    for (idx, name) in ["started.json", "public-config.json", "live-context.json", "ended.json",
        "events.jsonl", "stop-output.json", "232827-root-cause-reviewed-source-pins.json"].iter().enumerate() {
        let path = if idx == 6 { format!("{base}/{name}") } else { format!("{base}/{run}/{name}") };
        let row = &mut input["sources"][idx];
        let bytes = sources.remove(row["path"].as_str().unwrap()).unwrap();
        row["path"] = json!(path);
        let mut frozen = row.clone();
        frozen["bytes"] = json!(bytes.len());
        sources.insert(path, bytes);
        rows.push(frozen);
    }
    rows.extend(r28_reviewed_role_fixture(base, run, &root));
    // Manifest-only control: none of these empty facts constitutes a historical read.
    let batch = json!({"old_target":old,"producer":{},"account_identity":safety["account_identity"],
        "deployment_id":safety["deployment_id"],"asset":safety["asset"],"route":{},"sources":rows,
        "reads":[],"H":[],"contributions":{},"cut":{},"D":[],"A":{}});
    safety["read_approval"]["batch_sha256"] = json!(recovery_sha(&batch).unwrap());
    let bytes = recovery_canonical(&json!({"read_approval":safety["read_approval"],"batch":batch})).unwrap();
    safety["source_evidence_sha256"][1]["sha256"] = json!(sha256_hex(&bytes));
    sources.insert("fixture/evidence/input/operator.json".into(), bytes);
    input["safety_facts_sha256"] = json!(recovery_sha(&safety).unwrap());
    let request = bind(&safety,&binding,None,Utc::now()).unwrap().bind_recovery(&input,None).unwrap();
    let reopened = request.check_read_approval_sources(&sources).unwrap();
    request.check_batch_sources(&reopened, &sources).unwrap();
    assert!(request.check_recovery_sources(&sources).is_err());
    for (path, change) in [("/sources/0/bytes",json!(4)), ("/sources/1/role",json!("extra")),
        ("/sources/12/sha256",json!("a".repeat(64))), ("/sources/13/bytes",json!(131073)),
        ("/old_target/old_candidate_digest",json!("f".repeat(64)))] {
        let mut changed = batch.clone();
        *changed.pointer_mut(path).unwrap() = change;
        assert!(request.check_batch_sources(&changed,&sources).is_err(), "{path}");
    }
    let mut changed = batch.clone();
    changed["old_target"]["old_activation_sha256"] = safety["old_activation_sha256"].clone();
    assert!(request.check_batch_sources(&changed,&sources).is_err());
    let mut changed = batch;
    changed["sources"].as_array_mut().unwrap().swap(7,8);
    assert!(request.check_batch_sources(&changed,&sources).is_err());
}

#[test]
fn r28_partition_compares_the_entire_ordered_declaration() {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::check_incident_partition;
    let (_, _, input, _) = r28_binding_fixture();
    let declared: Vec<_> = (1..=51).map(|index| format!("0x{index:064x}")).collect();
    let history = &declared[..50];
    let mut incident = input["unresolved"][0].clone();
    incident["send_permit_seq"] = json!(87);
    let batch = json!({"H":history,"D":declared,"A":incident});
    let rows = json!([incident]);
    let check = |b: &Value, d: &[String], a: &Value| check_incident_partition(b, history, d, a);
    check(&batch, &declared, &rows).unwrap();
    for key in ["H", "D"] {
        let mut changed = batch.clone();
        changed[key].as_array_mut().unwrap().swap(0, 1);
        assert!(check(&changed, &declared, &rows).is_err());
    }
    for count in [49, 50, 52] {
        let mut changed = declared.clone();
        changed.resize(count, format!("0x{:064x}", 52));
        let mut altered = batch.clone();
        altered["D"] = json!(changed);
        assert!(check(&altered, &changed, &rows).is_err());
    }
    let mut altered = batch.clone();
    altered["A"]["max_cash_atoms"] = json!("999999999999999999");
    assert!(check(&altered, &declared, &rows).is_err());
    assert!(check(&batch, &declared, &json!([incident, incident])).is_err());
    let mut duplicate = declared.clone();
    duplicate[50] = duplicate[0].clone();
    incident["signed_hash"] = json!(duplicate[0]);
    assert!(check(&json!({"H":history,"D":duplicate,"A":incident}), &duplicate, &json!([incident])).is_err());
}

// Synthetic metadata only. The reader must not try to open 09–19.
fn r28_reviewed_role_fixture(base: &str, run: &str, root: &str) -> Vec<Value> {
    use crate::service::predict_fun::account::manual_restart_1d6a::sha256_hex;
    ["account-read-config.json", "reconciliation-pass-1.json", "attempt-reserved.json",
        "reconciliation-pass-2.json", "reconciliation.json", "monitor", "artifacts", "launch-dispatch.json",
        "barrier-before-rotation.json", "superseded-activation.json", "barrier-rotation.json"]
        .into_iter().zip([2415,49501,1155,49416,38107,4253,18720,5835,628,1068,130])
        .map(|(name, length)| {
            let (path, sha) = match name {
                "monitor" => (format!("{base}/{run}-takeover/monitor-153204624408.json"),
                    "586d46d31b8a1eb20940d6cbb2f528a403c9ba0cd667a2281e1a12736fedbe9d".to_owned()),
                "artifacts" => ("2026-12-08-btc5m-reusable-restart/evidence/artifacts.json".to_owned(),
                    "d37bcc7890cf362becd47b45bf11685ce802a3afce96e77a9515b6d0e963ef5d".to_owned()),
                _ => (format!("{root}/{name}"), sha256_hex(name.as_bytes())),
            };
            json!({"role":name,"path":path,"sha256":sha,"bytes":length})
        }).collect()
}

fn r28_contributions_fixture() -> Value {
    let mut zero = Vec::new();
    let mut retired = Vec::new();
    for index in 1..=40 {
        // Disjoint from the older synthetic trader's market 1 (tokens 77/88).
        let mut row = json!({"market_id":2000+index,"token":index.to_string(),"yes_token":index.to_string(),
            "no_token":(index+100).to_string(),"condition_id":format!("0x{index:064x}"),
            "inventory_atoms":"101","chain_inventory_atoms":"0","oracle_status":"RESOLVED",
            "trading_status":"CLOSED","outcome_status":"LOST","payout_millionths":0});
        if index == 1 { row["chain_inventory_atoms"] = json!("101"); }
        if index <= 27 { zero.push(row); } else {
            row["payout_millionths"] = json!(500000);
            row["outcome_status"] = json!("WON");
            row["claim_atoms"] = json!("50");
            retired.push(row);
        }
    }
    json!({"settled_zero":zero,"retired_history_claims":retired})
}

#[test]
fn r28_q1_checks_quantity_claim_order_and_cross_group_uniqueness() {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::check_historical_contributions;
    let contributions = r28_contributions_fixture();
    check_historical_contributions(&contributions).unwrap();
    for (path, value) in [("/settled_zero/0/chain_inventory_atoms",json!("100")),
        ("/settled_zero/0/payout_millionths",json!(1)), ("/retired_history_claims/0/claim_atoms",json!("51")),
        ("/retired_history_claims/0/chain_inventory_atoms",json!("1")), ("/settled_zero/0/token",json!("01"))] {
        let mut changed = contributions.clone();
        *changed.pointer_mut(path).unwrap() = value;
        assert!(check_historical_contributions(&changed).is_err(), "{path}");
    }
    let mut changed = contributions.clone();
    changed["settled_zero"].as_array_mut().unwrap().swap(0, 1);
    assert!(check_historical_contributions(&changed).is_err());
    let mut changed = contributions;
    for key in ["token", "yes_token"] { changed["retired_history_claims"][0][key] = json!("1"); }
    assert!(check_historical_contributions(&changed).is_err());
}

/// Reuse only the fixed seven sources. 08, review metadata, Q1 and 20 are synthetic.
fn r28_source_fixture() -> (Value,Value,Value,Value,std::path::PathBuf) {
    let (old, base) = r27_archived_source_request();
    let reopened = reopen_recovery_sources(&old,&base).unwrap();
    let (mut safety, binding, mut input, _) = r28_binding_fixture();
    let original = &old.recovery().unwrap().input;
    for key in ["source_root","sources","accepted_seq","unresolved"] { input[key]=original[key].clone(); }
    for key in ["account_identity","deployment_id","asset","declared_orders","source_evidence_sha256"] {
        safety[key]=old.safety()[key].clone();
    }
    for key in ["account_identity","deployment_id","asset"] { safety["read_approval"][key]=safety[key].clone(); }
    safety["read_approval"]["source_root"]=input["source_root"].clone();
    let mut target=json!({});
    for key in ["old_run_id","old_risk_window_id","old_authorization_ref","old_candidate_digest","old_activation_sha256"] {
        safety[key]=old.safety()[key].clone();
        input["predecessor"][key]=safety[key].clone();
        safety["read_approval"]["old_target"][key]=safety[key].clone();
        if key!="old_activation_sha256" { target[key]=safety[key].clone(); }
    }
    let mut rows = input["sources"].as_array().unwrap()[..7].to_vec();
    for row in &mut rows { row["bytes"]=json!(reopened[row["role"].as_str().unwrap()].len()); }
    let prefix="2026-12-08-btc5m-controlled-paper/evidence";
    let run="btc5m-live-20261208-232827";
    rows.extend(r28_reviewed_role_fixture(prefix,run,&format!("{prefix}/launch-attempts/{run}")));
    let started:Value=serde_json::from_slice(&reopened["started"]).unwrap();
    let events:Vec<Value>=std::str::from_utf8(&reopened["events"]).unwrap().lines()
        .map(|s|serde_json::from_str(s).unwrap()).collect();
    let contributions=r28_contributions_fixture();
    let reads = [(8,"2026-12-08T15:28:29.295Z","2026-12-08T15:30:02.080Z"),
        (10,"2026-12-08T15:30:02.747Z","2026-12-08T15:31:21.810Z")].map(|(idx,start,end): (usize,_,_)|
        json!({"started_at":start,"finished_at":end,"raw_sha256":rows[idx]["sha256"],
            "business_facts_sha256":"d".repeat(64),"contributions_sha256":recovery_sha(&contributions).unwrap()}));
    let batch=json!({"old_target":target,"account_identity":safety["account_identity"],
        "deployment_id":safety["deployment_id"],"asset":safety["asset"],
        "producer":{"candidate_identity":started["candidate_identity"],"reader_sha256":"b".repeat(64),
            "artifacts_sha256":rows[13]["sha256"]},"route":incident_route(&crate::service::predict_fun::MAINNET),
        "sources":rows,"reads":reads,"contributions":contributions,
        "cut":{"accepted_seq":82,"event_time":events[81]["event_time"],"accounting":events[81]["accounting"],
            "read_finished_at":reads[1]["finished_at"]},
        "D":safety["declared_orders"],"H":&safety["declared_orders"].as_array().unwrap()[..50],"A":input["unresolved"][0]});
    (safety,binding,input,batch,base)
}

fn r28_freeze_fixture(mut safety:Value,binding:&Value,mut input:Value,batch:&Value,base:&std::path::Path)
    -> ValidatedCurrentTakeover {
    use crate::service::predict_fun::account::manual_restart_1d6a::{sha256_hex,current_takeover::{bind,recovery_canonical}};
    safety["read_approval"]["batch_sha256"]=json!(recovery_sha(batch).unwrap());
    let operator=recovery_canonical(&json!({"read_approval":safety["read_approval"],"batch":batch})).unwrap();
    std::fs::write(base.join(input["source_root"].as_str().unwrap()).join("operator.json"),&operator).unwrap();
    safety["source_evidence_sha256"].as_array_mut().unwrap().push(json!({"path":"operator.json","sha256":sha256_hex(&operator)}));
    input["safety_facts_sha256"]=json!(recovery_sha(&safety).unwrap());
    bind(&safety,binding,None,Utc::now()).unwrap().bind_recovery(&input,None).unwrap()
}

#[test]
fn r28_source_consumer_rederives_partition_and_rejects_resigned_drift() {
    let (s,b,i,batch,base)=r28_source_fixture();
    let check=|batch:&Value| {
        let request=r28_freeze_fixture(s.clone(),&b,i.clone(),batch,&base);
        let sources=reopen_recovery_sources(&request,&base).unwrap();
        request.check_recovery_sources(&sources)
    };
    assert!(check(&batch).unwrap().is_some());
    for (path,value) in [("/producer/candidate_identity/binary_sha256",json!("a".repeat(64))),
        ("/reads/0/raw_sha256",json!("a".repeat(64))), ("/reads/1/started_at",batch["reads"][0]["started_at"].clone()),
        ("/cut/accepted_seq",json!(87)),("/route/chain_id",json!(97)),("/sources/8/role",json!("other")),
        ("/sources/8/bytes",json!(49500)),
        ("/A/send_permit_seq",json!(86)),("/H/0",batch["D"][50].clone()),
        ("/contributions/settled_zero/0/inventory_atoms",json!("102"))] {
        let mut changed=batch.clone();
        *changed.pointer_mut(path).unwrap()=value;
        assert!(check(&changed).is_err(),"{path}");
    }
    std::fs::remove_dir_all(base).unwrap();
}

#[test]
fn r28_observation_binds_actual_intent_and_read_limits() {
    use crate::service::predict_fun::account::manual_restart_1d6a::{RestartObservation, sha256_hex,
        current_takeover::{recovery_canonical, tests::inputs}};
    let (safety, binding, input, _) = r28_binding_fixture();
    let (_, _, raw, _) = inputs();
    let declared: Vec<String> = serde_json::from_value(safety["declared_orders"].clone()).unwrap();
    let parse = |s: &Value, raw: &str| {
        let mut recovery = input.clone();
        recovery["safety_facts_sha256"] = json!(recovery_sha(s).unwrap());
        let frame = json!({"kind":"btc5m-startup-observation/4", "intent_sha256":sha256_hex(raw.as_bytes()),
            "safety_facts_sha256":recovery["safety_facts_sha256"], "safety_facts":s,
            "binding":binding, "recovery_input":recovery});
        RestartObservation::from_frame(raw, &recovery_canonical(&frame).unwrap(), &declared,
            std::path::Path::new("synthetic/account-read-config.json"),
            std::path::Path::new("synthetic/reconciliation-pass-1.json"), Utc::now())
    };
    parse(&safety, &raw).unwrap(); // First frame only; no source or slot result.
    assert!(parse(&safety, &format!("{raw} ")).is_err());
    for (key, changed) in [("budget_atoms", json!("66872000000000000001")), ("duration_seconds", json!(21599))] {
        let mut drift = safety.clone();
        drift["read_approval"][key] = changed;
        assert!(parse(&drift, &raw).is_err(), "{key}");
    }
    let mut intent: Value = serde_json::from_str(&raw).unwrap();
    intent["controlled_run"]["max_loss_bps"] = json!(1999);
    let changed = intent.to_string();
    let mut drift = safety;
    drift["read_approval"]["intent_sha256"] = json!(sha256_hex(changed.as_bytes()));
    assert!(parse(&drift, &changed).is_err());
}

#[test]
fn r28_s4_input2_native_binding_and_reopened_approval_are_not_source_authority() {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::bind;
    let (safety,binding,input,sources) = r28_binding_fixture();
    let request = bind(&safety,&binding,None,Utc::now()).unwrap().bind_recovery(&input,None).unwrap();
    request.check_read_approval_sources(&sources).unwrap();
    // Real source consumer must still reject a synthetic, unrecognized predecessor.
    // This is NOT an end-to-end positive control or a successful native read.
    assert!(request.check_recovery_sources(&sources).is_err());
    for pointer in ["/candidate_identity/main_head","/candidate_identity/bot_head",
        "/candidate_identity/files/src~1TEST_FIXTURE.rs","/predecessor/old_guard_sha256","/source_root"] {
        let mut changed = input.clone();
        let value = changed.pointer_mut(pointer).unwrap();
        *value = json!(if pointer.ends_with("head") { "f".repeat(40) } else { "f".repeat(64) });
        assert!(bind(&safety,&binding,None,Utc::now()).unwrap().bind_recovery(&changed,None).is_err(),"{pointer}");
    }
    for key in ["schema_version","read_approval","declared_orders"] {
        let mut changed = safety.clone();
        changed.as_object_mut().unwrap().remove(key);
        assert!(bind(&changed,&binding,None,Utc::now()).is_err(),"{key}");
    }
    let mut mixed = input.clone(); mixed["schema_version"] = json!("btc5m-unknown-recovery-input/1");
    assert!(bind(&safety,&binding,None,Utc::now()).unwrap().bind_recovery(&mixed,None).is_err());
    for path in ["fixture/evidence/input/operator.json","fixture/evidence/input/old-activation.json"] {
        let mut changed = sources.clone(); changed.get_mut(path).unwrap().push(b' ');
        assert!(request.check_read_approval_sources(&changed).is_err(),"raw bytes {path}");
    }
}

fn r27_l2_unverified_input(request: &ValidatedCurrentTakeover, rows: &Value) -> Value {
    let facts = request.facts(json!({})).unwrap();
    let mut predecessor = facts["old_target"].clone();
    predecessor["old_guard_sha256"] = json!("d".repeat(64));
    let roles = ["started", "public_config", "live_context", "ended", "events", "stop_output", "source_pins", "old_activation"];
    let sources: Vec<_> = roles.into_iter().map(|role| json!({"role":role,
        "path":format!("rr27-l2-test-fixture/{role}.json"),"sha256":"d".repeat(64)})).collect();
    json!({"schema_version":"btc5m-unknown-recovery-input/1", "safety_facts_sha256":facts["safety_facts_sha256"],
        "binding":facts["binding"],"candidate_identity":{"main_head":"a".repeat(40),"bot_head":"b".repeat(40),
        "binary_sha256":facts["binding"]["candidate_identity"]["binary_sha256"],"files":{"TEST_FIXTURE":"c".repeat(64)}},
        "predecessor":predecessor,"source_root":"rr27-l2-test-fixture","sources":sources,
        "accepted_seq":7,"unresolved":rows})
}

#[test]
fn rr27_recovery_canonical_ascii_single_lf_and_exact_integer_domain() {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::recovery_canonical;
    let value = json!({"整数":"1000000000000000000","z":null,"b":[true,false,"汉😀\u{7f}"],"a":18446744073709551615u64});
    let expected = b"{\"a\":18446744073709551615,\"b\":[true,false,\"\\u6c49\\ud83d\\ude00\\u007f\"],\"z\":null,\"\\u6574\\u6570\":\"1000000000000000000\"}\n";
    assert_eq!(recovery_canonical(&value).unwrap(), expected);
    let parsed = crate::config::run_parameters::strict_value(std::str::from_utf8(expected).unwrap()).unwrap();
    assert_eq!(parsed, value);
    assert_eq!(recovery_sha(&value).unwrap(), super::super::super::manual_restart_1d6a::sha256_hex(expected));
    assert_ne!(recovery_sha(&value).unwrap(), super::super::super::manual_restart_1d6a::sha256_hex(&expected[..expected.len()-1]));
    let mut twice = expected.to_vec(); twice.push(b'\n');
    assert_ne!(recovery_sha(&value).unwrap(), super::super::super::manual_restart_1d6a::sha256_hex(&twice));
    for text in ["{\"n\":1.0}", "{\"n\":1e2}"] {
        assert!(recovery_canonical(&serde_json::from_str::<Value>(text).unwrap()).is_err());
    }
    for text in ["{\"n\":1,\"n\":2}", "{\"n\":NaN}", "{\"n\":Infinity}"] {
        assert!(crate::config::run_parameters::strict_value(text).is_err());
    }
}

#[test]
fn rr27_archived_old_producer_no_lf_domain_and_boolean_nonproof() {
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::verify_recovery_producer;
    let reports = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(5).unwrap().join("data/reports");
    let started = read_recovery_source(&reports,
        "2026-12-08-btc5m-controlled-paper/evidence/btc5m-live-20261208-232827/started.json",
        "53f50322cfd9872e553419f268d1bd5d4a76c92bd0ebb2e47fcefe616274b76b",1048576).unwrap();
    let pins = read_recovery_source(&reports,
        "2026-12-08-btc5m-controlled-paper/evidence/232827-root-cause-reviewed-source-pins.json",
        "b46296c8f1745b0528fb00eb3b9a24de32fff98f0705a1e7dd4428cf4c0bffe6",1048576).unwrap();
    let parse = |bytes: &[u8]| crate::config::run_parameters::strict_value(std::str::from_utf8(bytes).unwrap()).unwrap();
    let started = parse(&started);
    let pins = parse(&pins);
    assert_eq!(verify_recovery_producer(&started,&pins).unwrap(), "c3d5f7c8263c93c96e56dba7806954280baf772dab2acebb38531de99c9f1d48");
    let mut wrong = started.clone();
    wrong["candidate_identity"]["files"]["src/service/predict_fun/controlled.rs"] = json!("f".repeat(64));
    assert!(verify_recovery_producer(&wrong,&pins).is_err());
    let mut wrong = pins.clone();
    wrong["files"].as_array_mut().unwrap().pop();
    assert!(verify_recovery_producer(&started,&wrong).is_err());
    let mut wrong = pins.clone();
    let duplicate = wrong["files"][0].clone();
    wrong["files"][1] = duplicate;
    assert!(verify_recovery_producer(&started,&wrong).is_err());
    let mut indexes_only = pins.clone();
    for row in indexes_only["files"].as_array_mut().unwrap() {
        row["run_pinned"] = json!(false);
        row["sha_match"] = json!(false);
    }
    assert!(verify_recovery_producer(&started,&indexes_only).is_ok());
    let read = |name: &str, sha: &str| read_recovery_source(&reports,
        &format!("2026-12-08-btc5m-controlled-paper/evidence/btc5m-live-20261208-232827/{name}"), sha,1048576).unwrap();
    let config = parse(&read("public-config.json","87f6fc727b63ea622b00106d922d7551122812c6a80a1bc9e1c6ad6b2af58a89"));
    let ended = parse(&read("ended.json","1fe065e0db2d3565029a43a8376cdc5d0c9e1c0f31b9ea89247b4cfea310381b"));
    let stop = parse(&read("stop-output.json","0e47ad4795d2c0924c41aff4a03b557ea92e5546ee509eda4bab50bea740f8ff"));
    let raw_events = read("events.jsonl","d730e7f254462826f0099d7044ac6ca09df99fc027528b49e70f773e8ee7ddde");
    let events: Vec<Value> = std::str::from_utf8(&raw_events).unwrap().lines().map(|line| parse(line.as_bytes())).collect();
    let historical: Vec<String> = serde_json::from_value(config["manual_restart_1d6a"]["declared_orders"].clone()).unwrap();
    use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::derive_recovery_constraints;
    let (declared, rows) = derive_recovery_constraints(&events,&stop,&ended,&historical).unwrap();
    assert!(declared.starts_with(&historical));
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(),1);
    assert_eq!(rows[0]["signed_hash"],"0x45c5c72b98369eed7e392d60a99ff5685b04eab5d13c825038cb187d3bf20ddf");
    assert_eq!(rows[0]["prepared_seq"],85);
    assert_eq!(rows[0]["send_permit_seq"],87);
    assert_eq!(rows[0]["request_gross_atoms"],"1490000000000000000");
    assert_eq!(rows[0]["max_cash_atoms"],"998300000000000000");
    assert_eq!(rows[0]["min_net_shares_atoms"],"1460200000000000000");
    assert_eq!(rows[0]["accounting"],events[86]["accounting"]);
    assert_eq!(rows[0]["known_execution"],json!([]));
    assert!(declared.iter().any(|hash| json!(hash) == rows[0]["signed_hash"]));
    let mut wrong = stop.clone(); wrong["bytes"] = json!(1399);
    assert!(derive_recovery_constraints(&events,&wrong,&ended,&historical).is_err());
    let mut wrong = ended.clone(); wrong["audit_complete"] = json!(true);
    assert!(derive_recovery_constraints(&events,&stop,&wrong,&historical).is_err());
    let mut wrong = events.clone(); wrong[86]["event_seq"] = json!(86);
    assert!(derive_recovery_constraints(&wrong,&stop,&ended,&historical).is_err());
    let mut wrong = events.clone(); wrong[84]["payload"]["max_cash_atoms"] = json!("998300000000000001");
    assert!(derive_recovery_constraints(&wrong,&stop,&ended,&historical).is_err());
}

#[test]
fn rr27_recovery_source_descriptor_raw_sha_and_links_are_fail_closed() {
    use crate::service::predict_fun::account::manual_restart_1d6a::sha256_hex;
    use std::os::unix::fs::symlink;
    let base = std::env::temp_dir().join(format!("rr27-native-source-{}", std::process::id()));
    std::fs::create_dir(&base).unwrap();
    let data = b"TEST_FIXTURE original source bytes\n";
    let path = base.join("source.json");
    std::fs::write(&path, data).unwrap();
    let digest = sha256_hex(data);
    assert_eq!(read_recovery_source(&base, "source.json", &digest, data.len()).unwrap(), data);
    assert!(read_recovery_source(&base, "source.json", &digest, data.len()-1).is_err());
    assert!(read_recovery_source(&base, "source.json", &"f".repeat(64), data.len()).is_err());
    for name in ["", "../source.json", "/source.json", "a//source.json", "./source.json", "a\\source.json", "source.json\0"] {
        assert!(read_recovery_source(&base, name, &digest, data.len()).is_err(), "{name:?}");
    }
    symlink(&path, base.join("symlink.json")).unwrap();
    assert!(read_recovery_source(&base, "symlink.json", &digest, data.len()).is_err());
    std::fs::hard_link(&path, base.join("hardlink.json")).unwrap();
    assert!(read_recovery_source(&base, "source.json", &digest, data.len()).is_err());
    std::fs::remove_file(base.join("hardlink.json")).unwrap();
    std::fs::create_dir(base.join("real")).unwrap();
    std::fs::write(base.join("real/source.json"), data).unwrap();
    symlink(base.join("real"), base.join("parent-link")).unwrap();
    assert!(read_recovery_source(&base, "parent-link/source.json", &digest, data.len()).is_err());
    assert!(read_recovery_source(&base, "real", &digest, data.len()).is_err());
    std::fs::write(&path, b"TEST_FIXTURE changed source bytes\n").unwrap();
    assert!(read_recovery_source(&base, "source.json", &digest, 65536).is_err());
    std::fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn rr27_union_preserves_s3_bytes_and_rejects_conflicting_shared_identity() {
    use crate::service::predict_fun::account::manual_restart_1d6a::{sha256_hex, current_takeover::{bind, tests::inputs}};
    let (mut safety, binding, _, _) = inputs();
    let base = std::env::temp_dir().join(format!("rr27-union-{}", std::process::id()));
    let root = "rr27-l2-test-fixture";
    std::fs::create_dir_all(base.join(root)).unwrap();
    let role_bytes = b"{\"TEST_FIXTURE\":\"untrusted role\"}\n";
    let operator_bytes = b"{\"TEST_FIXTURE\":\"finite operator responsibility\"}\n";
    let original = bind(&safety, &binding, None, Utc::now()).unwrap();
    let mut input = r27_l2_unverified_input(&original, &json!([]));
    // Raw constraints remain untrusted; only descriptor union behavior is tested here.
    let (_, rows, hashes) = r27_l2_group_fixture().await;
    safety["declared_orders"] = json!(hashes);
    input["unresolved"] = rows;
    for source in input["sources"].as_array_mut().unwrap() {
        let path = source["path"].as_str().unwrap();
        std::fs::write(base.join(path), role_bytes).unwrap();
        source["sha256"] = json!(sha256_hex(role_bytes));
    }
    std::fs::write(base.join(root).join("operator.json"), operator_bytes).unwrap();
    safety["source_evidence_sha256"] = json!([
        {"path":"operator.json","sha256":sha256_hex(operator_bytes)},
        {"path":"old_activation.json","sha256":sha256_hex(role_bytes)}]);
    input["safety_facts_sha256"] = json!(recovery_sha(&safety).unwrap());
    let request = bind(&safety, &binding, None, Utc::now()).unwrap().bind_recovery(&input, None).unwrap();
    let sources = reopen_recovery_sources(&request, &base).unwrap();
    assert_eq!(sources.get(&format!("{root}/operator.json")).map(Vec::as_slice), Some(operator_bytes.as_slice()),
        "S3 union bytes must reach semantic validation, not be discarded after SHA checking");
    assert_eq!(sources.get("old_activation").map(Vec::as_slice), Some(role_bytes.as_slice()));
    let mut wrong_safety = safety.clone();
    wrong_safety["source_evidence_sha256"][1]["sha256"] = json!("f".repeat(64));
    let mut wrong_input = input.clone();
    wrong_input["safety_facts_sha256"] = json!(recovery_sha(&wrong_safety).unwrap());
    let wrong = bind(&wrong_safety, &binding, None, Utc::now()).unwrap().bind_recovery(&wrong_input, None).unwrap();
    assert!(reopen_recovery_sources(&wrong, &base).is_err());
    std::fs::write(base.join(root).join("operator.json"), b"{}\n").unwrap();
    assert!(reopen_recovery_sources(&request, &base).is_err());
    std::fs::remove_dir_all(base).unwrap();
}

#[tokio::test]
async fn rr27_native_business_capture_stable_s_volatile_e_and_no_partial_receipt() {
    let (trader, rows, hashes) = r27_l2_group_fixture().await;
    let constraints = RecoveryConstraints::from_rows(&rows, &hashes, 7).unwrap();
    let unbound = context_request(&trader).unwrap();
    let input = r27_l2_unverified_input(&unbound, &rows);
    let request = unbound.clone().bind_recovery(&input, None).unwrap();
    trader.begin_history(request.run(), request.window()).unwrap();
    let input_sha = recovery_sha(&input).unwrap(); // Strict untrusted I, not source authority.
    let mut results = Vec::new();
    for phase in ["OBSERVATION", "FINAL"] {
        let history = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
        let chain = trader.chain_read().await.unwrap();
        let (collateral, gas) = chain.balances().await.unwrap();
        let mut explanation = trader.explain_positions_mode(&history.totals, &HashMap::new(), collateral,
            crate::service::predict_fun::account::manual_restart_1d6a::read_scope(false)).await.unwrap();
        let (result, receipt) = capture(true, qualify_business(request.clone(), &chain, &history.totals,
            &mut explanation, &[], &[], collateral, gas,
            Some((&constraints, &history.recovery_orders, &input_sha, phase))),
            json!({"phase":phase})).await;
        result.unwrap();
        let receipt = receipt.unwrap();
        assert_eq!(receipt["schema_version"], "btc5m-unknown-recovery-preparation/1");
        assert_eq!(receipt["recovery_result_sha256"], recovery_sha(&receipt["recovery_result"]).unwrap());
        let facts = &receipt["current_takeover_facts"];
        let (business, observation, result) = recovery_facts(&constraints, &history.recovery_orders,
            &input_sha, facts, phase).unwrap();
        assert_eq!(receipt["recovery_result"], result);
        let expected_s = json!(recovery_sha(&business).unwrap());
        let expected_request = unbound.clone().bind_recovery(&input, Some(&expected_s)).unwrap();
        expected_request.check_recovery_facts(&business).unwrap();
        let wrong_request = unbound.clone().bind_recovery(&input, Some(&json!("f".repeat(64)))).unwrap();
        assert!(wrong_request.check_recovery_facts(&business).is_err());
        for broken in [json!({}), json!({"extra":true})] {
            assert!(expected_request.check_recovery_facts(&broken).is_err());
        }
        assert_eq!(business["orders"].as_array().unwrap().len(), 2);
        assert!(business["orders"].as_array().unwrap().iter().all(|row|
            row["identity"]["account_identity"]["account_mode"] == "predict-account"));
        assert_eq!(result["observation_evidence_sha256"], recovery_sha(&observation).unwrap());
        for broken in [history.recovery_orders.get(..1).unwrap(), &[]] {
            assert!(recovery_facts(&constraints, broken, &input_sha, facts, phase).is_err());
        }
        let mut reversed = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
        reversed.recovery_orders.reverse();
        assert!(recovery_facts(&constraints, &reversed.recovery_orders, &input_sha, facts, phase).is_err());
        let mut missing = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
        missing.recovery_orders.pop();
        let mut failed_explanation = trader.explain_positions_mode(&history.totals, &HashMap::new(), collateral,
            crate::service::predict_fun::account::manual_restart_1d6a::read_scope(false)).await.unwrap();
        let explained_before = failed_explanation.explained;
        let (failed, no_receipt) = capture(true, qualify_business(request.clone(), &chain, &history.totals,
            &mut failed_explanation, &[], &[], collateral, gas,
            Some((&constraints, &missing.recovery_orders, &input_sha, phase))), json!({"phase":phase})).await;
        assert!(failed.is_err() && no_receipt.is_none());
        assert_eq!(failed_explanation.explained, explained_before);
        results.push((business, observation, result));
    }
    assert_eq!(results[0].0, results[1].0, "stable S must not include the cold generation");
    assert_ne!(results[0].1, results[1].1, "E retains actual generation and phase");
    assert_eq!(results[0].2["business_facts_sha256"], results[1].2["business_facts_sha256"]);
    assert_ne!(results[0].2["observation_evidence_sha256"], results[1].2["observation_evidence_sha256"]);
    assert!(cold_required(&trader).unwrap() && trader.bound_orders.read().is_empty());
}

#[tokio::test]
async fn rr27_shared_history_old_economics_drift_fails_without_partial_cache() {
    for key in ["max_cash_atoms", "request_gross_atoms", "market_id", "token", "expires_at", "removal_locked_until"] {
        let (trader, mut rows, hashes) = r27_constraint_fixture().await;
        match key {
            "market_id" => rows[1][key] = json!("99999"),
            "token" => rows[1][key] = json!("99999"),
            "expires_at" | "removal_locked_until" => rows[1][key] = json!("2030-01-01T00:00:00.000Z"),
            "request_gross_atoms" => {
                let gross = U256::from(99_000_000_000_000_000_000u128);
                rows[1][key] = json!(gross.to_string());
                rows[1]["min_net_shares_atoms"] = json!(crate::bot::runtime::live_accounting::minimum_net_shares(gross,200).unwrap().to_string());
            },
            _ => rows[1][key] = json!("1"),
        }
        let constraints = RecoveryConstraints::from_rows(&rows, &hashes, 2).unwrap();
        let request = context_request(&trader).unwrap();
        trader.begin_history(request.run(), request.window()).unwrap();
        let (result, receipt) = capture(true, trader.reconcile_recovery_constraints(Some(&constraints)), json!({})).await;
        assert!(result.is_err(), "{key}");
        assert!(receipt.is_none() && cold_required(&trader).unwrap(), "{key}");
        assert!(trader.history_proven.read().is_empty(), "{key}: no partial cache");
    }
}

struct R27RawFailure {
    inner: std::sync::Arc<dyn crate::service::predict_fun::account::SyntheticTransport>,
    target: String,
    fault: &'static str,
    calls: parking_lot::Mutex<Vec<String>>,
}
impl crate::service::predict_fun::account::SyntheticTransport for R27RawFailure {
    fn auth_token(&self) -> String { self.inner.auth_token() }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, crate::service::venue::VenueError> {
        self.inner.rpc(method, params)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        assert_eq!(method, reqwest::Method::GET, "no synthetic signing or POST");
        self.calls.lock().push(path.to_owned());
        if self.fault == "stable-drift" && path.starts_with("/orders/matches?") {
            let mut value: Value = serde_json::from_str(&self.inner.rest(method,path,bearer,body)?)?;
            for event in value["data"].as_array_mut().unwrap() {
                let original = chrono::DateTime::parse_from_rfc3339(event["executedAt"].as_str().unwrap()).unwrap();
                event["executedAt"] = json!((original + chrono::Duration::milliseconds(1))
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
            }
            return Ok(value.to_string());
        }
        if path != format!("/orders/{}", self.target) { return self.inner.rest(method, path, bearer, body); }
        if self.fault == "not_found" { anyhow::bail!("HTTP 404"); }
        if self.fault == "jurisdiction" { anyhow::bail!("HTTP 403 JURISDICTION"); }
        let mut value: Value = serde_json::from_str(&self.inner.rest(method,path,bearer,body)?)?;
        match self.fault {
            "open" => value["data"]["status"] = json!("OPEN"),
            "missing_contract" => value["data"]["order"] = Value::Null,
            "wrong_hash" => value["data"]["order"]["hash"] = json!(format!("0x{:064x}",999999)),
            _ => unreachable!(),
        }
        Ok(value.to_string())
    }
}

#[tokio::test]
async fn rr27_raw_absence_open_and_partial_evidence_never_clear_unknown() {
    for fault in ["not_found", "jurisdiction", "open", "missing_contract", "wrong_hash"] {
        let (mut trader, rows, hashes) = r27_constraint_fixture().await;
        let constraints = RecoveryConstraints::from_rows(&rows,&hashes,2).unwrap();
        let transport = std::sync::Arc::new(R27RawFailure {
            inner: trader.client.synthetic.as_ref().unwrap().clone(),
            target: hashes[1].clone(), fault, calls: Default::default(),
        });
        std::sync::Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport.clone());
        let request = context_request(&trader).unwrap();
        trader.begin_history(request.run(),request.window()).unwrap();
        let (result, receipt) = capture(true, trader.reconcile_recovery_constraints(Some(&constraints)),json!({})).await;
        assert!(result.is_err(), "{fault}");
        assert!(receipt.is_none() && trader.history_proven.read().is_empty(), "{fault}");
        assert!(cold_required(&trader).unwrap(), "{fault}");
        assert!(transport.calls.lock().iter().any(|path| path == &format!("/orders/{}",hashes[1])));
    }
}

/// D6.3 component bridge only: never calls the archive/source qualification gate.
#[tokio::test]
async fn rr27_l2_python_consumers_probe() {
    if std::env::var("RR27_L2_DRIVER").as_deref() != Ok("1") { return; }
    use std::io::{BufRead, Write};
    use crate::service::predict_fun::account::manual_restart_1d6a::{self as restart, current_takeover::tests::inputs};
    let (mut trader, rows, hashes) = r27_l2_group_fixture().await;
    let transport = std::sync::Arc::new(R27RawFailure { inner:trader.client.synthetic.as_ref().unwrap().clone(),
        target:String::new(), fault:"count-only", calls:Default::default() });
    std::sync::Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport.clone());
    let request = context_request(&trader).unwrap();
    let mut input = r27_l2_unverified_input(&request, &rows);
    // An untrusted descriptor must still agree with its own S3; no source is read here.
    input["sources"].as_array_mut().unwrap().iter_mut()
        .find(|source| source["role"] == "old_activation").unwrap()["sha256"] = request.safety()["old_activation_sha256"].clone();
    let (_, _, raw, _) = inputs();
    let frame = json!({"kind":"btc5m-startup-observation/3", "intent_sha256":restart::sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":recovery_sha(request.safety()).unwrap(), "safety_facts":request.safety(),
        "binding":input["binding"], "recovery_input":input});
    let emit = |value:Value| { println!("RR27_L2 {}",value); std::io::stdout().flush().unwrap(); };
    emit(json!({"kind":"inputs","raw":raw,"frame":frame}));
    let line = std::io::stdin().lock().lines().next().unwrap().unwrap();
    let supplied: Value = serde_json::from_str(&line).unwrap();
    let raw = supplied["raw"].as_str().unwrap();
    let frame_bytes = supplied["frame"].as_str().unwrap().as_bytes();
    let frame: Value = crate::config::run_parameters::strict_value(std::str::from_utf8(frame_bytes).unwrap()).unwrap();
    let observation = restart::RestartObservation::from_frame(raw,frame_bytes,&hashes,
        std::path::Path::new("synthetic/account-read-config.json"),
        std::path::Path::new("synthetic/reconciliation-pass-1.json"),Utc::now()).unwrap();
    trader.run_context.write().as_mut().unwrap().restart_observation = Some(observation.clone());
    trader.begin_history(request.run(),request.window()).unwrap();
    let fields = json!({"phase":"OBSERVATION", "approval_cash_checked":false,
        "intent_sha256":frame["intent_sha256"], "context_sha256":restart::sha256_hex(frame_bytes),
        "safety_facts_sha256":frame["safety_facts_sha256"]});
    let first = r27_l2_slot(&trader,&rows,&hashes,fields,"OBSERVATION").await;
    emit(json!({"kind":"observe", "preparation":first}));
    let line = std::io::stdin().lock().lines().next().unwrap().unwrap();
    let final_raw: String = serde_json::from_str::<Value>(&line).unwrap()["raw"].as_str().unwrap().to_owned();
    let wire = crate::config::run_parameters::strict_value(&final_raw).unwrap();
    let approved = &wire["manual_restart_1d6a"];
    let params = crate::config::RunParameters::from_raw(&final_raw).unwrap();
    let approval = restart::for_live(&final_raw,&hashes,request.run(),request.window(),
        approved["authorization_ref"].as_str().unwrap()).unwrap().unwrap();
    {
        let mut context = trader.run_context.write();
        let context = context.as_mut().unwrap();
        context.restart_observation = None;
        context.restart_approval = Some(approval);
        context.budget_atoms = Some(params.budget);
    }
    let fields = json!({"phase":"FINAL", "approval_cash_checked":true,
        "verified_evidence_sha256":approved["verified_evidence_sha256"],
        "public_config_sha256":approved["public_config_sha256"]});
    for slot in ["verify","seed-component"] {
        let receipt = r27_l2_slot(&trader,&rows,&hashes,fields.clone(),"FINAL").await;
        assert_eq!(receipt["recovery_result"]["business_facts_sha256"],first["recovery_result"]["business_facts_sha256"]);
        assert_eq!(receipt["current_takeover_facts_sha256"],first["current_takeover_facts_sha256"]);
        assert_ne!(receipt["recovery_result"]["observation_evidence_sha256"],first["recovery_result"]["observation_evidence_sha256"]);
        emit(json!({"kind":slot,"preparation":receipt}));
    }
    for hash in &hashes {
        assert_eq!(transport.calls.lock().iter().filter(|path| *path == &format!("/orders/{hash}")).count(),9,
            "three cold slots: original bound GET plus both observed-execution GETs per D/hash");
    }
    assert!(cold_required(&trader).unwrap() && trader.bound_orders.read().is_empty());
    let (mut drift, _, _) = r27_l2_group_fixture().await;
    let raw_transport = std::sync::Arc::new(R27RawFailure {
        inner:transport.inner.clone(), target:String::new(),
        fault:"stable-drift", calls:Default::default(),
    });
    std::sync::Arc::get_mut(&mut drift.client).unwrap().synthetic = Some(raw_transport);
    drift.run_context.write().as_mut().unwrap().restart_observation = Some(observation);
    drift.begin_history(request.run(),request.window()).unwrap();
    let changed = r27_l2_slot(&drift,&rows,&hashes,json!({}),"OBSERVATION").await;
    assert_eq!(changed["current_takeover_facts"], first["current_takeover_facts"], "raw execution timestamp leaves Q1 exact");
    assert_ne!(changed["recovery_result"]["business_facts_sha256"], first["recovery_result"]["business_facts_sha256"], "actual economic leg changes S");
    {
        let mut context = drift.run_context.write();
        let context = context.as_mut().unwrap();
        context.restart_observation = None;
        context.restart_approval = Some(restart::for_live(&final_raw,&hashes,request.run(),request.window(),
            approved["authorization_ref"].as_str().unwrap()).unwrap().unwrap());
        context.budget_atoms = Some(params.budget);
    }
    let (refused, receipt) = r27_l2_read(&drift,&rows,&hashes,json!({}),"FINAL").await;
    assert!(refused.is_err() && receipt.is_none() && drift.history_proven.read().is_empty());
    assert!(cold_required(&drift).unwrap() && drift.bound_orders.read().is_empty());
    emit(json!({"kind":"same-q-drift", "current_takeover_facts_sha256":changed["current_takeover_facts_sha256"],
        "changed_business_sha256":changed["recovery_result"]["business_facts_sha256"],
        "error":format!("{:?}",refused.unwrap_err()), "receipt":false,"cache":0,"orders":0,"baseline":false}));
    emit(json!({"kind":"done","declared":hashes.len(),"unresolved":rows.as_array().unwrap().len(),
        "slots":3,"baseline":"NOT_COVERED","source_authority":"NOT_COVERED"}));
}

async fn r27_l2_slot(trader:&PredictFunTrader,rows:&Value,hashes:&[String],fields:Value,phase:&str) -> Value {
    let (result, receipt) = r27_l2_read(trader,rows,hashes,fields,phase).await;
    result.unwrap();
    receipt.unwrap()
}

async fn r27_l2_read(trader:&PredictFunTrader,rows:&Value,hashes:&[String],fields:Value,phase:&str)
    -> (anyhow::Result<()>, Option<Value>) {
    let constraints = RecoveryConstraints::from_rows(rows,hashes,7).unwrap();
    let request = context_request(trader).unwrap();
    let input_sha = recovery_sha(&request.recovery().unwrap().input).unwrap();
    let history = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
    let chain = trader.chain_read().await.unwrap();
    let (collateral,gas) = chain.balances().await.unwrap();
    let mut explanation = trader.explain_positions_mode(&history.totals,&HashMap::new(),collateral,
        crate::service::predict_fun::account::manual_restart_1d6a::read_scope(false)).await.unwrap();
    capture(true,qualify_business(request,&chain,&history.totals,&mut explanation,
        &[],&[],collateral,gas,Some((&constraints,&history.recovery_orders,&input_sha,phase))),fields).await
}

#[tokio::test]
async fn rr27_l2_group_each_constraint_and_declaration_failure_is_atomic() {
    let mut failures=Vec::new();
    for index in 0..2 {
        for fault in ["gross_atom", "cash_atom", "minimum_atom", "expiry_second", "market", "token",
            "missing_row", "extra_row", "duplicate_hash", "one_hash_two_attempt", "missing_declared", "extra_declared",
            "not_found", "jurisdiction", "open", "missing_contract", "wrong_hash"] {
            let (mut trader, mut rows, hashes) = r27_l2_group_fixture().await;
            let request = context_request(&trader).unwrap();
            let original_input = request.recovery().unwrap().input.clone();
            let input_sha = recovery_sha(&original_input).unwrap();
            match fault {
                "gross_atom" | "cash_atom" | "minimum_atom" => {
                    let key = match fault { "gross_atom"=>"request_gross_atoms", "cash_atom"=>"max_cash_atoms", _=>"min_net_shares_atoms" };
                    let value:U256 = rows[index][key].as_str().unwrap().parse().unwrap();
                    rows[index][key] = json!((value + U256::from(1)).to_string());
                    if fault == "gross_atom" { rows[index]["min_net_shares_atoms"] = json!(
                        crate::bot::runtime::live_accounting::minimum_net_shares(value + U256::from(1),200).unwrap().to_string()); }
                },
                "expiry_second" => rows[index]["expires_at"] = json!(
                    (chrono::DateTime::parse_from_rfc3339(rows[index]["expires_at"].as_str().unwrap()).unwrap()
                        + chrono::Duration::seconds(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis,true)),
                "market" | "token" => { let key=if fault=="market" {"market_id"} else {"token"}; rows[index][key]=json!("999999"); },
                "missing_row" => { rows.as_array_mut().unwrap().remove(index); },
                "extra_row" => { let extra=rows[index].clone(); rows.as_array_mut().unwrap().push(extra); },
                "duplicate_hash" => rows[1-index]["signed_hash"] = rows[index]["signed_hash"].clone(),
                "one_hash_two_attempt" => { let mut extra=rows[index].clone(); extra["attempt_id"]=json!("99"); rows.as_array_mut().unwrap().push(extra); },
                "missing_declared" => { trader.run_context.write().as_mut().unwrap().reconciled_orders.remove(index*2); },
                "extra_declared" => trader.run_context.write().as_mut().unwrap().reconciled_orders.push(format!("0x{:064x}",999999)),
                _ => {
                    let raw=std::sync::Arc::new(R27RawFailure { inner:trader.client.synthetic.as_ref().unwrap().clone(),
                        target:rows[index]["signed_hash"].as_str().unwrap().into(),fault,calls:Default::default() });
                    std::sync::Arc::get_mut(&mut trader.client).unwrap().synthetic=Some(raw);
                },
            }
            trader.begin_history(request.run(),request.window()).unwrap();
            let (result,receipt) = capture(true,async {
                let constraints=RecoveryConstraints::from_rows(&rows,&hashes,7)?;
                let history=trader.reconcile_recovery_constraints(Some(&constraints)).await?;
                let chain=trader.chain_read().await?;
                let (cash,gas)=chain.balances().await?;
                let mut explanation=trader.explain_positions_mode(&history.totals,&HashMap::new(),cash,
                    crate::service::predict_fun::account::manual_restart_1d6a::read_scope(false)).await?;
                qualify_business(request,&chain,&history.totals,&mut explanation,&[],&[],cash,gas,
                    Some((&constraints,&history.recovery_orders,&input_sha,"OBSERVATION"))).await
            },json!({})).await;
            let checks=json!({"row":index,"fault":fault,"refused":result.is_err(),"no_receipt":receipt.is_none(),
                "no_proven_cache":trader.history_proven.read().is_empty(),"no_runtime_order":trader.bound_orders.read().is_empty(),
                "no_baseline":cold_required(&trader).unwrap()});
            println!("RR27_L2_NEGATIVE {checks}");
            if ["refused","no_receipt","no_proven_cache","no_runtime_order","no_baseline"].iter()
                .any(|key| checks[key] != true) { failures.push(checks); }
        }
    }
    assert!(failures.is_empty(),"D6.3 atomic failures: {failures:?}");
}

#[tokio::test]
async fn rr27_recovery_late_failures_and_cancellation_clear_only_owned_scope() {
    for fault in ["business", "source", "receipt-late", "cancel", "none", "committed", "other-scope"] {
        let (trader, rows, hashes) = r27_l2_group_fixture().await;
        let request = context_request(&trader).unwrap();
        let constraints = RecoveryConstraints::from_rows(&rows, &hashes, 7).unwrap();
        trader.begin_history(request.run(), request.window()).unwrap();
        let history = trader.reconcile_recovery_constraints(Some(&constraints)).await.unwrap();
        assert!(!trader.history_proven.read().is_empty(), "{fault}: actual history success first");
        let chain = trader.chain_read().await.unwrap();
        let (cash, gas) = chain.balances().await.unwrap();
        let input_sha = recovery_sha(&request.recovery().unwrap().input).unwrap();
        let mut explanation = trader.explain_positions_mode(&history.totals, &HashMap::new(), cash,
            crate::service::predict_fun::account::manual_restart_1d6a::read_scope(false)).await.unwrap();
        let (result, receipt) = capture(true, async {
            if fault == "business" {
                return qualify_business(request.clone(), &chain, &history.totals, &mut explanation,
                    &[], &[], cash, U256::ZERO,
                    Some((&constraints, &history.recovery_orders, &input_sha, "OBSERVATION"))).await;
            }
            if fault == "source" {
                return qualify(&chain, &history.totals, &history.recovery_orders, &mut explanation,
                    &[], &[], cash, gas).await;
            }
            if fault == "cancel" {
                let mut future = Box::pin(async {
                    let _guard = RecoveryGuard::for_context(&trader);
                    qualify_business(request.clone(), &chain, &history.totals, &mut explanation,
                        &[], &[], cash, gas,
                        Some((&constraints, &history.recovery_orders, &input_sha, "OBSERVATION"))).await.unwrap();
                    assert!(RECEIPT.with(|slot| slot.borrow().is_some()));
                    std::future::pending::<()>().await;
                });
                assert!(futures_util::poll!(future.as_mut()).is_pending());
                drop(future); // Cancel the actual future while its outer guard is armed.
                anyhow::bail!("CANCELLED_TEST_READ");
            }
            let _guard = RecoveryGuard::new(&trader, fault != "none");
            qualify_business(request.clone(), &chain, &history.totals, &mut explanation,
                &[], &[], cash, gas,
                Some((&constraints, &history.recovery_orders, &input_sha, "OBSERVATION"))).await?;
            let snapshot = crate::service::venue::AccountSnapshot {
                identity: trader.identity(), collateral_atoms: Some(cash), gas_atoms: Some(gas),
                positions: vec![], positions_explained: true, settled_zero: vec![], claimed_win: vec![],
                open_orders: vec![], complete: true,
            };
            trader.stage_history(&snapshot, &history, explanation.official.clone())?;
            if fault == "committed" { trader.commit_history(request.run(), request.window(), &snapshot)?; }
            if fault == "other-scope" {
                trader.begin_history("other-run", "other-window")?;
                trader.reconcile_recovery_constraints(Some(&constraints)).await?;
            }
            anyhow::bail!("LATE_TEST_READ_FAILURE");
        }, json!({})).await;
        assert!(result.is_err(), "{fault}");
        let protected = ["none", "committed", "other-scope"].contains(&fault);
        assert_eq!(trader.history_proven.read().is_empty(), !protected, "{fault}");
        assert_eq!(receipt.is_some(), protected, "{fault}: owned receipt only");
        assert!(trader.bound_orders.read().is_empty(), "{fault}: no runtime order");
        if fault == "committed" { assert!(!cold_required(&trader).unwrap()); }
        else if fault != "other-scope" { assert!(cold_required(&trader).unwrap()); }
        println!("RR27_LATE_ATOMIC {fault} protected={protected}");
    }
}

/// Count only raw external responses; qualification and state remain production code.
struct R27RuntimeTransport {
    head_time: i64,
    live_time:parking_lot::Mutex<i64>,
    live_receipts: parking_lot::Mutex<Vec<Value>>,
    detail: parking_lot::Mutex<Option<Value>>,
    live_open: parking_lot::Mutex<Vec<Value>>,
    incident_fault: parking_lot::Mutex<&'static str>,
    activity: parking_lot::Mutex<Vec<Value>>,
    incident_cash: parking_lot::Mutex<Option<(Address, U256)>>,
    inventory_reads: parking_lot::Mutex<Vec<u64>>,
    match_pages: parking_lot::Mutex<Option<[Value;2]>>,
    inner: std::sync::Arc<dyn crate::service::predict_fun::account::SyntheticTransport>,
    calls: parking_lot::Mutex<Vec<String>>,
}
impl crate::service::predict_fun::account::SyntheticTransport for R27RuntimeTransport {
    fn auth_token(&self) -> String { self.inner.auth_token() }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, crate::service::venue::VenueError> {
        self.calls.lock().push(method.to_owned());
        let fault = *self.incident_fault.lock();
        if let Some((owner, original)) = *self.incident_cash.lock() {
            use alloy_sol_types::{SolCall, SolEvent};
            use crate::service::predict_fun::account::TokenRead;
            let (usdt, _, _) = assets(56,false,false);
            if !self.live_receipts.lock().is_empty() {
                let receipts=self.live_receipts.lock();
                if method=="eth_getBlockByNumber" && (params[0]=="latest" || params[0]=="0x125" || params[0]=="0x124") {
                    let index=if params[0]=="latest" {receipts.len()-1} else {usize::from(params[0]=="0x125")};
                    return Ok(json!({"number":receipts[index]["blockNumber"],"hash":receipts[index]["blockHash"],
                        "timestamp":format!("{:#x}",*self.live_time.lock()),"parentHash":if index==1 {json!(B256::repeat_byte(0x62))} else {json!(format!("0x{:064x}",291))},
                        "logsBloom":format!("0x{}","ff".repeat(256)),
                        "transactions":[receipts[index]["transactionHash"]]}));
                }
                if method=="eth_getBlockReceipts" && matches!(params[0].as_str(), Some("0x124" | "0x125")) {
                    return Ok(json!([receipts.iter().find(|r|r["blockNumber"]==params[0]).unwrap()]));
                }
                if method=="eth_getTransactionReceipt" {
                    if let Some(row)=receipts.iter().find(|r|r["transactionHash"]==params[0]) { return Ok(row.clone()); }
                }
                if method=="eth_call" && (params[1]=="0x125" || params[1]=="0x124") {
                    let data=params[0]["data"].as_str().unwrap();
                    let selector=|bytes:[u8;4]|data.starts_with(&format!("0x{}",hex::encode(bytes)));
                    if selector(RedemptionRead::getCollectionIdCall::SELECTOR) { return Ok(json!(B256::repeat_byte(0x45))); }
                    if selector(RedemptionRead::getPositionIdCall::SELECTOR) { return Ok(json!(format!("0x{:064x}",41))); }
                    if selector(TokenRead::balanceOfCall::SELECTOR) {
                        let paid=if params[1]=="0x125" {999_999_999_999_999_999u64} else {0};
                        let opening=original+U256::from(if fault=="transfer" {7} else {0});
                        let drift = u64::from(fault == "wrong_payment" && params[1] == "0x125");
                        return Ok(json!(format!("0x{:064x}",opening-U256::from(490_000_000_000_000_000u64)+U256::from(paid+drift))));
                    }
                }
            }
            let split=matches!(fault,"split_blocks"|"split_offset");
            let pair=split || matches!(fault,"two_transfers"|"two_residual"|"two_unattributed"|"offset");
            let head = if matches!(fault, "offset" | "advance") { 0x124 } else { 0x123 };
            let incoming = pair || matches!(fault, "transfer" | "receipt" | "delta" | "failed" | "reorg" | "route_conflict");
            if method == "eth_call" && params[0]["data"].as_str().unwrap().starts_with(
                &format!("0x{}", hex::encode(TokenRead::balanceOfCall::SELECTOR))) {
                let delta = if incoming && params[1] == "0x123" {
                    match fault { "offset"=>0,"delta"=>8,"two_residual"=>5,_ if pair=>4,_=>7 }
                } else if split && params[1]=="0x122" {
                    if fault=="split_offset" {8} else {7}
                } else { 0 };
                return Ok(json!(format!("0x{:064x}",original+U256::from(delta))));
            }
            let tx = B256::repeat_byte(0x44);
            let second=B256::repeat_byte(0x45);
            if method == "eth_getBlockByNumber" {
                let height = if params[0] == "latest" { head } else { number(&params[0]).unwrap() };
                assert!((0xc3..=head).contains(&height));
                if fault=="anchor_drift" && params[0]=="0x123" {
                    return Ok(json!({"number":"0x123","hash":B256::repeat_byte(0x55),
                        "timestamp":format!("{:#x}",self.head_time)}));
                }
                let candidate = incoming && height == head || split && height==0x122;
                return Ok(json!({"number":format!("{height:#x}"),"hash":format!("0x{height:064x}"),
                    "parentHash":format!("0x{:064x}",height-1),"timestamp":format!("{:#x}",self.head_time+height as i64-0x123),
                    "logsBloom":format!("0x{}",if candidate {"ff"} else {"00"}.repeat(256)),
                    "transactions":if !candidate {vec![]} else if split && height==0x123 {vec![second]}
                        else if pair && !split {vec![tx,second]} else {vec![tx]}}));
            }
            if matches!(method,"eth_getBlockReceipts" | "eth_getTransactionReceipt") {
                assert!(incoming);
                let from = Address::repeat_byte(0x33);
                let mut receipt = json!({"blockNumber":format!("{head:#x}"),"blockHash":format!("0x{:064x}",if fault=="reorg" {292} else {head}),
                    "transactionIndex":"0x0","transactionHash":tx});
                let mut log = receipt.clone();
                log["removed"]=json!(false); log["logIndex"]=json!("0x0"); log["address"]=json!(usdt);
                log["topics"]=json!([Transfer::SIGNATURE_HASH,from.into_word(),owner.into_word()]);
                log["data"]=json!(format!("0x{:064x}",7));
                receipt["status"]=json!(if fault=="failed" {"0x0"} else {"0x1"});
                receipt["from"]=json!(from); receipt["to"]=json!(usdt); receipt["logs"]=json!([log]);
                if pair {
                    let mut debit=receipt.clone();
                    debit["transactionIndex"]=json!("0x1"); debit["transactionHash"]=json!(second);
                    debit["from"]=json!(if fault=="two_unattributed" { from } else { owner });
                    let log=&mut debit["logs"][0];
                    log["transactionIndex"]=json!("0x1"); log["transactionHash"]=json!(second);
                    log["logIndex"]=json!("0x1"); log["data"]=json!(format!("0x{:064x}",if fault=="offset" {7} else {3}));
                    log["topics"]=json!([Transfer::SIGNATURE_HASH,owner.into_word(),from.into_word()]);
                    if split {
                        for path in ["/blockNumber","/logs/0/blockNumber"] { *receipt.pointer_mut(path).unwrap()=json!("0x122"); }
                        for path in ["/blockHash","/logs/0/blockHash"] { *receipt.pointer_mut(path).unwrap()=json!(format!("0x{:064x}",290)); }
                        for path in ["/transactionIndex","/logs/0/transactionIndex","/logs/0/logIndex"] { *debit.pointer_mut(path).unwrap()=json!("0x0"); }
                        return Ok(if method=="eth_getBlockReceipts" {
                            if params[0]=="0x122" {json!([receipt])} else {json!([debit])}
                        } else if params[0]==json!(second) {debit} else {receipt});
                    }
                    return Ok(if method=="eth_getBlockReceipts" {json!([receipt,debit])}
                        else if params[0]==json!(second) {debit} else {receipt});
                }
                if fault=="route_conflict" && method=="eth_getBlockReceipts" { receipt["from"]=json!(owner); }
                return Ok(if method=="eth_getBlockReceipts" {json!([receipt])} else if fault=="receipt" {Value::Null} else {receipt});
            }
        }
        if method == "eth_getBalance" && fault == "gas" { return Ok(Value::Null); }
        if method == "eth_call" && self.match_pages.lock().is_some() {
            use alloy_sol_types::SolCall;
            use crate::service::predict_fun::account::{CtfRead, ExchangeRead};
            let data = params[0]["data"].as_str().unwrap();
            let registry = data.starts_with(&format!("0x{}", hex::encode(ExchangeRead::registryCall::SELECTOR)));
            let balance = data.starts_with(&format!("0x{}", hex::encode(CtfRead::balanceOfCall::SELECTOR)));
            if registry || balance {
                assert!(params[1]=="0x123" || (params[1]=="0x125" || params[1]=="0x124") && !self.live_receipts.lock().is_empty()
                    || matches!(fault,"offset"|"advance") && params[1]=="0x124");
                let token = U256::from_str_radix(&data[data.len()-64..], 16).unwrap();
                if token==U256::from(41) {
                    let amount=if params[1]=="0x124" {999_999_999_999_999_999u64} else {0};
                    return Ok(if registry { json!(format!("0x{:064x}{:064x}",141,41)) }
                        else { json!(format!("0x{amount:064x}")) });
                }
                if token <= U256::from(40) {
                    let id = token.to::<u64>();
                    if registry {
                        let other = if fault == "registry" && id == 2 { 77 } else { id + 100 };
                        return Ok(json!(format!("0x{other:064x}{id:064x}")));
                    }
                    self.inventory_reads.lock().push(id);
                    let amount = match (fault, id) {
                        ("pending", 28) => 101,
                        ("last", 40) => 1,
                        ("atom", 1) => 100,
                        ("stale", 1) => 0,
                        (_, 1) => 101,
                        _ => 0,
                    };
                    return Ok(json!(format!("0x{amount:064x}")));
                }
            }
        }
        if method == "eth_call" && matches!(fault, "allowance" | "short") {
            use alloy_sol_types::SolCall;
            use crate::service::predict_fun::account::TokenRead;
            let selector = format!("0x{}",hex::encode(TokenRead::allowanceCall::SELECTOR));
            if params[0]["data"].as_str().unwrap().starts_with(&selector) {
                return Ok(if fault == "short" { json!(format!("0x{:064x}",66_872_000_000_000_000_001u128)) }
                    else { Value::Null });
            }
        }
        if method == "eth_getBlockByNumber" && self.match_pages.lock().is_some() {
            return Ok(json!({"number":"0x123","timestamp":format!("{:#x}",Utc::now().timestamp()),
                "hash":format!("0x{:064x}",42)}));
        }
        if matches!(method, "eth_getBalance" | "eth_call") &&
            ((matches!(fault,"offset"|"advance") && params[1] == "0x124") ||
             (self.detail.lock().is_some() && matches!(params[1].as_str(), Some("0x124" | "0x125")))) {
            // All unchanged auxiliary contracts use the fixed-height synthetic RPC.
            // The new header, receipts, cash and inventory are served above.
            let mut unchanged = params.clone();
            unchanged[1] = json!("0x123");
            return self.inner.rpc(method, &unchanged);
        }
        self.inner.rpc(method, params)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        assert_eq!(*method, reqwest::Method::GET, "no runtime write");
        self.calls.lock().push(path.to_owned());
        if path.starts_with("/positions?") && *self.incident_fault.lock()=="cursor" {
            assert!(path.contains("includeLost=true&includeHidden=true"));
            return Ok(json!({"success":true,"data":[],"cursor":"repeat"}).to_string());
        }
        if let Some(pages) = self.match_pages.lock().as_ref() {
            let fault = *self.incident_fault.lock();
            if path.starts_with("/positions?") {
                assert_eq!(path, "/positions?first=100&includeLost=true&includeHidden=true");
                if fault == "empty" { return Ok(json!({"success":true,"data":[]}).to_string()); }
                let id = match fault { "foreign" => 88, "claim_position" => 28, _ => 1 };
                let mut position = json!({"market":r28_market(id),"outcome":{"onChainId":id.to_string()},"amount":"101"});
                if fault == "position_id" { position["market"]["id"] = json!(9); }
                if fault == "active" { position["market"]["tradingStatus"] = json!("OPEN"); }
                if fault == "outcome" { position["market"]["outcomes"][0]["status"] = json!("WON"); }
                if fault == "duplicate" { return Ok(json!({"success":true,"data":[position,position]}).to_string()); }
                if self.detail.lock().is_some() && self.live_receipts.lock().len() == 1 {
                    let held = json!({"market":r28_market(41),"outcome":{"onChainId":"41"},
                        "amount":"999999999999999999"});
                    return Ok(json!({"success":true,"data":[position,held]}).to_string());
                }
                return Ok(json!({"success":true,"data":[position]}).to_string());
            }
            if let Some(id) = path.strip_prefix("/markets/").and_then(|s| s.parse::<u64>().ok())
                .and_then(|id| id.checked_sub(2000)).filter(|id| (1..=41).contains(id)) {
                let mut market = r28_market(id);
                if id==41 && !self.live_open.lock().is_empty() {
                    market["tradingStatus"]=json!("OPEN");
                    market["status"]=json!("PENDING");
                    for row in market["outcomes"].as_array_mut().unwrap() { row.as_object_mut().unwrap().remove("status"); }
                }
                if id == 2 {
                    match fault {
                        "condition" => market["conditionId"] = json!(format!("0x{:064x}",99)),
                        "unresolved" => market["status"] = json!("PENDING"),
                        "pair" => market["outcomes"].as_array_mut().unwrap().swap(0, 1),
                        _ => (),
                    }
                }
                return Ok(json!({"success":true,"data":market}).to_string());
            }
            if let Some(id) = path.strip_prefix("/categories/q1-").and_then(|s| s.parse::<u64>().ok()) {
                let end = if id <= 27 { 90 } else if id == 41 || (fault == "payout" && id == 28) { 110 } else { 100 };
                let mut category = json!({"id":id,"slug":format!("q1-{id}"),"protocol":"LEGACY",
                    "markets":[r28_market(id)],"variantData":{"startPrice":100,"endPrice":end,
                    "priceFeedProvider":"CHAINLINK","priceFeedSymbol":"BTCUSDT"}});
                if id == 40 {
                    match fault {
                        "protocol" => category["protocol"] = json!("PREDICT"),
                        "sample" => category["slug"] = json!("btc-updown-5m-1797986100"),
                        "membership" => category["markets"] = json!([]),
                        "tags" => { category.as_object_mut().unwrap().remove("protocol");
                            category["tags"] = json!([{"name":"LEGACY"}]); },
                        _ => (),
                    }
                }
                return Ok(json!({"success":true,"data":category}).to_string());
            }
            if let Some(id) = path.strip_prefix("/categories/incident-") {
                return Ok(json!({"success":true,"data":{"id":500,"slug":format!("incident-{id}"),
                    "protocol":if fault == "a_protocol" {"UNKNOWN"} else {"LEGACY"},
                    "markets":[{"id":id.parse::<u64>()?,"categorySlug":format!("incident-{id}")}]}}).to_string());
            }
            if let Some(id) = path.strip_prefix("/markets/") {
                let mut result: Value = serde_json::from_str(&self.inner.rest(method,path,bearer,body)?)?;
                result["data"]["categorySlug"] = json!(format!("incident-{id}"));
                result["success"] = json!(true);
                return Ok(result.to_string());
            }
            if matches!(path,"/account" | "/orders?status=OPEN&first=100") {
                let mut result: Value = serde_json::from_str(&self.inner.rest(method,path,bearer,body)?)?;
                if fault == "freeze" && path == "/account" { result["data"]["frozen"] = json!("1"); }
                if fault == "wrong_account" && path == "/account" { result["data"]["address"] = json!(format!("0x{:040x}",999)); }
                if path.starts_with("/orders?") && !self.live_open.lock().is_empty() { result["data"]=json!(*self.live_open.lock()); }
                if path.starts_with("/orders?") && matches!(fault,"open_a"|"pending_cancel") {
                    result["data"]=json!([{"id":"synthetic","marketId":2001,"amountFilled":"0",
                        "status":if fault=="open_a" {"OPEN"} else {"PENDING_CANCEL"}}]);
                }
                result["success"] = json!(true);
                return Ok(result.to_string());
            }
            if path.starts_with("/account/activity?") {
                assert!(bearer.is_some() && path.contains("occurredBefore=") && path.contains("occurredAfter="));
                if path.contains("&after=") {
                    match fault {
                        "denied" => anyhow::bail!("HTTP 403 JURISDICTION"),
                        "missing" => anyhow::bail!("HTTP 404"),
                        "timeout" => return Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()),
                        "decode" => return Ok("{".to_owned()),
                        "oversize" => return Ok(json!({"success":true,"data":vec![Value::Null;101]}).to_string()),
                        _ => (),
                    }
                }
                let mut response = json!({"success":true,"data":[]});
                if !path.contains("&after=") || fault == "activity_loop" { response["cursor"] = json!("next"); }
                if fault == "activity_missing" { response.as_object_mut().unwrap().remove("data"); }
                if fault == "activity_failed" { response["success"] = json!(false); }
                if fault == "activity" { response["data"] = json!([{"name":"MATCH_SUCCESS","market":r28_market(1),"createdAt":"opaque"}]); }
                if path.contains("&after=") && !self.activity.lock().is_empty() {
                    response["data"] = json!(*self.activity.lock());
                }
                return Ok(response.to_string());
            }
            if let Some(detail) = self.detail.lock().as_ref() {
                let hash = detail["order"]["hash"].as_str().unwrap();
                if path == format!("/orders/{hash}") {
                    return Ok(json!({"success":true,"data":detail}).to_string());
                }
                if path.starts_with(&format!("/orders/matches?first=100&orderHashes={hash}&signerAddress=")) {
                    let event = &pages[0]["data"][0];
                    assert_eq!(event["taker"]["hash"],hash);
                    return Ok(json!({"success":true,"data":[event]}).to_string());
                }
            }
            anyhow::ensure!(path.starts_with("/orders/matches?first=100&signerAddress="));
            let mut page = pages[usize::from(path.contains("&after=second"))].clone();
            page["success"] = json!(true);
            if fault == "asof" && path.contains("&after=second") { page["cursor"] = json!(""); }
            return Ok(page.to_string());
        }
        self.inner.rest(method, path, bearer, body)
    }
}
fn r27_runtime_transport(trader: PredictFunTrader) -> (PredictFunTrader, std::sync::Arc<R27RuntimeTransport>) {
    runtime_transport_at(trader,Utc::now().timestamp())
}

fn runtime_transport_at(mut trader: PredictFunTrader, head_time:i64) -> (PredictFunTrader, std::sync::Arc<R27RuntimeTransport>) {
    let transport = std::sync::Arc::new(R27RuntimeTransport {
        head_time,
        live_time:Default::default(),live_receipts:Default::default(),live_open:Default::default(),
        detail:Default::default(),
        inventory_reads: Default::default(),
        incident_fault: Default::default(),
        activity: Default::default(),
        incident_cash: Default::default(),
        match_pages: Default::default(),
        inner: trader.client.synthetic.as_ref().unwrap().clone(), calls: Default::default(),
    });
    std::sync::Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport.clone());
    (trader, transport)
}

fn r28_market(id: u64) -> Value {
    let (yes, no) = if id <= 27 { ("LOST", "WON") } else { ("WON", "LOST") };
    json!({"id":2000+id,"conditionId":format!("0x{id:064x}"),"isNegRisk":false,"isYieldBearing":false,
        "feeRateBps":0,"tradingStatus":"CLOSED","status":"RESOLVED","marketVariant":"CRYPTO_UP_DOWN",
        "categorySlug":format!("q1-{id}"),"outcomes":[{"onChainId":id.to_string(),"status":yes},
            {"onChainId":(id+100).to_string(),"status":no}]})
}

#[tokio::test]
async fn r28_native_history_consumes_every_page_without_detail_or_partial_receipt() {
    Box::pin(r28_native_read_cases()).await;
}

// Synthetic parent inputs only. Both copies of the first slot come from publish_read.
async fn r28_reopen_cases(raw:&str, frame:&Value, bytes:&[u8], direct:&BTreeMap<String,Vec<u8>>,
    original:U256, pages:&[Value;2], fault:&'static str) {
    use crate::service::predict_fun::account::manual_restart_1d6a::{sha256_hex,
        current_takeover::{bind,recovery_canonical}};
    use std::{fs,os::unix::fs::MetadataExt};
    let first:Value=serde_json::from_slice(bytes).unwrap();
    let prep=&first["restart_preparation"];
    let result=&prep["recovery_result"];
    let cash=&first["account"]["collateral_atoms"];
    let safety=&frame["safety_facts"];
    let read=&safety["read_approval"];
    let binding=&frame["binding"];
    let input=&frame["recovery_input"];
    let now=chrono::DateTime::from_timestamp_millis(Utc::now().timestamp_millis()).unwrap();
    let first_sha=sha256_hex(bytes);
    let (confirmation,permission)=r28_documents(safety,binding,input,&first_sha,
        result["business_facts_sha256"].as_str().unwrap(),cash,&prep["business_facts"]["changes"],now);
    let base=std::env::temp_dir().join("r28-final");
    fs::create_dir(&base).unwrap();
    let root=base.join(read["source_root"].as_str().unwrap());
    let day=now+chrono::Duration::hours(8);
    let launch=base.join(format!("{}-btc5m-controlled-paper/evidence/launch-attempts/{}",
        day.format("%Y-%m-%d"),binding["run_id"].as_str().unwrap()));
    for directory in [&root,&launch] {
        fs::create_dir_all(directory).unwrap();
        fs::write(directory.join("account-read-config.json"),raw).unwrap();
        fs::write(directory.join("reconciliation-pass-1.json"),bytes).unwrap();
    }
    let signed=root.join("confirmation.json");
    fs::write(&signed,recovery_canonical(&confirmation).unwrap()).unwrap();
    fs::write(root.join("launch-permission.json"),recovery_canonical(&permission).unwrap()).unwrap();
    let meta=signed.metadata().unwrap();
    let mut record=json!({"source_evidence_sha256":safety["source_evidence_sha256"],"first_read_sha256":first_sha,
        "candidate_identity":binding["candidate_identity"],"old_guard_sha256":read["old_guard_sha256"],
        "old_activation_sha256":safety["old_activation_sha256"],"recovery_input_sha256":result["input_sha256"],
        "recovery_facts_sha256":result["business_facts_sha256"],"confirmation_sha256":recovery_sha(&confirmation).unwrap(),
        "launch_permission_sha256":recovery_sha(&permission).unwrap(),"confirmation_file":{"dev":meta.dev(),"ino":meta.ino()}});
    for key in ["schema_version","intent_sha256","context_sha256","safety_facts_sha256","current_takeover_facts_sha256","recovery_result_sha256"] {
        record[key]=prep[key].clone();
    }
    let attempt=json!({"run_id":binding["run_id"],"reserved_utc":now,"automatic_retry":false,
        "maximum_controller_invocations":1,"restart_preparation":record});
    fs::write(launch.join("attempt-reserved.json"),recovery_canonical(&attempt).unwrap()).unwrap();
    let loss=crate::config::run_parameters::startup_equity_loss(cash.as_str().unwrap().parse().unwrap(),2000).unwrap();
    let mut outer=safety.clone();
    for key in ["takeover_ref","funds_ownership_confirmed","source_evidence_sha256","read_approval"] {
        outer.as_object_mut().unwrap().remove(key);
    }
    outer.as_object_mut().unwrap().extend(binding.as_object().unwrap().clone());
    outer["schema_version"]=json!("btc5m-manual-restart/5");
    outer["current_takeover_evidence"]=safety.clone();
    outer["recovery_input"]=input.clone();
    outer["verified_evidence_sha256"]=json!(recovery_sha(&attempt).unwrap());
    let deadline=now+chrono::Duration::seconds(read["duration_seconds"].as_i64().unwrap());
    outer["started_at"]=json!(now.to_rfc3339_opts(chrono::SecondsFormat::Millis,true));
    outer["deadline_at"]=json!(deadline.to_rfc3339_opts(chrono::SecondsFormat::Millis,true));
    outer["remaining_loss_atoms"]=json!(loss.to_string());
    outer["max_loss_bps"]=json!(2000);
    for key in ["budget_atoms","duration_seconds","operations_mode"] { outer[key]=read[key].clone(); }
    for key in ["cash_atoms","loss_policy"] { outer[key]=confirmation[key].clone(); }
    for key in ["confirmation_sha256","launch_permission_sha256","current_takeover_facts_sha256","recovery_input_sha256","recovery_facts_sha256"] {
        outer[key]=record[key].clone();
    }
    let mut public:Value=serde_json::from_str(raw).unwrap();
    let micro=u64::try_from(loss/U256::from(1_000_000_000_000u64)).unwrap();
    let amount=format!("{}.{:06}",micro/1_000_000,micro%1_000_000);
    public["strategies"]["limits"]["max_loss_usd"]=serde_json::from_str(&amount).unwrap();
    outer["public_config_sha256"]=json!(sha256_hex(&serde_json::to_vec(&public).unwrap()));
    public["manual_restart_1d6a"]=outer.clone();
    let final_raw=public.to_string();
    let params=crate::config::RunParameters::from_raw(&final_raw).unwrap();
    assert!(params.loss==loss);
    let hashes:Vec<String>=serde_json::from_value(safety["declared_orders"].clone()).unwrap();
    let parse=|text:&str| crate::service::predict_fun::account::manual_restart_1d6a::for_live(
        text,&hashes,binding["run_id"].as_str().unwrap(),binding["risk_window_id"].as_str().unwrap(),
        binding["authorization_ref"].as_str().unwrap());
    let approval=parse(&final_raw).unwrap().unwrap();
    for (key,bad) in [("schema_version",json!("btc5m-manual-restart/4")),("confirmation_sha256",Value::Null),
        ("max_loss_bps",json!(1999)),("recovery_input_sha256",json!("0".repeat(64))),
        ("remaining_loss_atoms",json!((loss+U256::from(1)).to_string()))] {
        let mut changed=public.clone();
        changed["manual_restart_1d6a"][key]=bad;
        assert!(parse(&changed.to_string()).is_err(),"{key}");
    }
    let request=bind(&outer,binding,Some(&outer["current_takeover_facts_sha256"]),now).unwrap()
        .bind_recovery(input,Some(&outer["recovery_facts_sha256"])).unwrap();
    assert!(approval.current_takeover()==Some(&request));
    let prove=||request.check_recovery_sources(direct).unwrap().unwrap();
    let mut proof=prove();
    request.check_first_preparation(&first,&attempt,&proof).unwrap();
    reopen_incident_final(&request,&mut proof,&base,direct).unwrap();
    assert!(proof.first_coverage.as_ref()==Some(&prep["business_facts"]["coverage"]));
    assert!(proof.first_changes.as_ref()==Some(&confirmation["known_operations"]));
    assert!(proof.first_visible.as_deref()==prep["business_facts"]["visible_sha256"].as_str());
    for change in ["stable","cash","visible","missing_permission","pending","layer"] {
        use crate::service::venue::{LimitVenue,OrderVenue};
        let (fresh,_,_,_)=PredictFunTrader::r27_archived_fixture("").await;
        // Same height and block hash must keep the original timestamp across slots.
        let stamp=prep["observation_evidence"]["block"]["timestamp"].as_i64().unwrap();
        let (fresh,trace)=runtime_transport_at(fresh,stamp);
        *trace.incident_fault.lock()=fault;
        *trace.incident_cash.lock()=Some((fresh.trading_address(),original+U256::from(u8::from(change=="cash"))));
        let mut late=pages.clone();
        if change=="visible" { late[1]["data"]=json!([]); }
        if change=="stable" { late[0]["data"]=late[1]["data"].take(); late[1]["data"]=json!([]); }
        *trace.match_pages.lock()=Some(late);
        {
            let mut context=fresh.run_context.write();
            let context=context.as_mut().unwrap();
            context.restart_observation=None;
            context.restart_approval=Some(approval.clone());
            context.budget_atoms=Some(params.budget);
        }
        if change=="layer" {
            *trace.live_time.lock()=now.timestamp();
            fresh.begin_startup_history(request.run(),request.window()).unwrap();
            Box::pin(TEST_PARENT_FILES.scope(base.clone(),r28_live_layer(&fresh,&trace,now))).await;
            continue;
        }
        if change=="pending" {
            // Stop at pending: installation and broker publication belong to I3.
            fresh.begin_startup_history(request.run(),request.window()).unwrap();
            let snapshot=Box::pin(TEST_PARENT_FILES.scope(base.clone(),fresh.account_snapshot())).await.unwrap();
            assert!(fresh.has_staged_history() && cold_required(&fresh).unwrap());
            assert!(snapshot.collateral_atoms.unwrap().to_string()==*cash && snapshot.positions_explained);
            assert!(snapshot.positions.is_empty() && snapshot.open_orders.is_empty());
            assert!(RECEIPT.try_with(|_|()).is_err());
            trace.calls.lock().clear();
            trace.inventory_reads.lock().clear();
            let active=Box::pin(TEST_PARENT_FILES.scope(base.clone(),fresh.positions())).await.unwrap();
            assert!(active.is_empty() && fresh.has_staged_history());
            assert_eq!(trace.inventory_reads.lock().len(),40);
            let calls=trace.calls.lock().clone();
            assert_eq!(calls.iter().filter(|p|p.starts_with("/orders/matches?")).count(),2);
            assert!(!calls.iter().any(|p|p.starts_with("/orders/")&&!p.starts_with("/orders/matches?")));
            *trace.incident_fault.lock()="last";
            trace.inventory_reads.lock().clear();
            assert!(Box::pin(TEST_PARENT_FILES.scope(base.clone(),fresh.positions())).await.is_err());
            assert_eq!(trace.inventory_reads.lock().len(),40);
            assert!(!fresh.has_staged_history() && cold_required(&fresh).unwrap());
            assert!(fresh.history_proven.read().is_empty() && fresh.bound_orders.read().is_empty());
            continue;
        }
        if change=="missing_permission" { fs::remove_file(root.join("launch-permission.json")).unwrap(); }
        let late=Box::pin(TEST_PARENT_FILES.scope(base.clone(),approval.read_for_reconcile(&fresh))).await;
        assert!(!fresh.has_staged_history() && cold_required(&fresh).unwrap());
        assert!(fresh.history_proven.read().is_empty() && fresh.bound_orders.read().is_empty());
        assert!(RECEIPT.try_with(|_|()).is_err() && PAGES.try_with(|_|()).is_err());
        let calls=trace.calls.lock().clone();
        assert!(!calls.iter().any(|p|p.starts_with("/orders/")&&!p.starts_with("/orders/matches?")));
        if change=="missing_permission" {
            assert!(late.is_err() && calls.is_empty());
            fs::write(root.join("launch-permission.json"),recovery_canonical(&permission).unwrap()).unwrap();
        } else {
            assert_eq!(calls.iter().filter(|p|p.starts_with("/orders/matches?")).count(),2);
            match change {
                "cash" => assert_eq!(late.err().unwrap().downcast_ref::<VenueError>().unwrap().reason,"R28_CASH_DRIFT"),
                "visible" => assert!(late.is_err() && calls.last().unwrap().starts_with("/orders/matches?")),
                _ => {
                    assert_eq!(trace.inventory_reads.lock().len(),40);
                    let verified=late.unwrap();
                    let next=verified.preparation();
                    assert_eq!(next["phase"],"FINAL");
                    assert_eq!(next["approval_cash_checked"],true);
                    for key in ["business_facts","current_takeover_facts","current_takeover_facts_sha256","schema_version"] {
                        assert!(next[key]==prep[key],"{key}");
                    }
                    assert!(next["observation_evidence"]["phase"]=="FINAL");
                    assert!(next["recovery_result"]["observation_evidence_sha256"]!=result["observation_evidence_sha256"]);
                    assert!(next["recovery_result_sha256"]==recovery_sha(&next["recovery_result"]).unwrap());
                }
            }
        }
        assert!(Box::pin(approval.read_for_reconcile(&fresh)).await.is_err());
        assert!(*trace.calls.lock()==calls);
    }
    for path in ["/account/gas_atoms","/account/collateral_atoms","/account/claimed_win/12/claim_atoms",
        "/account/settled_zero/26/token","/observation/block_before/hash","/reconciliation/declared_orders/50",
        "/restart_preparation/approval_cash_checked","/restart_preparation/observation_evidence/phase",
        "/restart_preparation/business_facts/changes","/restart_preparation/recovery_result/input_sha256"] {
        let mut bad=first.clone();
        *bad.pointer_mut(path).unwrap()=Value::Null;
        assert!(request.check_first_preparation(&bad,&attempt,&prove()).is_err(),"{path}");
    }
    for path in [root.join("account-read-config.json"),launch.join("account-read-config.json"),
        root.join("reconciliation-pass-1.json"),launch.join("reconciliation-pass-1.json"),
        launch.join("attempt-reserved.json"),root.join("launch-permission.json"),signed.clone()] {
        let saved=fs::read(&path).unwrap();
        fs::write(&path,b"{}\n").unwrap();
        let mut failed=prove();
        assert!(reopen_incident_final(&request,&mut failed,&base,direct).is_err());
        assert!(failed.first_changes.is_none() && failed.first_visible.is_none() && failed.first_coverage.is_none());
        fs::write(path,saved).unwrap();
    }
    reopen_incident_final(&request,&mut prove(),&base,direct).unwrap();
    fs::rename(&signed,root.join("previous.json")).unwrap();
    fs::write(&signed,recovery_canonical(&confirmation).unwrap()).unwrap();
    assert!(reopen_incident_final(&request,&mut prove(),&base,direct).is_err());
    fs::remove_dir_all(base).unwrap();
}

// Exercise the live consumers independently, without manufacturing a committed scope.
async fn r28_live_layer(trader:&PredictFunTrader, trace:&R27RuntimeTransport, now:chrono::DateTime<Utc>) {
    use crate::service::{predict_fun::fills::BoundOrder,venue::{AttemptRecord,Submission}};
    let quantity=U256::from(2_000_000_000_000_000_000u64);
    let limit="500000000000000000";
    let price="490000000000000000";
    let hash=format!("{:#x}",B256::repeat_byte(0x57));
    let market=r28_market(41);
    let bound_for=|hash:&str,attempt:u64| BoundOrder {
        handle:std::sync::Arc::new(parking_lot::Mutex::new(AttemptRecord {
            identity:OrderIdentity { account:trader.identity(),local_attempt_id:attempt,
                signed_hash:Some(hash.into()),venue_order_id:Some(format!("live-{attempt}")),
                market_id:2041,token_id:"41".into(),side:Side::Buy },
            request_gross_atoms:quantity,r0:quantity/ U256::from(2),reserved_sell:U256::ZERO,
            phase:AttemptPhase::Closed,submission:Submission::Accepted,last_reason:None,
        })),market:serde_json::from_value(market.clone()).unwrap(),requested:quantity,
        maker_amount:quantity/U256::from(2),taker_amount:quantity,expiration:now.timestamp()+60,
    };
    let bound=bound_for(&hash,1);
    trader.bound_orders.write().insert(hash.clone(),bound.clone());
    let account=trader.identity().trading_address;
    let open=json!({"id":"live-1","marketId":2041,"status":"OPEN","amountFilled":"0",
        "amount":quantity.to_string(),"order":{"hash":hash,"maker":account,"signer":account,
            "tokenId":"41","side":Side::Buy.as_u8(),"expiration":bound.expiration,
            "makerAmount":bound.maker_amount.to_string(),"takerAmount":bound.taker_amount.to_string()}});
    bound.handle.lock().phase=AttemptPhase::Submitted;
    *trace.live_open.lock()=vec![open.clone()];
    bound.handle.lock().identity.token_id="1410".into();
    let error=trader.reconcile_account_history().await.err().unwrap();
    assert_eq!(error.downcast_ref::<VenueError>().unwrap().reason,"R28_BOUND_MARKET");
    assert!(!trace.calls.lock().last().unwrap().starts_with("/orders/matches?"));
    bound.handle.lock().identity.token_id="41".into();
    let resting=trader.reconcile_account_history().await.unwrap();
    let ids=trader.open_order_pages(Some(&resting)).await.unwrap();
    assert_eq!(ids,["live-1"]);
    let chain=trader.chain_read().await.unwrap();
    let cash=chain.balances().await.unwrap().0;
    let check=async |ids:&[String],amount|Box::pin(chain.check_incident_live(&resting,ids,&[],amount,BTreeMap::new())).await;
    assert!(check(&ids,cash).await.unwrap().payments.is_empty());
    assert_eq!(check(&[],cash).await.err().unwrap().downcast::<VenueError>().unwrap().reason,"R28_IN_FLIGHT");
    assert_eq!(check(&ids,U256::from(1)).await.err().unwrap().downcast::<VenueError>().unwrap().reason,"R28_OPEN_OCCUPANCY");
    for (path,value) in [("/order/makerAmount",json!("1")),("/amountFilled",json!("1")),("/status",json!("PENDING_CANCEL")),
        ("/order/signer",json!(format!("0x{:040x}",888))),("/order/hash",json!(format!("0x{:064x}",999)))] {
        let mut bad=open.clone();
        *bad.pointer_mut(path).unwrap()=value;
        *trace.live_open.lock()=vec![bad];
        let err=trader.open_order_pages(Some(&resting)).await.unwrap_err();
        assert_eq!(err.downcast::<VenueError>().unwrap().reason,"R28_OPEN_ORDER");
    }
    trace.live_open.lock().clear();
    bound.handle.lock().phase=AttemptPhase::Closed;
    let (event, rows) = r28_live_events(trader, now, quantity, &hash);
    let mut create = rows[2].clone();
    let other = event["makers"][0].clone();
    let generations=trader.generations.read().clone();
    trace.match_pages.lock().as_mut().unwrap()[0]["data"]=json!([event]);
    trace.match_pages.lock().as_mut().unwrap()[0]["data"][0]["makers"][0]["hash"]=json!(hash);
    let error=trader.reconcile_account_history().await.err().unwrap();
    assert_eq!(error.downcast_ref::<VenueError>().unwrap().reason,"STARTUP_HISTORY_CONFLICT");
    trace.match_pages.lock().as_mut().unwrap()[0]["data"][0]["makers"][0]["hash"]=other["hash"].clone();
    let history=trader.reconcile_account_history().await.unwrap();
    assert_eq!(history.live[&hash].len(),1);
    let read=async |events:Vec<Value>| {
        *trace.activity.lock()=events;
        trace.calls.lock().clear();
        let mut payments=BTreeMap::new();
        let result=trader.incident_activity(&history,&mut payments).await;
        assert_eq!(trace.calls.lock().iter().filter(|p|p.starts_with("/account/activity?")).count(),2);
        assert!(payments.is_empty() && !trader.has_staged_history() && trader.history_proven.read().is_empty());
        assert!(trader.generations.read().eq(&generations) && cold_required(trader).unwrap());
        result.map(|_|()).map_err(|e|e.downcast::<VenueError>().unwrap().reason.to_string())
    };
    read(rows.clone()).await.unwrap();
    for (index,path,value,reason) in [
        (1,"/order/price",json!(price),"R28_ACTIVITY_LIMIT"),
        (0,"/order/price",json!("500000000000000001"),"R28_ACTIVITY_LIMIT"),
        (2,"/order/amount",json!("1"),"R28_ACTIVITY_UNATTRIBUTED"),
        (1,"/order/quoteType",json!("Ask"),"R28_ACTIVITY_UNATTRIBUTED"),
        (1,"/transactionHash",json!(B256::repeat_byte(0x55)),"R28_ACTIVITY_UNATTRIBUTED"),
        (1,"/order/fee/amount",json!("0"),"R28_ACTIVITY_CONFLICT"),
        (1,"/order/fee/type",json!("COLLATERAL"),"R28_ACTIVITY_CONFLICT"),
        (1,"/amountFilled",json!("1"),"R28_ACTIVITY_UNATTRIBUTED"),
        (1,"/priceExecuted",json!(limit),"R28_ACTIVITY_UNATTRIBUTED"),
    ] {
        let mut bad=rows.clone();
        *bad[index].pointer_mut(path).unwrap()=value;
        assert_eq!(read(bad).await.unwrap_err(),reason,"{path}");
    }
    create["order"]["fee"]=rows[1]["order"]["fee"].clone();
    assert_eq!(read(vec![create]).await.unwrap_err(),"R28_ACTIVITY_CONFLICT");
    for event in &rows {
        assert_eq!(read(vec![event.clone(),event.clone()]).await.unwrap_err(),"R28_ACTIVITY_CONFLICT");
    }
    bound.handle.lock().phase=AttemptPhase::Submitted;
    assert_eq!(read(rows.clone()).await.unwrap_err(),"R28_ACTIVITY_STATE");
    bound.handle.lock().phase=AttemptPhase::Closed;
    Box::pin(r28_live_cash(trader,trace,&history,&bound,&rows)).await;
    let peer=format!("{:#x}",B256::repeat_byte(0x58));
    trader.bound_orders.write().insert(peer.clone(),bound_for(&peer,2));
    let both=trader.reconcile_account_history().await.unwrap();
    *trace.activity.lock()=rows;
    let err=trader.incident_activity(&both,&mut BTreeMap::new()).await.unwrap_err();
    assert_eq!(err.downcast_ref::<VenueError>().unwrap().reason,"R28_ACTIVITY_AMBIGUOUS");
    assert!(!trader.has_staged_history() && trader.generations.read().eq(&generations));
}

fn r28_live_events(trader: &PredictFunTrader, now: chrono::DateTime<Utc>, quantity: U256,
    hash: &str) -> (Value, Vec<Value>) {
    let market = r28_market(41);
    let price = "490000000000000000";
    let tx = B256::repeat_byte(0x56);
    let order=json!({"quoteType":"Bid","amount":quantity.to_string(),"price":"500000000000000000"});
    let create=json!({"name":"CREATE","market":market,"createdAt":now,
        "outcome":{"onChainId":"41"},"order":order});
    let mut cancel=create.clone();
    cancel["name"]=json!("CANCEL");
    let mut matched=create.clone();
    matched["name"]=json!("MATCH_SUCCESS");
    matched["transactionHash"]=json!(tx);
    matched["priceExecuted"]=json!(price);
    matched["amountFilled"]=json!("1000000000000000000");
    matched["order"]["fee"]=json!({"type":"SHARES","amount":"1"});
    let own=json!({"hash":hash,"signer":trader.identity().trading_address,"quoteType":"Bid",
        "amount":matched["amountFilled"],"price":price,"outcome":create["outcome"],"fee":matched["order"]["fee"]});
    let other=json!({"hash":format!("0x{:064x}",1001),"signer":format!("0x{:040x}",999),"quoteType":"Ask",
        "amount":matched["amountFilled"],"price":price,"outcome":create["outcome"],"fee":{"type":"COLLATERAL","amount":"0"}});
    let event=json!({"market":market,"taker":own,"makers":[other],"transactionHash":tx,"executedAt":now});
    (event, vec![cancel,matched,create])
}

fn r28_live_receipts(trader: &PredictFunTrader, bound: &crate::service::predict_fun::fills::BoundOrder,
    rows: &[Value]) -> (Value, Value, Value) {
    use alloy_sol_types::SolEvent;
    let owner=trader.trading_address();
    let exchange=trader.client.deployment.exchange(false,false);
    let (usdt,ctf,_)=assets(56,false,false);
    let token=U256::from(41);
    let shares=U256::from(1_000_000_000_000_000_000u64);
    let cost=U256::from(490_000_000_000_000_000u64);
    let inventory=shares-U256::from(1);
    let route=Address::repeat_byte(0x31);
    let payment=B256::repeat_byte(0x59);
    let receipt=|tx:B256,index:u64,logs:Vec<(Address,alloy_primitives::LogData)>| {
        let mut raw=json!({"blockNumber":format!("{:#x}",0x124+index),"blockHash":B256::repeat_byte(0x62+index as u8),
            "transactionIndex":"0x0","transactionHash":tx});
        let logs=logs.into_iter().enumerate().map(|(i,(address,log))| {
            let mut row=raw.clone();
            row["logIndex"]=json!(format!("{i:#x}"));
            row["removed"]=json!(false); row["address"]=json!(address);
            row["topics"]=json!(log.topics()); row["data"]=json!(log.data);
            row
        }).collect::<Vec<_>>();
        raw["logs"]=json!(logs); raw["status"]=json!("0x1"); raw
    };
    let fill=receipt(B256::repeat_byte(0x56),0,vec![
        (usdt,Transfer { from:owner,to:exchange,value:cost }.encode_log_data()),
        (ctf,TransferSingle { operator:exchange,from:exchange,to:owner,id:token,value:inventory }.encode_log_data()),
        (exchange,OrderFilled { orderHash:B256::repeat_byte(0x57),maker:owner,taker:exchange,
            makerAssetId:U256::ZERO,takerAssetId:token,makerAmountFilled:cost,takerAmountFilled:shares,
            fee:U256::from(1) }.encode_log_data()),
    ]);
    let payout=receipt(payment,1,vec![
        (ctf,TransferSingle { operator:route,from:owner,to:route,id:token,value:inventory }.encode_log_data()),
        (ctf,TransferSingle { operator:route,from:route,to:Address::ZERO,id:token,value:inventory }.encode_log_data()),
        (usdt,Transfer { from:ctf,to:route,value:inventory }.encode_log_data()),
        (ctf,PayoutRedemption { redeemer:route,collateralToken:usdt,parentCollectionId:B256::ZERO,
            conditionId:bound.market.condition_id.unwrap(),indexSets:vec![U256::from(1)],payout:inventory }.encode_log_data()),
        (usdt,Transfer { from:route,to:owner,value:inventory }.encode_log_data()),
    ]);
    let mut redeem=rows[0].clone();
    redeem.as_object_mut().unwrap().remove("order");
    redeem["name"]=json!("REDEEM"); redeem["transactionHash"]=json!(payment);
    (fill, payout, redeem)
}

async fn r28_live_cash(trader:&PredictFunTrader,trace:&R27RuntimeTransport,history:&startup_history::HistoryRead,
    bound:&crate::service::predict_fun::fills::BoundOrder,rows:&[Value]) {
    let (fill, payout, redeem) = r28_live_receipts(trader, bound, rows);
    let owner = trader.trading_address();
    let (usdt, _, _) = assets(56, false, false);
    let route = Address::repeat_byte(0x31);
    let payment = B256::repeat_byte(0x59);
    let inventory = U256::from(999_999_999_999_999_999u64);
    let opening_chain = trader.chain_read().await.unwrap();
    let opening = opening_chain.call(usdt,TokenRead::balanceOfCall {owner}).await.unwrap()._0;
    let left = opening_chain.cash_anchor(opening).unwrap();
    *trace.live_receipts.lock()=vec![fill.clone()];
    let chain=trader.chain_read().await.unwrap();
    let cash=chain.call(usdt,TokenRead::balanceOfCall {owner}).await.unwrap()._0;
    let closed=[RuntimeClaimInventory { identity:bound.handle.lock().identity.clone(),inventory_atoms:inventory,
        execution_generation:1,validated_read_generation:1 }];
    let live=async |cash,closed:&[RuntimeClaimInventory]| {
        let chain=trader.chain_read().await?;
        let mut payments=BTreeMap::new();
        trader.incident_activity(history,&mut payments).await?;
        INCIDENT_RECEIPTS.scope(RefCell::new(Vec::new()), async {
            let ledger = Box::pin(chain.check_incident_live(history,&[],closed,cash,payments)).await?;
            Box::pin(chain.check_live_segment(&left,cash)).await.unwrap();
            Ok::<_,anyhow::Error>(ledger)
        }).await
    };
    *trace.activity.lock()=rows.to_vec();
    let reason=|err:anyhow::Error|err.downcast::<VenueError>().unwrap().reason;
    assert!(live(cash,&closed).await.unwrap().payments.is_empty());
    assert_eq!(reason(live(cash+U256::from(1),&closed).await.err().unwrap()),"R28_LIVE_CASH");
    trace.live_receipts.lock()[0]["logs"][0]["topics"][2]=json!(route.into_word());
    assert_eq!(reason(live(cash,&closed).await.err().unwrap()),"R28_FILL_ROUTE");
    trace.live_receipts.lock()[0]=fill.clone();
    trace.live_receipts.lock()[0]["status"]=json!("0x0");
    assert_eq!(reason(live(cash,&closed).await.err().unwrap()),"R28_UNSETTLED_FILL");
    *trace.live_receipts.lock()=vec![fill,payout];
    assert_eq!(reason(live(cash,&[]).await.err().unwrap()),"R28_LIVE_INVENTORY");
    trace.activity.lock().insert(0,redeem.clone());
    let paid=trader.chain_read().await.unwrap().call(usdt,TokenRead::balanceOfCall {owner}).await.unwrap()._0;
    assert_eq!(paid,cash+inventory);
    let ledger=live(paid,&closed).await.unwrap();
    assert_eq!(ledger.payments["41"].tx,payment);
    assert_eq!(ledger.payments["41"].atoms,inventory);
    assert_eq!(live(paid,&[]).await.unwrap().payments["41"].tx,payment);
    assert_eq!(reason(live(paid+U256::from(1),&closed).await.err().unwrap()),"R28_LIVE_CASH");
    trace.activity.lock().insert(0,redeem);
    assert_eq!(reason(live(paid,&closed).await.err().unwrap()),"R28_REDEEM_OWNER");
    trace.activity.lock().remove(0);
    assert!(live(paid,&[]).await.unwrap().payments.contains_key("41"));
}

fn r28_match_pages(trader: &PredictFunTrader, hashes: &[String]) -> [Value; 2] {
    let own=json!({"signer":trader.identity().trading_address,"hash":hashes[0],"quoteType":"Bid",
        "amount":"101","price":"500000000000000000","outcome":{"onChainId":"1"},"fee":{"type":"SHARES","amount":"0"}});
    let mut other=own.clone();
    other["hash"]=json!(format!("0x{:064x}",999));
    other["signer"]=json!(format!("0x{:040x}",999));
    other["quoteType"]=json!("Ask");
    other["fee"]["type"]=json!("COLLATERAL");
    let event=json!({"market":r28_market(1),
        "taker":other,"makers":[own],"transactionHash":format!("0x{:064x}",444),"executedAt":"2026-12-08T15:00:00Z"});
    [json!({"data":[],"cursor":"second"}),json!({"data":[event],"cursor":null})]
}

impl PredictFunTrader {
    async fn r28_seed_source(stamp: i64, transfer: bool, drift: i8)
        -> (Self, Vec<String>, std::sync::Arc<R27RuntimeTransport>) {
        let (source, hashes, _, _) = Self::r27_archived_fixture("").await;
        let reports = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(5).unwrap().join("data/reports");
        let public: Value = serde_json::from_slice(&std::fs::read(reports.join(
            "2026-12-08-btc5m-controlled-paper/evidence/btc5m-live-20261208-232827/public-config.json")).unwrap()).unwrap();
        let original: U256 = public["manual_restart_1d6a"]["cash_atoms"].as_str().unwrap().parse().unwrap();
        let (fresh, trace) = runtime_transport_at(source, stamp);
        let cash = match drift { -1 => original-U256::from(1), 0 => original, 1 => original+U256::from(1), _ => unreachable!() };
        *trace.incident_cash.lock() = Some((fresh.trading_address(), cash));
        *trace.incident_fault.lock() = if transfer { "transfer" } else { "" };
        *trace.match_pages.lock() = Some(r28_match_pages(&fresh, &hashes));
        (fresh, hashes, trace)
    }

    /// Supply venue observations only; the shared handle starts unfilled.
    pub(crate) async fn r28_order_source(stamp: i64) -> (Self,
        impl FnOnce(&Self, crate::service::venue::AttemptHandle) -> Box<dyn FnOnce(bool)>,
        impl Fn() -> (usize, usize)) {
        let (trader, _, trace) = Self::r28_seed_source(stamp, false, 0).await;
        let counter = trace.clone();
        let counts = move || {
            let calls = counter.calls.lock();
            (calls.iter().filter(|path| path.starts_with("/orders/0x")).count(),
             calls.iter().filter(|path| path.as_str() == "/orders").count())
        };
        let observe = move |source: &Self, handle: crate::service::venue::AttemptHandle| -> Box<dyn FnOnce(bool)> {
            let record = handle.lock().clone();
            assert_eq!(record.phase, AttemptPhase::Submitted);
            assert_eq!(record.submission, crate::service::venue::Submission::Accepted);
            let hash = record.identity.signed_hash.unwrap();
            let now = Utc::now();
            // Submitted orders already have the original discovered market in the client.
            let mut market = r28_market(41);
            market["tradingStatus"] = json!("OPEN");
            market["status"] = json!("PENDING");
            for row in market["outcomes"].as_array_mut().unwrap() {
                row.as_object_mut().unwrap().remove("status");
            }
            let market = serde_json::from_value(market).unwrap();
            source.client.remember_market(&market);
            let bound = crate::service::predict_fun::fills::BoundOrder {
                handle, market,
                requested: record.request_gross_atoms, maker_amount: record.r0,
                taker_amount: record.request_gross_atoms, expiration: now.timestamp() + 60,
            };
            let owner = source.identity().trading_address;
            let (event, rows) = r28_live_events(source, now, bound.requested, &hash);
            let (fill, payout, redeem) = r28_live_receipts(source, &bound, &rows);
            assert!(source.bound_orders.write().insert(hash.clone(), bound.clone()).is_none());
            *trace.live_time.lock() = now.timestamp();
            *trace.detail.lock() = Some(json!({"id":"live-1","marketId":2041,"status":"CANCELLED",
                "amountFilled":"1000000000000000000","amount":bound.requested.to_string(),
                "order":{"hash":hash,"maker":owner,"signer":owner,"tokenId":"41","side":Side::Buy.as_u8(),
                "expiration":bound.expiration,"makerAmount":bound.maker_amount.to_string(),
                "takerAmount":bound.taker_amount.to_string()}}));
            trace.match_pages.lock().as_mut().unwrap()[0]["data"] = json!([event]);
            *trace.activity.lock() = rows;
            trace.live_receipts.lock().push(fill);
            Box::new(move |wrong| {
                trace.live_receipts.lock().push(payout);
                trace.activity.lock().insert(0, redeem);
                if wrong { *trace.incident_fault.lock() = "wrong_payment"; }
            })
        };
        (trader, observe, counts)
    }

    pub(crate) async fn r28_seed_fixture(stamp: i64, transfer: bool, drift: i8)
        -> (Self, Vec<String>, impl Fn(&'static str) -> (usize, usize, usize, usize)) {
        let (fresh, hashes, trace) = Self::r28_seed_source(stamp, transfer, drift).await;
        let late_hash = hashes[50].clone();
        let probe = move |fault: &'static str| {
            if !fault.is_empty() { *trace.incident_fault.lock() = fault; }
            if fault.starts_with("leg_") {
                let mut pages = trace.match_pages.lock();
                let rows = pages.as_mut().unwrap()[1]["data"].as_array_mut().unwrap();
                let mut extra = rows[0].clone();
                extra["transactionHash"] = json!(B256::repeat_byte(0x72));
                match fault {
                    "leg_removed" => rows.clear(),
                    "leg_changed" => rows[0]["taker"]["fee"]["amount"] = json!("1"),
                    "leg_unknown" => rows[0]["makers"][0]["fee"] = Value::Null,
                    "leg_added" => rows.push(extra),
                    "leg_late" => {
                        extra["makers"][0]["hash"] = json!(late_hash);
                        rows.push(extra);
                    }
                    _ => unreachable!(),
                }
            }
            let calls = trace.calls.lock();
            (calls.iter().filter(|p| p.starts_with("/orders/matches?")).count(),
             calls.iter().filter(|p| p.starts_with("/orders/") && !p.starts_with("/orders/matches?")).count(),
             calls.iter().filter(|p| p.as_str() == "/orders").count(), trace.inventory_reads.lock().len())
        };
        (fresh, hashes, probe)
    }
}

#[tokio::test]
#[ignore = "one Python launcher cold slot in a fresh canonical overlay"]
async fn r28_entry_native_probe() {
    use crate::config::startup_observation::RestartReadSettings;
    use crate::service::predict_fun::account::manual_restart_1d6a::{ReadOnlyRestartReader, RestartObservation};
    use std::{io::Write, path::Path};

    assert_eq!(std::env::var("RR26_CANONICAL_OVERLAY").as_deref(), Ok("1"));
    let fault = match std::env::var("N25_RUNTIME_CASE").unwrap().as_str() {
        "r28-empty" => "",
        "r28-transfer" => "transfer",
        "r28-open" => "open_a",
        _ => panic!("unexpected transport"),
    };
    let (trader, hashes, _, _) = PredictFunTrader::r27_archived_fixture("").await;
    println!("R25_RESPONSE={}", json!({"orders": hashes}));
    std::io::stdout().flush().unwrap();
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    let msg = crate::config::run_parameters::strict_value(&line).unwrap();
    let verify = msg["operation"] == "verify";
    assert!(verify || msg["operation"] == "observe");
    let config = Path::new(msg["config"].as_str().unwrap());
    let output = Path::new(msg["output"].as_str().unwrap());
    assert!(!output.try_exists().unwrap());
    let raw = std::fs::read_to_string(config).unwrap();
    let declared: Vec<String> = serde_json::from_value(msg["orders"].clone()).unwrap();
    let result: anyhow::Result<()> = Box::pin(async {
        let reports = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(5).unwrap().join("data/reports");
        let public: Value = serde_json::from_slice(&std::fs::read(reports.join(
            "2026-12-08-btc5m-controlled-paper/evidence/btc5m-live-20261208-232827/public-config.json"))?)?;
        let original: U256 = public["manual_restart_1d6a"]["cash_atoms"].as_str().unwrap().parse().unwrap();
        if verify {
            let params = crate::config::RunParameters::from_raw(&raw)?;
            let data = crate::config::run_parameters::strict_value(&raw)?;
            let outer = &data["manual_restart_1d6a"];
            let approval = crate::service::predict_fun::account::manual_restart_1d6a::for_live(
                &raw, &declared, outer["run_id"].as_str().unwrap(), outer["risk_window_id"].as_str().unwrap(),
                outer["authorization_ref"].as_str().unwrap())?.unwrap();
            let first: Value = serde_json::from_slice(&std::fs::read(config.with_file_name("reconciliation-pass-1.json"))?)?;
            let stamp = first["restart_preparation"]["observation_evidence"]["block"]["timestamp"].as_i64().unwrap();
            let (fresh, trace) = runtime_transport_at(trader, stamp);
            *trace.incident_fault.lock() = fault;
            *trace.incident_cash.lock() = Some((fresh.trading_address(), original));
            *trace.match_pages.lock() = Some(r28_match_pages(&fresh, &hashes));
            {
                let mut context = fresh.run_context.write();
                let context = context.as_mut().unwrap();
                context.restart_observation = None;
                context.restart_approval = Some(approval.clone());
                context.budget_atoms = Some(params.budget);
            }
            let started = Utc::now();
            let read = Box::pin(approval.read_for_reconcile(&fresh)).await?;
            super::super::native_reader::checked_projection(&fresh.identity(), read.snapshot(), &declared,
                read.preparation(), trace.head_time, started, Utc::now(), output)
                .map_err(|reason| anyhow::anyhow!("{reason}"))?;
            return Ok(());
        }
        let obs = RestartObservation::from_frame(&raw, msg["frame"].as_str().unwrap().as_bytes(),
            &declared, config, output, Utc::now())?;
        let settings = RestartReadSettings::from_raw(&raw)?;
        let (trader, trace) = r27_runtime_transport(trader);
        *trace.incident_fault.lock() = fault;
        *trace.incident_cash.lock() = Some((trader.trading_address(), original));
        *trace.match_pages.lock() = Some(r28_match_pages(&trader, &hashes));
        let mut context = trader.run_context.write().take().unwrap();
        context.confirmation = None;
        context.restart_approval = None;
        context.restart_observation = Some(obs.clone());
        context.budget_atoms = Some(settings.intent().budget);
        let reader = ReadOnlyRestartReader::from_fixture(settings, obs, trader, context)?;
        let started = Utc::now();
        let read = Box::pin(reader.observe()).await?;
        super::super::native_reader::checked_projection(&reader.identity(), read.snapshot(), &declared,
            read.preparation(), trace.head_time, started, Utc::now(), output)
            .map_err(|reason| anyhow::anyhow!("{reason}"))?;
        Ok(())
    }).await;
    let response = match result {
        Ok(()) => {
            assert!(output.is_file());
            json!({"complete":true})
        }
        Err(err) => {
            assert!(!output.try_exists().unwrap());
            let reason = err.downcast_ref::<VenueError>().map(|e| e.reason.to_string())
                .unwrap_or_else(|| err.to_string());
            assert!(reason.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'));
            json!({"refused":reason})
        }
    };
    println!("R25_RESPONSE={response}");
}

async fn r28_native_read_cases() {
    use crate::service::predict_fun::account::manual_restart_1d6a::{RestartObservation,sha256_hex,
        current_takeover::{recovery_canonical,tests::inputs}};
    use std::path::Path;
    assert_eq!(std::env::var("RR26_CANONICAL_OVERLAY").as_deref(),Ok("1"));
    let (mut s,b,mut i,batch,base)=r28_source_fixture();
    let root="rr27-fixture/evidence/r28-test";
    let reports=Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(5).unwrap().join("data/reports");
    let destination=reports.join(root);
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    std::fs::create_dir(&destination).unwrap();
    std::fs::copy(base.join(i["sources"][7]["path"].as_str().unwrap()),destination.join("old-activation.json")).unwrap();
    std::fs::remove_dir_all(base).unwrap();
    i["sources"][7]["path"]=json!(format!("{root}/old-activation.json"));
    i["source_root"]=json!(root);
    s["read_approval"]["source_root"]=json!(root);
    let request=r28_freeze_fixture(s,&b,i,&batch,&reports);
    let direct = reopen_recovery_sources(&request, &reports).unwrap();
    let old_public: Value = serde_json::from_slice(&direct["public_config"]).unwrap();
    let original: U256 = old_public["manual_restart_1d6a"]["cash_atoms"].as_str().unwrap().parse().unwrap();
    let (trader,hashes,_,_)=PredictFunTrader::r27_archived_fixture("").await;
    let (trader,transport)=r27_runtime_transport(trader);
    let (_,_,raw,_)=inputs();
    let frame=json!({"kind":"btc5m-startup-observation/4","intent_sha256":sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":recovery_sha(request.safety()).unwrap(),"safety_facts":request.safety(),
        "binding":b,"recovery_input":request.recovery().unwrap().input});
    let observation=RestartObservation::from_frame(&raw,&recovery_canonical(&frame).unwrap(),&hashes,
        Path::new("synthetic/account-read-config.json"),Path::new("synthetic/reconciliation-pass-1.json"),Utc::now()).unwrap();
    {
        let mut context=trader.run_context.write();
        let context=context.as_mut().unwrap();
        context.restart_approval=None;
        context.restart_observation=Some(observation.clone());
    }
    trader.begin_history(request.run(),request.window()).unwrap();
    let pages=r28_match_pages(&trader,&hashes);
    let own = &pages[1]["data"][0]["makers"][0];
    let other = &pages[1]["data"][0]["taker"];
    let reader_for = async |fault: &'static str| {
        use crate::config::startup_observation::RestartReadSettings;
        use crate::service::predict_fun::account::manual_restart_1d6a::ReadOnlyRestartReader;
        let (fresh,_,_,_) = PredictFunTrader::r27_archived_fixture("").await;
        let (fresh, trace) = r27_runtime_transport(fresh);
        *trace.incident_fault.lock() = fault;
        *trace.incident_cash.lock() = Some((fresh.trading_address(), original));
        *trace.match_pages.lock() = Some(pages.clone());
        let settings = RestartReadSettings::from_raw(&raw).unwrap();
        let mut context = fresh.run_context.write().take().unwrap();
        context.confirmation = None;
        context.restart_approval = None;
        context.restart_observation = Some(observation.clone());
        context.budget_atoms = Some(settings.intent().budget);
        (ReadOnlyRestartReader::from_fixture(settings, observation.clone(), fresh, context).unwrap(), trace)
    };
    for fault in ["open_a","pending_cancel","wrong_account","gas","allowance","short","empty","last","anchor_drift"] {
        let (reader,trace) = Box::pin(reader_for(fault)).await;
        let err = Box::pin(reader.observe()).await.err().unwrap();
        let calls = trace.calls.lock().clone();
        assert_eq!(calls.iter().filter(|p|p.starts_with("/orders/matches?")).count(),2);
        assert!(!calls.iter().any(|p|p.starts_with("/orders/")&&!p.starts_with("/orders/matches?")));
        match fault {
            "wrong_account" => assert_eq!(calls.last().unwrap(),"/account"),
            "open_a"|"pending_cancel" => {
                assert_eq!(err.downcast_ref::<VenueError>().unwrap().reason,"R28_OPEN_ORDER");
                assert_eq!(calls.last().unwrap(),"/orders?status=OPEN&first=100");
            }
            "gas" => assert!(!calls.iter().any(|s|s.starts_with("/orders?"))),
            "allowance"|"short" => assert!(!calls.iter().any(|s|s.starts_with("/account/activity"))),
            "empty" => assert_eq!(err.downcast_ref::<VenueError>().unwrap().reason,"R28_RETIRED_POSITION_EXCLUSION_UNKNOWN"),
            "anchor_drift" => {
                assert_eq!(trace.inventory_reads.lock().len(),40);
                assert_eq!(calls.last().unwrap(),"eth_getBlockByNumber");
                assert_eq!(err.downcast_ref::<VenueError>().unwrap().reason,"R28_ANCHOR_DRIFT");
            }
            _ => assert_eq!(err.downcast_ref::<VenueError>().unwrap().reason,"R28_PENDING_CLAIM"),
        }
        assert!(Box::pin(reader.observe()).await.is_err());
        assert_eq!(*trace.calls.lock(),calls);
    }
    for fault in ["denied","missing","timeout","decode","oversize"] {
        let (reader,trace) = Box::pin(reader_for(fault)).await;
        let err = Box::pin(reader.observe()).await.err().unwrap();
        let before = trace.calls.lock().clone();
        assert!(before.last().unwrap().ends_with("&after=next"));
        assert_eq!(before.iter().filter(|path|path.starts_with("/account/activity?")).count(),2);
        match fault {
            "denied" => assert!(format!("{err:#}").contains("JURISDICTION")),
            "missing" => assert!(format!("{err:#}").contains("404")),
            "timeout" => assert!(err.downcast_ref::<std::io::Error>().is_some_and(|e|e.kind()==std::io::ErrorKind::TimedOut)
                || err.downcast_ref::<VenueError>().is_some_and(|e|e.step=="ACTIVITY")),
            "oversize" => assert!(format!("{err:#}").contains("R28_PAGE_SIZE")),
            _ => assert!(err.is::<serde_json::Error>() || err.downcast_ref::<VenueError>().is_some_and(|e|e.step=="ACTIVITY")),
        }
        assert!(trace.inventory_reads.lock().is_empty());
        assert!(Box::pin(reader.observe()).await.is_err());
        assert_eq!(*trace.calls.lock(),before);
    }
    // Cancel only after the original cold producer has actually published its receipt.
    let (reader,trace) = Box::pin(reader_for("")).await;
    let (_release,receiver) = tokio::sync::oneshot::channel();
    let (reached,mut ready) = tokio::sync::oneshot::channel();
    let hook = StageHook { release:Some(receiver),action:Box::new(move |owner| {
        assert!(RECEIPT.with(|slot|slot.borrow().as_ref().is_some_and(|r|
            r["recovery"]["schema_version"]=="btc5m-unknown-recovery-result/2")));
        assert!(owner.history_proven.read().is_empty() && owner.bound_orders.read().is_empty());
        reached.send(()).unwrap();
    }) };
    {
        let mut pending = Box::pin(STAGE_HOOK.scope(RefCell::new(Some(hook)),reader.observe()));
        tokio::select! {
            result = &mut ready => result.unwrap(),
            _ = &mut pending => panic!("cold read bypassed the receipt boundary"),
            _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => panic!("cold stage not reached"),
        }
    }
    assert!(RECEIPT.try_with(|_|()).is_err() && PAGES.try_with(|_|()).is_err());
    let calls = trace.calls.lock().clone();
    assert!(Box::pin(reader.observe()).await.is_err());
    assert_eq!(*trace.calls.lock(),calls);
    let (reader,trace) = Box::pin(reader_for("")).await;
    let hook = StageHook { release:None, action:Box::new(|owner| {
        assert!(RECEIPT.with(|slot|slot.borrow().is_some()));
        owner.generations.write().insert(format!("0x{:064x}",999),1);
    }) };
    let result=Box::pin(STAGE_HOOK.scope(RefCell::new(Some(hook)),reader.observe())).await;
    assert_eq!(result.err().unwrap().downcast_ref::<VenueError>().unwrap().reason,"R28_COLD_SCOPE");
    assert_eq!(trace.inventory_reads.lock().len(),40);
    assert!(RECEIPT.try_with(|_|()).is_err() && PAGES.try_with(|_|()).is_err());
    for fault in ["a_protocol", "protocol", "membership", "tags", "sample"] {
        let (reader, trace) = Box::pin(reader_for(fault)).await;
        let error = Box::pin(reader.observe()).await.err().unwrap();
        assert_eq!(error.downcast_ref::<VenueError>().unwrap().reason, "R28_CATEGORY_PROTOCOL");
        let before = trace.calls.lock().clone();
        assert_eq!(before.len(), if fault == "a_protocol" { 2 } else { 82 });
        assert!(before.iter().all(|p| p.starts_with("/markets/") || p.starts_with("/categories/")));
        assert!(Box::pin(reader.observe()).await.is_err());
        assert_eq!(*trace.calls.lock(), before);
    }
    for fault in ["activity", "activity_loop", "activity_missing", "activity_failed", "receipt", "delta", "failed", "reorg", "asof", "freeze"] {
        let (reader, trace) = Box::pin(reader_for(fault)).await;
        let error = Box::pin(reader.observe()).await.err().unwrap();
        let calls = trace.calls.lock();
        if fault == "asof" {
            assert_eq!(error.downcast_ref::<VenueError>().unwrap().reason, "R28_SLOT_MATCHES_FEES_ASOF_COVERAGE_UNKNOWN");
            assert_eq!(calls.len(),84);
        } else if fault == "freeze" {
            assert_eq!(calls.last().unwrap(),"/account");
        } else { assert!(calls.iter().any(|p|p.starts_with("/account/activity?"))); }
    }
    for (fault,reason) in [("two_residual","R28_CHANGE_RESIDUAL"),("two_unattributed","R28_CHANGE_ATTRIBUTION")] {
        let (reader,trace)=Box::pin(reader_for(fault)).await;
        let err=Box::pin(reader.observe()).await.err().unwrap();
        assert_eq!(err.downcast_ref::<VenueError>().unwrap().reason,reason);
        assert_eq!(trace.calls.lock().iter().filter(|p|*p=="eth_getTransactionReceipt").count(),4);
        assert!(Box::pin(reader.observe()).await.is_err());
    }
    for (fault,reason) in [("split_offset","R28_CHANGE_INTERMEDIATE"),("route_conflict","RECEIPT_READ_DISAGREEMENT")] {
        let (reader,trace)=Box::pin(reader_for(fault)).await;
        let error=Box::pin(reader.observe()).await.err().unwrap();
        assert_eq!(error.downcast_ref::<VenueError>().unwrap().reason,reason);
        let calls=trace.calls.lock().clone();
        assert!(Box::pin(reader.observe()).await.is_err());
        assert_eq!(*trace.calls.lock(),calls);
    }
    for fault in ["", "transfer", "two_transfers", "split_blocks", "expiry", "expiry_wrong_token", "expiry_duplicate", "expiry_pending", "expiry_protocol", "expiry_amount", "expiry_redeem"] {
        let (reader, trace) = Box::pin(reader_for(fault)).await;
        if fault.starts_with("expiry") {
            let order = &batch["A"];
            let id = order["market_id"].as_str().unwrap();
            let mut clue = json!({"name":"EXPIRED","market":{"id":id.parse::<u64>().unwrap(),
                "categorySlug":format!("incident-{id}")},"createdAt":order["expires_at"],
                "outcome":{"onChainId":order["token"]}});
            if fault == "expiry_wrong_token" { clue["outcome"]["onChainId"]=json!("0"); }
            if fault == "expiry_pending" { clue["name"]=json!("CREATE"); }
            if fault == "expiry_redeem" {
                clue["name"]=json!("REDEEM"); clue["transactionHash"]=json!(B256::repeat_byte(0x44));
            }
            if fault == "expiry_protocol" { clue["market"]["protocol"]=json!("PREDICT"); }
            if fault == "expiry_amount" { clue["amountFilled"]=json!("1"); }
            trace.activity.lock().push(clue.clone());
            if fault == "expiry_duplicate" { trace.activity.lock().push(clue); }
        }
        let started = Utc::now();
        let result = Box::pin(reader.observe()).await;
        let finished = Utc::now();
        if fault.starts_with("expiry_") {
            assert_eq!(result.err().unwrap().downcast_ref::<VenueError>().unwrap().step,"ACTIVITY");
            assert!(trace.inventory_reads.lock().is_empty());
            continue;
        }
        if result.is_err() {
            let calls = trace.calls.lock();
            assert!(calls.iter().any(|p|p.starts_with("/account/activity?")));
            assert!(calls.iter().any(|p|p.starts_with("/positions?")));
            assert_eq!(trace.inventory_reads.lock().len(),40);
            assert_ne!(fault,"transfer");
        }
        let read = result.unwrap();
        let prep = read.preparation();
        assert_eq!(prep["schema_version"],"btc5m-unknown-recovery-preparation/2");
        assert_eq!(prep["approval_cash_checked"],false);
        let delta = match fault { "transfer"=>7,"two_transfers"|"split_blocks"=>4,_=>0 };
        assert!(read.snapshot().collateral_atoms == Some(original + U256::from(delta)));
        let business = &prep["business_facts"];
        assert_eq!(business["changes"].as_array().unwrap().len(),usize::from(delta!=0)+usize::from(delta==4));
        if delta==4 {
            let rows=&business["changes"];
            assert_eq!((rows[0]["direction"].as_str(),rows[0]["amount"].as_str()),(Some("IN"),Some("7")));
            assert_eq!((rows[1]["direction"].as_str(),rows[1]["amount"].as_str()),(Some("OUT"),Some("3")));
        }
        assert_eq!(business["incident"]["status"],"UNKNOWN");
        assert_eq!(business["coverage"]["measured"]["activity"].as_array().unwrap().len(),usize::from(fault=="expiry"));
        assert_eq!(business["coverage"]["measured"]["fees"][0],json!([0,0,"SHARES","0"]));
        assert!(business["coverage"]["unknown"]["frozen"].as_str().unwrap().contains("AccountData"));
        assert_eq!(business["coverage"]["measured"]["allowance"]["required_atoms"],request.safety()["read_approval"]["budget_atoms"]);
        assert_eq!(prep["recovery_result_sha256"],recovery_sha(&prep["recovery_result"]).unwrap());
        assert_eq!(prep["current_takeover_facts_sha256"],recovery_sha(&prep["current_takeover_facts"]).unwrap());
        assert_eq!(prep["current_takeover_facts"]["account_facts"]["collateral_atoms"],(original+U256::from(delta)).to_string());
        let evidence = &prep["observation_evidence"];
        let proof = request.check_recovery_sources(&direct).unwrap().unwrap();
        request.check_incident_evidence(evidence,business,&proof).unwrap();
        let measured=read.snapshot().collateral_atoms.unwrap();
        if matches!(fault,""|"transfer") {
            let output = std::env::temp_dir().join(format!("r28-first-{fault}.json"));
            let publish = |stamp| super::super::native_reader::checked_projection(
                &reader.identity(),read.snapshot(),&hashes,prep,stamp,started,finished,&output);
            assert_eq!(publish(trace.head_time+1).unwrap_err(),"R28_ANCHOR_DRIFT");
            assert!(!output.exists());
            publish(trace.head_time).unwrap();
            let bytes = std::fs::read(&output).unwrap();
            let first:Value = serde_json::from_slice(&bytes).unwrap();
            assert!(first["restart_preparation"] == *prep);
            assert!(first["account"]["collateral_atoms"] == measured.to_string());
            assert!(first["reconciliation"]["declared_orders"] == batch["D"]);
            assert_eq!(first["reconciliation"]["complete"],true);
            assert_eq!(first["account"]["settled_zero"].as_array().unwrap().len(),27);
            assert_eq!(first["account"]["claimed_win"].as_array().unwrap().len(),13);
            assert!(first["account"]["open_orders"]==json!([]));
            assert!(first["account"]["positions"]==json!([]));
            assert_eq!(publish(trace.head_time).unwrap_err(),"OUTPUT_EXISTS");
            assert!(std::fs::read(&output).unwrap()==bytes);
            Box::pin(r28_reopen_cases(&raw,&frame,&bytes,&direct,original,&pages,fault)).await;
            std::fs::remove_file(output).unwrap();
        }
        proof.check_cash_changes(&business["changes"],measured).unwrap();
        assert!(proof.check_cash_changes(&business["changes"],measured+U256::from(1)).is_err());
        if fault=="two_transfers" {
            let mut changed=business["changes"].clone();
            changed[1]["amount"]=json!("4");
            assert!(proof.check_cash_changes(&changed,measured).is_err());
        }
        for path in ["/coverage/scope/positions","/coverage/scope/matches","/coverage/scope/activity",
            "/coverage/scope/balances","/coverage/unknown/frozen","/coverage/unknown/late"] {
            let mut changed=business.clone();
            *changed.pointer_mut(path).unwrap()=json!("other");
            assert!(request.check_recovery_facts(&changed).is_err());
        }
        for path in ["/phase","/input_sha256","/business_facts_sha256","/schema_version"] {
            let mut changed=evidence.clone();
            *changed.pointer_mut(path).unwrap()=json!("other");
            assert!(request.check_incident_evidence(&changed,business,&proof).is_err());
        }
        let mut missing=evidence.clone();
        missing["watermarks"]["rpc"]["calls"].as_array_mut().unwrap().pop();
        assert!(request.check_incident_evidence(&missing,business,&proof).is_err());
        for endpoint in ["/account","/orders","/positions"] {
            let mut missing=evidence.clone();
            let count=evidence["requests"].as_array().unwrap().iter().rposition(|r|r[0]==endpoint).unwrap()+1;
            let row=missing["watermarks"]["rpc"]["calls"].as_array_mut().unwrap().iter_mut()
                .find(|r|r[1]==count && r[0]=="C").unwrap();
            row[0]=json!("B");
            assert!(request.check_incident_evidence(&missing,business,&proof).is_err());
        }
        for (path,value) in [("/requests/0/4",json!(0)),("/watermarks/rpc/calls/0/4",json!(999999))] {
            let mut bad = evidence.clone();
            *bad.pointer_mut(path).unwrap()=value;
            assert!(request.check_incident_evidence(&bad,business,&proof).is_err());
        }
        for (path,value) in [("/coverage/measured/allowance/allowance_atoms",json!("0")),
            ("/coverage/scope/markets/0/2",json!("other")),("/coverage/scope/deployment/chain_id",json!(1))] {
            let mut bad = business.clone();
            *bad.pointer_mut(path).unwrap()=value;
            let mut rebound=evidence.clone();
            rebound["business_facts_sha256"]=json!(recovery_sha(&bad).unwrap());
            assert!(request.check_incident_evidence(&rebound,&bad,&proof).is_err());
        }
        if fault=="transfer" {
            for (key,value) in [("direction",json!("OUT")),("amount",json!("0")),("settlement",json!("FAILED")),
                ("fee_atoms",json!("1")),("block_number",json!(0)),("owner",Value::Null)] {
                let mut bad = business.clone();
                bad["changes"][0][key]=value;
                let mut rebound=evidence.clone();
                rebound["business_facts_sha256"]=json!(recovery_sha(&bad).unwrap());
                assert!(request.check_incident_evidence(&rebound,&bad,&proof).is_err(),"{key}");
            }
        }
        assert_eq!(evidence["requests"].as_array().unwrap().len(),evidence["sources"].as_array().unwrap().len());
        assert_eq!(evidence["requests"].as_array().unwrap().len(),trace.calls.lock().iter().filter(|p|p.starts_with('/')).count());
        let rpc = evidence["watermarks"]["rpc"]["calls"].as_array().unwrap();
        assert!(rpc.iter().any(|row|row[0]=="G"));
        assert!(rpc.iter().filter(|row|row[0]=="C").count()>=40);
        for key in ["params_sha256","results_sha256"] {
            assert_eq!(evidence["watermarks"]["rpc"][key].as_str().unwrap().len(),64);
        }
        assert_eq!(prep["recovery_result"]["business_facts_sha256"],recovery_sha(business).unwrap());
        assert_eq!(prep["recovery_result"]["observation_evidence_sha256"],recovery_sha(&prep["observation_evidence"]).unwrap());
        assert_eq!(trace.inventory_reads.lock().len(),40);
        assert_eq!(trace.calls.lock().iter().filter(|p|p.starts_with("/account/activity?")).count(),2);
        assert!(Box::pin(reader.observe()).await.is_err());
    }
    let install=|pages| {
        *transport.match_pages.lock()=Some(pages);
        transport.calls.lock().clear();
        transport.inventory_reads.lock().clear();
    };
    let verify_calls=|| {
        let calls=transport.calls.lock();
        assert_eq!(calls.len(),84);
        let target = batch["A"]["market_id"].as_str().unwrap();
        assert_eq!(calls[0], format!("/markets/{target}"));
        assert_eq!(calls[1], format!("/categories/incident-{target}"));
        for id in 1..=40 {
            assert_eq!(calls[id*2], format!("/markets/{}", 2000+id));
            assert_eq!(calls[id*2+1], format!("/categories/q1-{id}"));
        }
        let calls = &calls[82..];
        assert!(calls.iter().all(|p|p.starts_with("/orders/matches?first=100&signerAddress=")&&!p.contains("orderHashes")));
        assert!(!calls[0].contains("after=") && calls[1].ends_with("&after=second"));
        assert!(trader.history_proven.read().is_empty() && trader.bound_orders.read().is_empty());
    };
    // A read-only observation cannot be promoted into the post-seed positions consumer.
    install(pages.clone());
    let err=Box::pin(crate::service::venue::LimitVenue::positions(&trader)).await.err().unwrap();
    assert_eq!(err.downcast_ref::<VenueError>().unwrap().reason,"STARTUP_HISTORY_CONFLICT");
    verify_calls();
    assert!(!trader.has_staged_history());
    install(pages.clone());
    let history=trader.reconcile_account_history().await.unwrap();
    verify_calls();
    assert_eq!(history.totals.len(),40);
    assert!(history.totals.values().all(|q|*q==U256::from(101)) && history.recovery_orders.is_empty());
    let visible=history.visible_sha().unwrap();
    let proof=history.incident.as_ref().unwrap();
    *transport.incident_cash.lock() = Some((trader.trading_address(), original));
    for fault in ["transfer", "receipt", "delta", "failed", "reorg"] {
        *transport.incident_fault.lock() = fault;
        let chain = trader.chain_read().await.unwrap();
        let (cash, _) = chain.balances().await.unwrap();
        let result = Box::pin(chain.incident_changes(proof, cash)).await;
        if fault == "transfer" {
            let changes = result.unwrap();
            assert_eq!(changes.as_array().unwrap().len(), 1);
            assert_eq!(changes[0]["amount"], "7");
            assert_eq!(changes[0]["direction"], "IN");
            // The next slot may be more than 96 blocks later. Recheck the
            // original event interval, not another 96-block search at the tip.
            let mut later = proof.clone();
            later.first_changes = Some(changes.clone());
            let advanced = ChainRead { trader:&trader, block:"0x223".into(),
                hash:B256::repeat_byte(0x66), timestamp:chain.timestamp+U256::from(256) };
            assert_eq!(Box::pin(advanced.incident_changes(&later,cash)).await.unwrap(),changes);
            for failure in ["receipt","failed","reorg","delta"] {
                *transport.incident_fault.lock()=failure;
                assert!(Box::pin(advanced.incident_changes(&later,cash)).await.is_err());
            }
            *transport.incident_fault.lock()="transfer";
            assert!(Box::pin(advanced.incident_changes(&later,cash+U256::from(1))).await.is_err());
            later.first_changes.as_mut().unwrap()[0]["amount"]=json!("8");
            assert!(Box::pin(advanced.incident_changes(&later,cash)).await.is_err());
        } else { assert!(result.is_err(), "{fault}"); }
    }
    *transport.incident_fault.lock() = "";
    let expiry=proof.batch["A"]["expires_at"].as_str().unwrap().parse::<chrono::DateTime<Utc>>().unwrap();
    let boundary=U256::from(expiry.timestamp() as u64);
    assert!(proof.check_execution_boundary(boundary,Utc::now()).is_err());
    proof.check_execution_boundary(boundary+U256::from(1),Utc::now()).unwrap();
    for key in ["removal_locked_until","expires_at"] {
        let mut changed=proof.clone();
        changed.batch["A"][key]=json!("2026-12-08T15:00:00.001Z");
        assert!(changed.check_execution_boundary(boundary+U256::from(1),Utc::now()).is_err());
    }
    let mut moved=pages.clone();
    moved[0]["data"]=moved[1]["data"].take(); moved[1]["data"]=json!([]);
    install(moved);
    assert_eq!(trader.reconcile_account_history().await.unwrap().visible_sha().unwrap(),visible);
    verify_calls();
    for (path,value) in [("/data/0/makers/0/hash",json!(hashes[50])),("/data/0/makers/0/fee",Value::Null),
        ("/data/0/makers/0/outcome/onChainId",json!("888")),("/cursor",json!("second")),
        ("/data/0/makers/0/hash",json!(format!("0x{:064x}",4444))), ("/data/0/executedAt",json!("2026-12-09T00:00:00Z"))] {
        let mut changed=pages.clone();
        *changed[1].pointer_mut(path).unwrap()=value;
        install(changed);
        assert!(trader.reconcile_account_history().await.is_err(),"{path}");
        verify_calls();
    }
    // The same net shares can come from a paid taker buy or a free maker fill.
    // Counterparty fees must never be subtracted from this account's Q1.
    let mut paid = pages.clone();
    let trade = &mut paid[1]["data"][0];
    trade["taker"] = own.clone();
    trade["taker"]["amount"] = json!("103");
    trade["taker"]["fee"]["amount"] = json!("2");
    trade["makers"][0] = other.clone();
    trade["makers"][0]["amount"] = json!("103");
    install(paid.clone());
    let paid_history = trader.reconcile_account_history().await.unwrap();
    assert_eq!(paid_history.totals, history.totals);
    assert_ne!(paid_history.visible_sha().unwrap(), visible);
    verify_calls();
    let mut seller = pages.clone();
    seller[1]["data"][0]["taker"]["fee"]["amount"] = json!("1");
    install(seller.clone());
    let counter_fee = trader.reconcile_account_history().await.unwrap();
    assert_eq!(counter_fee.totals, history.totals);
    assert_ne!(counter_fee.visible_sha().unwrap(), visible);
    verify_calls();
    for (source, path, value, reason) in [
        (&paid, "/taker/fee/amount", json!("3"), "R28_VISIBLE_NET_DRIFT"),
        (&paid, "/taker/amount", json!("104"), "R28_VISIBLE_NET_DRIFT"),
        (&paid, "/taker/fee/type", json!("COLLATERAL"), "R28_LEG_FEE"),
        (&paid, "/taker/quoteType", json!("Ask"), "R28_LEG_FEE"),
        (&paid, "/makers/0/fee/amount", json!("1"), "R28_LEG_FEE"),
        (&pages, "/makers/0/fee/amount", json!("1"), "R28_LEG_FEE"),
        (&pages, "/makers/0/quoteType", json!("Ask"), "R28_VISIBLE_NET_DRIFT"),
        (&seller, "/taker/fee/type", json!("SHARES"), "R28_LEG_FEE"),
        (&seller, "/taker/fee/amount", json!("51"), "R28_LEG_FEE"),
        (&pages, "/makers/0/signer", other["signer"].clone(), "STARTUP_HISTORY_CONFLICT"),
        (&pages, "/executedAt", batch["reads"][0]["finished_at"].clone(), "R28_FIRST_READ_OVERLAP"),
        (&pages, "/executedAt", json!("2026-12-08T15:30:02.081Z"), "R28_BETWEEN_READS"),
        (&pages, "/executedAt", batch["reads"][1]["started_at"].clone(), "R28_SECOND_READ_OVERLAP"),
        (&pages, "/executedAt", batch["cut"]["read_finished_at"].clone(), "R28_AFTER_DUAL_READ"),
        (&pages, "/executedAt", batch["cut"]["event_time"].clone(), "R28_AT_OR_AFTER_ACCEPTED"),
    ] {
        let mut changed = source.clone();
        *changed[1]["data"][0].pointer_mut(path).unwrap() = value;
        install(changed);
        let (result, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
        let error = result.err().unwrap();
        assert_eq!(error.downcast_ref::<crate::service::venue::VenueError>().unwrap().reason, reason, "{path}");
        assert!(receipt.is_none() && cold_required(&trader).unwrap());
        verify_calls(); // Exactly the two match pages, not a later coverage refusal.
        assert!(!trader.has_staged_history());
    }
    for fault in ["gas","allowance","short","cursor"] {
        *transport.incident_fault.lock()=fault;
        install(pages.clone());
        let (result,receipt)=capture(true,Box::pin(trader.read_runtime_account_observation(None)),json!({})).await;
        let error=result.err().unwrap();
        assert!(!error.downcast_ref::<crate::service::venue::VenueError>().is_some_and(|e|e.reason=="R28_SLOT_MATCHES_FEES_ASOF_COVERAGE_UNKNOWN"));
        assert!(receipt.is_none() && cold_required(&trader).unwrap());
        let calls=transport.calls.lock();
        assert_eq!(calls.iter().filter(|p|p.starts_with("/orders/matches?")).count(),2);
        assert!(!calls.iter().any(|p|p.starts_with("/orders/")&&!p.starts_with("/orders/matches?")));
        assert_eq!(calls.iter().filter(|p|p.starts_with("/positions?")).count(),if fault=="cursor" {2} else {0});
    }
    for (fault, reason, balances) in [
        ("atom", "R28_ZERO_INVENTORY", 1),
        ("stale", "R28_POSITION_BALANCE", 1),
        ("empty", "R28_RETIRED_POSITION_EXCLUSION_UNKNOWN", 1),
        ("position_id", "R28_POSITION_MARKET", 0),
        ("active", "R28_POSITION_MARKET", 0),
        ("outcome", "R28_POSITION_MARKET", 0),
        ("foreign", "R28_UNEXPLAINED_INVENTORY", 0),
        ("claim_position", "R28_CLAIM_POSITION", 0),
        ("condition", "R28_RETIREMENT_MARKET", 1),
        ("registry", "CONDITION_TOKEN_MISMATCH", 1),
        ("unresolved", "R28_UNSETTLED", 1),
        ("payout", "R28_SETTLEMENT_DRIFT", 27),
        ("pending", "R28_PENDING_CLAIM", 28),
        ("last", "R28_PENDING_CLAIM", 40),
    ] {
        *transport.incident_fault.lock() = fault;
        install(pages.clone());
        let (result, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
        let error = result.err().unwrap();
        assert!(transport.calls.lock().iter().any(|p| p.starts_with("/positions?")));
        if balances > 0 {
            assert!(transport.calls.lock().iter().any(|p| p == "/markets/2001"));
            assert!(transport.calls.lock().iter().any(|p| p == "/categories/q1-1"));
        }
        assert!(!trader.has_staged_history());
        assert_eq!(*transport.inventory_reads.lock(), (1..=balances).collect::<Vec<_>>());
        let venue = error.downcast_ref::<crate::service::venue::VenueError>().unwrap();
        assert_eq!(venue.reason, reason, "{fault}");
        assert!(receipt.is_none() && cold_required(&trader).unwrap());
        let calls = transport.calls.lock();
        assert_eq!(calls.iter().filter(|p|p.starts_with("/orders/matches?")).count(), 2);
        assert!(!calls.iter().any(|p|p.starts_with("/orders/")&&!p.starts_with("/orders/matches?")));
        assert!(trader.history_proven.read().is_empty() && trader.bound_orders.read().is_empty());
    }
    for (fault, reason) in [("duplicate", "FACT_INCOMPLETE:DUPLICATE_POSITION"),
        ("pair", "FACT_INCOMPLETE:MARKET_TOKEN_IDENTITY")] {
        *transport.incident_fault.lock() = fault;
        install(pages.clone());
        let (result, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
        assert_eq!(result.err().unwrap().to_string(), reason);
        assert!(receipt.is_none() && cold_required(&trader).unwrap());
    }
    *transport.incident_fault.lock()="";
    install(pages.clone());
    let chain = trader.chain_read().await.unwrap();
    let positions = trader.position_pages(true).await.unwrap();
    check_incident_retirements(&chain, &history, positions).await.unwrap();
    assert_eq!(*transport.inventory_reads.lock(), (1..=40).collect::<Vec<_>>());
    assert!(!trader.has_staged_history() && cold_required(&trader).unwrap());
    install(pages);
    let (result,receipt)=capture(true,Box::pin(trader.read_runtime_account_observation(None)),json!({})).await;
    let error=result.err().unwrap();
    assert!(!error.downcast_ref::<VenueError>().is_some_and(|e|e.reason=="R28_SLOT_MATCHES_FEES_ASOF_COVERAGE_UNKNOWN"));
    assert!(receipt.is_none() && cold_required(&trader).unwrap());
    let mut rpc=transport.calls.lock().split_off(84);
    assert_eq!(rpc.iter().filter(|p|p.starts_with("/account/activity?")).count(),2);
    rpc.retain(|p|!p.starts_with("/account/activity?"));
    assert_eq!(rpc.pop().as_deref(),Some("eth_getBlockByNumber"));
    assert!(!trader.has_staged_history());
    assert_eq!(*transport.inventory_reads.lock(), (1..=40).collect::<Vec<_>>());
    for _ in 1..=40 {
        assert_eq!(rpc.pop().unwrap(), "eth_call");
        assert_eq!(rpc.pop().unwrap(), "eth_call");
    }
    let market_path=format!("/markets/{}",proof.batch["A"]["market_id"].as_str().unwrap().parse::<u64>().unwrap());
    assert!(!rpc.contains(&market_path));
    rpc.sort();
    assert_eq!(rpc,["/account","/orders?status=OPEN&first=100","/positions?first=100&includeLost=true&includeHidden=true",
        "eth_call","eth_call","eth_call","eth_call",
        "eth_call","eth_call","eth_call","eth_call","eth_chainId","eth_getBalance","eth_getBlockByNumber"]);
    verify_calls();
    std::fs::remove_dir_all(destination).unwrap();
}

/// Full runtime fixture: archive bytes and raw DTO/RPC, never a qualified HistoryRead.
/// The canonical reports directory is a private scratch overlay in the offline runner.
async fn r27_runtime_fixture(recovery: bool) -> (PredictFunTrader, std::sync::Arc<R27RuntimeTransport>) {
    if !recovery {
        let (trader, context, _) = capacity_context(2, 1, "mixed").await.unwrap();
        *trader.run_context.write() = Some(context);
        let request = context_request(&trader).unwrap();
        assert!(request.recovery().is_none());
        trader.begin_history(request.run(), request.window()).unwrap();
        return r27_runtime_transport(trader);
    }
    assert_eq!(std::env::var("RR26_CANONICAL_OVERLAY").as_deref(), Ok("1"));
    use crate::service::predict_fun::account::manual_restart_1d6a::{
        RestartObservation, sha256_hex, current_takeover::tests::inputs,
    };
    let (trader, hashes, _, _) = PredictFunTrader::r27_archived_fixture("").await;
    let (request, base) = r27_archived_source_request();
    let input = &request.recovery().unwrap().input;
    let relative = format!("{}/old-activation.json", input["source_root"].as_str().unwrap());
    let reports = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors().nth(5).unwrap().join("data/reports");
    let destination = reports.join(&relative);
    let bytes = std::fs::read(base.join(&relative)).unwrap();
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    if destination.exists() { assert_eq!(std::fs::read(&destination).unwrap(), bytes); }
    else {
        use std::io::Write;
        std::fs::OpenOptions::new().write(true).create_new(true).open(&destination)
            .unwrap().write_all(&bytes).unwrap();
    }
    std::fs::remove_dir_all(base).unwrap();
    let (_, _, raw, _) = inputs();
    let frame = json!({"kind":"btc5m-startup-observation/3", "intent_sha256":sha256_hex(raw.as_bytes()),
        "safety_facts_sha256":recovery_sha(request.safety()).unwrap(), "safety_facts":request.safety(),
        "binding":input["binding"], "recovery_input":input});
    let observation = RestartObservation::from_frame(&raw, &startup_settlement::canonical_lf(&frame).unwrap(),
        &hashes, std::path::Path::new("synthetic/account-read-config.json"),
        std::path::Path::new("synthetic/reconciliation-pass-1.json"), Utc::now()).unwrap();
    {
        let mut context = trader.run_context.write();
        let context = context.as_mut().unwrap();
        context.restart_approval = None;
        context.restart_observation = Some(observation);
    }
    trader.begin_history(request.run(), request.window()).unwrap();
    // This is the real source gate, not a replacement for it or its later reads.
    assert!(verified_recovery_request(&trader).unwrap().is_some());
    r27_runtime_transport(trader)
}

/// Poll the complete runtime until its actual transport RTT awaits after history.
/// The runner fixes a nonzero synthetic RTT; no pending future is inserted here.
async fn r27_runtime_cancel_at_raw_wait(trader: &PredictFunTrader, transport: &R27RuntimeTransport, switch_scope: bool) {
    assert_eq!(std::env::var("YQUANT_SYNTH_RTT_MS").as_deref(), Ok("1"));
    let before = transport.calls.lock().len();
    let (cancelled, receipt) = capture(true, async {
        let mut read = Box::pin(trader.read_runtime_account_observation(None));
        let mut reached = false;
        for _ in 0..10000 {
            let polled = futures_util::poll!(read.as_mut());
            assert!(polled.is_pending(), "runtime must suspend at a real raw read before success");
            if transport.calls.lock().len() > before && !trader.history_proven.read().is_empty() {
                reached = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        assert!(reached, "raw responses and a real history proof precede cancellation");
        assert!(RECEIPT.with(|slot| slot.borrow().is_none()), "no Current success yet");
        {
            let calls = transport.calls.lock();
            println!("RR27_RUNTIME_WAIT new_raw_responses={} last_raw={:?} proven={}",
                calls.len() - before, calls.last(), trader.history_proven.read().len());
        }
        if switch_scope {
            trader.run_context.write().as_mut().unwrap().restart_observation = None;
            trader.run_context.write().as_mut().unwrap().restart_approval = None;
            trader.begin_history("rr27-other-run", "rr27-other-window").unwrap();
            let history = trader.reconcile_account_history().await.unwrap();
            assert!(!trader.history_proven.read().is_empty());
            assert!(history.recovery_orders.is_empty(), "other scope is a normal history read");
        }
        drop(read); // Drop the complete production future at its actual raw RTT await.
        true
    }, json!({})).await;
    assert!(cancelled && receipt.is_none());
    assert!(trader.bound_orders.read().is_empty(), "no runtime order");
}

#[tokio::test]
async fn rr27_full_runtime_recovery_success_and_raw_wait_cancellation() {
    let (trader, transport) = r27_runtime_fixture(true).await;
    let request = context_request(&trader).unwrap();
    let (result, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
    let snapshot = result.unwrap().snapshot;
    assert!(snapshot.complete && snapshot.positions_explained);
    let receipt = receipt.expect("real Current through the complete runtime");
    assert_eq!(receipt["schema_version"], "btc5m-unknown-recovery-preparation/1");
    assert!(receipt["recovery_result"].is_object());
    assert!(cold_required(&trader).unwrap(), "stage is not a committed baseline");
    // The prior successful full read really staged this pending snapshot.
    // Cancel a second full read; only the production guard may clear it.
    r27_runtime_cancel_at_raw_wait(&trader, &transport, false).await;
    assert!(trader.history_proven.read().is_empty() && cold_required(&trader).unwrap());
    let error = trader.commit_history(request.run(), request.window(), &snapshot).unwrap_err();
    assert!(error.to_string().contains("STARTUP_AUDIT"), "real pending cleared: {error}");
    println!("RR27_FULL_RUNTIME recovery=true warm_pending_cancelled=true pending=0 cache=0");
    let (trader, transport) = r27_runtime_fixture(true).await;
    assert!(trader.history_proven.read().is_empty(), "fresh uncommitted cold scope");
    r27_runtime_cancel_at_raw_wait(&trader, &transport, false).await;
    assert!(trader.history_proven.read().is_empty());
    assert!(cold_required(&trader).unwrap());
    let error = trader.commit_history(request.run(), request.window(), &snapshot).unwrap_err();
    assert!(error.to_string().contains("STARTUP_AUDIT"), "pending cleared: {error}");
    assert!(trader.run_context.read().as_ref().unwrap().reconciled_orders.iter()
        .all(|hash| trader.generations.read().get(hash).is_some_and(|value| *value > 0)),
        "cancelled cold read used actual history generations");
    println!("RR27_FULL_RUNTIME recovery=true success_receipt=true cancelled=true cache=0 pending=0 committed=false orders=0");
}

#[tokio::test]
async fn rr27_full_runtime_none_cancellation_preserves_normal_pending() {
    let (trader, transport) = r27_runtime_fixture(false).await;
    let request = context_request(&trader).unwrap();
    let (result, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
    let snapshot = result.unwrap().snapshot;
    assert!(receipt.is_some());
    let proven = trader.history_proven.read().len();
    assert!(proven > 0 && cold_required(&trader).unwrap());
    r27_runtime_cancel_at_raw_wait(&trader, &transport, false).await;
    assert_eq!(trader.history_proven.read().len(), proven);
    // A real commit of the original runtime snapshot proves its pending survived.
    trader.commit_history(request.run(), request.window(), &snapshot).unwrap();
    assert!(!cold_required(&trader).unwrap());
    println!("RR27_FULL_RUNTIME recovery=None cancelled=true normal_cache_preserved=true pending_preserved=true");
}

#[tokio::test]
async fn rr27_full_runtime_cancellation_preserves_committed_and_other_scope() {
    for other_scope in [false, true] {
        let (trader, transport) = r27_runtime_fixture(true).await;
        let request = context_request(&trader).unwrap();
        let (result, receipt) = capture(true, trader.read_runtime_account_observation(None), json!({})).await;
        let snapshot = result.unwrap().snapshot;
        assert!(receipt.is_some());
        if !other_scope { trader.commit_history(request.run(), request.window(), &snapshot).unwrap(); }
        r27_runtime_cancel_at_raw_wait(&trader, &transport, other_scope).await;
        assert!(!trader.history_proven.read().is_empty(), "protected cache survives");
        if other_scope {
            assert!(trader.startup_proof_required("rr27-other-run", "rr27-other-window").unwrap());
        } else {
            assert!(!cold_required(&trader).unwrap());
            trader.commit_history(request.run(), request.window(), &snapshot).unwrap();
        }
        println!("RR27_FULL_RUNTIME cancelled=true other_scope={other_scope} protected_cache=true committed_preserved={}", !other_scope);
    }
}

#[tokio::test]
async fn rr27_constraints_closed_rows_and_complete_declaration() {
    let (trader, rows, hashes) = r27_constraint_fixture().await;
    for mutation in ["duplicate", "extra", "missing", "sequence", "latch", "conflict", "ambiguous_fee"] {
        let mut broken = rows.clone();
        match mutation {
            "duplicate" => broken[1] = broken[0].clone(),
            "extra" => broken[0]["paid"] = json!(true),
            "missing" => { broken[0].as_object_mut().unwrap().remove("accounting"); },
            "sequence" => broken[0]["send_permit_seq"] = json!(3),
            "latch" => broken[0]["accounting"]["loss_latched"] = json!(true),
            "conflict" => broken[0]["accounting"]["status"] = json!("CONFLICT"),
            _ => { broken[0]["request_gross_atoms"] = json!("1"); broken[0]["min_net_shares_atoms"] = json!("1"); },
        }
        assert!(RecoveryConstraints::from_rows(&broken,&hashes,2).is_err(), "{mutation}");
    }
    let constraints = RecoveryConstraints::from_rows(&rows,&hashes,2).unwrap();
    trader.run_context.write().as_mut().unwrap().reconciled_orders.reverse();
    let request = context_request(&trader).unwrap();
    trader.begin_history(request.run(), request.window()).unwrap();
    assert!(trader.reconcile_recovery_constraints(Some(&constraints)).await.is_err());
    assert!(trader.history_proven.read().is_empty());
}

// Input to the census only: no historical location, attribution or balance reconciliation.
#[tokio::test]
async fn r28_incident_census_first_fault() {
    for fault in ["transfer", "failed", "reorg", "receipt", "route_conflict", "delta"] {
        PAGES.scope(RefCell::new(IncidentPages::default()), census_case(fault)).await;
    }
}

async fn census_case(fault: &'static str) {
    use crate::service::predict_fun::account::{manual_restart_1d6a::sha256_hex, TokenRead};
    use crate::service::predict_fun::controlled::r16_fixture;
    use alloy_sol_types::{SolCall, SolEvent};

    const HEAD: i64 = 1_750_000_000;
    let (trader, _, _, _) = r16_fixture::trader();
    let (trader, transport) = runtime_transport_at(trader, HEAD);
    let owner = trader.trading_address();
    let opening = U256::from(1000);
    let increase = if fault == "delta" { 8 } else { 7 };
    let closing = opening + U256::from(increase);
    *transport.incident_cash.lock() = Some((owner, opening));
    *transport.incident_fault.lock() = fault;
    assert!(!startup_settlement::active());
    let (usdt, _, _) = assets(56, false, false);
    let head = trader.chain_read().await.unwrap();
    let raw = trader.evidence_rpc("eth_getBlockByNumber", json!(["0x122", false])).await.unwrap();
    assert_eq!(raw["number"], "0x122");
    let prior = ChainRead {
        trader: &trader, block: raw["number"].as_str().unwrap().to_owned(),
        hash: field(&raw["hash"], "HEADER_HASH").unwrap(),
        timestamp: rpc_quantity(&raw["timestamp"]).unwrap(),
    };
    let balance = || TokenRead::balanceOfCall { owner };
    let left = prior.cash_anchor(prior.call(usdt, balance()).await.unwrap()._0).unwrap();
    let right = head.cash_anchor(head.call(usdt, balance()).await.unwrap()._0).unwrap();
    let hash = |height: u64| format!("0x{height:064x}");
    for (anchor, height, time, cash) in [(&left, 0x122, HEAD - 1, opening), (&right, 0x123, HEAD, closing)] {
        assert_eq!(anchor.number, height);
        assert_eq!(anchor.hash, hash(height).parse::<B256>().unwrap());
        assert_eq!(anchor.timestamp, U256::from(time as u64));
        assert_eq!(anchor.collateral, cash);
        assert!(anchor.identity == trader.identity());
    }
    let result = head.cash_census_inner(&left, &right, true).await;
    let methods = transport.calls.lock().clone();
    PAGES.with(|slot| {
        let pages = slot.borrow();
        println!("CENSUS {}", json!({"case":fault,"methods":methods,"calls":pages.calls,
            "params":pages.params,"results":pages.results,"error":result.as_ref().err().map(|e|format!("{e:?}")),
            "anchors":[left.number,right.number],"increase":increase}));
    });
    let expected_error = match fault {
        "transfer" | "delta" => None,
        "failed" => Some(Conflict("RECEIPT_STATUS")),
        "reorg" => Some(Conflict("RECEIPT_IDENTITY")),
        "receipt" => Some(Unavailable("RECEIPT_LOGS")),
        "route_conflict" => Some(Conflict("RECEIPT_READ_DISAGREEMENT")),
        _ => unreachable!(),
    };
    assert_eq!(result.as_ref().err(), expected_error.as_ref(), "{fault}");

    // Match decoded responses, not just the last method. Only the block route changes from.
    let tx = B256::repeat_byte(0x44);
    let sender = Address::repeat_byte(0x33);
    assert_ne!(sender, owner);
    let block_hash = hash(if fault == "reorg" { 0x124 } else { 0x123 });
    let single = json!({"blockNumber":"0x123", "blockHash":block_hash,
        "transactionIndex":"0x0", "transactionHash":tx, "status":if fault == "failed" {"0x0"} else {"0x1"},
        "from":sender, "to":usdt, "logs":[{"blockNumber":"0x123", "blockHash":block_hash,
            "transactionIndex":"0x0", "transactionHash":tx, "removed":false, "logIndex":"0x0",
            "address":usdt, "topics":[Transfer::SIGNATURE_HASH,sender.into_word(),owner.into_word()],
            "data":hash(7)}]});
    let mut batch = json!([single]);
    if fault == "route_conflict" { batch[0]["from"] = json!(owner); }
    let digest = |value: Value| sha256_hex(value.to_string().as_bytes());
    let rpc = |method, code, params, reply| (method, code, digest(params), digest(reply));
    let header = |tag: &str, height: u64| {
        let last = height == 0x123;
        rpc("eth_getBlockByNumber", "B", json!([tag,false]), json!({
            "number":format!("{height:#x}"), "hash":hash(height), "parentHash":hash(height-1),
            "timestamp":format!("{:#x}",if last { HEAD } else { HEAD-1 }),
            "logsBloom":format!("0x{}",if last { "ff" } else { "00" }.repeat(256)),
            "transactions":if last { vec![tx] } else { vec![] }}))
    };
    let call = |tag: &str, cash: U256| rpc("eth_call", "C", json!([{
        "to":usdt,"data":format!("0x{}",hex::encode(balance().abi_encode()))},tag]),
        json!(format!("0x{cash:064x}")));
    let first = header("0x122", 0x122);
    let last = header("0x123", 0x123);
    let mut phases = vec![
        vec![rpc("eth_chainId", "I", json!([]), json!("0x38")), header("latest", 0x123)],
        vec![first.clone()], vec![call("0x122", opening)], vec![call("0x123", closing)],
        vec![first.clone(), last.clone()], vec![rpc("eth_getBlockReceipts", "R", json!(["0x123"]), batch)],
    ];
    if !matches!(fault, "failed" | "reorg") {
        phases.push(vec![rpc("eth_getTransactionReceipt", "T", json!([tx]),
            if fault == "receipt" { Value::Null } else { single })]);
    }
    if expected_error.is_none() { phases.extend([vec![first], vec![last]]); }
    PAGES.with(|slot| {
        let pages = slot.borrow();
        assert!(pages.requests.is_empty());
        let count: usize = phases.iter().map(Vec::len).sum();
        assert_eq!([methods.len(), pages.calls.len(), pages.params.len(), pages.results.len()], [count; 4]);
        let mut start = 0;
        for mut phase in phases {
            // join! and buffered reads can start and finish in different orders.
            let end = start + phase.len();
            let mut completed = HashSet::new();
            for index in start..end {
                let row = &pages.calls[index];
                assert_eq!(row.as_array().unwrap().len(), 5);
                assert_eq!(row[1], 0);
                let done = row[4].as_u64().unwrap() as usize;
                assert!((start..end).contains(&done) && completed.insert(done));
                let pos = phase.iter().position(|(method, code, params, reply)| {
                    methods[done] == *method && row[0] == *code && pages.params[index] == *params
                        && pages.results[done] == *reply
                }).unwrap_or_else(|| panic!("{fault}: RPC {index} -> {done}"));
                phase.swap_remove(pos);
            }
            start = end;
        }
    });
    if let Ok((transactions, short)) = result {
        assert!(!short);
        assert_eq!(transactions.len(), 1);
        let entry = &transactions[0];
        assert_eq!((entry.block_number, entry.block_hash, entry.tx), (right.number, right.hash, tx));
        assert_eq!(entry.receipt.status, 1);
        assert_eq!(entry.receipt.logs.len(), 1);
        let log = &entry.receipt.logs[0];
        assert_eq!(log.index, 0);
        let leg = cash_transfer(log, usdt).unwrap().unwrap();
        assert_eq!((leg.from, leg.to, leg.value), (sender, owner, U256::from(7)));
    }
    println!("CENSUS_OK {fault}");
}

#[tokio::test]
async fn r28_synthetic_incident_changes_only() {
    use crate::service::predict_fun::account::{
        manual_restart_1d6a::{current_takeover::IncidentHistory, sha256_hex}, TokenRead,
    };
    use crate::service::predict_fun::controlled::r16_fixture;
    use alloy_sol_types::{SolCall, SolEvent};

    const HEAD: i64 = 1_750_000_000;
    const LEFT: i64 = HEAD - 96;
    for (case, increase) in [("transfer", 7u64), ("delta", 8)] {
        PAGES.scope(RefCell::new(IncidentPages::default()), async {
            let (trader, _, _, _) = r16_fixture::trader();
            let (trader, transport) = runtime_transport_at(trader, HEAD);
            let owner = trader.trading_address();
            let opening = U256::from(1000);
            *transport.incident_cash.lock() = Some((owner, opening));
            *transport.incident_fault.lock() = case;
            assert!(!startup_settlement::active());
            let (usdt, _, _) = assets(56, false, false);
            let balance = || TokenRead::balanceOfCall { owner };
            let head = trader.chain_read().await.unwrap();
            let cash = head.call(usdt, balance()).await.unwrap()._0;
            let hash = |height: u64| format!("0x{height:064x}");
            assert_eq!(head.block, "0x123");
            assert_eq!(head.hash, hash(0x123).parse::<B256>().unwrap());
            assert_eq!(head.timestamp, U256::from(HEAD as u64));
            assert_eq!(cash.checked_sub(opening), Some(U256::from(increase)));

            // 纯合成、无来源绑定、非历史证明。仅作算法入参，不进入首读或恢复链。
            let synthetic_unbound = IncidentHistory {
                old_cash: opening,
                last_observed: chrono::DateTime::from_timestamp(HEAD - 97, 0).unwrap(),
                first_changes: None,
                first_visible: None,
                first_coverage: None,
                input_sha: "NOT-A-DIGEST/SYNTHETIC-ONLY".into(),
                batch: Value::Null,
            };
            assert!(synthetic_unbound.last_observed.timestamp() < LEFT && LEFT < HEAD);
            let result = head.incident_changes(&synthetic_unbound, cash).await;
            let methods = transport.calls.lock().clone();
            let digest = |value: Value| sha256_hex(value.to_string().as_bytes());
            PAGES.with(|slot| {
                let pages = slot.borrow();
                println!("CHANGES {}", json!({"case":case,"increase":increase,"methods":methods,
                    "calls":pages.calls,"params":pages.params,"results":pages.results,
                    "rows_sha":result.as_ref().ok().cloned().map(digest),
                    "error":result.as_ref().err().map(|e|format!("{e:?}"))}));
            });

            let tx = B256::repeat_byte(0x44);
            let sender = Address::repeat_byte(0x33);
            assert_ne!(owner, sender);
            let single = json!({"blockNumber":"0x123","blockHash":hash(0x123),
                "transactionIndex":"0x0","transactionHash":tx,"status":"0x1","from":sender,
                "to":usdt,"logs":[{"blockNumber":"0x123","blockHash":hash(0x123),
                    "transactionIndex":"0x0","transactionHash":tx,"removed":false,"logIndex":"0x0",
                    "address":usdt,"topics":[Transfer::SIGNATURE_HASH,sender.into_word(),owner.into_word()],
                    "data":hash(7)}]});
            let rpc = |method, code, params, reply| (method, code, digest(params), digest(reply));
            let header = |tag: &str, height: u64| {
                let last = height == 0x123;
                rpc("eth_getBlockByNumber", "B", json!([tag,false]), json!({
                    "number":format!("{height:#x}"),"hash":hash(height),"parentHash":hash(height-1),
                    "timestamp":format!("{:#x}",LEFT + (height - 0xc3) as i64),
                    "logsBloom":format!("0x{}",if last { "ff" } else { "00" }.repeat(256)),
                    "transactions":if last { vec![tx] } else { vec![] }}))
            };
            let call = |tag: &str, amount: U256| rpc("eth_call", "C", json!([{
                "to":usdt,"data":format!("0x{}",hex::encode(balance().abi_encode()))},tag]),
                json!(format!("0x{amount:064x}")));
            let first = header("0xc3", 0xc3);
            let last = header("0x123", 0x123);
            let receipt = rpc("eth_getTransactionReceipt", "T", json!([tx]), single.clone());
            let phases = [
                vec![rpc("eth_chainId", "I", json!([]), json!("0x38")), header("latest", 0x123)],
                vec![call("0x123", cash)], vec![first.clone()], vec![call("0xc3", opening)],
                (0xc3..=0x123).map(|n| header(&format!("{n:#x}"), n)).collect(),
                vec![rpc("eth_getBlockReceipts", "R", json!(["0x123"]), json!([single]))],
                vec![receipt.clone()], vec![first], vec![last.clone()], // endpoint rechecks
                vec![last], vec![receipt], // attribution rereads
            ];
            assert_eq!(phases[4].len(), 97);
            PAGES.with(|slot| {
                let pages = slot.borrow();
                assert!(pages.requests.is_empty());
                let count: usize = phases.iter().map(Vec::len).sum();
                assert_eq!([methods.len(), pages.calls.len(), pages.params.len(), pages.results.len()], [count; 4]);
                let mut start = 0;
                for mut phase in phases {
                    // Pair starts with completions, allowing both orders within concurrent phases.
                    let end = start + phase.len();
                    let mut completed = HashSet::new();
                    for index in start..end {
                        let row = &pages.calls[index];
                        assert_eq!(row.as_array().unwrap().len(), 5);
                        assert_eq!(row[1], 0);
                        let done = row[4].as_u64().unwrap() as usize;
                        assert!((start..end).contains(&done) && completed.insert(done));
                        let pos = phase.iter().position(|(method, code, params, reply)| {
                            methods[done] == *method && row[0] == *code && pages.params[index] == *params
                                && pages.results[done] == *reply
                        }).unwrap_or_else(|| panic!("{case}: RPC {index} -> {done}"));
                        phase.swap_remove(pos);
                    }
                    start = end;
                }
            });
            if case == "transfer" {
                assert_eq!(result.unwrap(), json!([{
                    "transaction_hash":tx,"log_index":0,"block_hash":hash(0x123),
                    "block_number":291,"timestamp_seconds":HEAD,"kind":"TRANSFER","owner":owner,
                    "from":sender,"to":owner,"asset":usdt,"direction":"IN","amount":"7",
                    "unit":"USDT_ATOMS_18","fee_atoms":"0","settlement":"SUCCESS",
                    "reflection":"RECEIPT_AND_BALANCE_DELTA"
                }]));
            } else {
                assert_eq!(result, Err(Conflict("R28_CHANGE_RESIDUAL")));
            }
            println!("CHANGES_OK {case}");
        }).await;
    }
}
