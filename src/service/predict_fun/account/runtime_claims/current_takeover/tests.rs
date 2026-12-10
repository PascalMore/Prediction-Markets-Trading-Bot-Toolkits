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
        inner:drift.client.synthetic.as_ref().unwrap().clone(), target:String::new(),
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
    inner: std::sync::Arc<dyn crate::service::predict_fun::account::SyntheticTransport>,
    calls: parking_lot::Mutex<Vec<String>>,
}
impl crate::service::predict_fun::account::SyntheticTransport for R27RuntimeTransport {
    fn auth_token(&self) -> String { self.inner.auth_token() }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, crate::service::venue::VenueError> {
        self.calls.lock().push(method.to_owned());
        self.inner.rpc(method, params)
    }
    fn rest(&self, method: &reqwest::Method, path: &str, bearer: Option<&str>, body: Option<&Value>) -> anyhow::Result<String> {
        assert_eq!(*method, reqwest::Method::GET, "no runtime write");
        self.calls.lock().push(path.to_owned());
        self.inner.rest(method, path, bearer, body)
    }
}
fn r27_runtime_transport(mut trader: PredictFunTrader) -> (PredictFunTrader, std::sync::Arc<R27RuntimeTransport>) {
    let transport = std::sync::Arc::new(R27RuntimeTransport {
        inner: trader.client.synthetic.as_ref().unwrap().clone(), calls: Default::default(),
    });
    std::sync::Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport.clone());
    (trader, transport)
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
