//! R25 through the original readonly account/seed/Broker paths.
use super::*;
use crate::service::predict_fun::account::{manual_restart_1d6a as restart,
    startup_history_tests::{r25_paid_entry_fixture, r25_cold_entry_trader, install_restart_entry_context}, RunContext, parse_rpc_url};
use crate::config::startup_observation::RestartReadSettings;
use serde_json::{json, Value};
use std::io::{BufRead, Write};
use std::path::Path;

#[path = "startup_equity/current_takeover.rs"]
mod current_takeover;
#[path = "startup_equity/rr27_cash_pending.rs"]
mod rr27_cash_pending;

#[tokio::test]
#[ignore = "explicitly invoked by the isolated R25 Python original-entry test"]
async fn r25_entry_native_probe() { entry_native_probe(false).await; }

#[tokio::test]
#[ignore = "explicitly invoked by the isolated D25 Python original-entry test"]
async fn d25_entry_native_probe() { entry_native_probe(true).await; }

async fn entry_native_probe(direct: bool) {
    let (trader, entry, cash_facts, hashes) = if direct {
        crate::service::predict_fun::account::runtime_claims::d25_entry_fixture().await
    } else {
        crate::service::predict_fun::account::runtime_claims::b25_entry_fixture().await
    };
    let identity = trader.identity();
    println!("R25_RESPONSE={}", json!({"trading_address":identity.trading_address,
        "signer_address":identity.signer_address,"orders":hashes,"entry":entry}));
    std::io::stdout().flush().unwrap();
    let mut operations = Vec::new();
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let operation = request["operation"].as_str().unwrap();
        operations.push(operation.to_string());
        let config = request["config"].as_str().unwrap();
        let output = request["output"].as_str().unwrap();
        r25_one_read(config, output, operation, request["frame"].as_str(), &trader, &cash_facts, &hashes, direct).await;
        println!("R25_RESPONSE={{\"complete\":true}}");
        std::io::stdout().flush().unwrap();
    }
    assert_eq!(operations, ["observe", "verify", "seed"]);
}

async fn r25_one_read(config: &str, output: &str, operation: &str, frame: Option<&str>, source: &PredictFunTrader,
    cash_facts: &Arc<r16_fixture::Facts>, hashes: &[String], direct: bool) {
    let faults: &[&'static str] = if direct { &["B", "C", "R", "code"] } else { &["H", "code"] };
    let fault_trader = if direct { crate::service::predict_fun::account::runtime_claims::d25_fault_trader }
        else { crate::service::predict_fun::account::runtime_claims::b25_fault_trader };
    let trader = r25_cold_entry_trader(source, hashes);
    let raw = std::fs::read_to_string(config).unwrap();
    let wire: Value = serde_json::from_str(&raw).unwrap();
    let started = chrono::Utc::now();
    let (snapshot, preparation, params) = if operation == "observe" {
        let settings = RestartReadSettings::from_raw(&raw).unwrap();
        let observation = restart::RestartObservation::from_frame(&raw, frame.unwrap().as_bytes(), &hashes,
            Path::new(config), Path::new(output), started).unwrap();
        let budget = crate::config::run_parameters::StartupEquityIntent::from_raw(&raw).unwrap().budget;
        let reader = restart::ReadOnlyRestartReader::from_fixture(settings, observation.clone(), trader, RunContext {
            confirmation:None, reconciled_orders:hashes.to_vec(), rpc_url:Some(parse_rpc_url("https://synthetic.invalid").unwrap()),
            budget_atoms:Some(budget), restart_approval:None, restart_observation:Some(observation),
        }).unwrap();
        let read = reader.observe().await.unwrap();
        assert_eq!(read.preparation()["approval_cash_checked"], false);
        (read.snapshot().clone(), read.preparation().clone(), None)
    } else {
        assert!(frame.is_none());
        let params = crate::config::RunParameters::from_raw(&raw).unwrap();
        let approved = &wire["manual_restart_1d6a"];
        let approval = restart::for_live(&raw, &hashes, approved["run_id"].as_str().unwrap(),
            approved["risk_window_id"].as_str().unwrap(), approved["authorization_ref"].as_str().unwrap()).unwrap().unwrap();
        install_restart_entry_context(&trader, params.budget, approval.clone(), &hashes);
        if operation == "verify" {
            for &fault in faults {
                let broken = fault_trader(source, hashes, fault);
                install_restart_entry_context(&broken, params.budget, approval.clone(), hashes);
                assert!(approval.read_for_reconcile(&broken).await.is_err(), "read2 batch {fault}");
            }
            for delta in [-1, 0, 1] {
                let broken = crate::service::predict_fun::account::startup_history_tests::r25_cash_drift_trader(source, hashes, delta);
                install_restart_entry_context(&broken, params.budget, approval.clone(), hashes);
                assert!(approval.read_for_reconcile(&broken).await.is_err(), "read2 cash/payment delta={delta}");
            }
            let read = approval.read_for_reconcile(&trader).await.unwrap();
            assert_eq!(read.preparation()["approval_cash_checked"], true);
            (read.snapshot().clone(), read.preparation().clone(), Some(params))
        } else {
            assert_eq!(operation, "seed");
            for &fault in faults {
                let broken = fault_trader(source, hashes, fault);
                install_restart_entry_context(&broken, params.budget, approval.clone(), hashes);
                let (failed, _) = r25_seed_broker(broken, &params, approval.clone(), approved, "b25-negative");
                assert!(live::seed_predict(&failed).await.is_err(), "seed batch {fault}");
                let state = failed.state.lock();
                assert!(state.live.baseline.is_none() && state.live.attempts.is_empty() && state.live.claims.is_empty());
            }
            for delta in [-1, 0, 1] {
                let broken = crate::service::predict_fun::account::startup_history_tests::r25_cash_drift_trader(source, hashes, delta);
                install_restart_entry_context(&broken, params.budget, approval.clone(), hashes);
                let (failed, _) = r25_seed_broker(broken, &params, approval.clone(), approved, "r25-negative");
                assert!(live::seed_predict(&failed).await.is_err(), "seed cash/payment delta={delta}");
                let state = failed.state.lock();
                assert!(state.live.baseline.is_none() && state.live.attempts.is_empty());
                assert!(state.live.claims.is_empty());
            }
            let (broker, trader) = r25_seed_broker(trader, &params, approval, approved, approved["run_id"].as_str().unwrap());
            live::seed_predict(&broker).await.unwrap();
            let snapshot = {
                let state = broker.state.lock();
                let run = state.live.controlled.as_ref().unwrap();
                assert_eq!(run.opening_claim_cash, U256::ZERO);
                assert!(state.live.claims.is_empty());
                let accounting = crate::bot::runtime::live_events::state_accounting(&state);
                assert_eq!(accounting.cash, Some(params.budget));
                assert_eq!(accounting.net_pnl, Some(crate::bot::runtime::live_accounting::SignedAtoms::zero()));
                assert_eq!(state.live.baseline.as_ref().unwrap().collateral_atoms.unwrap().to_string(), approved["cash_atoms"].as_str().unwrap());
                assert_eq!(run.options.params.loss.to_string(), approved["remaining_loss_atoms"].as_str().unwrap());
                state.live.baseline.clone().unwrap()
            };
            let before = cash_facts.rpc_calls.lock().unwrap().len();
            let _ = trader.runtime_account_observation(&[]).await.unwrap();
            let calls = cash_facts.rpc_calls.lock().unwrap();
            assert_eq!(calls.len(), before + 1, "only current head; committed history never re-censused");
            drop(calls);
            crate::bot::runtime::live_events::stop_on_lane(&broker, "DEADLINE").unwrap();
            let final_events = crate::bot::runtime::live_events::prepare_final(&mut broker.state.lock(), true).unwrap();
            crate::bot::runtime::live_events::flush_events(final_events).unwrap();
            (snapshot, Value::Null, Some(params))
        }
    };
    assert!(snapshot.complete && snapshot.positions_explained && snapshot.positions.is_empty() && snapshot.open_orders.is_empty());
    assert!(!snapshot.claimed_win.is_empty());
    let calls = cash_facts.rpc_calls.lock().unwrap();
    assert!(calls.iter().any(|method| method == "eth_getBlockReceipts"));
    assert!(calls.iter().any(|method| method == "eth_getTransactionReceipt"));
    assert!(calls.iter().any(|method| method == "eth_getCode"));
    let mut value = projection(&snapshot, &hashes, started, chrono::Utc::now());
    if operation != "seed" { value["restart_preparation"] = preparation; }
    value["test_receipt"] = json!({"operation":operation,"historical_rpc_count":calls.len(),
        "loss_atoms":params.map(|params|params.loss.to_string()),"opening_claim_cash":if operation == "seed" { Some("0") } else {None}});
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(output).unwrap();
    file.write_all(serde_json::to_string(&value).unwrap().as_bytes()).unwrap();
}

fn r25_seed_broker(trader: PredictFunTrader, params: &crate::config::RunParameters,
    approval: restart::RestartApproval, approved: &Value, stream: &str) -> (Broker, Arc<PredictFunTrader>) {
    let (mut broker, _) = candidate_tests::risk_fixture();
    broker.identity = Some(trader.identity());
    broker.gate = Some(trader.gate.clone());
    let trader = Arc::new(trader);
    broker.taker = Some(trader.clone()); broker.limit = Some(trader.clone());
    broker.controlled.as_mut().unwrap().run_id = approved["run_id"].as_str().unwrap().into();
    {
        let mut state = broker.state.lock();
        state.live.baseline = None;
        let run = state.live.controlled.as_mut().unwrap();
        run.identity = trader.identity();
        run.options.risk_window_id = approved["risk_window_id"].as_str().unwrap().into();
        run.options.authorization_ref = approved["authorization_ref"].as_str().unwrap().into();
        run.emitter = Arc::new(crate::bot::runtime::live_events::LiveEventEmitter::with_shared_state(
            crate::bot::runtime::live_events::LiveRunIdentity {
                run_id: stream.into(), risk_window_id: approved["risk_window_id"].as_str().unwrap().into(),
            }, run.phase1.event_seq.clone(), run.phase1.output_failed.clone()));
        run.options.params = params.clone(); run.options.restart_approval = Some(approval);
        run.options.gas_policy.payer_address = trader.identity().signer_address; run.account_read = None;
    }
    (broker, trader)
}

#[test]
fn r25_original_broker_pnl_atom_boundaries() {
    let params = crate::config::RunParameters::from_raw(&restart::tests::r25_raw()).unwrap();
    let loss = params.loss.to::<u128>();
    assert_eq!(loss, 17_528_902_000_000_000_000);
    for (delta, latched) in [(0u128, false), (1, true), (2, true)] {
        let (broker, _) = candidate_tests::risk_fixture();
        broker.state.lock().live.controlled.as_mut().unwrap().options.params = params.clone();
        super::r24_apply_loss_fill(&broker, loss + 2_450_000_000_000_000_000 - 1 + delta, 0.5);
        let mut state = broker.state.lock();
        assert_eq!(state.live.controlled.as_ref().unwrap().loss_latched, latched);
        let projected = crate::bot::runtime::live_events::state_accounting(&state);
        assert_eq!(projected.net_pnl, Some(crate::bot::runtime::live_accounting::SignedAtoms::negative(
            params.loss - U256::from(1) + U256::from(delta))));
        state.marks.insert("1".into(), 0.9);
        refresh_live_risk(&mut state);
        assert_eq!(state.live.controlled.as_ref().unwrap().loss_latched, latched);
    }
}

#[tokio::test]
async fn r25_original_send_permit_loss_and_healthy_post() {
    use crate::bot::runtime::taker;
    use std::sync::atomic::Ordering;
    for equal in [false, true] {
        let (broker, _, market, book, candidate, transport, _) = candidate_tests::sending_fixture_with_trace("terminal").await;
        let params = crate::config::RunParameters::from_raw(&restart::tests::r25_raw()).unwrap();
        let loss = params.loss.to::<u128>();
        broker.state.lock().live.controlled.as_mut().unwrap().options.params = params;
        if equal { super::r24_apply_loss_fill(&broker, loss + 2_450_000_000_000_000_000, 0.5); }
        let ack = if equal { None } else { Some(candidate_tests::ack_next(broker.clone(), false)) };
        let result = broker.take_live_candidate(taker::LiveCandidateRequest {
            market:&market, yes_book:&book, candidate:&candidate }).await;
        if let Some(ack) = ack { ack.join().unwrap(); }
        assert_eq!(transport.posts.load(Ordering::SeqCst), usize::from(!equal));
        let outcome = result.unwrap();
        // Existing PRE_SUBMIT rejects a latched run before check_live_entry;
        // its public result is DataIncomplete, not the later LossLatch gate.
        assert_eq!(matches!(outcome.result,
            crate::bot::runtime::TakeResult::Blocked(crate::bot::runtime::Blocked::DataIncomplete)), equal);
        if equal { assert!(outcome.guard.is_none() && outcome.attempt_id.is_none()); }
        assert_eq!(broker.state.lock().live.controlled.as_ref().unwrap().loss_latched, equal);
    }
}

fn projection(snapshot: &crate::service::venue::AccountSnapshot, hashes: &[String],
    started: chrono::DateTime<chrono::Utc>, finished: chrono::DateTime<chrono::Utc>) -> Value {
    let identity = &snapshot.identity;
    json!({"read_only":true,"account_identity":{"chain_id":identity.chain_id,"account_mode":"predict-account",
        "trading_address":identity.trading_address,"signer_address":identity.signer_address},
        "account":{"collateral_atoms":snapshot.collateral_atoms.unwrap().to_string(),"gas_atoms":snapshot.gas_atoms.unwrap().to_string(),
            "positions":[],"open_orders":[],"positions_explained":snapshot.positions_explained,"pagination_complete":snapshot.complete,
            "settled_zero":snapshot.settled_zero.iter().map(|item|json!({"token":item.token,"market_id":item.market_id,
                "oracle_status":item.oracle_status,"trading_status":item.trading_status,"outcome_status":item.outcome_status,
                "payout_millionths":item.payout_millionths})).collect::<Vec<_>>(),
            "claimed_win":snapshot.claimed_win.iter().map(|item|json!({"token":item.token,"market_id":item.market_id,
                "oracle_status":item.oracle_status,"trading_status":item.trading_status,"outcome_status":item.outcome_status,
                "payout_millionths":item.payout_millionths,"inventory_atoms":item.inventory_atoms.to_string(),"claim_atoms":item.claim_atoms.to_string()})).collect::<Vec<_>>()},
        "reconciliation":{"complete":snapshot.complete && snapshot.positions_explained,"positions_match_history":snapshot.positions_explained,
            "declared_orders":hashes},"observation":{"started_at":started.to_rfc3339(),"finished_at":finished.to_rfc3339()}})
}
