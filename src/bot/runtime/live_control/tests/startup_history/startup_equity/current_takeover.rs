//! Current qualification via original raw synthetic transport and consumers.
use super::*;

use restart::n25_fault_trader;

#[test]
fn r28_first_cash_loss_boundary_is_sticky() {
    use crate::bot::runtime::live_accounting::SignedAtoms;
    use crate::bot::runtime::live_events::{flush_events, prepare_lifecycle, state_accounting};
    use crate::config::run_parameters::startup_equity_loss;
    for loss in [1_999_999_999_999_999_999u128, 2_000_000_000_000_000_000, 2_000_000_000_000_000_001] {
        let (broker, _) = candidate_tests::risk_fixture_with_cash(10_000_004_999_999_999_999);
        let limit = {
            let mut state = broker.state.lock();
            let run = state.live.controlled.as_mut().unwrap();
            let opening = run.account_read.as_ref().unwrap().snapshot.collateral_atoms.unwrap();
            let limit = startup_equity_loss(opening, 2000).unwrap();
            assert_eq!(limit, U256::from(2_000_000_000_000_000_000u128));
            run.options.params.budget = U256::from(9_000_000_000_000_000_000u128);
            run.options.params.loss = limit;
            assert!(run.loss_trigger.is_none() && !run.loss_latched && run.may_add_risk());
            limit
        };
        super::super::r24_apply_loss_fill(&broker, loss + 2_450_000_000_000_000_000, 0.5);
        let mut state = broker.state.lock();
        let pnl = SignedAtoms::negative(U256::from(loss));
        assert_eq!(state_accounting(&state).net_pnl, Some(pnl));
        let hit = U256::from(loss) >= limit;
        let run = state.live.controlled.as_ref().unwrap();
        assert_eq!(run.loss_latched, hit);
        assert_eq!(run.loss_trigger, hit.then_some(pnl));
        assert_eq!(run.must_end(), hit);
        println!("T9 loss={loss} limit={limit} hit={hit}");
        if !hit { assert!(run.may_add_risk()); continue; }
        assert_eq!(run.control.lock().stop.as_ref().unwrap().reason, "LOSS_LATCH");
        assert!(!run.may_add_risk());
        let events = prepare_lifecycle(&mut state).unwrap();
        assert_eq!(events.len(), 2);
        flush_events(events).unwrap();
        state.marks.insert("1".into(), 0.99);
        refresh_live_risk(&mut state);
        assert!(!state_accounting(&state).net_pnl.unwrap().is_negative());
        assert!(prepare_lifecycle(&mut state).unwrap().is_empty());
        let run = state.live.controlled.as_ref().unwrap();
        assert_eq!(run.loss_trigger, Some(pnl));
        assert!(run.loss_latched && run.must_end() && !run.may_add_risk());
        assert_eq!(run.control.lock().stop.as_ref().unwrap().reason, "LOSS_LATCH");
    }
}

// Start after acceptance, before any execution read. No submission path is exercised here.
async fn r28_claim_replay(broker: &Broker, source: &PredictFunTrader, wrong: bool,
    observe: impl FnOnce(&PredictFunTrader, crate::service::venue::AttemptHandle) -> Box<dyn FnOnce(bool)>,
    counts: impl Fn() -> (usize, usize)) {
    use crate::bot::runtime::{live_accounting, live_events};
    use crate::service::venue::{AttemptPhase, AttemptRecord, OrderIdentity, Submission, VenueError};
    use crate::models::Side;
    Box::pin(live::seed_predict(broker)).await.unwrap();
    let gross = U256::from(1_000_000_000_000_000_000u64);
    let inventory = gross - U256::from(1);
    let cost = U256::from(490_000_000_000_000_000u64);
    let mut market = crate::bot::runtime::test_support::market(2041);
    market.yes_token = "41".into();
    market.no_token = "141".into();
    market.feed_symbol = Some("BTCUSDT".into());
    market.start_price = Some(100.0);
    market.ends_at = Some(chrono::Utc::now());
    market.starts_at = Some(market.ends_at.unwrap() - chrono::Duration::seconds(300));
    let (id, handle, budget, opening) = {
        let mut state = broker.state.lock();
        let opening = state.live.baseline.as_ref().unwrap().collateral_atoms.unwrap();
        let id = live::next_attempt_id(&mut state.live);
        let handle = live::reserve_attempt(&mut state.live, AttemptRecord {
            identity: OrderIdentity { local_attempt_id: id, account: source.identity(),
                signed_hash: Some(format!("0x{}", "57".repeat(32))), venue_order_id: Some("live-1".into()),
                market_id: market.id, token_id: market.yes_token.clone(), side: Side::Buy },
            request_gross_atoms: gross * U256::from(2), r0: gross, reserved_sell: U256::ZERO,
            phase: AttemptPhase::Submitted, submission: Submission::Accepted, last_reason: None,
        });
        state.live.tombstones.insert(live::taker_key(market.id, "41", Side::Buy), id);
        assert_eq!(state.live.reservations[&id], gross);
        assert!(state.live.generation.is_empty() && state.live.net_cash.is_empty());
        assert!(state.live.claims.is_empty() && state.live.pending_claims.is_empty());
        state.marks.insert("41".into(), 0.49);
        let run = state.live.controlled.as_mut().unwrap();
        run.mark_receipts.insert("41".into(), run.phase1.clock.now().unwrap());
        run.traded.insert(market.id, market.clone());
        run.attempt_candidates.insert(id, id.to_string());
        (id, handle, run.options.params.budget, opening)
    };
    broker.gate.as_ref().unwrap().reserve(&source.identity(), id).unwrap();
    let pay = observe(source, handle.clone());
    for reads in [2, 4] {
        Box::pin(live::sync_predict(broker)).await.unwrap();
        assert_eq!(counts(), (reads, 0));
        let state = broker.state.lock();
        assert_eq!(handle.lock().phase, AttemptPhase::Closed);
        assert_eq!(state.live.reservations[&id], U256::ZERO);
        assert_eq!(state.live.applied_q[&id], gross);
        assert_eq!(state.live.net_inventory[&id], inventory);
        assert_eq!(state.live.net_cash[&id], cost);
        assert_eq!(live_events::state_accounting(&state).cash, Some(budget - cost));
        assert!(state.live.claims.is_empty());
    }
    let mut result = super::super::resolved(market);
    result.end_price = Some(110.0);
    let lane = broker.live_operation_lane().unwrap();
    let operation = lane.lock().await;
    let events = live_accounting::apply_official_result(&mut broker.state.lock(), &result, false, false)
        .unwrap().unwrap();
    live_events::flush_events(events).unwrap();
    drop(operation);
    let (anchor, checked) = {
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        assert_eq!(run.attempt_outcomes.len(), 1);
        assert_eq!(run.attempt_outcomes[&id].claim_value_atoms, Some(inventory));
        assert!(!run.attempt_outcomes[&id].cash_confirmed && state.live.claims.is_empty());
        (run.cash_anchor.clone(), run.account_read.as_ref().map(|read| read.checked))
    };
    pay(wrong);
    for _ in 0..2 {
        let read = Box::pin(live::check_runtime_account(broker, false)).await;
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        assert_eq!(counts(), (4, 0));
        assert_eq!(run.attempt_outcomes.len(), 1);
        assert_eq!(run.attempt_outcomes[&id].claim_value_atoms, Some(inventory));
        assert_eq!(state.live.net_cash[&id], cost);
        assert!(state.live.pending_claims.is_empty());
        if wrong {
            assert_eq!(read.unwrap_err().downcast::<VenueError>().unwrap().reason, "R28_LIVE_CASH");
            assert!(run.must_end() && state.live.claims.is_empty());
            assert!(!run.attempt_outcomes[&id].cash_confirmed);
            assert!(run.account_read.as_ref().is_none_or(|read| Some(read.checked) == checked));
            assert_eq!(run.cash_anchor, anchor);
            break;
        }
        read.unwrap();
        assert_eq!(state.live.claims.len(), 1);
        assert_eq!(state.live.claims[&id], (inventory, inventory));
        assert!(run.attempt_outcomes[&id].cash_confirmed);
        assert_eq!(live_events::state_accounting(&state).cash, Some(budget - cost + inventory));
        assert_eq!(run.account_read.as_ref().unwrap().snapshot.collateral_atoms, Some(opening - cost + inventory));
    }
}

#[tokio::test]
#[ignore = "only the isolated R28 synthetic controller may supply the public child input"]
async fn r28_broker_probe() {
    use crate::config::{AppConfig,ControlledRun,controlled_live::{ControlledLiveOptions,LIVE_CONTRACT,live_manifest_path}};
    assert_eq!(std::env::var("RR26_CANONICAL_OVERLAY").unwrap(),"1");
    let config = std::path::PathBuf::from(std::env::var("R28_TEST_CONFIG").unwrap());
    let case = std::env::var("R28_TEST_CASE").unwrap();
    let raw = std::fs::read_to_string(&config).unwrap();
    let public = crate::config::run_parameters::strict_value(&raw).unwrap();
    let outer = &public["manual_restart_1d6a"];
    let first_path = config.parent().unwrap().parent().unwrap().join("launch-attempts")
        .join(outer["run_id"].as_str().unwrap()).join("reconciliation-pass-1.json");
    let first: Value = serde_json::from_slice(&std::fs::read(first_path).unwrap()).unwrap();
    let stamp = first["restart_preparation"]["observation_evidence"]["block"]["timestamp"].as_i64().unwrap();
    let run_id = outer["run_id"].as_str().unwrap();
    let (trader, hashes, probe) = PredictFunTrader::r28_seed_fixture(stamp,case=="r28-transfer",0).await;
    let params = crate::config::RunParameters::from_raw(&raw).unwrap();
    let approval = restart::for_live(&raw,&hashes,run_id,outer["risk_window_id"].as_str().unwrap(),
        outer["authorization_ref"].as_str().unwrap()).unwrap().unwrap();
    let mut options = ControlledLiveOptions::from_arguments(Some(LIVE_CONTRACT),Some("supervised"),
        outer["risk_window_id"].as_str(),outer["authorization_ref"].as_str(),outer["deadline_at"].as_str(),
        outer["started_at"].as_str().unwrap()).unwrap().unwrap();
    options.restart_approval = Some(approval.clone());
    options.params = params.clone();
    let mut run = ControlledRun::from_live_arguments(Some("signed-future-live"),Some(run_id),
        outer["started_at"].as_str(),outer["deadline_at"].as_str(),options).unwrap();
    let manifest = live_manifest_path(&run);
    AppConfig::load_controlled_live(&raw,&mut run,&manifest).unwrap();
    let context: Value = serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
    crate::config::controlled_live::assert_incident_digests(&public,context["candidate_digest"].as_str().unwrap());
    if let Ok(action) = std::env::var("R28_TEST_ACK") {
        // A distinct synthetic sender exercises the real supervisor/reader ACK loop.
        // No opening history or settlement result is inferred from this component.
        use crate::bot::runtime::{live_control, taker};
        use std::sync::atomic::Ordering;
        let (mut sender, clock) = candidate_tests::risk_fixture();
        let mut core = crate::bot::arbitrage::DecisionCore::phase1(Default::default());
        let (market, book, evaluation) = candidate_tests::evaluate_live_round_with_core(&clock, true, 1, &mut core);
        let candidate = evaluation.candidate.unwrap();
        let (adapter, transport, _) = crate::service::predict_fun::controlled::synthetic_controlled_trader_with_trace(
            candidate.fee_rate_bps(), "terminal");
        let account = adapter.identity();
        let baseline = adapter.account_snapshot().await.unwrap();
        sender.gate = Some(adapter.gate.clone());
        sender.identity = Some(account.clone());
        sender.taker = Some(Arc::new(adapter));
        sender.controlled = Some(run.clone());
        {
            let mut state = sender.state.lock();
            let mut options = run.live.clone().unwrap();
            // Use the sender fixture's gas units, not the cold reader's synthetic balance.
            options.gas_policy = state.live.controlled.as_ref().unwrap().options.gas_policy.clone();
            options.gas_policy.payer_address = account.signer_address.clone();
            let phase = crate::bot::runtime::phase1_control::Phase1Run::new(clock,
                crate::bot::arbitrage::phase1::StrategyContract::Phase1NetShares, 0.03, 30.0);
            state.live.controlled = Some(live_control::ControlledLiveState::new(run_id.into(), phase, options, account));
            state.live.baseline = Some(baseline.clone());
            let receipt = live_control::account_receipt(&state).unwrap();
            live_control::record_account_read(&mut state, &baseline, receipt).unwrap();
        }
        let sender = Arc::new(sender);
        live_control::watch_broker(sender.clone());
        assert!(sender.emit_phase1_evaluation(&market, &evaluation.diagnostic, Some(&candidate)));
        let outcome = Box::pin(sender.take_live_candidate(taker::LiveCandidateRequest {
            market: &market, yes_book: &book, candidate: &candidate })).await;
        if transport.signs.load(Ordering::SeqCst) == 0 {
            let state = sender.state.lock();
            assert!(!state.live.controlled.as_ref().unwrap().output_failed.load(Ordering::SeqCst));
            assert!(!state.live.attempts.is_empty());
            assert!(outcome.is_ok());
        }
        let channel = sender.state.lock().live.controlled.as_ref().unwrap().channel.clone();
        assert_eq!(transport.signs.load(Ordering::SeqCst), 1);
        assert_eq!(channel.confirmed().len(), usize::from(action == "allow"));
        assert_eq!(transport.posts.load(Ordering::SeqCst), usize::from(action == "allow"));
        println!("R28_ACK_COMPLETE");
        return;
    }
    let fixture = |trader| {
        install_restart_entry_context(&trader,params.budget,approval.clone(),&hashes);
        let (mut broker,trader) = r25_seed_broker(trader,&params,approval.clone(),outer,run_id);
        broker.state.lock().live.controlled.as_mut().unwrap().options = run.live.clone().unwrap();
        broker.controlled = Some(run.clone());
        (Arc::new(broker),trader)
    };
    if case == "r28-empty" {
        use std::os::fd::AsRawFd;
        use std::sync::atomic::{AtomicBool, Ordering};
        use crate::bot::runtime::live_control::{Boundary, candidate_tests::{interruption, INTERRUPT, incident_send_boundaries}};
        for wrong in [false, true] {
            let (source, observe, counts) = PredictFunTrader::r28_order_source(stamp).await;
            let (broker, source) = fixture(source);
            let (_reader, _pin) = interruption(&broker, Boundary::Commit, "withdraw");
            Box::pin(r28_claim_replay(&broker, &source, wrong, observe, counts)).await;
        }
        Box::pin(incident_send_boundaries(&approval)).await;
        for loss in [params.loss - U256::from(1), params.loss, params.loss + U256::from(1)] {
            let (sender, _, market, book, candidate, transport, _) =
                candidate_tests::sending_fixture_with_trace("terminal").await;
            {
                let mut state = sender.state.lock();
                let active = state.live.controlled.as_mut().unwrap();
                active.options.params = params;
                active.options.restart_approval = Some(approval.clone());
            }
            let (_reader, _pin) = interruption(&sender, Boundary::Poll, "withdraw");
            super::super::r24_apply_loss_fill(&sender, loss.to::<u128>() + 2_450_000_000_000_000_000, 0.5);
            {
                let mut state = sender.state.lock();
                assert_eq!(crate::bot::runtime::live_events::state_accounting(&state).net_pnl,
                    Some(crate::bot::runtime::live_accounting::SignedAtoms::negative(loss)));
                assert_eq!(state.live.controlled.as_ref().unwrap().loss_latched, loss >= params.loss);
                if loss >= params.loss {
                    state.marks.insert("1".into(), 0.9);
                    refresh_live_risk(&mut state);
                    assert!(state.live.controlled.as_ref().unwrap().loss_latched);
                }
            }
            // A passed loss check alone does not reopen this already traded market.
            let _ = Box::pin(sender.take_live_candidate(crate::bot::runtime::taker::LiveCandidateRequest {
                market: &market, yes_book: &book, candidate: &candidate })).await;
            assert_eq!(transport.signs.load(Ordering::SeqCst), 0);
            assert_eq!(transport.posts.load(Ordering::SeqCst), 0);
        }
        for fault in ["advance", "offset"] {
            let (source, _, calls) = PredictFunTrader::r28_seed_fixture(stamp, false, 0).await;
            let (broker, _) = fixture(source);
            let (_reader, _pin) = interruption(&broker, Boundary::Commit, "withdraw");
            Box::pin(live::seed_predict(&broker)).await.unwrap();
            calls(fault);
            let result = Box::pin(live::check_runtime_account(&broker, false)).await;
            let state = broker.state.lock();
            let active = state.live.controlled.as_ref().unwrap();
            assert_eq!(active.seed_anchor.as_ref().unwrap().number, 0x123);
            if fault == "advance" {
                result.unwrap();
                assert_eq!(active.cash_anchor.as_ref().unwrap().0.number, 0x124);
            } else {
                assert!(result.is_err() && active.must_end() && active.cash_anchor.is_none());
                assert!(active.attempt_outcomes.is_empty() && state.live.claims.is_empty());
            }
        }
        for fault in ["leg_removed", "leg_added", "leg_changed", "leg_unknown", "leg_late",
                      "pending", "last", "transfer", "offset", "two_unattributed"] {
            let (source, _, calls) = PredictFunTrader::r28_seed_fixture(stamp, false, 0).await;
            let (failed, source) = fixture(source);
            let (_reader, _pin) = interruption(&failed, Boundary::Commit, "withdraw");
            Box::pin(live::seed_predict(&failed)).await.unwrap();
            Box::pin(live::check_runtime_account(&failed, false)).await.unwrap();
            let (checked, anchor) = {
                let state = failed.state.lock();
                let active = state.live.controlled.as_ref().unwrap();
                (active.account_read.as_ref().unwrap().checked, active.cash_anchor.clone())
            };
            if fault == "offset" { assert!(anchor.is_some()); }
            let count = calls(fault).0;
            let result = Box::pin(live::check_runtime_account(&failed, false)).await;
            if result.is_ok() {
                match fault {
                    "offset" => {
                        let state = failed.state.lock();
                        let active = state.live.controlled.as_ref().unwrap();
                        assert!(active.account_read.is_some());
                        assert_eq!(anchor.unwrap().0.number, 0x123);
                        assert_eq!(active.cash_anchor.as_ref().unwrap().0.number, 0x124);
                        panic!("offset accepted and anchor advanced");
                    },
                    "transfer" => panic!("transfer accepted"),
                    "leg_removed" => panic!("removed accepted"),
                    "leg_changed" => panic!("changed accepted"),
                    "leg_unknown" => panic!("fee accepted"),
                    "leg_late" => panic!("late accepted"),
                    "leg_added" => panic!("added accepted"),
                    _ => panic!("unexpected success"),
                }
            }
            let error = result.unwrap_err();
            assert!(!error.to_string().contains("LOCAL_ACCOUNTING_UNPROVEN"));
            let state = failed.state.lock();
            let active = state.live.controlled.as_ref().unwrap();
            assert!(active.must_end() && source.seed_history_status().2);
            assert!(active.account_read.as_ref().is_none_or(|r| r.checked == checked));
            assert!(active.cash_anchor.is_none() || active.cash_anchor == anchor);
            assert!(active.attempt_outcomes.is_empty() && state.live.claims.is_empty());
            assert!(state.live.attempts.is_empty() && state.live.pending_claims.is_empty());
            let after = calls("");
            assert_eq!((after.0 - count, after.1, after.2), (2, 0, 0));
        }
        for at in [Boundary::Read, Boundary::Install, Boundary::Commit] {
            for cause in ["hup", "expired", "withdraw"] {
                let (source, _, calls) = PredictFunTrader::r28_seed_fixture(stamp, false, 0).await;
                let (failed, source) = fixture(source);
                let (_reader, stop) = interruption(&failed, at, cause);
                if at == Boundary::Commit {
                    Box::pin(live::seed_predict(&failed)).await.unwrap();
                    let checked = failed.state.lock().live.controlled.as_ref().unwrap().account_read.as_ref().unwrap().checked;
                    assert!(Box::pin(INTERRUPT.scope(stop.clone(), live::check_runtime_account(&failed, false))).await.is_err());
                    let state = failed.state.lock();
                    let active = state.live.controlled.as_ref().unwrap();
                    assert!(active.account_read.as_ref().is_none_or(|r| r.checked == checked));
                    assert!(active.cash_anchor.is_none() && state.live.claims.is_empty());
                    assert!(source.seed_history_status().2);
                } else {
                    assert!(Box::pin(INTERRUPT.scope(stop.clone(), live::seed_predict(&failed))).await.is_err());
                    let state = failed.state.lock();
                    assert!(state.live.baseline.is_none() && state.live.controlled.as_ref().unwrap().account_read.is_none());
                    assert_eq!(calls("").0 == 0, at == Boundary::Read);
                    if at == Boundary::Install { assert_eq!(source.seed_history_status(), (false, 0, false, true)); }
                }
                assert!(stop.reached.load(Ordering::SeqCst));
                assert!(failed.state.lock().live.controlled.as_ref().unwrap().must_end());
                assert_eq!(calls("").2, 0);
            }
        }
        for cause in ["flush", "commit", "generation"] {
            let (source, _, calls) = PredictFunTrader::r28_seed_fixture(stamp, false, 0).await;
            let (failed, source) = fixture(source);
            let (_reader, _parent) = interruption(&failed, Boundary::Install, cause);
            if cause == "generation" {
                let pause = Arc::new(tokio::sync::Notify::new());
                let seed = Box::pin(live::SEED_PAUSE.scope(pause.clone(), live::seed_predict(&failed)));
                let mut seed = seed;
                tokio::select! {
                    _ = pause.notified() => {},
                    _ = &mut seed => panic!("positions boundary missed"),
                }
                let before = source.seed_history_status();
                assert!(before.0 && !before.2);
                assert!(source.begin_startup_history(run_id, outer["risk_window_id"].as_str().unwrap()).is_err());
                assert_eq!(source.seed_history_status(), before);
                failed.state.lock().live.controlled.as_mut().unwrap().operation_lane = Arc::new(tokio::sync::Mutex::new(()));
                drop(seed);
                assert_eq!(source.seed_history_status(), (true, before.1, false, true));
            } else {
                let hit = Arc::new(AtomicBool::new(false));
                assert!(Box::pin(live::SEED_FAILURE.scope((cause, hit.clone()), live::seed_predict(&failed))).await.is_err());
                assert!(hit.load(Ordering::SeqCst));
                assert_eq!(source.seed_history_status(), (false, 0, false, true));
            }
            let state = failed.state.lock();
            assert!(state.live.baseline.is_none() && state.live.controlled.as_ref().unwrap().account_read.is_none());
            assert!(state.live.attempts.is_empty() && state.live.reservations.is_empty());
            assert_eq!(calls("").2, 0);
        }
        for drift in [-1,0,1] {
            let (source,_,calls) = PredictFunTrader::r28_seed_fixture(stamp,false,drift).await;
            let (failed,source) = fixture(source);
            let (read,_write) = std::io::pipe().unwrap();
            let channel = failed.state.lock().live.controlled.as_ref().unwrap().channel.clone();
            assert!(channel.start_reader(read.as_raw_fd()));
            if drift == 0 {
                let pause = Arc::new(tokio::sync::Notify::new());
                tokio::select! {
                    _ = pause.notified() => {},
                    _ = Box::pin(live::SEED_PAUSE.scope(pause.clone(),live::seed_predict(&failed))) => panic!("did not reach positions"),
                }
                assert_eq!(source.seed_history_status(),(false,0,false,true));
                assert!(source.begin_startup_history(run_id,outer["risk_window_id"].as_str().unwrap()).is_err());
            } else {
                assert!(Box::pin(live::seed_predict(&failed)).await.is_err());
            }
            let state = failed.state.lock();
            assert!(state.live.baseline.is_none() && state.live.controlled.as_ref().unwrap().account_read.is_none());
            assert!(state.live.attempts.is_empty() && state.live.reservations.is_empty());
            assert_eq!(calls("").2,0);
        }
    }
    let (broker,trader) = fixture(trader);
    crate::bot::runtime::live_control::watch_broker(broker.clone());
    Box::pin(live::seed_predict(&broker)).await.unwrap();
    let (pending,_,committed,conflict) = trader.seed_history_status();
    assert!(!pending && committed && !conflict);
    {
        let state = broker.state.lock();
        let active = state.live.controlled.as_ref().unwrap();
        let baseline = state.live.baseline.as_ref().unwrap();
        assert_eq!(baseline.collateral_atoms.unwrap().to_string(),outer["cash_atoms"]);
        assert_ne!(baseline.collateral_atoms,Some(params.budget));
        assert_eq!(&active.account_read.as_ref().unwrap().snapshot,baseline);
        assert!(active.opening_claim_cash.is_zero() && state.live.claims.is_empty());
        assert!(state.live.attempts.is_empty() && state.live.reservations.is_empty());
        assert_eq!(crate::bot::runtime::live_events::state_accounting(&state).net_pnl,
            Some(crate::bot::runtime::live_accounting::SignedAtoms::zero()));
    }
    let before = probe("");
    assert!(before.0 >= 2 && before.1 == 0 && before.2 == 0);
    Box::pin(live::check_runtime_account(&broker,false)).await.unwrap();
    let after = probe("");
    assert!(after.0 > before.0 && after.1 == 0 && after.2 == 0);
    assert!(broker.state.lock().live.claims.is_empty());
    let prior = broker.state.lock().live.controlled.as_ref().unwrap().account_read.as_ref().unwrap().checked;
    probe("foreign");
    assert!(Box::pin(live::check_runtime_account(&broker,false)).await.is_err());
    let state = broker.state.lock();
    let active = state.live.controlled.as_ref().unwrap();
    assert!(active.must_end() && active.account_read.as_ref().is_none_or(|read| read.checked==prior));
    assert!(state.live.claims.is_empty() && state.live.attempts.is_empty() && probe("").2==0);
    println!("R28_BROKER_COMPLETE");
}

#[tokio::test]
#[ignore = "isolated Python original-entry test"]
async fn n25_entry_native_probe() {
    let case = std::env::var("N25_RUNTIME_CASE").unwrap_or_else(|_| "current".into());
    let ready_permit = case.starts_with("current-ready-");
    let case = case.replacen("current-ready-", "current-", 1);
    let reusable = case.starts_with("current-reusable");
    let replay = std::env::var("RR26_REPLAY_TEST_HISTORY").as_deref() == Ok("1");
    let recovery = case == "current-recovery";
    let runtime = !recovery && ((case != "current" && !reusable) || case == "current-reusable-runtime");
    let capacity = case.strip_prefix("current-capacity-").map(|count| count.parse::<usize>().unwrap());
    let (mut source, entry, cash_facts, mut hashes) = if recovery {
        let (source,hashes,facts,_) = crate::service::predict_fun::PredictFunTrader::r27_archived_fixture("").await;
        (source,Value::Null,facts,hashes)
    } else if let Some(count) = capacity {
        assert!([32, 40, 41, 50].contains(&count));
        let (source, facts, hashes) = restart::capacity_fixture(50, count, "mixed").await;
        (source, Value::Null, facts, hashes)
    } else if runtime {
        let (source, _, facts) = restart::current_group_fixture().await;
        (source, Value::Null, facts, (10000..10022).map(|index| format!("0x{index:064x}")).collect())
    } else {
        let (source, entry, facts, hashes) = if reusable || replay {
            crate::service::predict_fun::PredictFunTrader::rr26_batch_entry().await
        } else { crate::service::predict_fun::account::runtime_claims::b25_entry_fixture().await };
        (source, entry, facts, hashes.to_vec())
    };
    if reusable || replay {
        (source, hashes) = restart::tests::rr26_history_transport(source, hashes);
    }
    let identity = source.identity();
    println!("R25_RESPONSE={}", json!({"trading_address":identity.trading_address,
        "signer_address":identity.signer_address,"orders":hashes,"entry":entry}));
    std::io::stdout().flush().unwrap();
    let mut operations = Vec::new();
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let operation = request["operation"].as_str().unwrap();
        operations.push(operation.to_owned());
        let config = request["config"].as_str().unwrap();
        let output = request["output"].as_str().unwrap();
        let raw = std::fs::read_to_string(config).unwrap();
        let wire: Value = serde_json::from_str(&raw).unwrap();
        let started = chrono::Utc::now();
        let fault = request["fault"].as_str().unwrap_or("");
        let mut recovery_calls = None;
        let trader = if recovery {
            let (trader,declared,_,calls) = crate::service::predict_fun::PredictFunTrader::r27_archived_fixture(fault).await;
            recovery_calls = Some(calls);
            assert_eq!(declared,hashes);
            assert_eq!(trader.identity(),identity,"each cold slot retains the archived public identity");
            trader
        } else if reusable {
            let delta = request["cash_delta_atoms"].as_i64().unwrap_or(0);
            crate::service::predict_fun::account::startup_history_tests::r25_cash_drift_trader(
                &source, &hashes, i8::try_from(delta).unwrap()).rr_cold_owner(&source)
        } else { n25_fault_trader(&source, &hashes, fault) };
        let trader = if reusable && !fault.is_empty() {
            n25_fault_trader(&trader, &hashes, fault).rr_cold_owner(&source)
        } else if replay && !runtime && !recovery && capacity.is_none() {
            trader.rr_cold_owner(&source)
        } else { trader };
        let signs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let trader = if reusable { restart::n25_on_block(trader, Arc::new(|| {}), signs.clone()) } else { trader };
        let before = cash_facts.rpc_calls.lock().unwrap().len();
        let before_rest = cash_facts.rest_calls.lock().unwrap().len();
        let (result, seed_receipt, mut slot_stats) = crate::service::predict_fun::PredictFunTrader::cap25_measure(Box::pin(async {
        let (snapshot, preparation) = if operation == "observe" {
            let settings = RestartReadSettings::from_raw(&raw)?;

            let frame = request["frame"].as_str().unwrap();
            let observation = restart::RestartObservation::from_frame(&raw, frame.as_bytes(), &hashes,
                Path::new(config), Path::new(output), started)?;

            let budget = crate::config::run_parameters::StartupEquityIntent::from_raw(&raw).unwrap().budget;
            let reader = restart::ReadOnlyRestartReader::from_fixture(settings, observation.clone(), trader, RunContext {
                confirmation:None, reconciled_orders:hashes.to_vec(), rpc_url:Some(parse_rpc_url("https://synthetic.invalid").unwrap()),
                budget_atoms:Some(budget), restart_approval:None, restart_observation:Some(observation),
            })?;

            let read = reader.observe().await?;
            assert_eq!(read.preparation()["approval_cash_checked"], false);
            (read.snapshot().clone(), read.preparation().clone())
        } else {
            let approved = &wire["manual_restart_1d6a"];
            let params = crate::config::RunParameters::from_raw(&raw)?;
            let approval = restart::for_live(&raw, &hashes, approved["run_id"].as_str().unwrap(),
                approved["risk_window_id"].as_str().unwrap(), approved["authorization_ref"].as_str().unwrap())?.unwrap();
            install_restart_entry_context(&trader, params.budget, approval.clone(), &hashes);
            for delta in if capacity.is_none() && !reusable && !recovery { vec![-1, 1] } else { vec![] } {
                let broken = crate::service::predict_fun::account::startup_history_tests::r25_cash_drift_trader(&source, &hashes, delta);
                let broken = if replay && !runtime { broken.rr_cold_owner(&source) } else { broken };
                install_restart_entry_context(&broken, params.budget, approval.clone(), &hashes);
                if operation == "verify" {
                    assert!(approval.read_for_reconcile(&broken).await.is_err(), "read2 ±1 atom");
                } else {
                    let (broker, _) = r25_seed_broker(broken, &params, approval.clone(), approved, "n25-negative");
                    let clock = Arc::new(crate::service::observation::FixtureClock::new(chrono::Utc::now()));
                    broker.state.lock().live.controlled.as_mut().unwrap().phase1.clock = clock.clone();
                    assert!(live::seed_predict(&broker).await.is_err(), "seed ±1 atom");
                    assert!(broker.state.lock().live.baseline.is_none());
                    let posts = cash_facts.rest_calls.lock().unwrap().iter().filter(|path| path.as_str() == "/orders").count();
                    n25_refused_candidate(&broker, &clock).await;
                    assert_eq!(cash_facts.rest_calls.lock().unwrap().iter().filter(|path| path.as_str() == "/orders").count(), posts);
                }
            }
            if operation == "verify" {
                let read = approval.read_for_reconcile(&trader).await?;
                assert_eq!(read.preparation()["approval_cash_checked"], true);
                (read.snapshot().clone(), read.preparation().clone())
            } else {
                assert_eq!(operation, "seed");
                let (broker, trader) = r25_seed_broker(trader, &params, approval.clone(), approved, approved["run_id"].as_str().unwrap());
                if let Err(error) = live::seed_predict(&broker).await {
                    assert!(broker.state.lock().live.baseline.is_none());
                    assert!(broker.state.lock().live.claims.is_empty());
                    assert!(broker.state.lock().live.attempts.is_empty());
                    let clock = Arc::new(crate::service::observation::FixtureClock::new(chrono::Utc::now()));
                    n25_refused_candidate(&broker, &clock).await;
                    return Err(error);
                }
                let snapshot = broker.state.lock().live.baseline.clone().unwrap();
                {
                    let state = broker.state.lock();
                    let run = state.live.controlled.as_ref().unwrap();
                    assert_eq!(run.opening_claim_cash, U256::ZERO);
                    assert!(state.live.claims.is_empty());
                    assert_eq!(run.options.params.loss, params.loss);
                    assert_eq!(crate::bot::runtime::live_events::state_accounting(&state).net_pnl,
                        Some(crate::bot::runtime::live_accounting::SignedAtoms::zero()));
                }
                trader.runtime_account_observation(&[]).await.unwrap();
                if case == "current-obligations" {
                    n25_nonempty_obligations(&params, &approval).await;
                } else if runtime && capacity.is_none() && !reusable {
                    for delta in if ["current-runtime", "current-mixed"].contains(&case.as_str()) { vec![-1, 1] } else { vec![0] } {
                        n25_runtime_consumers(&params, &approval, approved, &hashes, &case, delta, ready_permit).await;
                    }
                }
                if capacity.is_none() && !reusable && !recovery { n25_loss_and_send(&params, &approval).await; }
                if reusable || recovery {
                    let state = broker.state.lock();
                    assert!(state.live.attempts.is_empty() && state.live.reservations.is_empty());
                    assert!(!cash_facts.rest_calls.lock().unwrap().iter().any(|path| path == "/orders"));
                }
                if reusable {
                    broker.state.lock().live.controlled.as_mut().unwrap().stop("DEADLINE", false, chrono::Utc::now());
                } else {
                    crate::bot::runtime::live_events::stop_on_lane(&broker, "DEADLINE").unwrap();
                }
                let events = crate::bot::runtime::live_events::prepare_final(&mut broker.state.lock(), true).unwrap();
                crate::bot::runtime::live_events::flush_events(events).unwrap();
                (snapshot, Value::Null)
            }
        };
        Ok::<_, anyhow::Error>((snapshot, preparation))
        })).await;
        let (snapshot, mut preparation) = match result {
            Ok(read) => read,
            Err(error) => {
                assert!(!fault.is_empty(), "unexpected refusal: {error:#}");
                assert!(!Path::new(output).exists(), "a failed read must not publish a receipt");
                if let Some(calls) = &recovery_calls {
                    assert!(!calls.lock().iter().any(|call| call == "SIGN_FORBIDDEN" || call == "WRITE_FORBIDDEN"));
                }
                assert!(!cash_facts.rest_calls.lock().unwrap().iter().any(|path| path == "/orders"));
                println!("R25_RESPONSE={}", json!({"refused":format!("{error:#}")}));
                std::io::stdout().flush().unwrap();
                return;
            }
        };
        assert!(snapshot.complete && snapshot.positions_explained && snapshot.positions.is_empty() && snapshot.open_orders.is_empty());
        if !runtime && !recovery { assert!(!snapshot.claimed_win.is_empty(), "nonempty terminal history, no historical payment proof"); }
        let calls = cash_facts.rpc_calls.lock().unwrap();
        assert!(!calls[before..].iter().any(|method| ["eth_getBlockReceipts", "eth_getCode"].contains(&method.as_str())),
            "current qualification must not invoke old payment prover");
        let mut value = projection(&snapshot, &hashes, started, chrono::Utc::now());
        if capacity.is_some() {
            if operation == "seed" { preparation = seed_receipt.clone().expect("original seed must actually emit Current Q1"); }
            let sha = &preparation["current_takeover_facts_sha256"];
            assert!(sha.as_str().is_some());
            assert!(slot_stats["rpc"].as_u64().unwrap() > 0 && slot_stats["rest"].as_u64().unwrap() > 0);
            value["capacity_slot"] = json!({"operation":operation,"stats":slot_stats,
                "current_takeover_facts":preparation["current_takeover_facts"],"q1_sha256":sha});
            println!("CAP25_SLOT {}", value["capacity_slot"]);
        }
        if reusable || recovery {
            if let Some(calls) = &recovery_calls {
                let calls = calls.lock();
                assert!(!calls.iter().any(|call| call == "SIGN_FORBIDDEN" || call == "WRITE_FORBIDDEN"));
                for hash in &hashes { assert!(calls.iter().any(|call| call == &format!("/orders/{hash}")), "full cold history {hash}"); }
                slot_stats["rpc"] = json!(calls.iter().filter(|call| call.starts_with("RPC:")).count());
                slot_stats["rest"] = json!(calls.iter().filter(|call| call.starts_with('/')).count());
                slot_stats["history_orders"] = json!(hashes.len());
                slot_stats["cache_hits"] = json!(0);
            }
            assert_eq!(signs.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert!(!cash_facts.rest_calls.lock().unwrap().iter().any(|path| path == "/orders"));
            value["reusable_slot"] = json!({"operation":operation,"cash_atoms":snapshot.collateral_atoms.unwrap().to_string(),
                "stats":slot_stats,"transport_rpc":calls.len()-before,
                "transport_rest":cash_facts.rest_calls.lock().unwrap().len()-before_rest,
                "signatures":0,"posts":0,"reserves":0,
                "seed_preparation":seed_receipt});
        }
        if recovery {
            assert!(slot_stats["rpc"].as_u64().unwrap() > 0 && slot_stats["rest"].as_u64().unwrap() > 0);
            let proof = if operation == "seed" { &value["reusable_slot"]["seed_preparation"] } else { &preparation };
            let recovery_requested = if operation == "observe" {
                serde_json::from_str::<Value>(request["frame"].as_str().unwrap()).unwrap()["recovery_input"].is_object()
            } else { wire["manual_restart_1d6a"]["recovery_input"].is_object() };
            if recovery_requested {
                assert!(proof["recovery_result"]["business_facts_sha256"].as_str().is_some());
            } else {
                assert!(proof["current_takeover_facts_sha256"].as_str().is_some());
            }
        }
        if operation != "seed" { value["restart_preparation"] = preparation; }
        value["test_receipt"] = json!({"operation":operation,"opening_claim_cash":if operation == "seed" {Some("0")} else {None}});
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(output).unwrap();
        file.write_all(serde_json::to_string(&value).unwrap().as_bytes()).unwrap();
        println!("R25_RESPONSE={{\"complete\":true}}");
        std::io::stdout().flush().unwrap();
    }
    assert_eq!(operations, ["observe", "verify", "seed"]);
}

async fn n25_runtime_consumers(params: &crate::config::RunParameters, approval: &restart::RestartApproval,
    approved: &Value, hashes: &[String], case: &str, cash_delta: i128, ready_permit: bool) {
    let (source, transport, facts) = restart::current_group_fixture().await;
    let owner = Arc::new(std::sync::Mutex::new(None::<std::sync::Weak<Broker>>));
    let racing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let signs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let trader = restart::n25_on_block(source, {
        let owner = owner.clone(); let racing = racing.clone();
        Arc::new(move || {
            if racing.swap(false, std::sync::atomic::Ordering::SeqCst) {
                owner.lock().unwrap().as_ref().unwrap().upgrade().unwrap().state.lock().live.next_attempt_id += 1;
            }
        })
    }, signs.clone());
    install_restart_entry_context(&trader, params.budget, approval.clone(), hashes);
    let (broker, trader) = r25_seed_broker(trader, params, approval.clone(), approved, "n25-runtime");
    let clock = Arc::new(crate::service::observation::FixtureClock::new(chrono::Utc::now()));
    broker.state.lock().live.controlled.as_mut().unwrap().phase1.clock = clock.clone();
    let broker = Arc::new(broker);
    *owner.lock().unwrap() = Some(Arc::downgrade(&broker));
    live::seed_predict(&broker).await.unwrap();
    let mut core = crate::bot::arbitrage::DecisionCore::phase1(Default::default());
    if case != "current-offsetting" { clock.advance(65_001); }
    let market = super::super::send(&broker, &clock, &facts, &mut core, 1).await;
    let mut ready = if ready_permit && ["current-race", "current-resource"].contains(&case) {
        Some(n25_ready_attempt(&broker, &clock, &mut core).await)
    } else { None };
    facts.round(super::super::resolved(market));
    if case != "current-offsetting" && (!ready_permit || ["current-runtime", "current-mixed"].contains(&case)) {
        broker.settle_resolved(r16_fixture::data(&trader).as_ref()).await.unwrap();
    }
    assert!(broker.state.lock().live.claims.is_empty());
    if ["current-race", "current-resource", "current-offsetting"].contains(&case) {
        let expected;
        if case == "current-race" {
            racing.store(true, std::sync::atomic::Ordering::SeqCst);
            expected = "ACCOUNT_READ_RACE";
        } else if case == "current-resource" {
            // Two closed owners cannot consume one token/claim resource.
            let mut state = broker.state.lock();
            let mut duplicate = state.live.attempts[&1].lock().clone();
            let duplicate_id = state.live.next_attempt_id + 1;
            duplicate.identity.local_attempt_id = duplicate_id;
            state.live.attempts.insert(duplicate_id, Arc::new(parking_lot::Mutex::new(duplicate)));
            let inventory = state.live.net_inventory[&1];
            let generation = state.live.generation[&1];
            let cash = state.live.net_cash[&1];
            state.live.net_inventory.insert(duplicate_id, inventory);
            state.live.generation.insert(duplicate_id, generation);
            state.live.net_cash.insert(duplicate_id, cash);
            facts.pay(77);
            expected = "CLAIM";
        } else {
            use r16_fixture::{RedemptionFixture, RedemptionStage};
            let end = broker.state.lock().live.controlled.as_ref().unwrap().traded[&1].ends_at.unwrap();
            let remaining = (end - clock.now().unwrap().utc).num_milliseconds().max(0) as u64;
            let inventory = broker.state.lock().live.net_inventory[&1];
            facts.script_redemption(RedemptionFixture::for_target(RedemptionStage::Before, 0xcc, inventory));
            let reads = facts.rpc_calls.lock().unwrap().len();
            live::check_runtime_account(&broker, false).await.unwrap();
            assert!(facts.rpc_calls.lock().unwrap().len() > reads, "healthy read actually executed before Ready");
            assert!(broker.state.lock().live.controlled.as_ref().unwrap().account_read.is_some());
            if ready_permit { ready = Some(n25_ready_attempt(&broker, &clock, &mut core).await); }
            assert_eq!(broker.state.lock().live.reservations.values().any(|cash| !cash.is_zero()), ready_permit);
            clock.advance(remaining);
            facts.lag_target(RedemptionFixture::for_target(RedemptionStage::ExtraLegs, 0xcc, inventory), true);
            let closed = live::claims::closed_inventory(&broker.state.lock());
            let (read, _) = live::claims::read_runtime_batch(&broker, broker.taker.as_ref().unwrap().as_ref(), &closed).await;
            let error = read.unwrap_err();
            let lag = error.downcast_ref::<crate::service::predict_fun::account::runtime_claims::PositionLag>().unwrap();
            let proof_error = if ready_permit { "LAG_OWNER_OR_GENERATION" } else { "UNATTRIBUTED_CASH" };
            assert!(matches!(&lag.proof, Some(Err(
                crate::service::predict_fun::account::runtime_claims::CashProofError::Conflict(reason)))
                if *reason == proof_error), "{lag:?}");
            println!("N25_OFFSETTING ready={ready_permit} proof={proof_error} cash_equation_reached=false");
            // Only the no-Ready path reaches the private cash proof. The
            // Ready ownership prerequisite refuses before receipt collection.
            assert_eq!(facts.rpc_calls.lock().unwrap().iter().any(|method| method == "eth_getBlockReceipts"), !ready_permit);
            // The original public consumer intentionally maps a proven conflict
            // to INVENTORY_MISMATCH, not to the private proof diagnostic.
            expected = "INVENTORY_MISMATCH";
        }
        let posts = transport.calls.lock().iter().filter(|path| path.as_str() == "/orders").count();
        let error = live::check_runtime_account(&broker, ready_permit).await.unwrap_err();
        assert!(error.to_string().contains(expected), "case={case}: {error:#}");
        assert!(broker.state.lock().live.claims.is_empty(), "no partial credit");
        assert!(broker.state.lock().live.controlled.as_ref().unwrap().account_read.is_none());
        assert!(broker.state.lock().live.controlled.as_ref().unwrap().control.lock().stop.is_some());
        let signed = signs.load(std::sync::atomic::Ordering::SeqCst);
        let reservations = broker.state.lock().live.reservations.clone();
        if let Some((guard, handle)) = ready { n25_stopped_permit(&broker, &guard, &handle, case); }
        n25_refused_candidate(&broker, &clock).await;
        assert_eq!(signs.load(std::sync::atomic::Ordering::SeqCst), signed);
        assert_eq!(broker.state.lock().live.reservations, reservations);
        assert_eq!(transport.calls.lock().iter().filter(|path| path.as_str() == "/orders").count(), posts);
        println!("N25_RUNTIME_FAULT case={case} error={error:#} no_credit=true new_permits=0 extra_POST=0");
        return;
    }
    facts.pay(77);
    live::check_runtime_account(&broker, ready_permit).await.unwrap();
    assert_eq!(broker.state.lock().live.claims.len(), 1);
    let once = crate::bot::runtime::live_events::state_accounting(&broker.state.lock()).cash;
    live::check_runtime_account(&broker, ready_permit).await.unwrap();
    assert_eq!(broker.state.lock().live.claims.len(), 1);
    assert_eq!(crate::bot::runtime::live_events::state_accounting(&broker.state.lock()).cash, once);
    let ready = if case == "current-mixed" {
        clock.advance(65_001); // Keep both synthetic rounds inside the frozen 300s safety window.
        let market = super::super::send(&broker, &clock, &facts, &mut core, 2).await;
        let ready = if ready_permit { Some(n25_ready_attempt(&broker, &clock, &mut core).await) } else { None };
        facts.round(super::super::resolved(market));
        if !ready_permit { broker.settle_resolved(r16_fixture::data(&trader).as_ref()).await.unwrap(); }
        ready
    } else if ready_permit { Some(n25_ready_attempt(&broker, &clock, &mut core).await) } else { None };
    if case == "current-mixed" { facts.pay(177); }
    let claims = broker.state.lock().live.claims.clone();
    *facts.cash_offset.lock().unwrap() = cash_delta;
    let error = live::check_runtime_account(&broker, ready_permit).await.unwrap_err();
    // Ready has no execution ledger yet: this is a separate prerequisite
    // failure, not evidence that the later cash equation identified a delta.
    let expected = if ready_permit { "LOCAL_ACCOUNTING_UNPROVEN" } else { "ACCOUNT_LEDGER_MISMATCH" };
    assert_eq!(error.to_string(), expected);
    assert_eq!(broker.state.lock().live.claims, claims, "whole read rejects before any claim credit");
    if let Some((guard, handle)) = ready { n25_stopped_permit(&broker, &guard, &handle, case); }
    {
        let state = broker.state.lock();
        assert_eq!(state.live.claims, claims);
        let run = state.live.controlled.as_ref().unwrap();
        assert!(run.account_read.is_none());
        assert!(run.control.lock().stop.is_some());
        assert_eq!(run.options.params, *params);
    }
    let posts = transport.calls.lock().iter().filter(|path| path.as_str() == "/orders").count();
    *facts.cash_offset.lock().unwrap() = 0;
    live::check_runtime_account(&broker, ready_permit).await.ok();
    assert!(broker.state.lock().live.controlled.as_ref().unwrap().control.lock().stop.is_some(),
        "cash later matching does not clear the stop");
    n25_refused_candidate(&broker, &clock).await;
    assert_eq!(transport.calls.lock().iter().filter(|path| path.as_str() == "/orders").count(), posts);
    println!("N25_RUNTIME claim_once=1 duplicate_no_credit=true mixed={} cash_delta_atoms={cash_delta} refusal={expected} cash_equation_reached={} refused_before_credit=true new_permits=0 extra_POST=0", case == "current-mixed", !ready_permit);
}

async fn n25_ready_attempt(broker: &Arc<Broker>, clock: &Arc<crate::service::observation::FixtureClock>,
    core: &mut crate::bot::arbitrage::DecisionCore) -> (LiveCandidateGuard, crate::service::venue::AttemptHandle) {
    use crate::service::venue::{AttemptPhase, AttemptRecord, ControlledSendGuard, OrderIdentity, Submission};
    let (market, book, evaluation) = candidate_tests::evaluate_live_round_with_core(clock, false, 9, core);
    broker.observe(&market, &book);
    live::check_runtime_account(broker, false).await.unwrap();
    let candidate = evaluation.candidate.unwrap();
    assert!(broker.emit_phase1_evaluation(&market, &evaluation.diagnostic, Some(&candidate)));
    let q = crate::service::predict_fun::controlled::quantity_atoms(candidate.gross_shares()).unwrap();
    let cash = crate::service::predict_fun::controlled::cash_at_limit_atoms(q, candidate.limit_price()).unwrap();
    let route = broker.taker.as_ref().unwrap().controlled_route(candidate.token()).unwrap();
    // Same synthetic signed-bound seam as the original sending/clock fixture.
    let hash = format!("0x{}", "d".repeat(64));
    let (handle, id, control, emitter) = {
        let mut state = broker.state.lock();
        let id = live::next_attempt_id(&mut state.live);
        let account = state.live.controlled.as_ref().unwrap().identity.clone();
        let handle = live::reserve_attempt(&mut state.live, AttemptRecord {
            identity: OrderIdentity { local_attempt_id: id, signed_hash: Some(hash.clone()),
                venue_order_id: None, market_id: market.id, token_id: candidate.token().into(),
                side: crate::models::Side::Buy, account },
            request_gross_atoms: q, r0: cash, reserved_sell: U256::ZERO,
            phase: AttemptPhase::Prepared, submission: Submission::NotSubmitted, last_reason: None });
        let run = state.live.controlled.as_mut().unwrap();
        run.pending_candidate.as_mut().unwrap().worst_cash_atoms = cash;
        run.attempt_candidates.insert(id, candidate.candidate_id().into());
        (handle, id, run.control.clone(), run.emitter.clone())
    };
    broker.gate.as_ref().unwrap().reserve(&handle.lock().identity.account, id).unwrap();
    let guard = LiveCandidateGuard::new(control, id, candidate.candidate_id().into(), emitter)
        .bind(broker.state.clone(), candidate.clone(), handle.clone(), route.clone());
    let bound = SignedExecutionBound {
        account: handle.lock().identity.account.clone(), market_id: market.id,
        token_id: candidate.token().into(), route, fee_rate_bps: candidate.fee_rate_bps(),
        request_gross_atoms: q, gross_cash_atoms: cash, max_cash_atoms: cash,
        min_net_shares_atoms: crate::bot::runtime::live_accounting::minimum_net_shares(q, candidate.fee_rate_bps()).unwrap(),
        expiration: clock.now().unwrap().utc.timestamp() + 60, signed_hash: hash };
    guard.check_facts(&bound).unwrap();
    let ack = candidate_tests::ack_next(broker.clone(), false);
    guard.await_durable_ack(&bound).unwrap();
    ack.join().unwrap();
    assert!(guard.is_acked() && guard.may_send() && !guard.was_consumed());
    assert!(guard.binding.is_some() && guard.bound.lock().is_some());
    assert_eq!(broker.state.lock().live.reservations[&id], cash);
    println!("N25_READY accepted=1 reserved=1 signed_bound=1 ack=1 ready=1 attempt={id}");
    (guard, handle)
}

fn n25_stopped_permit(broker: &Broker, guard: &LiveCandidateGuard,
    handle: &crate::service::venue::AttemptHandle, case: &str) {
    use crate::service::venue::{ControlledSendGuard, SendCheckDetail, SendCheckStage, Submission};
    let (reservations, tombstones, records) = {
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        assert!(run.account_read.is_none());
        let control = run.control.lock();
        let stop = control.stop.as_ref().unwrap();
        assert_eq!(stop.reason, "RECONCILIATION_REQUIRED");
        let expected = match case {
            "current-race" => "ACCOUNT_READ_RACE", "current-resource" => "CLAIM_GENERATION",
            "current-offsetting" => "INVENTORY_MISMATCH",
            "current-runtime" | "current-mixed" => "LOCAL_ACCOUNTING_UNPROVEN",
            _ => panic!("unexpected Ready case: {case}"),
        };
        assert_eq!(stop.detail.as_deref(), Some(expected));
        (state.live.reservations.clone(), state.live.tombstones.clone(),
            state.live.attempts.values().map(|record| (record.clone(), record.lock().clone())).collect::<Vec<_>>())
    };
    assert!(guard.may_send(), "Ready established before account invalidation, not a missing context");
    let (mut permit_calls, mut handoffs, mut polls) = (0, 0, 0);
    permit_calls += 1;
    let error = guard.with_send_permit(handle, &mut |record, check_clock| {
        handoffs += 1;
        broker.gate.as_ref().unwrap().with_checked_prepared_attempt(record,
            &mut || check_clock().map_err(|_| crate::service::venue::VenueError::new(
                crate::service::venue::VenueErrorCode::InvalidInput, "controlled_send", "INPUT_CHANGED")),
            &mut || { polls += 1; })?;
        Ok(())
    }).unwrap_err();
    assert_eq!(error.to_string(), "READ_UNAVAILABLE");
    let diagnostic = guard.diagnostic.lock().clone().unwrap();
    assert_eq!(diagnostic.stage, SendCheckStage::SendPermit);
    assert_eq!(diagnostic.detail, SendCheckDetail::ReadUnavailable);
    assert_eq!((permit_calls, handoffs, polls), (1, 0, 0));
    assert!(!guard.was_consumed());
    assert_eq!(handle.lock().submission, Submission::NotSubmitted);
    let state = broker.state.lock();
    assert_eq!(state.live.reservations, reservations);
    assert_eq!(state.live.tombstones, tombstones);
    for (handle, before) in records {
        let after = handle.lock();
        assert_eq!(after.identity, before.identity);
        assert_eq!(after.phase, before.phase);
        assert_eq!(after.submission, before.submission, "including any existing Unknown");
        assert_eq!(after.r0, before.r0);
    }
    println!("N25_SEND_PERMIT case={case} calls={permit_calls} handoff={handoffs} first_poll={polls} typed=SendPermit/ReadUnavailable obligations_preserved=true");
}

async fn n25_refused_candidate(broker: &Broker, clock: &Arc<crate::service::observation::FixtureClock>) {
    let mut core = crate::bot::arbitrage::DecisionCore::phase1(Default::default());
    let (market, book, evaluation) = candidate_tests::evaluate_live_round_with_core(clock, true, 9, &mut core);
    broker.observe(&market, &book);
    let candidate = evaluation.candidate.unwrap();
    assert!(!broker.emit_phase1_evaluation(&market, &evaluation.diagnostic, Some(&candidate)),
        "stopped controller must not publish a new accepted candidate");
    let attempts = broker.state.lock().live.attempts.len();
    let refused = broker.take_live_candidate(crate::bot::runtime::taker::LiveCandidateRequest {
        market: &market, yes_book: &book, candidate: &candidate,
    }).await.err().expect("stopped controller must deny a candidate with no accepted context");
    assert!(refused.to_string().contains("CONTEXT_MISSING"), "{refused:#}");
    assert_eq!(broker.state.lock().live.attempts.len(), attempts, "no new permit after stop");
}

// Exercise nonempty obligations via the original submit/consume paths, never
// by inserting an Unknown record, tombstone or execution ledger by hand.
async fn n25_nonempty_obligations(params: &crate::config::RunParameters, approval: &restart::RestartApproval) {
    use crate::bot::runtime::taker;
    use crate::service::venue::{AttemptPhase, Submission};
    use std::sync::atomic::Ordering;
    for fault in ["abort", "controlled_partial"] {
        let (broker, clock, market, book, candidate, transport, trace) =
            candidate_tests::sending_fixture_with_trace(fault).await;
        {
            let mut state = broker.state.lock();
            let run = state.live.controlled.as_mut().unwrap();
            run.options.params = params.clone();
            run.options.restart_approval = Some(approval.clone());
        }
        let ack = candidate_tests::ack_next(broker.clone(), false);
        let mut operation = Box::pin(broker.take_live_candidate(taker::LiveCandidateRequest {
            market: &market, yes_book: &book, candidate: &candidate }));
        if fault == "abort" {
            assert!(futures_util::poll!(&mut operation).is_pending());
            ack.join().unwrap();
            drop(operation); // Original cancellation boundary preserves Unknown.
        } else {
            assert_eq!(operation.await.unwrap().attempt_id, Some(1));
            ack.join().unwrap();
        }
        let (record, reservations, tombstones, inventory, cash, claims) = {
            let state = broker.state.lock();
            assert_eq!(state.live.attempts.len(), 1);
            let record = state.live.attempts[&1].lock().clone();
            assert!(record.identity.signed_hash.is_some());
            assert!(record.request_gross_atoms > U256::ZERO && record.r0 > U256::ZERO);
            assert!(state.live.reservations[&1] > U256::ZERO);
            assert_eq!(state.live.tombstones.len(), 1);
            assert_eq!(state.live.tombstones[&live::taker_key(market.id, candidate.token(), crate::models::Side::Buy)], 1);
            if fault == "abort" {
                assert_eq!(record.phase, AttemptPhase::MayHaveSubmitted);
                assert_eq!(record.submission, Submission::Unknown);
                assert_eq!(state.live.reservations[&1], record.r0);
            } else {
                assert!(state.live.net_inventory[&1] > U256::ZERO);
                assert!(state.live.net_cash[&1] > U256::ZERO);
            }
            (record, state.live.reservations.clone(), state.live.tombstones.clone(),
                state.live.net_inventory.clone(), state.live.net_cash.clone(), state.live.claims.clone())
        };
        assert_eq!(transport.posts.load(Ordering::SeqCst), 1);
        assert_eq!(transport.signs.load(Ordering::SeqCst), 1);
        // A real account fault, not a manually installed stop. Unknown lacks
        // an execution ledger; the partial fill has a genuine extra position.
        if fault != "abort" { trace.extra_position_atoms.store(1, Ordering::SeqCst); }
        let error = live::check_runtime_account(&broker, true).await.unwrap_err();
        let expected = if fault == "abort" { "LOCAL_ACCOUNTING_UNPROVEN" } else { "ACCOUNT_LEDGER_MISMATCH" };
        assert_eq!(error.to_string(), expected);
        let stop = {
            let state = broker.state.lock();
            let run = state.live.controlled.as_ref().unwrap();
            assert!(run.account_read.is_none());
            assert_eq!(run.options.params, *params);
            let control = run.control.lock();
            let stop = control.stop.as_ref().unwrap();
            assert_eq!(stop.reason, "RECONCILIATION_REQUIRED");
            assert_eq!(stop.detail.as_deref(), Some(expected));
            (stop.reason.clone(), stop.detail.clone())
        };
        n25_refused_candidate(&broker, &clock).await;
        {
            let state = broker.state.lock();
            assert_eq!(state.live.attempts.len(), 1);
            assert_eq!(*state.live.attempts[&1].lock(), record);
            assert_eq!(state.live.reservations, reservations);
            assert_eq!(state.live.tombstones, tombstones);
            assert_eq!(state.live.net_inventory, inventory);
            assert_eq!(state.live.net_cash, cash);
            assert_eq!(state.live.claims, claims);
        }
        if fault == "controlled_partial" {
            trace.extra_position_atoms.store(0, Ordering::SeqCst);
            transport.stage.store(1, Ordering::SeqCst);
            let hash = record.identity.signed_hash.as_ref().unwrap();
            let lane = broker.live_operation_lane().unwrap();
            let _operation = lane.lock().await;
            let late = broker.taker.as_ref().unwrap().execution_snapshot(hash).await.unwrap();
            assert!(late.pages_complete && late.accounting_complete());
            let applied = live::consume_snapshot(&broker, &late).unwrap();
            assert!(applied.net_inventory_delta.unwrap() > U256::ZERO);
            let repeated = live::consume_snapshot(&broker, &late).unwrap();
            assert!(repeated.duplicate);
            assert_eq!(repeated.net_inventory_delta, Some(U256::ZERO));
            let state = broker.state.lock();
            assert_eq!(state.live.attempts.len(), 1);
            assert_eq!(state.live.attempts[&1].lock().identity, record.identity);
            assert_eq!(state.live.attempts[&1].lock().phase, AttemptPhase::Closed);
            assert_eq!(state.live.attempts[&1].lock().request_gross_atoms, record.request_gross_atoms);
            assert_eq!(state.live.attempts[&1].lock().r0, record.r0);
            assert_eq!(state.live.attempts[&1].lock().submission, Submission::Accepted);
            assert_eq!(state.live.net_inventory[&1], record.request_gross_atoms - record.request_gross_atoms / U256::from(100));
            assert!(state.live.net_inventory[&1] > inventory[&1]);
            assert_eq!(state.live.net_cash[&1], record.r0);
            assert_eq!(state.live.reservations[&1], U256::ZERO, "only original proven late fill releases remaining risk");
            assert_eq!(state.live.tombstones, tombstones);
            assert_eq!(state.live.claims, claims);
        }
        {
            let state = broker.state.lock();
            let run = state.live.controlled.as_ref().unwrap();
            assert_eq!(run.options.params, *params);
            let control = run.control.lock();
            let after = control.stop.as_ref().unwrap();
            assert_eq!((&after.reason, &after.detail), (&stop.0, &stop.1));
        }
        assert_eq!(transport.posts.load(Ordering::SeqCst), 1);
        assert_eq!(transport.signs.load(Ordering::SeqCst), 1);
        println!("N25_NONEMPTY fault={fault} attempts=1 tombstones=1 reservation_before_nonzero=true preserved_after_refusal=true late_fill_processed={} duplicate_credit=0 extra_POST=0 error={error:#}", fault == "controlled_partial");
    }
}

async fn n25_loss_and_send(params: &crate::config::RunParameters, approval: &restart::RestartApproval) {
    use crate::bot::runtime::taker;
    use std::sync::atomic::Ordering;
    for equal in [false, true] {
        let (broker, _, market, book, candidate, transport, _) = candidate_tests::sending_fixture_with_trace("terminal").await;
        {
            let mut state = broker.state.lock();
            let run = state.live.controlled.as_mut().unwrap();
            run.options.params = params.clone();
            run.options.restart_approval = Some(approval.clone());
        }
        if equal {
            super::super::r24_apply_loss_fill(&broker, params.loss.to::<u128>() + 2_450_000_000_000_000_000, 0.5);
            assert_eq!(crate::bot::runtime::live_events::state_accounting(&broker.state.lock()).net_pnl,
                Some(crate::bot::runtime::live_accounting::SignedAtoms::negative(params.loss)));
            assert!(broker.state.lock().live.controlled.as_ref().unwrap().loss_latched);
            broker.state.lock().marks.insert("1".into(), 0.9);
            refresh_live_risk(&mut broker.state.lock());
            assert!(broker.state.lock().live.controlled.as_ref().unwrap().loss_latched);
        }
        let ack = if equal { None } else { Some(candidate_tests::ack_next(broker.clone(), false)) };
        let result = broker.take_live_candidate(taker::LiveCandidateRequest { market:&market, yes_book:&book, candidate:&candidate }).await;
        if let Some(ack) = ack { ack.join().unwrap(); }
        assert_eq!(transport.posts.load(Ordering::SeqCst), usize::from(!equal));
        assert!(result.is_ok());
    }
    println!("N25_A3_REAL_SEND healthy_POST=1 equal_POST=0 sticky=true");
}

fn r28_latch_events(loss: u128) {
    use crate::bot::runtime::live_accounting::SignedAtoms;
    use crate::bot::runtime::live_events::{flush_events, prepare_lifecycle, state_accounting};
    use crate::config::run_parameters::startup_equity_loss;

    let (broker, _) = candidate_tests::risk_fixture_with_cash(10_000_004_999_999_999_999);
    let limit = {
        let mut state = broker.state.lock();
        let run = state.live.controlled.as_mut().unwrap();
        let opening = run.account_read.as_ref().unwrap().snapshot.collateral_atoms.unwrap();
        assert_eq!(opening, U256::from(10_000_004_999_999_999_999u128));
        let limit = startup_equity_loss(opening, 2000).unwrap();
        assert_eq!(limit, U256::from(2_000_000_000_000_000_000u128));
        run.options.params.budget = U256::from(9_000_000_000_000_000_000u128);
        run.options.params.loss = limit;
        assert!(run.loss_trigger.is_none() && !run.loss_latched && run.may_add_risk());
        assert!(run.control.lock().stop.is_none());
        assert_eq!(run.emitter.last_seq(), 0);
        limit
    };
    super::super::r24_apply_loss_fill(&broker, loss + 2_450_000_000_000_000_000, 0.5);
    let pnl = SignedAtoms::negative(U256::from(loss));
    let hit = U256::from(loss) >= limit;
    for recovered in [false, true] {
        let mut state = broker.state.lock();
        if recovered {
            state.marks.insert("1".into(), 0.99);
            refresh_live_risk(&mut state);
        }
        let accounting = state_accounting(&state);
        assert_eq!(accounting.status, "COMPLETE");
        assert_eq!(accounting.loss_latched, hit);
        if recovered {
            assert!(!accounting.net_pnl.unwrap().is_negative());
        } else {
            assert_eq!(accounting.net_pnl, Some(pnl));
        }
        let run = state.live.controlled.as_ref().unwrap();
        let stop = run.control.lock().stop.as_ref().map(|stop| stop.reason.clone());
        assert_eq!(stop.as_deref(), hit.then_some("LOSS_LATCH"));
        assert_eq!(run.loss_trigger, hit.then_some(pnl));
        assert_eq!(run.loss_latched, hit);
        assert_eq!(run.must_end(), hit);
        assert_eq!(run.may_add_risk(), !hit);
        let emitter = run.emitter.clone();
        let before = emitter.last_seq();
        // Keep ledger observations distinct from the emitter's own wire frames.
        let ledger = serde_json::json!({
            "loss": loss.to_string(), "limit": limit.to_string(), "recovered": recovered,
            "window": run.options.risk_window_id, "net": accounting.net_pnl.unwrap().to_text(),
            "status": accounting.status, "latched": accounting.loss_latched,
            "trigger": run.loss_trigger.map(|value| value.to_text()), "stop": stop,
            "end": run.must_end(), "may_add": run.may_add_risk(), "before": before,
        });
        let events = prepare_lifecycle(&mut state).unwrap();
        assert_eq!(events.len(), if hit && !recovered { 2 } else { 0 });
        drop(state);
        flush_events(events).unwrap();
        assert!(!emitter.output_failed());
        assert_eq!(emitter.last_seq(), if hit { 2 } else { 0 });
        println!("R28_LEDGER {ledger} after={}", emitter.last_seq());
        if !hit {
            break;
        }
    }
}

#[test]
fn r28_latch_events_below() {
    r28_latch_events(1_999_999_999_999_999_999);
}

#[test]
fn r28_latch_events_equal() {
    r28_latch_events(2_000_000_000_000_000_000);
}

#[test]
fn r28_latch_events_above() {
    r28_latch_events(2_000_000_000_000_000_001);
}

// Money mirrors only: no restart authorization, signing or send path.
fn r28_capped_parameters(opening: U256) -> crate::config::RunParameters {
    use crate::config::run_parameters::{startup_equity_loss, RunParameters, StartupEquityIntent};
    let mut public = serde_json::json!({
        "controlled_run": {"budget_usdt": 9, "operations_mode": "supervised",
            "duration_seconds": 3600, "loss_policy": "startup_equity_percent_v1", "max_loss_bps": 2000},
        "strategies": {"btc_arb": {"order_usd": 1}, "limits": {
            "max_order_usd": 1, "max_market_usd": 1, "max_total_usd": 6}}
    });
    let intent = StartupEquityIntent::from_raw(&public.to_string()).unwrap();
    let loss = startup_equity_loss(opening, intent.bps).unwrap();
    let one = U256::from(1_000_000_000_000_000_000u128);
    assert_eq!(loss, one * U256::from(2));
    public["strategies"]["limits"]["max_loss_usd"] = 2.into();
    public["manual_restart_1d6a"] = serde_json::json!({
        "schema_version": "btc5m-manual-restart/2", "cash_atoms": opening.to_string(),
        "budget_atoms": intent.budget.to_string(), "remaining_loss_atoms": loss.to_string(),
        "operations_mode": intent.operations_mode, "duration_seconds": intent.duration_seconds,
        "loss_policy": "startup_equity_percent_v1", "max_loss_bps": intent.bps
    });
    let params = RunParameters::from_raw(&public.to_string()).unwrap();
    assert_eq!(params, RunParameters { budget: intent.budget, target: intent.target,
        order: intent.order, market: intent.market, total: intent.total, loss });
    assert!(params.target > U256::ZERO && params.ordered() && params.budget <= opening);
    assert_eq!((params.target, params.order, params.market), (one, one, one));
    assert_eq!((params.total, params.budget), (one * U256::from(6), one * U256::from(9)));
    params
}

fn r28_capped_protection(last_fee: u128, expected_loss: u128) {
    use crate::bot::runtime::live_accounting::{self as ledger, SignedAtoms};
    use crate::bot::runtime::live_events::{flush_events, prepare_lifecycle, state_accounting};
    use crate::models::Side;
    use crate::service::venue::{Accounting, AttemptPhase, AttemptRecord, Closure, ExecutionSnapshot,
        Field, OrderIdentity, Quantity, QuantityClass, Submission};

    const OPENING: u128 = 10_000_004_999_999_999_999;
    let (broker, _) = candidate_tests::risk_fixture_with_cash(OPENING);
    let mut state = broker.state.lock();
    let run = state.live.controlled.as_mut().unwrap();
    let mut account = run.account_read.as_ref().unwrap().snapshot.clone();
    let opening = account.collateral_atoms.unwrap();
    assert_eq!(opening, U256::from(OPENING));
    let params = r28_capped_parameters(opening);
    run.options.params = params;
    let now = run.phase1.clock.now().unwrap();
    let unit = U256::from(1_000_000_000_000_000_000u128);
    let gross = U256::from(2) * unit;
    let price = unit / U256::from(2);
    let cash = gross * price / unit;
    let expected_cost = U256::from(5) * unit;
    let r0 = ledger::controlled_buy_max_cash(cash);
    assert_eq!(r0, params.target);
    assert!(r0 >= U256::from(ledger::MIN_ORDER_ATOMS) && r0 <= params.order);
    let mut value = U256::ZERO;
    let mut recovered_value = U256::ZERO;
    for market in 1..=5u64 {
        let token = market.to_string();
        let run = state.live.controlled.as_ref().unwrap();
        assert_eq!(run.options.params, params);
        assert!(run.may_add_risk() && !run.loss_latched && run.loss_trigger.is_none());
        assert!(run.control.lock().stop.is_none());
        assert_eq!(run.emitter.last_seq(), 0);
        let spent = cash * U256::from(market - 1);
        let official = run.account_read.as_ref().unwrap().snapshot.collateral_atoms.unwrap();
        assert_eq!(official, opening - spent);
        let prior = ledger::risk_exposure(&state.live).unwrap();
        assert_eq!((prior.cost, prior.reserved), (spent, U256::ZERO));
        assert!(!prior.markets.contains_key(&market) && r0 <= params.market);
        assert!(spent + r0 <= params.total && spent + r0 <= params.budget && r0 <= official);
        // A bounded share fee, not a cash surcharge. Only the last fill varies.
        let fee = U256::from(if market == 5 { last_fee } else { 80_000_000_000_000_000 });
        let net = gross - fee;
        assert!(net >= ledger::minimum_net_shares(gross, 500).unwrap());
        let id = live::next_attempt_id(&mut state.live);
        assert_eq!(id, market);
        let identity = OrderIdentity { local_attempt_id: id, signed_hash: None, venue_order_id: None,
            market_id: market, token_id: token.clone(), side: Side::Buy, account: account.identity.clone() };
        let handle = live::reserve_attempt(&mut state.live, AttemptRecord {
            identity: identity.clone(), request_gross_atoms: gross, r0, reserved_sell: U256::ZERO,
            phase: AttemptPhase::MayHaveSubmitted, submission: Submission::Accepted, last_reason: None });
        let pending = ledger::risk_exposure(&state.live).unwrap();
        assert_eq!(state.live.reservations[&id], r0);
        assert_eq!((pending.cost, pending.reserved), (spent, r0));
        assert_eq!(pending.markets[&market], (U256::ZERO, r0));
        state.marks.insert(token.clone(), 0.3125);
        state.live.controlled.as_mut().unwrap().mark_receipts.insert(token.clone(), now);
        let fill = ExecutionSnapshot {
            identity, submission: Submission::Accepted,
            quantity: Quantity::Known { gross_q_atoms: gross, class: QuantityClass::Full },
            accounting: Accounting { gross_cash: Field::Known(cash), collateral_fee: Field::Known(U256::ZERO),
                share_fee: Field::Known(fee), net_cash: Field::Known(cash),
                net_inventory: Field::Known(net), vwap: Field::Known(price) },
            accounting_gross_q: Some(gross), generation: 1, pages_complete: true,
            closure: Closure::Final { final_gross_q: gross, evidence: "synthetic-full".into() },
            gross_q_before: gross, gross_q_after: gross, observed_at: now.utc,
            source: "offline-capped-buy".into(), tx_hash: None,
        };
        let applied = live::apply_snapshot_detailed(&mut state, &fill).unwrap();
        assert!(applied.applied && handle.lock().phase == AttemptPhase::Closed);
        assert_eq!(state.live.applied_q[&id], gross);
        assert_eq!(state.live.applied_cash[&id], cash);
        assert!(matches!(fill.accounting.vwap, Field::Known(v) if v * state.live.applied_q[&id] == cash * unit));
        assert_eq!(state.live.applied_collateral_fee[&id], U256::ZERO);
        assert_eq!(state.live.applied_share_fee[&id], fee);
        assert_eq!((state.live.net_cash[&id], state.live.net_inventory[&id]), (cash, net));
        assert_eq!(state.live.reservations[&id], U256::ZERO);
        let closed = ledger::risk_exposure(&state.live).unwrap();
        assert_eq!(closed.markets[&market], (cash, U256::ZERO));
        assert_eq!((closed.cost, closed.reserved), (spent + cash, U256::ZERO));
        assert!(closed.cost + closed.reserved < params.total);
        account.positions.push((token, net));
        account.collateral_atoms = Some(opening - closed.cost);
        let receipt = account_receipt(&state).unwrap();
        record_account_read(&mut state, &account, receipt).unwrap();
        // Exact per-position floors at 5/16, then 3/4, independent of the float projection.
        value += net * U256::from(5) / U256::from(16);
        recovered_value += net * U256::from(3) / U256::from(4);
        let book = state_accounting(&state);
        assert_eq!(book.status, "COMPLETE");
        assert_eq!(book.net_pnl, SignedAtoms::checked_sub(value, closed.cost));
        assert_eq!(book.cash, Some(params.budget - closed.cost));
        assert_eq!(book.available, book.cash);
        println!("CAP_FILL {id} {gross} {price} {cash} {fee} {net} {r0} {} {} {} {}",
            pending.reserved, closed.reserved, closed.cost, book.net_pnl.unwrap().to_text());
    }
    drop(state);
    let first = SignedAtoms::negative(U256::from(expected_loss));
    let hit = U256::from(expected_loss) >= params.loss;
    for recovered in [false, true] {
        let mut state = broker.state.lock();
        if recovered {
            for mark in state.marks.values_mut() { *mark = 0.75; }
            refresh_live_risk(&mut state);
            assert!(recovered_value > expected_cost);
            value = recovered_value;
        }
        let book = state_accounting(&state);
        assert_eq!((book.status.as_str(), book.reason.as_str()), ("COMPLETE", "NONE"));
        assert_eq!(book.cash, Some(params.budget - expected_cost));
        assert_eq!(book.available, book.cash);
        assert_eq!((book.reserved, book.cost), (Some(U256::ZERO), Some(expected_cost)));
        assert_eq!(book.realized, Some(SignedAtoms::zero()));
        assert_eq!(book.unrealized, SignedAtoms::checked_sub(value, expected_cost));
        assert_eq!(book.net_pnl, book.unrealized);
        assert_eq!(book.nav, Some(SignedAtoms::positive(params.budget - expected_cost + value)));
        if !recovered { assert_eq!(book.net_pnl, Some(first)); }
        let run = state.live.controlled.as_ref().unwrap();
        assert_eq!(run.loss_trigger, hit.then_some(first));
        assert_eq!((book.loss_latched, run.loss_latched), (hit, hit));
        assert_eq!((run.must_end(), run.may_add_risk()), (hit, !hit));
        let stop = run.control.lock().stop.as_ref().map(|stop| stop.reason.clone());
        assert_eq!(stop.as_deref(), hit.then_some("LOSS_LATCH"));
        let emitter = run.emitter.clone();
        let observation = serde_json::json!({
            "opening": opening.to_string(), "budget": params.budget.to_string(), "bps": 2000,
            "target": params.target.to_string(), "order": params.order.to_string(),
            "market": params.market.to_string(), "total": params.total.to_string(),
            "limit": params.loss.to_string(), "window": run.options.risk_window_id,
            "time": now.utc.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "book": book.to_json(), "before": emitter.last_seq(), "recovered": recovered,
            "trigger": run.loss_trigger.map(|v| v.to_text()), "stop": stop,
            "end": run.must_end(), "may_add": run.may_add_risk()
        });
        println!("CAP_BOOK {observation}");
        let events = prepare_lifecycle(&mut state).unwrap();
        assert_eq!(events.len(), if hit && !recovered { 2 } else { 0 });
        drop(state);
        flush_events(events).unwrap();
        assert!(!emitter.output_failed());
        assert_eq!(emitter.last_seq(), if hit { 2 } else { 0 });
        println!("CAP_END {}", emitter.last_seq());
        if !hit { break; }
    }
}

#[test]
fn r28_capped_protection_below() {
    r28_capped_protection(79_999_999_999_999_996, 1_999_999_999_999_999_999);
}

#[test]
fn r28_capped_protection_equal() {
    r28_capped_protection(80_000_000_000_000_000, 2_000_000_000_000_000_000);
}

#[test]
fn r28_capped_protection_above() {
    r28_capped_protection(80_000_000_000_000_001, 2_000_000_000_000_000_001);
}

// Ordinary controlled account only. The venue supplies observations, never ledger state.
#[tokio::test]
async fn r28_nonincident_bound_payout_component() {
    use crate::bot::runtime::{live_accounting, live_events, paper};
    use crate::models::{PlannedOrder, Side, VenueId};
    use crate::service::venue::{
        AccountSnapshot, AttemptHandle, AttemptPhase, BoundClaimEvidence, ControlledSendGuard,
        ExecutionSnapshot, MarketData, OrderTicket, OrderVenue, RuntimeAccountObservation,
        RuntimeClaimInventory, Submission,
    };
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering::SeqCst}};

    struct PayoutRead {
        owner: RuntimeClaimInventory,
        observation: RuntimeAccountObservation,
        reads: AtomicUsize,
        fences: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl OrderVenue for PayoutRead {
        fn id(&self) -> VenueId { VenueId::PredictFun }

        async fn runtime_account_observation(&self, closed: &[RuntimeClaimInventory])
            -> anyhow::Result<RuntimeAccountObservation> {
            assert_eq!(closed, std::slice::from_ref(&self.owner));
            let index = self.reads.fetch_add(1, SeqCst);
            assert_eq!(self.fences.load(SeqCst), index);
            println!("PAYOUT_READ {index} rows={}", self.observation.bound_claims.len());
            Ok(self.observation.clone())
        }

        fn with_runtime_claim_read_fence(&self, closed: &[RuntimeClaimInventory],
            commit: &mut dyn FnMut() -> anyhow::Result<()>) -> anyhow::Result<()> {
            assert_eq!(closed, std::slice::from_ref(&self.owner));
            assert_eq!(self.fences.fetch_add(1, SeqCst) + 1, self.reads.load(SeqCst));
            commit()
        }

        async fn place(&self, _: &PlannedOrder, _: u64, _: bool) -> anyhow::Result<OrderTicket> {
            panic!("unexpected order")
        }
        async fn place_controlled_tracked(&self, _: &PlannedOrder, _: u64, _: bool,
            _: AttemptHandle, _: &dyn ControlledSendGuard) -> anyhow::Result<OrderTicket> {
            panic!("unexpected controlled order")
        }
        async fn execution_snapshot(&self, _: &str) -> anyhow::Result<ExecutionSnapshot> {
            panic!("unexpected execution read")
        }
        async fn account_snapshot(&self) -> anyhow::Result<AccountSnapshot> {
            panic!("unexpected unbound read")
        }
    }

    const UNIT: u128 = 1_000_000_000_000_000_000;
    let cost = U256::from(2 * UNIT);
    let net = U256::from(49 * UNIT / 10);
    let opening = U256::from(100 * UNIT);
    for case in ["valid", "duplicate", "cash", "quantity", "identity"] {
        let (mut broker, data) = candidate_tests::official_result_fixture(1.0);
        let market = data.market(1).await.unwrap();
        assert_eq!(market.id, 1);
        assert_eq!((market.yes_token.as_str(), market.no_token.as_str()), ("1", "88"));
        let (owner, mut snapshot, budget) = {
            let state = broker.state.lock();
            let run = state.live.controlled.as_ref().unwrap();
            assert!(run.options.restart_approval.is_none() && run.r22_wait.is_none());
            assert!(run.seed_anchor.is_none() && run.cash_anchor.is_none());
            assert!(run.control.lock().stop.is_none() && run.cash_wait.is_none());
            assert!(state.live.claims.is_empty() && state.live.pending_claims.is_empty());
            assert!(run.attempt_outcomes.is_empty());
            assert_eq!(run.traded.len(), 1);
            let original = &run.traded[&market.id];
            assert_eq!(original.yes_token, market.yes_token);
            assert_eq!(original.no_token, market.no_token);
            assert_eq!(state.live.attempts.len(), 1);
            let (&id, handle) = state.live.attempts.iter().next().unwrap();
            let record = handle.lock().clone();
            assert_eq!(record.phase, AttemptPhase::Closed);
            assert_eq!(record.submission, Submission::Accepted);
            assert_eq!(record.identity.local_attempt_id, id);
            assert_eq!(record.identity.account, run.identity);
            assert_eq!(record.identity.market_id, market.id);
            assert_eq!(record.identity.token_id, market.yes_token);
            assert_eq!(record.identity.side, Side::Buy);
            assert_eq!(state.live.generation[&id], 1);
            assert_eq!(state.live.reservations[&id], U256::ZERO);
            assert_eq!(state.live.applied_q[&id], U256::from(5 * UNIT));
            assert_eq!(state.live.net_inventory[&id], net);
            assert_eq!(state.live.net_cash[&id], cost);
            let baseline = state.live.baseline.clone().unwrap();
            assert_eq!(baseline.identity, run.identity);
            assert_eq!(baseline.collateral_atoms, Some(opening));
            assert!(baseline.positions.is_empty() && baseline.open_orders.is_empty());
            assert!(baseline.settled_zero.is_empty() && baseline.claimed_win.is_empty());
            assert_eq!(run.account_read.as_ref().unwrap().snapshot.collateral_atoms, Some(opening - cost));
            let (round, result, prices, closed, _, rows) = live_accounting::official_plan(
                &state, &market, false, run.phase1.clock.now().unwrap().utc).unwrap();
            assert_eq!(round, paper::RoundIdentity::Match);
            assert_eq!(result, paper::Settlement::Confirmed);
            assert_eq!(prices, Some((100.0, 101.0)));
            assert!(closed);
            assert_eq!(rows, vec![(id, market.yes_token.clone(), "CASH_PENDING", Some(1.0), Some(net))]);
            let owner = RuntimeClaimInventory { identity: record.identity, execution_generation: 1,
                validated_read_generation: 1, inventory_atoms: net };
            (owner, baseline, run.options.params.budget)
        };
        let id = owner.identity.local_attempt_id;
        snapshot.collateral_atoms = Some(opening - cost + net);
        let claim = BoundClaimEvidence {
            identity: owner.identity.clone(), execution_generation: owner.execution_generation,
            yes_token: market.yes_token.clone(), no_token: market.no_token.clone(),
            inventory_atoms: net, claim_atoms: net, payout_millionths: 1_000_000,
        };
        let mut bound_claims = vec![claim.clone()];
        // Keep the token owner unique; identity changes only the complementary token.
        let rejection = match case {
            "valid" => None,
            "duplicate" => { bound_claims.push(claim); Some("CASH_CONFLICT") }
            "cash" => { bound_claims[0].claim_atoms += U256::from(1); Some("CASH_CONFLICT") }
            "quantity" => { bound_claims[0].inventory_atoms += U256::from(1); Some("CASH_CONFLICT") }
            "identity" => { bound_claims[0].no_token = "89".into(); Some("CLAIM_IDENTITY") }
            _ => unreachable!(),
        };
        let venue = Arc::new(PayoutRead { owner, observation: RuntimeAccountObservation {
            snapshot, bound_claims }, reads: AtomicUsize::new(0), fences: AtomicUsize::new(0) });
        broker.taker = Some(venue.clone());
        let lane = broker.live_operation_lane().unwrap();
        let _operation = lane.lock().await;
        let before = budget - cost;
        assert_eq!(live_events::state_accounting(&broker.state.lock()).cash, Some(before));
        println!("PAYOUT {case} id={id} net={net} before={before}");
        let first = Box::pin(live::check_runtime_account(&broker, false)).await;
        assert_eq!(venue.reads.load(SeqCst), 1);
        if let Some(code) = rejection {
            let error = first.unwrap_err().to_string();
            assert_eq!(error, code);
            assert_eq!(venue.fences.load(SeqCst), 0);
            let state = broker.state.lock();
            let run = state.live.controlled.as_ref().unwrap();
            assert!(run.account_read.is_none() && run.attempt_outcomes.is_empty());
            assert!(state.live.claims.is_empty() && state.live.pending_claims.is_empty());
            assert_eq!(state.live.net_cash[&id], cost);
            assert_eq!(state.live.net_inventory[&id], net);
            assert_eq!(state.live.reservations[&id], U256::ZERO);
            let accounting = live_events::state_accounting(&state);
            assert_eq!((accounting.cash, accounting.available), (None, None));
            let window = live_accounting::project_window(
                &live_accounting::StateFacts { state: &state.live },
                &crate::bot::runtime::live_control::fresh_marks(&state),
                None,
            );
            assert_eq!(window.cash, before);
            assert!(!run.may_add_risk());
            let control = run.control.lock();
            let stop = control.stop.as_ref().unwrap();
            assert_eq!(stop.reason, "RECONCILIATION_REQUIRED");
            assert!(stop.takeover_required);
            assert_eq!(stop.detail.as_deref(), Some(code));
            println!("PAYOUT_OK {case} {error} no_commit");
            continue;
        }
        first.unwrap();
        assert_eq!(venue.fences.load(SeqCst), 1);
        let check_pending = |installed: bool| {
            let state = broker.state.lock();
            let run = state.live.controlled.as_ref().unwrap();
            assert_eq!(run.account_read.as_ref().unwrap().snapshot, venue.observation.snapshot);
            assert_eq!(state.live.pending_claims.len(), 1);
            assert_eq!(state.live.pending_claims[&id], (net, net));
            assert!(state.live.claims.is_empty());
            assert_eq!(live_events::state_accounting(&state).cash, Some(before));
            assert_eq!(run.control.lock().stop.as_ref().unwrap().reason, "CASH_PENDING");
            assert_eq!(run.attempt_outcomes.len(), usize::from(installed));
            if installed {
                let outcome = &run.attempt_outcomes[&id];
                assert_eq!(outcome.position_net_atoms, net);
                assert_eq!(outcome.claim_value_atoms, Some(net));
                assert!(!outcome.cash_confirmed);
            }
            println!("PAYOUT_PENDING installed={installed}");
        };
        check_pending(false);
        let events = live_accounting::apply_official_result(&mut broker.state.lock(), &market,
            false, false).unwrap().unwrap();
        live_events::flush_events(events).unwrap();
        check_pending(true);
        for count in [2, 3] {
            Box::pin(live::check_runtime_account(&broker, false)).await.unwrap();
            assert_eq!(venue.reads.load(SeqCst), count);
            assert_eq!(venue.fences.load(SeqCst), count);
            let state = broker.state.lock();
            let run = state.live.controlled.as_ref().unwrap();
            let read = run.account_read.as_ref().unwrap();
            assert_eq!(read.snapshot, venue.observation.snapshot);
            assert_eq!(read.generations, state.live.generation);
            assert_eq!(read.next_attempt_id, state.live.next_attempt_id);
            assert!(state.live.pending_claims.is_empty());
            assert_eq!(state.live.claims.len(), 1);
            assert_eq!(state.live.claims[&id], (net, net));
            assert_eq!(run.attempt_outcomes.len(), 1);
            assert!(run.attempt_outcomes[&id].cash_confirmed);
            assert!(run.cash_wait.is_none() && run.control.lock().stop.is_none());
            let cash = live_events::state_accounting(&state).cash.unwrap();
            assert_eq!(cash, before + net);
            println!("PAYOUT_BOOKED {count} cash={cash}");
        }
        println!("PAYOUT_OK {case} promoted_once");
    }
}
