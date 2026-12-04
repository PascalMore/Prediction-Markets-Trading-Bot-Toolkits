//! Current qualification via original raw synthetic transport and consumers.
use super::*;

use restart::n25_fault_trader;

#[tokio::test]
#[ignore = "isolated Python original-entry test"]
async fn n25_entry_native_probe() {
    let case = std::env::var("N25_RUNTIME_CASE").unwrap_or_else(|_| "current".into());
    let runtime = case != "current";
    let (source, entry, cash_facts, hashes) = if runtime {
        let (source, _, facts) = restart::current_group_fixture().await;
        (source, Value::Null, facts, (10000..10022).map(|index| format!("0x{index:064x}")).collect())
    } else {
        let (source, entry, facts, hashes) = crate::service::predict_fun::account::runtime_claims::b25_entry_fixture().await;
        (source, entry, facts, hashes.to_vec())
    };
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
        let trader = n25_fault_trader(&source, &hashes, fault);
        let before = cash_facts.rpc_calls.lock().unwrap().len();
        let result: anyhow::Result<_> = async {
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
            for delta in [-1, 1] {
                let broken = crate::service::predict_fun::account::startup_history_tests::r25_cash_drift_trader(&source, &hashes, delta);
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
                if runtime { n25_runtime_consumers(&params, &approval, approved, &hashes, &case).await; }
                n25_loss_and_send(&params, &approval).await;
                crate::bot::runtime::live_events::stop_on_lane(&broker, "DEADLINE").unwrap();
                let events = crate::bot::runtime::live_events::prepare_final(&mut broker.state.lock(), true).unwrap();
                crate::bot::runtime::live_events::flush_events(events).unwrap();
                (snapshot, Value::Null)
            }
        };
        Ok((snapshot, preparation))
        }.await;
        let (snapshot, preparation) = match result {
            Ok(read) => read,
            Err(error) => {
                assert!(!fault.is_empty(), "unexpected refusal: {error:#}");
                assert!(!Path::new(output).exists(), "a failed read must not publish a receipt");
                assert!(!cash_facts.rest_calls.lock().unwrap().iter().any(|path| path == "/orders"));
                println!("R25_RESPONSE={}", json!({"refused":format!("{error:#}")}));
                std::io::stdout().flush().unwrap();
                return;
            }
        };
        assert!(snapshot.complete && snapshot.positions_explained && snapshot.positions.is_empty() && snapshot.open_orders.is_empty());
        if !runtime { assert!(!snapshot.claimed_win.is_empty(), "nonempty terminal history, no historical payment proof"); }
        let calls = cash_facts.rpc_calls.lock().unwrap();
        assert!(!calls[before..].iter().any(|method| ["eth_getBlockReceipts", "eth_getCode"].contains(&method.as_str())),
            "current qualification must not invoke old payment prover");
        let mut value = projection(&snapshot, &hashes, started, chrono::Utc::now());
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
    approved: &Value, hashes: &[String], case: &str) {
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
    facts.round(super::super::resolved(market));
    if case != "current-offsetting" {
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
            duplicate.identity.local_attempt_id = 2;
            state.live.attempts.insert(2, Arc::new(parking_lot::Mutex::new(duplicate)));
            let inventory = state.live.net_inventory[&1];
            let generation = state.live.generation[&1];
            let cash = state.live.net_cash[&1];
            state.live.net_inventory.insert(2, inventory);
            state.live.generation.insert(2, generation);
            state.live.net_cash.insert(2, cash);
            facts.pay(77);
            expected = "CLAIM";
        } else {
            use r16_fixture::{RedemptionFixture, RedemptionStage};
            let end = broker.state.lock().live.controlled.as_ref().unwrap().traded[&1].ends_at.unwrap();
            let remaining = (end - clock.now().unwrap().utc).num_milliseconds().max(0) as u64;
            clock.advance(remaining);
            let inventory = broker.state.lock().live.net_inventory[&1];
            facts.script_redemption(RedemptionFixture::for_target(RedemptionStage::Before, 0xcc, inventory));
            live::check_runtime_account(&broker, false).await.unwrap();
            facts.lag_target(RedemptionFixture::for_target(RedemptionStage::ExtraLegs, 0xcc, inventory), true);
            let closed = live::claims::closed_inventory(&broker.state.lock());
            let (read, _) = live::claims::read_runtime_batch(&broker, broker.taker.as_ref().unwrap().as_ref(), &closed).await;
            let error = read.unwrap_err();
            let lag = error.downcast_ref::<crate::service::predict_fun::account::runtime_claims::PositionLag>().unwrap();
            assert!(format!("{:?}", lag.proof).contains("UNATTRIBUTED_CASH"), "{lag:?}");
            assert!(facts.rpc_calls.lock().unwrap().iter().any(|method| method == "eth_getBlockReceipts"));
            // The original public consumer intentionally maps a proven conflict
            // to INVENTORY_MISMATCH, not to the private proof diagnostic.
            expected = "INVENTORY_MISMATCH";
        }
        let posts = transport.calls.lock().iter().filter(|path| path.as_str() == "/orders").count();
        let error = live::check_runtime_account(&broker, false).await.unwrap_err();
        assert!(error.to_string().contains(expected), "case={case}: {error:#}");
        assert!(broker.state.lock().live.claims.is_empty(), "no partial credit");
        assert!(broker.state.lock().live.controlled.as_ref().unwrap().account_read.is_none());
        assert!(broker.state.lock().live.controlled.as_ref().unwrap().control.lock().stop.is_some());
        let signed = signs.load(std::sync::atomic::Ordering::SeqCst);
        let reservations = broker.state.lock().live.reservations.clone();
        n25_refused_candidate(&broker, &clock).await;
        assert_eq!(signs.load(std::sync::atomic::Ordering::SeqCst), signed);
        assert_eq!(broker.state.lock().live.reservations, reservations);
        assert_eq!(transport.calls.lock().iter().filter(|path| path.as_str() == "/orders").count(), posts);
        println!("N25_RUNTIME_FAULT case={case} error={error:#} no_credit=true new_permits=0 extra_POST=0");
        return;
    }
    facts.pay(77);
    live::check_runtime_account(&broker, false).await.unwrap();
    assert_eq!(broker.state.lock().live.claims.len(), 1);
    let once = crate::bot::runtime::live_events::state_accounting(&broker.state.lock()).cash;
    live::check_runtime_account(&broker, false).await.unwrap();
    assert_eq!(broker.state.lock().live.claims.len(), 1);
    assert_eq!(crate::bot::runtime::live_events::state_accounting(&broker.state.lock()).cash, once);
    if case == "current-mixed" {
        clock.advance(65_001); // Keep both synthetic rounds inside the frozen 300s safety window.
        let market = super::super::send(&broker, &clock, &facts, &mut core, 2).await;
        facts.round(super::super::resolved(market));
        broker.settle_resolved(r16_fixture::data(&trader).as_ref()).await.unwrap();
        facts.pay(177);
    }
    let claims = broker.state.lock().live.claims.clone();
    for delta in [-1, 1] {
        *facts.cash_offset.lock().unwrap() = delta;
        let error = live::check_runtime_account(&broker, false).await.unwrap_err();
        assert!(error.to_string().contains("ACCOUNT_LEDGER_MISMATCH"), "{error:#}");
        assert_eq!(broker.state.lock().live.claims, claims, "whole read rejects before any claim credit");
    }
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
    live::check_runtime_account(&broker, false).await.ok();
    assert!(broker.state.lock().live.controlled.as_ref().unwrap().control.lock().stop.is_some(),
        "cash later matching does not clear the stop");
    n25_refused_candidate(&broker, &clock).await;
    assert_eq!(transport.calls.lock().iter().filter(|path| path.as_str() == "/orders").count(), posts);
    println!("N25_RUNTIME claim_once=1 duplicate_no_credit=true mixed={} cash_delta_atoms=[-1,1] refused_before_credit=true new_permits=0 extra_POST=0", case == "current-mixed");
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
