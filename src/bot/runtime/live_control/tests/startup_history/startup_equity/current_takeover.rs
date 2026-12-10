//! Current qualification via original raw synthetic transport and consumers.
use super::*;

use restart::n25_fault_trader;

#[tokio::test]
#[ignore = "isolated Python original-entry test"]
async fn n25_entry_native_probe() {
    let case = std::env::var("N25_RUNTIME_CASE").unwrap_or_else(|_| "current".into());
    let ready_permit = case.starts_with("current-ready-");
    let case = case.replacen("current-ready-", "current-", 1);
    let reusable = case.starts_with("current-reusable");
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
        let (source, entry, facts, hashes) = crate::service::predict_fun::account::runtime_claims::b25_entry_fixture().await;
        (source, entry, facts, hashes.to_vec())
    };
    if reusable || std::env::var("RR26_REPLAY_TEST_HISTORY").as_deref() == Ok("1") {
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
                &source, &hashes, i8::try_from(delta).unwrap())
        } else { n25_fault_trader(&source, &hashes, fault) };
        let trader = if reusable && !fault.is_empty() { n25_fault_trader(&trader, &hashes, fault) } else { trader };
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
