//! R18 exercises the original seed/account lane, never an injected eligibility flag.
#[path = "startup_history/startup_equity.rs"]
mod startup_equity;
use super::*;
use crate::bot::runtime::live;
use crate::service::observation::{Clock, FixtureClock};
use crate::service::predict_fun::account::startup_history_tests::{group_fixture, GroupTransport};
use crate::service::predict_fun::account::startup_history_tests::{
    history_fixture, HistoryTransport,
};
use crate::service::predict_fun::controlled::r16_fixture;
use crate::service::predict_fun::PredictFunTrader;
use crate::service::venue::{OrderVenue, TradableMarket};

async fn fixture(
    mode: &'static str,
) -> (
    Broker,
    Arc<FixtureClock>,
    Arc<PredictFunTrader>,
    Arc<HistoryTransport>,
) {
    let (trader, transport, _) = history_fixture(mode).await;
    let (mut broker, clock) = candidate_tests::risk_fixture();
    let budget = match mode {
        "history_claimed_win" => 85_480_000_000_000_000_000u128,
        "history_claimed_tie" => 90_430_000_000_000_000_000u128,
        _ => 95_380_000_000_000_000_000u128,
    };
    broker.identity = Some(trader.identity());
    broker.gate = Some(trader.gate.clone());
    let trader = Arc::new(trader);
    broker.taker = Some(trader.clone());
    broker.limit = Some(trader.clone());
    {
        let mut state = broker.state.lock();
        state.live.baseline = None;
        let run = state.live.controlled.as_mut().unwrap();
        run.identity = trader.identity();
        run.options.params.budget = U256::from(budget);
        run.options.gas_policy.payer_address = trader.identity().signer_address;
        run.account_read = None;
    }
    (broker, clock, trader, transport)
}

/// Test-binary subprocess seam, not a production executable or release pin.
/// The Python entry supplies the exact prepared public file. Only transport DTOs
/// come from the existing fixture; account/history/approval/seed are real.
#[tokio::test]
#[ignore = "invoked only by the isolated Python restart entry test"]
async fn r24_entry_native_probe() {
    use crate::service::predict_fun::account::startup_history_tests::history_fixture;
    use serde_json::{json, Value};
    use std::io::{BufRead, Write};
    let (trader, transport, hashes) = history_fixture("history_claimed_win").await;
    let identity = trader.identity();
    println!("R24_RESPONSE={}", json!({"trading_address":identity.trading_address,
        "signer_address":identity.signer_address,"orders":hashes}));
    std::io::stdout().flush().unwrap();
    let mut operations = Vec::new();
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let operation = request["operation"].as_str().unwrap();
        let config = request["config"].as_str().unwrap();
        let output = request["output"].as_str().unwrap();
        operations.push(operation.to_string());
        r24_entry_one_probe(config, output, operation, transport.clone(), &hashes).await;
        println!("R24_RESPONSE={{\"complete\":true}}");
        std::io::stdout().flush().unwrap();
    }
    assert_eq!(operations, ["read", "read", "seed"]);
}

async fn r24_entry_one_probe(
    config: &str, output: &str, operation: &str,
    transport: Arc<HistoryTransport>, hashes: &[String],
) {
    use crate::service::predict_fun::account::manual_restart_1d6a as restart;
    use crate::service::predict_fun::account::startup_history_tests::restart_entry_trader;
    use serde_json::{json, Value};
    let trader = restart_entry_trader(transport.clone(), hashes);
    transport.calls.lock().clear();
    let raw = std::fs::read_to_string(config).unwrap();
    let wire: Value = serde_json::from_str(&raw).unwrap();
    let approved = &wire["manual_restart_1d6a"];
    let params = crate::config::RunParameters::from_raw(&raw).unwrap();
    let approval = if operation == "read" {
        restart::for_native(&raw, &hashes).unwrap().unwrap()
    } else {
        assert_eq!(operation, "seed");
        restart::for_live(&raw, &hashes, approved["run_id"].as_str().unwrap(),
            approved["risk_window_id"].as_str().unwrap(),
            approved["authorization_ref"].as_str().unwrap()).unwrap().unwrap()
    };
    crate::service::predict_fun::account::startup_history_tests::install_restart_entry_context(
        &trader, params.budget, approval.clone(), &hashes,
    );
    let started = chrono::Utc::now();
    let snapshot;
    let mut seed_count = 0;
    if operation == "read" {
        snapshot = trader.account_snapshot().await.unwrap();
    } else {
        let (mut broker, _) = candidate_tests::risk_fixture();
        broker.identity = Some(trader.identity());
        broker.gate = Some(trader.gate.clone());
        let trader = Arc::new(trader);
        broker.taker = Some(trader.clone());
        broker.limit = Some(trader.clone());
        broker.controlled.as_mut().unwrap().run_id = approved["run_id"].as_str().unwrap().into();
        {
            let mut state = broker.state.lock();
            state.live.baseline = None;
            let run = state.live.controlled.as_mut().unwrap();
            run.identity = trader.identity();
            run.options.risk_window_id = approved["risk_window_id"].as_str().unwrap().into();
            run.options.authorization_ref = approved["authorization_ref"].as_str().unwrap().into();
            run.options.params = params.clone();
            run.options.restart_approval = Some(approval);
            run.options.gas_policy.payer_address = trader.identity().signer_address;
            run.account_read = None;
        }
        live::seed_predict(&broker).await.unwrap();
        seed_count = 1;
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        assert_eq!(run.opening_claim_cash, U256::ZERO);
        assert!(state.live.claims.is_empty());
        snapshot = state.live.baseline.clone().unwrap();
        assert_eq!(run.options.params.budget, params.budget);
    }
    let finished = chrono::Utc::now();
    let identity = &snapshot.identity;
    assert_eq!(snapshot.collateral_atoms.unwrap().to_string(), approved["cash_atoms"].as_str().unwrap());
    assert_eq!(params.budget, U256::from(66_872_000_000_000_000_002u128));
    assert_eq!(params.loss, U256::from(13_061_800_000_000_000_000u128));
    assert!(snapshot.positions_explained && snapshot.complete);
    assert!(snapshot.positions.is_empty() && snapshot.open_orders.is_empty());
    assert!(!snapshot.claimed_win.is_empty());
    let counts = transport.counts();
    let account_reads = transport.calls.lock().iter().filter(|path| path.as_str() == "/account").count();
    assert_eq!(account_reads, 1, "one complete native observation per request");
    assert!(counts.0 > 0 && counts.1 > 0 && counts.2 > 0, "native cold history legs");
    let value = json!({
        "read_only": true,
        "account_identity": {"chain_id":identity.chain_id, "account_mode":"predict-account",
            "trading_address":identity.trading_address, "signer_address":identity.signer_address},
        "account": {"collateral_atoms":snapshot.collateral_atoms.map(|n| n.to_string()),
            "gas_atoms":snapshot.gas_atoms.map(|n| n.to_string()),
            "positions":[], "open_orders":snapshot.open_orders,
            "positions_explained":snapshot.positions_explained, "pagination_complete":snapshot.complete,
            "settled_zero":snapshot.settled_zero.iter().map(|n| json!({"token":n.token,
                "market_id":n.market_id,"oracle_status":n.oracle_status,
                "trading_status":n.trading_status,"outcome_status":n.outcome_status,
                "payout_millionths":n.payout_millionths})).collect::<Vec<_>>(),
            "claimed_win":snapshot.claimed_win.iter().map(|n| json!({"token":n.token,
                "market_id":n.market_id,"oracle_status":n.oracle_status,
                "trading_status":n.trading_status,"outcome_status":n.outcome_status,
                "payout_millionths":n.payout_millionths,"inventory_atoms":n.inventory_atoms.to_string(),
                "claim_atoms":n.claim_atoms.to_string()})).collect::<Vec<_>>()},
        "reconciliation":{"complete":snapshot.complete && snapshot.positions_explained,
            "positions_match_history":snapshot.positions_explained,"declared_orders":hashes},
        "observation":{"started_at":started.to_rfc3339(),"finished_at":finished.to_rfc3339()},
        "test_receipt":{"operation":operation,"seed_count":seed_count,"account_reads":account_reads,
            "budget_atoms":params.budget.to_string(),"cold_history_counts":counts,
            "opening_claim_cash":if seed_count == 1 { Some("0") } else { None },
            "identity_kind":"lib-test-binary; synthetic transport DTOs; not release"}
    });
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(output).unwrap();
    file.write_all(serde_json::to_string(&value).unwrap().as_bytes()).unwrap();
}

#[tokio::test]
async fn r24_original_seed_approved_k_does_not_credit_old_claims() {
    use crate::service::predict_fun::account::startup_history_tests::restart_1d6a_fixture;
    let (trader, transport, approval, params) = restart_1d6a_fixture().await;
    let (mut broker, clock) = candidate_tests::risk_fixture();
    broker.identity = Some(trader.identity());
    broker.gate = Some(trader.gate.clone());
    let trader = Arc::new(trader);
    broker.taker = Some(trader.clone());
    broker.limit = Some(trader.clone());
    {
        let mut state = broker.state.lock();
        state.live.baseline = None;
        let run = state.live.controlled.as_mut().unwrap();
        run.identity = trader.identity();
        run.options.params = params.clone();
        run.options.restart_approval = Some(approval);
        run.options.gas_policy.payer_address = trader.identity().signer_address;
        run.account_read = None;
    }
    live::seed_predict(&broker).await.unwrap();
    let before = transport.counts();
    {
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        let baseline = state.live.baseline.as_ref().unwrap();
        assert_eq!(baseline.collateral_atoms, Some(U256::from(95_380_000_000_000_000_000u128)));
        assert!(!baseline.claimed_win.is_empty(), "old official claims still verified");
        assert_eq!(run.opening_claim_cash, U256::ZERO);
        assert_eq!(run.options.params.budget, U256::from(66_872_000_000_000_000_002u128));
        assert_eq!(run.options.params.loss, U256::from(13_061_800_000_000_000_000u128));
        let projected = crate::bot::runtime::live_events::state_accounting(&state);
        assert_eq!(projected.cash, Some(params.budget));
        assert!(state.live.claims.is_empty(), "old payout is not a new window claim");
    }
    clock.advance(1);
    live::check_runtime_account(&broker, false).await.unwrap();
    let after = transport.counts();
    assert_eq!((before.0, before.1), (after.0, after.1), "history committed by original seed");
    assert!(after.2 > before.2);
}

fn r24_apply_loss_fill(broker: &Broker, cash: u128, mark: f64) {
    use crate::models::Side;
    use crate::service::venue::{Accounting, AttemptPhase, AttemptRecord, Closure, ExecutionSnapshot,
                               Field, OrderIdentity, Quantity, QuantityClass, Submission};
    let mut state = broker.state.lock();
    let run = state.live.controlled.as_ref().unwrap();
    let now = run.phase1.clock.now().unwrap();
    let account = run.identity.clone();
    let id = live::next_attempt_id(&mut state.live);
    let identity = OrderIdentity { local_attempt_id: id, signed_hash: Some(format!("0x{id:064x}")),
        venue_order_id: None, market_id: 1, token_id: "1".into(), side: Side::Buy, account };
    let gross = U256::from(5_000_000_000_000_000_000u128);
    let net = U256::from(4_900_000_000_000_000_000u128);
    let cash = U256::from(cash);
    state.marks.insert("1".into(), mark);
    state.live.controlled.as_mut().unwrap().mark_receipts.insert("1".into(), now);
    live::reserve_attempt(&mut state.live, AttemptRecord { identity: identity.clone(),
        request_gross_atoms: gross, r0: cash, reserved_sell: U256::ZERO,
        phase: AttemptPhase::MayHaveSubmitted, submission: Submission::Accepted, last_reason: None });
    let reading = ExecutionSnapshot {
        identity, submission: Submission::Accepted,
        quantity: Quantity::Known { gross_q_atoms: gross, class: QuantityClass::Partial },
        accounting: Accounting { gross_cash: Field::Known(cash), collateral_fee: Field::Known(U256::ZERO),
            share_fee: Field::Known(gross - net), net_cash: Field::Known(cash),
            net_inventory: Field::Known(net), vwap: Field::Known(U256::from(400_000_000_000_000_000u128)) },
        accounting_gross_q: Some(gross),
        closure: Closure::Final { final_gross_q: gross, evidence: "synthetic-authoritative".into() },
        generation: 1, pages_complete: true, gross_q_before: U256::ZERO, observed_at: now.utc,
        gross_q_after: gross, source: "offline-r24-loss-regression".into(), tx_hash: None,
    };
    live::apply_snapshot_detailed(&mut state, &reading).unwrap();
    let mut account = state.live.baseline.clone().unwrap();
    account.collateral_atoms = account.collateral_atoms.map(|opening| opening - cash);
    let receipt = account_receipt(&state).unwrap();
    record_account_read(&mut state, &account, receipt).unwrap();
}

#[test]
fn r24_original_loss_projection_consumes_remaining_r_at_atom_boundary() {
    use crate::service::predict_fun::account::manual_restart_1d6a as restart;
    let raw = restart::tests::public_raw(Some(restart::tests::approval()),
                                       "66.872000000000000002", 13.0618);
    let params = crate::config::RunParameters::from_raw(&raw).unwrap();
    for (extra, latched) in [(0u128, false), (1, true), (2, true)] {
        let (broker, _) = candidate_tests::risk_fixture();
        broker.state.lock().live.controlled.as_mut().unwrap().options.params = params.clone();
        // Original authoritative fill: net 4.9 shares at the original .5 mark
        // means 2.45 value; exact cost minus that value reaches R +/- one atom.
        r24_apply_loss_fill(&broker, 15_511_800_000_000_000_000u128 - 1 + extra, 0.5);
        let mut state = broker.state.lock();
        assert_eq!(state.live.controlled.as_ref().unwrap().loss_latched, latched);
        let accounting = crate::bot::runtime::live_events::state_accounting(&state);
        assert_eq!(accounting.net_pnl, Some(crate::bot::runtime::live_accounting::SignedAtoms::negative(
            params.loss - U256::from(1) + U256::from(extra))));
        state.marks.insert("1".into(), 0.9);
        refresh_live_risk(&mut state);
        assert_eq!(state.live.controlled.as_ref().unwrap().loss_latched, latched,
                   "later valuation or a restart approval must never clear an existing latch");
    }
}

#[tokio::test]
async fn r24_original_send_permit_rechecks_r_unknown_and_existing_latch() {
    use crate::service::venue::{AttemptPhase, AttemptRecord, ControlledSendGuard, OrderIdentity, Submission};
    use crate::models::Side;
    use crate::service::predict_fun::account::manual_restart_1d6a as restart;
    use crate::bot::runtime::live_accounting::minimum_net_shares;
    for case in ["below", "equal", "above", "unknown", "latched"] {
        let (broker, _, market, _, candidate, transport, _) =
            candidate_tests::sending_fixture_with_trace("terminal").await;
        let raw = restart::tests::public_raw(Some(restart::tests::approval()),
                                           "66.872000000000000002", 13.0618);
        let mut params = crate::config::RunParameters::from_raw(&raw).unwrap();
        // Isolate the loss gate from the independently tested exposure caps;
        // these synthetic limits are never written to a production config.
        params.market = U256::from(60_000_000_000_000_000_000u128);
        params.total = params.market;
        broker.state.lock().live.controlled.as_mut().unwrap().options.params = params;
        r24_apply_loss_fill(&broker, 15_511_800_000_000_000_000u128, 0.6);
        let q = crate::service::predict_fun::controlled::quantity_atoms(candidate.gross_shares()).unwrap();
        let cash = crate::service::predict_fun::controlled::cash_at_limit_atoms(q, candidate.limit_price()).unwrap();
        let route = broker.taker.as_ref().unwrap().controlled_route(candidate.token()).unwrap();
        let hash = format!("0x{}", "d".repeat(64));
        let (handle, id, control, emitter) = {
            let mut state = broker.state.lock();
            let id = live::next_attempt_id(&mut state.live);
            let account = state.live.controlled.as_ref().unwrap().identity.clone();
            let handle = live::reserve_attempt(&mut state.live, AttemptRecord {
                identity: OrderIdentity { local_attempt_id: id, signed_hash: Some(hash.clone()),
                    venue_order_id: None, market_id: market.id, token_id: candidate.token().into(),
                    side: Side::Buy, account },
                request_gross_atoms: q, r0: cash, reserved_sell: U256::ZERO,
                phase: AttemptPhase::Prepared, submission: Submission::NotSubmitted, last_reason: None });
            let run = state.live.controlled.as_mut().unwrap();
            run.pending_candidate.as_mut().unwrap().worst_cash_atoms = cash;
            run.attempt_candidates.insert(id, candidate.candidate_id().into());
            (handle, id, run.control.clone(), run.emitter.clone())
        };
        let gate = broker.gate.as_ref().unwrap();
        gate.reserve(&handle.lock().identity.account, id).unwrap();
        let guard = LiveCandidateGuard::new(control, id, candidate.candidate_id().into(), emitter)
            .bind(broker.state.clone(), candidate.clone(), handle.clone(), route.clone());
        let bound = SignedExecutionBound {
            account: handle.lock().identity.account.clone(), market_id: market.id,
            token_id: candidate.token().into(), route, fee_rate_bps: candidate.fee_rate_bps(),
            request_gross_atoms: q, gross_cash_atoms: cash, max_cash_atoms: cash,
            min_net_shares_atoms: minimum_net_shares(q, candidate.fee_rate_bps()).unwrap(),
            expiration: Utc::now().timestamp() + 60, signed_hash: hash };
        guard.check_facts(&bound).unwrap();
        let ack = candidate_tests::ack_next(broker.clone(), false);
        guard.await_durable_ack(&bound).unwrap();
        ack.join().unwrap();
        {
            let mut state = broker.state.lock();
            if case == "equal" { state.marks.insert("1".into(), 0.5); }
            if case == "above" { state.marks.insert("1".into(), 0.49); }
            if case == "unknown" { state.marks.remove("1"); }
            if case == "latched" { state.live.controlled.as_mut().unwrap().loss_latched = true; }
            refresh_live_risk(&mut state);
        }
        let mut polls = 0;
        let result = guard.with_send_permit(&handle, &mut |record, check_clock| {
            gate.with_checked_prepared_attempt(record, &mut || check_clock().map_err(|_| {
                crate::service::venue::VenueError::new(crate::service::venue::VenueErrorCode::InvalidInput,
                                                      "controlled_send", "INPUT_CHANGED")
            }), &mut || { polls += 1; })?;
            Ok(())
        });
        assert_eq!(result.is_ok(), case == "below", "{case}: {result:?}");
        assert_eq!(polls, usize::from(case == "below"), "{case}");
        assert_eq!(transport.posts.load(std::sync::atomic::Ordering::SeqCst), 0,
                   "only the original first-poll callback is exercised; no HTTP");
    }
}

#[tokio::test]
async fn startup_history_survives_ticks_markets_and_generations() {
    let (broker, clock, _, transport) = fixture("history_settled_zero").await;
    live::seed_predict(&broker).await.unwrap();
    let before = transport.counts();
    let first = broker
        .state
        .lock()
        .live
        .controlled
        .as_ref()
        .unwrap()
        .account_read
        .clone()
        .unwrap();
    for id in [2, 3] {
        clock.advance(65_001);
        let (market, book, _) = candidate_tests::evaluate_live_round_with_core(
            &clock,
            true,
            id,
            &mut crate::bot::arbitrage::DecisionCore::phase1(Default::default()),
        );
        broker.observe(&market, &book);
        // Current execution generations are deliberately not startup scope keys.
        broker.state.lock().live.generation.insert(900, id);
        live::check_runtime_account(&broker, false).await.unwrap();
        let state = broker.state.lock();
        let receipt = state
            .live
            .controlled
            .as_ref()
            .unwrap()
            .account_read
            .as_ref()
            .unwrap();
        assert!(receipt.checked.elapsed_ms > first.checked.elapsed_ms);
        assert!(state.live.claims.is_empty());
    }
    let after = transport.counts();
    assert_eq!((after.0, after.1), (before.0, before.1));
    assert_eq!(after.2 - before.2, 4);
    println!(
        "R18_BROKER seed={before:?} hot2={after:?} elapsed_ms={}",
        clock.now().unwrap().elapsed_ms
    );
}

#[tokio::test]
async fn failed_seed_never_activates_history() {
    for fault in ["second_position", "account_failure"] {
        let (broker, _, trader, transport) = fixture("history_settled_zero").await;
        // An independently successful read is only pending material.
        assert!(trader.account_snapshot().await.unwrap().positions_explained);
        *transport.fault.lock() = fault;
        assert!(live::seed_predict(&broker).await.is_err(), "{fault}");
        *transport.fault.lock() = "";
        let before = transport.counts();
        assert!(trader.account_snapshot().await.unwrap().positions_explained);
        assert!(
            transport.counts().0 > before.0,
            "failed seed must stay cold"
        );
        assert!(broker
            .state
            .lock()
            .live
            .controlled
            .as_ref()
            .unwrap()
            .control
            .lock()
            .stop
            .is_some());
    }
}

#[tokio::test]
async fn new_scope_starts_cold() {
    let (broker, _, trader, transport) = fixture("history_settled_zero").await;
    live::seed_predict(&broker).await.unwrap();
    for (run, window) in [("other-run", "risk-window"), ("other-run", "other-window")] {
        trader.begin_startup_history(run, window).unwrap();
        let before = transport.counts();
        assert!(trader.account_snapshot().await.unwrap().positions_explained);
        let after = transport.counts();
        assert!(after.0 > before.0 && after.1 > before.1);
    }
    let (_, _, second, second_transport) = fixture("history_settled_zero").await;
    assert!(second.account_snapshot().await.unwrap().positions_explained);
    assert!(second_transport.counts().0 > 0 && second_transport.counts().1 > 0);
}

#[tokio::test]
async fn opening_claims_are_not_credited_again() {
    for mode in [
        "history_claimed_win",
        "history_claimed_tie",
        "history_settled_zero",
    ] {
        let (broker, clock, _, transport) = fixture(mode).await;
        live::seed_predict(&broker).await.unwrap();
        let baseline = broker.state.lock().live.baseline.clone().unwrap();
        let opening = broker
            .state
            .lock()
            .live
            .controlled
            .as_ref()
            .unwrap()
            .opening_claim_cash;
        let before = transport.counts();
        for _ in 0..2 {
            clock.advance(65_001);
            live::check_runtime_account(&broker, false).await.unwrap();
            let state = broker.state.lock();
            assert_eq!(state.live.baseline.as_ref().unwrap(), &baseline);
            assert!(state.live.claims.is_empty() && state.live.pending_claims.is_empty());
            assert_eq!(
                state.live.controlled.as_ref().unwrap().opening_claim_cash,
                opening
            );
        }
        assert_eq!(transport.counts().0, before.0);
    }
}

async fn seeded_group() -> (
    Arc<Broker>,
    Arc<FixtureClock>,
    Arc<PredictFunTrader>,
    Arc<GroupTransport>,
    Arc<r16_fixture::Facts>,
) {
    let (trader, transport, facts) = group_fixture(true).await;
    let (mut broker, clock) = candidate_tests::risk_fixture();
    clock.set_utc(Utc::now() - chrono::Duration::minutes(10));
    broker.identity = Some(trader.identity());
    broker.gate = Some(trader.gate.clone());
    let trader = Arc::new(trader);
    broker.taker = Some(trader.clone());
    broker.limit = Some(trader.clone());
    {
        let mut state = broker.state.lock();
        state.live.baseline = None;
        let run = state.live.controlled.as_mut().unwrap();
        run.identity = trader.identity();
        run.options.gas_policy.payer_address = trader.identity().signer_address;
        run.account_read = None;
    }
    live::seed_predict(&broker).await.unwrap();
    assert_eq!(
        broker
            .state
            .lock()
            .live
            .controlled
            .as_ref()
            .unwrap()
            .opening_claim_cash,
        transport.opening_cash()
    );
    (Arc::new(broker), clock, trader, transport, facts.unwrap())
}

async fn send(
    broker: &Arc<Broker>,
    clock: &Arc<FixtureClock>,
    facts: &r16_fixture::Facts,
    core: &mut crate::bot::arbitrage::DecisionCore,
    id: u64,
) -> TradableMarket {
    let (market, book, evaluation) =
        candidate_tests::evaluate_live_round_with_core(clock, true, id, core);
    facts.round(market.clone());
    let prior: Vec<_> = broker
        .state
        .lock()
        .live
        .controlled
        .as_ref()
        .unwrap()
        .traded
        .values()
        .cloned()
        .collect();
    for held in prior {
        broker.observe(&held, &book);
    }
    live::check_runtime_account(broker, false).await.unwrap();
    broker.observe(&market, &book);
    let candidate = evaluation.candidate.unwrap();
    assert!(broker.emit_phase1_evaluation(&market, &evaluation.diagnostic, Some(&candidate)));
    let ack = candidate_tests::ack_next(broker.clone(), false);
    let outcome = broker
        .take_live_candidate(crate::bot::runtime::taker::LiveCandidateRequest {
            market: &market,
            yes_book: &book,
            candidate: &candidate,
        })
        .await
        .unwrap();
    ack.join().unwrap();
    assert!(matches!(
        outcome.result,
        crate::bot::runtime::TakeResult::Filled { .. }
    ));
    live::sync_predict(broker).await.unwrap();
    market
}

fn resolved(mut market: TradableMarket) -> TradableMarket {
    market.open = false;
    market.end_price = Some(101.0);
    market.payout_yes = Some(1.0);
    market.round_facts = Some(crate::service::venue::RoundFacts {
        oracle_status: Some("RESOLVED".into()),
        trading_status: Some("CLOSED".into()),
        yes_status: Some("WON".into()),
        no_status: Some("LOST".into()),
        decimal_precision: Some(2),
        price_feed_provider: Some("CHAINLINK".into()),
    });
    market
}

async fn current_claims(cash_first: bool) {
    let (broker, clock, trader, transport, facts) = seeded_group().await;
    let old = transport.counts();
    let opening = transport.opening_cash();
    let mut core = crate::bot::arbitrage::DecisionCore::phase1(crate::config::BtcArbConfig {
        order_usd: 1.0,
        ..Default::default()
    });
    for id in [1, 2] {
        clock.advance(65_001);
        let market = send(&broker, &clock, &facts, &mut core, id).await;
        let token = if id == 1 { 77 } else { 177 };
        facts.round(resolved(market));
        if cash_first {
            facts.pay(token);
            live::check_runtime_account(&broker, false).await.unwrap();
        } else {
            broker
                .settle_resolved(r16_fixture::data(&trader).as_ref())
                .await
                .unwrap();
        }
        {
            let state = broker.state.lock();
            assert_eq!(state.live.claims.len(), (id - 1) as usize);
            assert_eq!(
                state.live.controlled.as_ref().unwrap().control.lock().state,
                LiveRunState::WaitCash
            );
        }
        let reads = facts.rest_calls.lock().unwrap().len();
        if cash_first {
            broker
                .settle_resolved(r16_fixture::data(&trader).as_ref())
                .await
                .unwrap();
        } else {
            facts.pay(token);
            live::check_runtime_account(&broker, false).await.unwrap();
        }
        assert!(
            facts.rest_calls.lock().unwrap().len() > reads,
            "fresh account read after result publication"
        );
        {
            let state = broker.state.lock();
            assert_eq!(state.live.claims.len(), id as usize);
            assert!(state.live.pending_claims.is_empty());
            let run = state.live.controlled.as_ref().unwrap();
            assert_eq!(run.control.lock().state, LiveRunState::Ready);
            assert_eq!(run.opening_claim_cash, opening);
        }
        clock.advance(300_000);
    }
    let after = transport.counts();
    assert_eq!(
        (after.0, after.1),
        (old.0, old.1),
        "current claims cannot expand startup members"
    );
    assert!(after.2 > old.2);
    broker.stop_entries(crate::bot::runtime::ControlledStop::Deadline);
    broker
        .finish_controlled_live_with(
            r16_fixture::data(&trader).as_ref(),
            std::time::Duration::from_secs(1),
            std::time::Duration::ZERO,
        )
        .await;
    assert!(broker
        .state
        .lock()
        .live
        .controlled
        .as_ref()
        .unwrap()
        .emitter
        .is_finished());
    println!("R18_CURRENT_CLAIMS cash_first={cash_first} startup={old:?} final={after:?}");
}

#[tokio::test]
async fn startup_history_keeps_current_claim_cash_checks() {
    current_claims(false).await;
}

#[tokio::test]
async fn native_startup_history_cash_first() {
    current_claims(true).await;
}

#[tokio::test]
async fn native_startup_history_sticky_stop() {
    let (broker, clock, trader, _, facts) = seeded_group().await;
    let mut core = crate::bot::arbitrage::DecisionCore::phase1(crate::config::BtcArbConfig {
        order_usd: 1.0,
        ..Default::default()
    });
    let market = send(&broker, &clock, &facts, &mut core, 1).await;
    facts.round(resolved(market));
    facts.pay(77);
    *facts.cash_offset.lock().unwrap() = 1;
    broker
        .settle_resolved(r16_fixture::data(&trader).as_ref())
        .await
        .unwrap();
    assert!(live::check_runtime_account(&broker, false).await.is_err());
    let first = broker
        .state
        .lock()
        .live
        .controlled
        .as_ref()
        .unwrap()
        .control
        .lock()
        .stop
        .clone()
        .unwrap();
    *facts.cash_offset.lock().unwrap() = 0;
    live::check_runtime_account(&broker, false).await.unwrap();
    {
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        assert_eq!(
            run.control.lock().stop.as_ref().unwrap().reason,
            first.reason
        );
        assert!(!run.may_add_risk());
        assert_eq!(state.live.claims.len(), 1);
    }
    broker
        .finish_controlled_live_with(
            r16_fixture::data(&trader).as_ref(),
            std::time::Duration::from_secs(1),
            std::time::Duration::ZERO,
        )
        .await;
    assert!(broker
        .state
        .lock()
        .live
        .controlled
        .as_ref()
        .unwrap()
        .emitter
        .is_finished());
}

#[tokio::test]
async fn failed_startup_flush_fixture() {
    if std::env::var("BTC5M_R18_FLUSH_PROBE").as_deref() != Ok("1") {
        return;
    }
    let (broker, _, trader, transport) = fixture("history_settled_zero").await;
    // The parent closes only this child's stdout after the harness has started.
    eprintln!("R18_FLUSH_READY");
    let mut ready = [0];
    std::io::Read::read_exact(&mut std::io::stdin(), &mut ready).unwrap();
    assert!(live::seed_predict(&broker).await.is_err());
    assert!(
        broker.state.lock().live.baseline.is_some(),
        "the original baseline precedes flush"
    );
    assert!(broker
        .state
        .lock()
        .live
        .controlled
        .as_ref()
        .unwrap()
        .output_failed
        .load(Ordering::SeqCst));
    let before = transport.counts();
    assert!(trader.account_snapshot().await.unwrap().positions_explained);
    assert!(
        transport.counts().0 > before.0,
        "failed flush cannot commit pending history"
    );
    eprintln!("R18_FLUSH_ASSERTIONS_PASSED");
}

#[test]
fn failed_startup_flush_never_commits() {
    use std::io::{BufRead, Write};
    use std::process::{Command, Stdio};
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "bot::runtime::live_control::startup_history::failed_startup_flush_fixture",
            "--nocapture",
        ])
        .env("BTC5M_R18_FLUSH_PROBE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = std::io::BufReader::new(child.stderr.take().unwrap());
    let mut prefix = String::new();
    loop {
        let mut line = String::new();
        assert!(
            stderr.read_line(&mut line).unwrap() > 0,
            "child did not reach original seed"
        );
        prefix.push_str(&line);
        if line.contains("R18_FLUSH_READY") {
            break;
        }
    }
    drop(child.stdout.take());
    child.stdin.take().unwrap().write_all(b"1").unwrap();
    let mut remainder = String::new();
    std::io::Read::read_to_string(&mut stderr, &mut remainder).unwrap();
    let status = child.wait().unwrap();
    assert!(
        remainder.contains("R18_FLUSH_ASSERTIONS_PASSED"),
        "{prefix}{remainder}"
    );
    println!("R18_EXPECTED_BROKEN_PIPE child_exit={status} assertions=passed");
}

#[tokio::test]
async fn current_claim_failures_are_not_hidden_by_eleven_history_hits() {
    for fault in [
        "unburned",
        "unpaid",
        "plus_atom",
        "minus_atom",
        "wrong_inventory",
    ] {
        let (broker, clock, trader, transport, facts) = seeded_group().await;
        let before = transport.counts();
        let mut core = crate::bot::arbitrage::DecisionCore::phase1(crate::config::BtcArbConfig {
            order_usd: 1.0,
            ..Default::default()
        });
        let market = send(&broker, &clock, &facts, &mut core, 1).await;
        facts.round(resolved(market));
        if fault != "unpaid" {
            facts.pay(77);
        }
        if fault == "unburned" {
            let held = broker.state.lock().live.net_inventory[&1];
            facts.position_overrides.lock().unwrap().insert(77, held);
        }
        if fault == "wrong_inventory" {
            facts
                .position_overrides
                .lock()
                .unwrap()
                .insert(77, U256::from(1));
        }
        if matches!(fault, "plus_atom" | "minus_atom") {
            *facts.cash_offset.lock().unwrap() = if fault == "plus_atom" { 1 } else { -1 };
        }
        broker
            .settle_resolved(r16_fixture::data(&trader).as_ref())
            .await
            .unwrap();
        if fault == "unpaid" {
            assert_eq!(
                broker
                    .state
                    .lock()
                    .live
                    .controlled
                    .as_ref()
                    .unwrap()
                    .control
                    .lock()
                    .state,
                LiveRunState::WaitCash
            );
        } else {
            // Settlement records its stop; the original account consumer owns
            // the typed failure rather than settle_resolved's completion value.
            assert!(
                live::check_runtime_account(&broker, false).await.is_err(),
                "{fault}"
            );
            assert!(
                broker
                    .state
                    .lock()
                    .live
                    .controlled
                    .as_ref()
                    .unwrap()
                    .control
                    .lock()
                    .stop
                    .is_some(),
                "{fault}"
            );
            *facts.cash_offset.lock().unwrap() = 0;
            facts.position_overrides.lock().unwrap().clear();
            let _ = live::check_runtime_account(&broker, false).await;
            assert!(
                broker
                    .state
                    .lock()
                    .live
                    .controlled
                    .as_ref()
                    .unwrap()
                    .control
                    .lock()
                    .stop
                    .is_some(),
                "hard stop cannot be cleared"
            );
        }
        if fault == "unpaid" {
            assert!(broker.state.lock().live.claims.is_empty());
        }
        assert_eq!(
            (transport.counts().0, transport.counts().1),
            (before.0, before.1)
        );
    }
}
