//! Public RR27 cold reads and cash-pending child, using the original consumers.
use super::*;

#[tokio::test]
#[ignore = "isolated RR27 original-entry public bridge only"]
async fn rr27_public_account_pair_probe() {
    let (metadata, _, _, seed_orders) = PredictFunTrader::rr27_public_cash_fixture().await;
    println!("R25_RESPONSE={}",json!({"trading_address":metadata.identity().trading_address,
        "signer_address":metadata.identity().signer_address,"orders":seed_orders,"entry":Value::Null}));
    std::io::stdout().flush().unwrap();
    drop(metadata);
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let (source, _facts, trace, orders) = PredictFunTrader::rr27_public_cash_fixture().await;
        let trader = r25_cold_entry_trader(&source, &orders);
        let config = request["config"].as_str().unwrap();
        let output = request["output"].as_str().unwrap();
        let raw = std::fs::read_to_string(config).unwrap();
        let started = chrono::Utc::now();
        let (snapshot, preparation) = if request["operation"] == "observe" {
            let settings = RestartReadSettings::from_raw(&raw).unwrap();
            let observation = restart::RestartObservation::from_frame(&raw,
                request["frame"].as_str().unwrap().as_bytes(), &orders,
                Path::new(config), Path::new(output), started).unwrap();
            let budget = crate::config::run_parameters::StartupEquityIntent::from_raw(&raw).unwrap().budget;
            let reader = restart::ReadOnlyRestartReader::from_fixture(settings,observation.clone(),trader,RunContext {
                confirmation:None, reconciled_orders:orders.clone(),rpc_url:Some(parse_rpc_url("https://synthetic.invalid").unwrap()),
                budget_atoms:Some(budget),restart_approval:None,restart_observation:Some(observation),
            }).unwrap();
            let read = reader.observe().await.unwrap();
            (read.snapshot().clone(), read.preparation().clone())
        } else {
            let params = crate::config::RunParameters::from_raw(&raw).unwrap();
            let wire: Value = serde_json::from_str(&raw).unwrap();
            let approved = &wire["manual_restart_1d6a"];
            let approval = restart::for_live(&raw,&orders,approved["run_id"].as_str().unwrap(),
                approved["risk_window_id"].as_str().unwrap(),approved["authorization_ref"].as_str().unwrap()).unwrap().unwrap();
            install_restart_entry_context(&trader,params.budget,approval.clone(),&orders);
            let read = approval.read_for_reconcile(&trader).await.unwrap();
            (read.snapshot().clone(),read.preparation().clone())
        };
        assert_eq!(snapshot.collateral_atoms,Some(U256::from(98)*U256::from(10).pow(U256::from(18))));
        assert!(snapshot.claimed_win.is_empty() && snapshot.settled_zero.len()==2);
        assert!(trace.signed.lock().unwrap().is_empty() && trace.posted.lock().unwrap().is_empty());
        let mut result = projection(&snapshot,&orders,started,chrono::Utc::now());
        result["restart_preparation"] = preparation;
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(output).unwrap();
        file.write_all(serde_json::to_string(&result).unwrap().as_bytes()).unwrap();
        println!("R25_RESPONSE={{\"complete\":true}}");
        std::io::stdout().flush().unwrap();
    }
}

#[tokio::test]
#[ignore = "isolated RR27 original supervised public child only"]
async fn rr27_public_cash_pending_history_probe() {
    use crate::service::observation::{Clock, FixtureClock};
    use crate::bot::runtime::live_control::{watch_broker,r16_cash_drive};
    let argv: Vec<String> = serde_json::from_str(&std::env::var("BTC5M_RR27_PUBLIC_CHILD_ARGV_JSON").unwrap()).unwrap();
    let case = std::env::var("BTC5M_RR27_FIXTURE_CASE").unwrap();
    assert!(["normal-origin","cash-target"].contains(&case.as_str()));
    assert!(argv.len()>4 && argv[argv.len()-2..] == ["run","btc-arb"]);
    let mut fields = std::collections::HashMap::new();
    let mut orders = Vec::new();
    for pair in argv[1..argv.len()-2].chunks(2) {
        assert_eq!(pair.len(),2);
        if pair[0] == "--predict-reconciled-order" { assert!(!orders.contains(&pair[1])); orders.push(pair[1].clone()); }
        else {
            assert!(["--config","--controlled-mode","--controlled-run-id","--controlled-started-at",
                "--controlled-deadline-at","--predict-budget-confirmation","--predict-rpc-url",
                "--controlled-live-contract","--controlled-operations-mode","--controlled-risk-window-id",
                "--controlled-authorization-ref","--controlled-live-manifest"].contains(&pair[0].as_str()));
            assert!(fields.insert(pair[0].clone(),pair[1].clone()).is_none());
        }
    }
    assert_eq!(fields.len(),12);
    let config = Path::new(&fields["--config"]);
    let raw = std::fs::read_to_string(config).unwrap();
    let wire: Value = serde_json::from_str(&raw).unwrap();
    let approved = &wire["manual_restart_1d6a"];
    let run_id = fields["--controlled-run-id"].as_str();
    assert_eq!(approved["run_id"],run_id);
    assert_eq!(approved["risk_window_id"],fields["--controlled-risk-window-id"]);
    assert_eq!(approved["authorization_ref"],fields["--controlled-authorization-ref"]);
    let manifest: Value = serde_json::from_str(&std::fs::read_to_string(&fields["--controlled-live-manifest"]).unwrap()).unwrap();
    assert_eq!(manifest["run_id"],run_id);
    let (source,facts,trace,seed_orders) = PredictFunTrader::rr27_public_cash_fixture().await;
    assert_eq!(seed_orders,orders);
    assert_eq!(fields["--predict-budget-confirmation"].to_ascii_lowercase(),format!("56:{}:predict-account",source.identity().trading_address).to_ascii_lowercase());
    let params = crate::config::RunParameters::from_raw(&raw).unwrap();
    let approval = restart::for_live(&raw,&orders,run_id,&fields["--controlled-risk-window-id"],&fields["--controlled-authorization-ref"]).unwrap().unwrap();
    install_restart_entry_context(&source,params.budget,approval.clone(),&orders);
    let (mut broker,trader) = r25_seed_broker(source,&params,approval,approved,run_id);
    broker.controlled.as_mut().unwrap().started_at = fields["--controlled-started-at"].parse().unwrap();
    broker.controlled.as_mut().unwrap().deadline_at = fields["--controlled-deadline-at"].parse().unwrap();
    let now = chrono::Utc::now();
    let clock = Arc::new(FixtureClock::new(now-chrono::Duration::seconds(21)));
    clock.advance(21000);
    {
        let mut state = broker.state.lock();
        let run = state.live.controlled.as_mut().unwrap();
        run.phase1.clock = clock.clone();
        run.options.deadline_at = fields["--controlled-deadline-at"].parse().unwrap();
        run.options.budget_secs = wire["controlled_run"]["duration_seconds"].as_i64().unwrap();
        run.options.gas_policy.minimum_balance_atoms = U256::from_str_radix(manifest["gas_policy"]["minimum_balance_atoms"].as_str().unwrap(),10).unwrap();
        run.options.gas_policy.maximum_consumption_atoms = U256::from_str_radix(manifest["gas_policy"]["maximum_consumption_atoms"].as_str().unwrap(),10).unwrap();
        assert!(broker.controlled.as_ref().unwrap().started_at <= clock.now().unwrap().utc && clock.now().unwrap().utc < run.options.deadline_at);
    }
    let broker = Arc::new(broker);
    watch_broker(broker.clone());
    live::seed_predict(&broker).await.unwrap();
    if case == "cash-target" {
        let mut core = crate::bot::arbitrage::DecisionCore::phase1(crate::config::BtcArbConfig { order_usd:1.0,..Default::default() });
        let warm = FixtureClock::new(now-chrono::Duration::seconds(21));
        for _ in 0..=20 {
            warm.advance(1000);
            let observed = warm.now().unwrap();
            let observation = crate::service::observation::ObservationClock {
                source_at:None, source_time_status:crate::service::observation::SourceTimeStatus::Missing,
                freshness_basis:crate::service::observation::FreshnessBasis::ReceiptBound,
                request_at:observed.utc, received_at:observed.utc,
                request_elapsed_ms:observed.elapsed_ms, received_elapsed_ms:observed.elapsed_ms,
            };
            core.observe_phase1("BTCUSDT",100.2,crate::service::spot::SpotSource::Binance,
                "BTCUSDT",&observation,observed).unwrap();
        }
        let mut markets = Vec::new();
        for id in [1,2] {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            let actual = chrono::Utc::now();
            let elapsed = (actual-clock.now().unwrap().utc).num_milliseconds().max(1) as u64;
            clock.advance(elapsed);
            clock.set_utc(actual);
            let observed = clock.now().unwrap();
            let observation = crate::service::observation::ObservationClock {
                source_at:None, source_time_status:crate::service::observation::SourceTimeStatus::Missing,
                freshness_basis:crate::service::observation::FreshnessBasis::ReceiptBound,
                request_at:observed.utc,received_at:observed.utc,
                request_elapsed_ms:observed.elapsed_ms,received_elapsed_ms:observed.elapsed_ms,
            };
            core.observe_phase1("BTCUSDT",100.2,crate::service::spot::SpotSource::Binance,
                "BTCUSDT",&observation,observed).unwrap();
            let (market,book,evaluation) = candidate_tests::evaluate_live_round_with_core(clock.as_ref(),false,id,&mut core);
            facts.round(market.clone());
            let prior: Vec<_> = broker.state.lock().live.controlled.as_ref().unwrap().traded.values().cloned().collect();
            for held in prior { broker.observe(&held,&book); }
            live::check_runtime_account(&broker,false).await.unwrap();
            broker.observe(&market,&book);
            let candidate = evaluation.candidate.expect(&format!("market {id}: {:?}", evaluation.diagnostic));
            assert!(broker.emit_phase1_evaluation(&market,&evaluation.diagnostic,Some(&candidate)));
            let outcome = broker.take_live_candidate(crate::bot::runtime::taker::LiveCandidateRequest { market:&market,yes_book:&book,candidate:&candidate }).await.unwrap();
            assert!(matches!(outcome.result,crate::bot::runtime::TakeResult::Filled{..}));
            live::sync_predict(&broker).await.unwrap();
            markets.push(market);
        }
        assert_eq!(trace.signed.lock().unwrap().len(),2);
        assert_eq!(trace.posted.lock().unwrap().len(),2);
        facts.round(r16_cash_drive::resolved(markets.remove(0),0.0));
        facts.round(r16_cash_drive::resolved(markets.remove(0),1.0));
        let actual = chrono::Utc::now();
        clock.advance((actual-clock.now().unwrap().utc).num_milliseconds().max(1) as u64);
        clock.set_utc(actual);
        broker.settle_resolved(r16_fixture::data(&trader).as_ref()).await.unwrap();
        // Reconcile the official outcomes before the final cleanup reconciliation.
        live::sync_predict(&broker).await.unwrap();
    } else { broker.stop_entries(crate::bot::runtime::ControlledStop::Deadline); }
    broker.finish_controlled_live_with(r16_fixture::data(&trader).as_ref(),std::time::Duration::from_secs(1),std::time::Duration::ZERO).await;
    let state = broker.state.lock();
    assert!(state.live.controlled.as_ref().unwrap().emitter.is_finished());
    assert!(state.live.reservations.values().all(|value|*value==U256::ZERO));
    assert!(facts.paid.lock().unwrap().is_empty());
    let hashes: Vec<_> = trace.orders.lock().unwrap().iter().map(|order|order.hash.clone()).collect();
    assert_eq!(hashes.len(),if case=="cash-target" {2}else{0});
    let ledger = json!({"run_id":run_id,"seed_orders":seed_orders,"live_hashes":hashes,
        "signed":*trace.signed.lock().unwrap(),"posted":*trace.posted.lock().unwrap()});
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(config.parent().unwrap().join("rr27-independent-ledger.json")).unwrap();
    file.write_all(serde_json::to_string(&ledger).unwrap().as_bytes()).unwrap();
}
