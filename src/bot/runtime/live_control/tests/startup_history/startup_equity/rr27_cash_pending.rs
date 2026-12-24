//! Public RR27 cold reads and cash-pending child, using the original consumers.
use super::*;

async fn rr27_deadline_submission_stages(advance_ms: u64, stages: &[&'static str]) {
    use crate::bot::runtime::taker::LiveCandidateRequest;
    use std::sync::atomic::{AtomicBool, Ordering};
    // Keep every independent book/receipt/TTL valid. Only this synthetic run's
    // deadline is two milliseconds away; do not age inputs by six hours.
    for &stage in stages {
        let (broker, clock, market, book, candidate, transport, _) =
            candidate_tests::sending_fixture_with_trace("terminal").await;
        let now = clock.now().unwrap();
        {
            let mut state = broker.state.lock();
            let run = state.live.controlled.as_mut().unwrap();
            run.options.deadline_at = now.utc + chrono::Duration::milliseconds(2);
            run.run_deadline_elapsed_ms = now.elapsed_ms + 2;
            if matches!(stage, "before-sign" | "after-sign") {
                let checkpoint = if stage == "before-sign" { 5 } else { 6 };
                *run.preparation.fault.lock() = Some((checkpoint,
                    candidate_tests::PreparationFault::BookAge(advance_ms)));
                let moved = clock.clone();
                *run.preparation.clock.lock() = Some(Arc::new(move |ms| moved.advance(ms)));
            }
        }
        let done = Arc::new(AtomicBool::new(false));
        let ack = {
            let broker = broker.clone(); let done = done.clone(); let clock = clock.clone();
            std::thread::spawn(move || {
                let channel = broker.state.lock().live.controlled.as_ref().unwrap().channel.clone();
                if let Some(pending) = channel.wait_pending_until(&done) {
                    if stage == "ack" { clock.advance(advance_ms); }
                    channel.accept(&crate::bot::runtime::live_control::channel::ControlFrame::Ack {
                        seq: pending.seq, signed_hash: pending.signed_hash }).unwrap();
                }
            })
        };
        let lane = broker.live_operation_lane().unwrap();
        let held = if stage == "queued" { Some(lane.lock().await) } else { None };
        let mut send = Box::pin(broker.take_live_candidate(LiveCandidateRequest {
            market: &market, yes_book: &book, candidate: &candidate }));
        if stage == "queued" {
            assert!(futures_util::poll!(&mut send).is_pending());
            assert!(broker.state.lock().live.attempts.is_empty());
            assert_eq!(transport.signs.load(Ordering::SeqCst), 0);
            assert_eq!(transport.posts.load(Ordering::SeqCst), 0);
            clock.advance(advance_ms);
        }
        drop(held);
        let result = send.await;
        done.store(true, Ordering::SeqCst);
        ack.join().unwrap();
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        let signs = transport.signs.load(Ordering::SeqCst);
        let posts = transport.posts.load(Ordering::SeqCst);
        let before_deadline = advance_ms < 2;
        let diagnostic = result.as_ref().ok().and_then(|outcome| outcome.guard.as_ref())
            .and_then(|guard| guard.diagnostic());
        println!("RR27_DEADLINE_SUBMIT={}", json!({"stage":stage,"advance_ms":advance_ms,
            "utc":clock.now().unwrap().utc,"deadline":run.options.deadline_at,
            "elapsed_ms":clock.now().unwrap().elapsed_ms,"attempts":state.live.attempts.len(),
            "reservations":state.live.reservations.values().map(|value|value.to_string()).collect::<Vec<_>>(),
            "signs":signs,"posts":posts,"error":result.as_ref().err().map(|error|format!("{error:#}")),
            "diagnostic":diagnostic,"checkpoints":run.preparation.checkpoints.load(Ordering::SeqCst)}));
        assert_eq!(posts, usize::from(before_deadline), "{stage}");
        assert_eq!(signs, usize::from(before_deadline || matches!(stage, "after-sign" | "ack")), "{stage}");
        assert_eq!(state.live.attempts.len(), usize::from(before_deadline || stage != "queued"));
        if !before_deadline {
            assert!(state.live.reservations.values().all(|value| *value == U256::ZERO));
            assert!(state.live.attempts.values().all(|handle|
                handle.lock().submission == crate::service::venue::Submission::NotSubmitted));
            if stage != "queued" {
                assert_eq!(result.err().unwrap().to_string(), "RUN_STOPPED");
            }
        } else {
            assert!(result.is_ok());
        }
    }
}

#[tokio::test]
async fn rr27_actual_account_signing_branches() {
    PredictFunTrader::rr27_local_signing_equivalence().await;
}

#[test]
fn rr27_signing_default_denies_without_start() {
    struct DefaultGuard;
    impl crate::service::venue::ControlledSendGuard for DefaultGuard {}
    use crate::service::venue::ControlledSendGuard;
    let mut starts = 0;
    assert!(DefaultGuard.with_signing_permit(&mut || { starts += 1; Ok(()) }).is_err());
    assert_eq!(starts, 0);
}

async fn rr27_deadline_submission_matrix(advance_ms: u64) {
    rr27_deadline_submission_stages(advance_ms, &["queued", "before-sign", "after-sign"]).await;
}

// Separate nodes retain coverage after the original matrix's first red assertion.
#[tokio::test]
async fn rr27_deadline_queued_exact() { rr27_deadline_submission_stages(2, &["queued"]).await; }
#[tokio::test]
async fn rr27_deadline_queued_after() { rr27_deadline_submission_stages(3, &["queued"]).await; }
#[tokio::test]
async fn rr27_deadline_after_sign_exact() { rr27_deadline_submission_stages(2, &["after-sign"]).await; }
#[tokio::test]
async fn rr27_deadline_after_sign_after() { rr27_deadline_submission_stages(3, &["after-sign"]).await; }
#[tokio::test]
async fn rr27_deadline_ack_before() { rr27_deadline_submission_stages(1, &["ack"]).await; }
#[tokio::test]
async fn rr27_deadline_ack_exact() { rr27_deadline_submission_stages(2, &["ack"]).await; }
#[tokio::test]
async fn rr27_deadline_ack_after() { rr27_deadline_submission_stages(3, &["ack"]).await; }

#[tokio::test]
async fn rr27_deadline_submission_before() { rr27_deadline_submission_matrix(1).await; }
#[tokio::test]
async fn rr27_deadline_submission_exact() { rr27_deadline_submission_matrix(2).await; }
#[tokio::test]
async fn rr27_deadline_submission_after() { rr27_deadline_submission_matrix(3).await; }

#[tokio::test]
async fn rr27_restart_test_clock_is_task_scoped() {
    let before = chrono::Utc::now();
    let future_utc = before + chrono::Duration::hours(7);
    let past_utc = before - chrono::Duration::hours(7);
    let check = |sample| restart::with_restart_test_utc(Some(sample), async move {
        assert_eq!(restart::restart_utc_now(), sample);
        tokio::task::yield_now().await;
        assert_eq!(restart::restart_utc_now(), sample);
    });
    tokio::join!(check(future_utc), check(past_utc));
    assert!(restart::restart_utc_now() >= before);
    assert!(restart::restart_utc_now() <= chrono::Utc::now());
    let mut pending = Box::pin(restart::with_restart_test_utc(Some(future_utc), async {
        assert_eq!(restart::restart_utc_now(), future_utc);
        std::future::pending::<()>().await;
    }));
    std::future::poll_fn(|context| {
        assert!(std::future::Future::poll(pending.as_mut(), context).is_pending());
        std::task::Poll::Ready(())
    }).await;
    drop(pending);
    assert!(restart::restart_utc_now() >= before);
    assert!(restart::restart_utc_now() <= chrono::Utc::now());
    restart::with_restart_test_utc(None, async {
        assert!(restart::restart_utc_now() >= before);
        assert!(restart::restart_utc_now() <= chrono::Utc::now());
    }).await;
}

// Only the direct N2 -> N3 binding gets extra synthetic collateral. Neither
// the approved cash nor the derived loss is an input to the balance source.
const N3_OFFSET: i128 = 1_123_459_000_000_000_000;
fn rr27_n3_window(binding: &Value, previous: &Value) -> bool {
    binding["run_id"] == "rr27-public-n3"
        && binding["risk_window_id"] == "rr27-public-n3-window"
        && binding["authorization_ref"] == "rr27-public-n3-auth"
        && previous["old_run_id"] == "rr27-public-n2"
        && previous["old_risk_window_id"] == "rr27-public-n2-window"
        && previous["old_authorization_ref"] == "rr27-public-n2-auth"
}

// Only the first delivery is malformed. Keep the cold capture (including Q1) intact.
fn rr27_negative_delivery(capture: &Value, fault: &str, operation: &str, output: &Path) -> Value {
    assert!(matches!(operation, "observe" | "verify"));
    assert_eq!(capture["reusable_slot"]["operation"], operation);
    let (section, key, before, after) = match fault {
        "r27-incomplete" => ("/reconciliation", "complete", json!(true), Some(json!(false))),
        "r27-history-open" => ("/reconciliation", "positions_match_history", json!(true), Some(json!(false))),
        "r27-unexplained" => ("/account", "positions_explained", json!(true), Some(json!(false))),
        "r27-pagination" => ("/account", "pagination_complete", json!(true), Some(json!(false))),
        "r27-not-read-only" => ("", "read_only", json!(true), Some(json!(false))),
        "r27-account" => ("/account_identity", "chain_id", json!(56), Some(json!(1))),
        "r27-declarations" => {
            let orders = capture["reconciliation"]["declared_orders"].as_array().unwrap();
            let reversed: Vec<_> = orders.iter().rev().collect();
            assert_ne!(json!(orders), json!(reversed));
            ("/reconciliation", "declared_orders", json!(orders), Some(json!(reversed)))
        }
        "r27-positions-nonempty" => ("/account", "positions", json!([]), Some(json!([{}]))),
        "r27-positions-missing" => ("/account", "positions", json!([]), None),
        "r27-positions-null" => ("/account", "positions", json!([]), Some(Value::Null)),
        "r27-open_orders-nonempty" => ("/account", "open_orders", json!([]), Some(json!([{}]))),
        "r27-open_orders-missing" => ("/account", "open_orders", json!([]), None),
        "r27-open_orders-null" => ("/account", "open_orders", json!([]), Some(Value::Null)),
        "r27-missing-history" => ("/account", "claimed_win", json!([]), None),
        "r27-removed" | "r27-duplicate" | "r27-unseen" => {
            let original = &capture["account"]["settled_zero"];
            let mut rows = original.as_array().unwrap().clone();
            assert_eq!(rows.len(), 2);
            if fault == "r27-removed" {
                rows.pop().unwrap();
            } else {
                let mut extra = rows[0].clone();
                if fault == "r27-unseen" {
                    assert_eq!(operation, "verify");
                    assert!(rows.iter().all(|row| row["token"] != "99"));
                    extra["token"] = json!("99");
                }
                rows.push(extra);
            }
            ("/account", "settled_zero", original.clone(), Some(Value::Array(rows)))
        }
        "r27-null-history" => {
            assert_eq!(operation, "verify");
            ("/account", "settled_zero", capture["account"]["settled_zero"].clone(), Some(Value::Null))
        }
        "r27-stale" => {
            // Only this fresh overlay's E. Never search other dates or accept a supplied source.
            let root = output.ancestors().nth(if operation == "observe" { 2 } else { 3 }).unwrap();
            assert_eq!(root.file_name().unwrap(), "evidence");
            let path = root.join("launch-attempts/rr27-public-e/reconciliation-pass-1.json");
            assert!(path.ancestors().all(|part| !part.is_symlink()));
            use std::os::unix::fs::MetadataExt;
            let metadata = path.symlink_metadata().unwrap();
            assert!(metadata.is_file() && metadata.nlink() == 1 && metadata.len() <= 1_048_576);
            let previous: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(previous["reusable_slot"]["operation"], "observe");
            assert_eq!(previous["account_identity"], capture["account_identity"]);
            assert_eq!(previous["reconciliation"], capture["reconciliation"]);
            let prior = &previous["observation"];
            let current = &capture["observation"];
            let parse = |time: &Value| chrono::DateTime::parse_from_rfc3339(time.as_str().unwrap()).unwrap();
            assert!(parse(&prior["finished_at"]) < parse(&current["started_at"]));
            ("", "observation", current.clone(), Some(prior.clone()))
        }
        _ => panic!("unexpected delivery fault"),
    };
    let mut delivery = capture.clone();
    let fields = delivery.pointer_mut(section).unwrap().as_object_mut().unwrap();
    assert_eq!(fields.remove(key), Some(before.clone()));
    if let Some(value) = &after {
        fields.insert(key.into(), value.clone());
    }
    let mut restored = delivery.clone();
    let fields = restored.pointer_mut(section).unwrap().as_object_mut().unwrap();
    assert_eq!(fields.insert(key.into(), before), after);
    assert_eq!(&restored, capture);
    assert_ne!(&delivery, capture);
    delivery
}

#[tokio::test]
#[ignore = "isolated RR27 original-entry public bridge only"]
async fn rr27_public_account_pair_probe() {
    let (metadata, _, _, seed_orders) = PredictFunTrader::rr27_public_cash_fixture().await;
    let seed_identity = metadata.identity();
    println!("R25_RESPONSE={}",json!({"trading_address":metadata.identity().trading_address,
        "signer_address":metadata.identity().signer_address,"orders":seed_orders,"entry":Value::Null}));
    std::io::stdout().flush().unwrap();
    drop(metadata);
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let test_utc = request["test_utc"].as_str().map(|value| value.parse().unwrap());
        restart::with_restart_test_utc(test_utc, Box::pin(async {
        let (source, facts, trace, orders) = PredictFunTrader::rr27_public_cash_fixture().await;
        assert_eq!(source.identity(), seed_identity);
        assert_eq!(orders, seed_orders);
        let fault = request["fault"].as_str().unwrap_or("");
        let delivery = fault.strip_prefix("r27-e10-");
        let operation = request["operation"].as_str().unwrap();
        let gas_fault = match (operation, fault) {
            ("observe" | "verify", "r27-low-gas") => Some("r27-low-gas"),
            ("verify", "r27-gas-drift") => Some("r27-gas-drift"),
            _ => None,
        };
        let cash_step = match (operation, fault) {
            ("observe", "r27-first-plus") => 1i128,
            ("observe", "r27-first-minus") => -1,
            _ => 0,
        };
        let native_fault = if delivery.is_some() || gas_fault.is_some() || cash_step != 0 {
            assert!(matches!(operation, "observe" | "verify"));
            assert_eq!(std::env::var("RR27_PUBLIC_RAW_FAULT").unwrap_or_default(), "");
            ""
        } else {
            fault
        };
        let trader = restart::n25_fault_trader(&source, &orders, native_fault).rr_cold_owner(&source);
        if cash_step != 0 {
            *facts.cash_offset.lock().unwrap() = cash_step;
        }
        let cache_before = trader.rr27_history_cache();
        let before_rpc = facts.rpc_calls.lock().unwrap().len();
        let before_rest = facts.rest_calls.lock().unwrap().len();
        // Read-only operations have no runtime owner. Only the original seed
        // consumer can create attempts/reservations; capture its actual state.
        let mut runtime_states = Vec::new();
        let config = request["config"].as_str().unwrap();
        let output = request["output"].as_str().unwrap();
        let raw = std::fs::read_to_string(config).unwrap();
        let n3 = test_utc.is_some() && fault.is_empty() && match request["operation"].as_str() {
            Some("observe") => request["frame"].as_str()
                .and_then(|frame| serde_json::from_str::<Value>(frame).ok())
                .is_some_and(|frame| rr27_n3_window(&frame["binding"], &frame["safety_facts"])),
            Some("verify") => serde_json::from_str::<Value>(&raw).is_ok_and(|wire| {
                let approval = &wire["manual_restart_1d6a"];
                rr27_n3_window(approval, approval)
            }),
            _ => false,
        };
        if n3 { *facts.cash_offset.lock().unwrap() = N3_OFFSET; }
        let started = restart::restart_utc_now();
        let measured = PredictFunTrader::rr27_transport_measure(PredictFunTrader::cap25_measure(Box::pin(async {
        let (snapshot, preparation) = if request["operation"] == "observe" {
            let settings = RestartReadSettings::from_raw(&raw)?;
            let observation = restart::RestartObservation::from_frame(&raw,
                request["frame"].as_str().unwrap().as_bytes(), &orders,
                Path::new(config), Path::new(output), started)?;
            let budget = crate::config::run_parameters::StartupEquityIntent::from_raw(&raw)?.budget;
            let reader = restart::ReadOnlyRestartReader::from_fixture(settings,observation.clone(),trader,RunContext {
                confirmation:None, reconciled_orders:orders.clone(),rpc_url:Some(parse_rpc_url("https://synthetic.invalid").unwrap()),
                budget_atoms:Some(budget),restart_approval:None,restart_observation:Some(observation),
            })?;
            let read = reader.observe().await?;
            (read.snapshot().clone(), read.preparation().clone())
        } else {
            let params = crate::config::RunParameters::from_raw(&raw)?;
            let wire: Value = serde_json::from_str(&raw).unwrap();
            let approved = &wire["manual_restart_1d6a"];
            let approval_result = restart::for_live(&raw,&orders,approved["run_id"].as_str().unwrap(),
                approved["risk_window_id"].as_str().unwrap(),approved["authorization_ref"].as_str().unwrap());
            eprintln!("RR27_VERIFY_FOR_LIVE={:?}; utc={}; not_before={}; expires_at={}",
                approval_result.as_ref().map(|value| value.is_some()), started,
                approved["not_before"], approved["expires_at"]);
            let approval = approval_result?.unwrap();
            install_restart_entry_context(&trader,params.budget,approval.clone(),&orders);
            if request["operation"] == "verify" {
                let read = approval.read_for_reconcile(&trader).await?;
                (read.snapshot().clone(),read.preparation().clone())
            } else {
                assert_eq!(request["operation"], "seed");
                let (broker, _) = r25_seed_broker(trader, &params, approval, approved,
                    approved["run_id"].as_str().unwrap());
                broker.state.lock().live.controlled.as_mut().unwrap().phase1.clock =
                    Arc::new(crate::service::observation::FixtureClock::new(started));
                let seeded = live::seed_predict(&broker).await;
                let state = broker.state.lock();
                runtime_states.push(json!({"attempts":state.live.attempts.len(),
                    "reservations":state.live.reservations.values().map(|value|value.to_string()).collect::<Vec<_>>(),
                    "nonzero_reserves":state.live.reservations.values().filter(|value|!value.is_zero()).count()}));
                if seeded.is_err() {
                    assert!(state.live.baseline.is_none() && state.live.claims.is_empty()
                        && state.live.attempts.is_empty());
                }
                seeded?;
                assert!(state.live.claims.is_empty());
                assert_eq!(state.live.controlled.as_ref().unwrap().opening_claim_cash, U256::ZERO);
                (state.live.baseline.clone().unwrap(), Value::Null)
            }
        };
        Ok::<_, anyhow::Error>((snapshot, preparation))
        })));
        let mixed_verify = operation == "verify" && fault.is_empty()
            && std::env::var("RR27_PUBLIC_RAW_FAULT").as_deref() == Ok("mixed");
        let ((read_result, seed_receipt, slot_stats), transport) = if let Some(name) = gas_fault {
            PredictFunTrader::rr27_history_fault(name, measured).await
        } else if mixed_verify {
            PredictFunTrader::rr27_history_fault("mixed-order", measured).await
        } else {
            measured.await
        };
        if let Some(name) = gas_fault {
            assert!(transport[name].as_u64().unwrap() > 0);
            assert_eq!(transport[name], transport["rpc_success:eth_getBalance"]);
        }
        let (snapshot, preparation) = match read_result {
            Ok(read) => read,
            Err(error) => {
                assert!(!Path::new(output).exists());
                assert!(trace.signed.lock().unwrap().is_empty() && trace.posted.lock().unwrap().is_empty());
                println!("R25_RESPONSE={}", json!({"refused":format!("{error:#}"),
                    "measurement":{"stats":slot_stats,"runtime_states":runtime_states,
                        "signatures":trace.signed.lock().unwrap().len(),
                        "posts":trace.posted.lock().unwrap().len()}}));
                std::io::stdout().flush().unwrap();
                return;
            }
        };
        let expected = if n3 { 99_123_459u64 } else { 98_000_000 };
        if cash_step == 0 {
            assert_eq!(snapshot.collateral_atoms, Some(U256::from(expected) * U256::from(1_000_000_000_000u64)));
        } else {
            let atoms = 98_000_000_000_000_000_000i128 + cash_step;
            assert_eq!(snapshot.collateral_atoms, Some(U256::from(atoms as u128)));
            assert_eq!(preparation["current_takeover_facts"]["account_facts"]["collateral_atoms"], atoms.to_string());
        }
        if let Some(name) = gas_fault {
            let atoms = if name == "r27-low-gas" { 1_999_999_999_999_999u64 } else { 3_000_000_000_000_001u64 };
            assert_eq!(snapshot.gas_atoms, Some(U256::from(atoms)));
        }
        assert!(snapshot.claimed_win.is_empty() && snapshot.settled_zero.len()==2);
        assert!(trace.signed.lock().unwrap().is_empty() && trace.posted.lock().unwrap().is_empty());
        let mut result = projection(&snapshot,&orders,started,restart::restart_utc_now());
        result["restart_preparation"] = preparation;
        result["reusable_slot"] = json!({"operation":request["operation"],
            "cache_before":cache_before,"transport":transport,
            "cash_atoms":snapshot.collateral_atoms.unwrap().to_string(),"stats":slot_stats,
            "transport_rpc":facts.rpc_calls.lock().unwrap().len()-before_rpc,
            "transport_rest":facts.rest_calls.lock().unwrap().len()-before_rest,
            "signatures":trace.signed.lock().unwrap().len(),"posts":trace.posted.lock().unwrap().len(),
            "reserves":runtime_states.iter().map(|state|state["nonzero_reserves"].as_u64().unwrap()).sum::<u64>(),
            "runtime_states":runtime_states,"seed_preparation":seed_receipt});
        let bytes = if let Some(name) = delivery {
            let negative = rr27_negative_delivery(&result, &format!("r27-{name}"), operation, Path::new(output));
            serde_json::to_vec(&negative).unwrap()
        } else {
            serde_json::to_vec(&result).unwrap()
        };
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(output).unwrap();
        file.write_all(&bytes).unwrap();
        println!("R25_RESPONSE={{\"complete\":true}}");
        std::io::stdout().flush().unwrap();
        })).await;
    }
}

#[tokio::test]
#[ignore = "isolated RR27 original supervised public child only"]
async fn rr27_public_cash_pending_history_probe() {
    rr27_public_cash_pending_history_case(false, None).await;
}

#[tokio::test]
#[ignore = "isolated original Unknown to planned-expiry finish"]
async fn rr27_unknown_planned_expiry_finish() {
    rr27_public_cash_pending_history_case(true, None).await;
}

#[tokio::test]
#[ignore = "isolated same-chain writer inputs, controlled budget plus one atom"]
async fn rr27_seed_budget_plus() { rr27_public_cash_pending_history_case(false, Some("budget-plus")).await; }
#[tokio::test]
#[ignore = "isolated same-chain writer inputs, controlled budget minus one atom"]
async fn rr27_seed_budget_minus() { rr27_public_cash_pending_history_case(false, Some("budget-minus")).await; }
#[tokio::test]
#[ignore = "isolated same-chain writer inputs, missing execution leg"]
async fn rr27_history_missing_leg() { rr27_public_cash_pending_history_case(false, Some("missing-leg")).await; }
#[tokio::test]
#[ignore = "isolated same-chain writer inputs, undeclared history"]
async fn rr27_history_extra_hash() { rr27_public_cash_pending_history_case(false, Some("extra-hash")).await; }
#[tokio::test]
#[ignore = "isolated same-chain writer inputs, duplicate history event"]
async fn rr27_history_duplicate_event() { rr27_public_cash_pending_history_case(false, Some("duplicate-event")).await; }
#[tokio::test]
#[ignore = "same-chain Final facts component, not an entry refusal"]
async fn rr27_final_history_facts() { rr27_public_cash_pending_history_case(false, Some("q1")).await; }

async fn rr27_public_cash_pending_history_case(standalone_unknown: bool, negative: Option<&'static str>) {
    let test_utc = std::env::var("BTC5M_RR27_TEST_UTC").ok()
        .map(|value| value.parse().unwrap());
    // Both samples are fixed by Python's explicit schedule before input exists.
    // A later child/seed start must not shift the same window's finish forward.
    let finish_utc = std::env::var("BTC5M_RR27_TEST_FINISH_UTC").ok()
        .map(|value| value.parse::<chrono::DateTime<chrono::Utc>>().unwrap());
    restart::with_restart_test_utc(test_utc, Box::pin(async {
    use crate::service::observation::{Clock, FixtureClock};
    use crate::bot::runtime::live_control::{watch_broker,r16_cash_drive};
    let argv: Vec<String> = serde_json::from_str(&std::env::var("BTC5M_RR27_PUBLIC_CHILD_ARGV_JSON").unwrap()).unwrap();
    let case = if standalone_unknown { "expiry-unknown".to_owned() } else {
        std::env::var("BTC5M_RR27_FIXTURE_CASE").unwrap()
    };
    let unproven = case == "expiry-unknown-unproven";
    if unproven { assert!(!standalone_unknown && negative.is_none()); }
    let unknown = standalone_unknown || unproven || (negative.is_none() && case == "expiry-unknown");
    assert!(["normal-origin","cash-target","expiry-early","expiry-utc-only",
        "expiry-elapsed-only","expiry-fault-before","expiry-fault-after",
        "expiry-cleanup-timeout","expiry-early-then-deadline","expiry-manual",
        "expiry-parent-before","expiry-parent-after","expiry-loss",
        "expiry-halted","expiry-read-error","expiry-cash","expiry-no-fresh",
        "seed-cash-plus","seed-cash-minus","expiry-unknown","expiry-unknown-unproven"].contains(&case.as_str()));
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
    let (source,facts,trace,seed_orders) = if unknown {
        PredictFunTrader::rr27_public_cash_unknown_fixture(unproven).await
    } else { PredictFunTrader::rr27_public_cash_fixture().await };
    let n3 = rr27_n3_window(approved, approved);
    let rotation = test_utc.is_some() && case == "normal-origin" && negative.is_none()
        && (n3 || (run_id == "rr27-public-n2" && approved["old_run_id"] == "rr27-public-e"));
    if rotation && n3 { *facts.cash_offset.lock().unwrap() = N3_OFFSET; }
    assert_eq!(seed_orders,orders);
    assert_eq!(fields["--predict-budget-confirmation"].to_ascii_lowercase(),format!("56:{}:predict-account",source.identity().trading_address).to_ascii_lowercase());
    let params = crate::config::RunParameters::from_raw(&raw).unwrap();
    let approval = restart::for_live(&raw,&orders,run_id,&fields["--controlled-risk-window-id"],&fields["--controlled-authorization-ref"]).unwrap().unwrap();
    install_restart_entry_context(&source,params.budget,approval.clone(),&orders);
    let (mut broker,trader) = r25_seed_broker(source,&params,approval,approved,run_id);
    broker.controlled.as_mut().unwrap().started_at = fields["--controlled-started-at"].parse().unwrap();
    broker.controlled.as_mut().unwrap().deadline_at = fields["--controlled-deadline-at"].parse().unwrap();
    // Public dispatch deadlines are millisecond UTC; align the raw fixture
    // clock once, before construction, so advancing to that boundary is exact.
    let now = chrono::DateTime::from_timestamp_millis(restart::restart_utc_now().timestamp_millis()).unwrap();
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
        if case != "cash-target" {
            // Reconstruct through the production constructor before seed so
            // UTC and elapsed share this approved window, not risk_fixture's.
            let mut phase1 = run.phase1.clone();
            phase1.clock = clock.clone();
            let options = run.options.clone();
            assert_eq!(options.budget_secs, 21600);
            options.restart_approval.as_ref().unwrap().check_window(
                options.operations_mode.as_str(), options.budget_secs,
                broker.controlled.as_ref().unwrap().started_at, options.deadline_at, &params).unwrap();
            *run = crate::bot::runtime::live_control::ControlledLiveState::new(
                run_id.into(), phase1, options, trader.identity());
            assert!(run.planned_expiry_scope, "normal-origin must carry an actual non-recovery Current approval");
        }
    }
    if case == "expiry-no-fresh" {
        live::seed_predict(&broker).await.unwrap();
        assert!(broker.state.lock().live.baseline.as_ref().unwrap().complete);
        // Keep the real successful opening proof, then make the original
        // cleanup unable to obtain a new account snapshot. Do not fake a read.
        broker.taker = None;
    }
    let broker = Arc::new(broker);
    if let Some(fault) = negative {
        let context_before = trader.rr27_seed_consumer_context();
        let cache_before = trader.rr27_history_cache();
        if fault == "q1" {
            let (result, witness) = trader.rr27_seed_witness(live::seed_predict(&broker)).await;
            result.unwrap();
            trader.rr27_final_facts_control(&witness["seed_preparation"]["current_takeover_facts"]);
            let mut file = std::fs::OpenOptions::new().write(true).create_new(true)
                .open(config.parent().unwrap().join("rr27-q1-component.json")).unwrap();
            file.write_all(serde_json::to_string(&witness).unwrap().as_bytes()).unwrap();
            return;
        }
        if matches!(fault, "budget-plus" | "budget-minus") {
            let mut state = broker.state.lock();
            let budget = &mut state.live.controlled.as_mut().unwrap().options.params.budget;
            assert_eq!(Some(budget.to_string()), context_before["budget_atoms"].as_str().map(str::to_owned));
            *budget = if fault == "budget-plus" { *budget + U256::from(1) } else { *budget - U256::from(1) };
        }
        let (result, transport) = PredictFunTrader::rr27_transport_measure(
            PredictFunTrader::rr27_history_fault(fault, live::seed_predict(&broker))).await;
        let error = result.unwrap_err().to_string();
        let expected = match fault {
            "budget-plus" => "CASH_BUDGET_MISMATCH",
            "budget-minus" => "RESTART_RISK_NOT_EXPRESSIBLE",
            "missing-leg" => "HISTORY_NOT_CLOSED",
            "extra-hash" => "UNEXPLAINED_HISTORY",
            "duplicate-event" => "AMBIGUOUS_MATCH_DUPLICATE",
            _ => unreachable!(),
        };
        let state = broker.state.lock();
        let proof = json!({"fault":fault,"error":error,"expected":expected,
            "cache_before":cache_before,"context_before":context_before,
            "context_after":trader.rr27_seed_consumer_context(),"transport":transport,
            "baseline_present":state.live.baseline.is_some(),"attempts":state.live.attempts.len(),
            "claims":state.live.claims.len(),"reservations":state.live.reservations.len(),
            "signatures":trace.signed.lock().unwrap().len(),"posts":trace.posted.lock().unwrap().len()});
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true)
            .open(config.parent().unwrap().join(format!("rr27-{fault}-refusal.json"))).unwrap();
        file.write_all(serde_json::to_string(&proof).unwrap().as_bytes()).unwrap();
        assert_eq!(error, expected, "{proof}");
        assert!(state.live.baseline.is_none() && state.live.attempts.is_empty() && state.live.claims.is_empty());
        assert!(state.live.reservations.values().all(|amount| *amount == U256::ZERO));
        assert_eq!(proof["context_before"], proof["context_after"]);
        assert_eq!(proof["signatures"], 0); assert_eq!(proof["posts"], 0);
        assert!(transport["rpc_request:eth_getBlockByNumber"].as_u64().unwrap_or(0) > 0);
        return;
    }
    // The standalone Unknown case uses the existing in-process ACK channel;
    // unlike the supervised public child, it has no stdin parent to watch.
    if !standalone_unknown { watch_broker(broker.clone()); }
    if matches!(case.as_str(), "seed-cash-plus" | "seed-cash-minus") {
        *facts.cash_offset.lock().unwrap() = if case == "seed-cash-plus" { 1 } else { -1 };
        let rpc_before = facts.rpc_calls.lock().unwrap().len();
        let result = live::seed_predict(&broker).await;
        let state = broker.state.lock();
        assert!(result.is_err(), "full seed must reject changed raw opening cash");
        assert!(state.live.baseline.is_none());
        assert!(state.live.reservations.values().all(|amount| *amount == U256::ZERO));
        assert!(trace.signed.lock().unwrap().is_empty() && trace.posted.lock().unwrap().is_empty());
        assert!(facts.rpc_calls.lock().unwrap().len() > rpc_before);
        eprintln!("RR27_FULL_SEED_REFUSAL={}", json!({"case":case,
            "error":result.err().unwrap().to_string(),"baseline_present":state.live.baseline.is_some(),
            "cash_offset_atoms":*facts.cash_offset.lock().unwrap(),"signatures":0,"posts":0,
            "rpc_calls":&facts.rpc_calls.lock().unwrap()[rpc_before..]}));
        return;
    }
    if case != "expiry-no-fresh" {
        // Observe the same trader installed in this broker, around the actual
        // seed call. No capture scope changes the consumer's SEED phase.
        let context_before = trader.rr27_seed_consumer_context();
        let cache_before = trader.rr27_history_cache();
        let ((seeded, witness), transport) = PredictFunTrader::rr27_transport_measure(
            trader.rr27_seed_witness(live::seed_predict(&broker))).await;
        seeded.unwrap();
        assert_eq!(witness["qualify_calls"], 1); assert_eq!(witness["success_calls"], 1);
        assert_eq!(witness["phase"], "SEED"); assert_eq!(witness["same_instance"], true);
        assert_eq!(witness["success_same_instance"], true);
        assert_eq!(witness["receipt_scope"], false); assert_eq!(witness["recovery"], false);
        assert_eq!(witness["success_recovery"], false);
        let context_after = trader.rr27_seed_consumer_context();
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        let baseline = state.live.baseline.as_ref().unwrap();
        if rotation {
            let quantum = U256::from(1_000_000_000_000u64);
            let cash = baseline.collateral_atoms.unwrap();
            assert_eq!(run.options.params.loss, cash / (quantum * U256::from(5)) * quantum);
            assert_eq!(run.options.params.budget, U256::from(98_000_000u64) * quantum);
            let start = broker.controlled.as_ref().unwrap().started_at;
            assert_eq!(now, start);
            assert_eq!(run.options.deadline_at, start + chrono::Duration::hours(6));
            assert_eq!(run.run_deadline_elapsed_ms, clock.now().unwrap().elapsed_ms + 21_600_000);
            assert!(state.live.applied_collateral_fee.is_empty() && state.live.applied_share_fee.is_empty());
            assert!(state.live.net_cash.is_empty() && state.live.net_inventory.is_empty());
        }
        let receipt = json!({"schema_version":"rr27-test-seed-consumption/1",
            "witness":witness,"transport":transport,"cache_before":cache_before,
            "cache_after":trader.rr27_history_cache(),
            "opening_claim_cash":run.opening_claim_cash.to_string(),"claims":state.live.claims.len(),
            "run_id":broker.controlled.as_ref().unwrap().run_id,
            "risk_window_id":run.options.risk_window_id,
            "authorization_ref":run.options.authorization_ref,
            "context_before":context_before,"context_after":context_after,
            "baseline_collateral_atoms":baseline.collateral_atoms.map(|amount|amount.to_string()),
            "baseline_open_orders":baseline.open_orders,
            "seed_snapshot":{
                "identity":{"chain_id":baseline.identity.chain_id,
                    "trading_address":baseline.identity.trading_address,
                    "signer_address":baseline.identity.signer_address},
                "collateral_atoms":baseline.collateral_atoms.map(|amount|amount.to_string()),
                "gas_atoms":baseline.gas_atoms.map(|amount|amount.to_string()),
                "positions":baseline.positions.iter().map(|(token,amount)|
                    json!({"token":token,"atoms":amount.to_string()})).collect::<Vec<_>>(),
                "positions_explained":baseline.positions_explained,
                "complete":baseline.complete,
                "settled_zero":baseline.settled_zero.iter().map(|row|json!({
                    "token":row.token,"market_id":row.market_id,"oracle_status":row.oracle_status,
                    "trading_status":row.trading_status,"outcome_status":row.outcome_status,
                    "payout_millionths":row.payout_millionths})).collect::<Vec<_>>(),
                "claimed_win":baseline.claimed_win.iter().map(|row|json!({
                    "token":row.token,"market_id":row.market_id,"oracle_status":row.oracle_status,
                    "trading_status":row.trading_status,"outcome_status":row.outcome_status,
                    "payout_millionths":row.payout_millionths,
                    "inventory_atoms":row.inventory_atoms.to_string(),
                    "claim_atoms":row.claim_atoms.to_string()})).collect::<Vec<_>>()},
            "reservations":state.live.reservations.values().map(|amount|amount.to_string()).collect::<Vec<_>>(),
            "local_holdings":state.holdings.len(),"local_resting":state.resting.len(),
            "accounting_cash_atoms":crate::bot::runtime::live_events::state_accounting(&state)
                .cash.map(|amount|amount.to_string()),
            "attempts":state.live.attempts.len(),
            "signatures":trace.signed.lock().unwrap().len(),
            "posts":trace.posted.lock().unwrap().len(),
            "unobserved":["per-order transport consumption trace","raw child stdout/stderr bytes"]});
        let mut file = std::fs::OpenOptions::new().write(true).create_new(true)
            .open(config.parent().unwrap().join("rr27-seed-consumption.json")).unwrap();
        file.write_all(serde_json::to_string(&receipt).unwrap().as_bytes()).unwrap();
    }
    if matches!(case.as_str(), "cash-target" | "expiry-cash" | "expiry-unknown" | "expiry-unknown-unproven") {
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
            let actual = if test_utc.is_some() {
                // Fixed one-millisecond synthetic feed cadence, independent of
                // approval/event timestamps. Advance UTC and elapsed together.
                clock.now().unwrap().utc + chrono::Duration::milliseconds(1)
            } else { restart::restart_utc_now() };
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
            {
                let state = broker.state.lock();
                let pending = state.live.controlled.as_ref().unwrap().pending_candidate.as_ref();
                eprintln!("RR27_CASH_SEND_BINDING={}", json!({
                    "candidate":candidate.candidate_id(), "inputs_match":candidate.matches_inputs(&market,&book),
                    "pending":pending.map(|item|item.context.candidate_id()),
                    "same_candidate":pending.is_some_and(|item|item.context.same_candidate(&candidate))}));
            }
            let unknown_ack = standalone_unknown.then(|| candidate_tests::ack_next(broker.clone(), false));
            let attempted = broker.take_live_candidate(crate::bot::runtime::taker::LiveCandidateRequest { market:&market,yes_book:&book,candidate:&candidate }).await;
            if let Some(ack) = unknown_ack { ack.join().unwrap(); }
            if let Err(error) = &attempted {
                eprintln!("RR27_CASH_SEND_FAILURE={}", json!({"error":format!("{error:?}"),
                    "window_clock":clock.now().unwrap().utc,
                    "signed_expirations":trace.signed.lock().unwrap().iter()
                        .map(|order|order.get("expiration").cloned()).collect::<Vec<_>>() }));
            }
            if unknown {
                assert!(attempted.err().unwrap().to_string().contains("response deliberately lost"));
                let state = broker.state.lock();
                assert_eq!(state.live.attempts.len(), 1);
                assert_eq!(state.live.attempts[&1].lock().submission, crate::service::venue::Submission::Unknown);
                assert!(state.live.reservations.values().any(|amount| *amount > U256::ZERO));
                assert_eq!(trace.signed.lock().unwrap().len(), 1);
                assert_eq!(trace.posted.lock().unwrap().len(), 1);
                let channel = &state.live.controlled.as_ref().unwrap().channel;
                assert!(channel.pending().is_none());
                let acknowledged = channel.confirmed();
                assert_eq!(acknowledged.len(), 1);
                assert_eq!(Some(&acknowledged[0].signed_hash), state.live.attempts[&1].lock().identity.signed_hash.as_ref());
                eprintln!("RR27_UNKNOWN_RETAINED={}", json!({"submission":"UNKNOWN",
                    "reserved":state.live.reservations.values().map(|amount|amount.to_string()).collect::<Vec<_>>(),
                    "ack_seq":acknowledged[0].seq,"ack_hash":acknowledged[0].signed_hash,
                    "signed":1,"posted":1}));
                break;
            }
            let outcome = attempted.unwrap();
            assert!(matches!(outcome.result,crate::bot::runtime::TakeResult::Filled{..}));
            live::sync_predict(&broker).await.unwrap();
            markets.push(market);
        }
        if unknown {
            let remaining = (broker.state.lock().live.controlled.as_ref().unwrap().options.deadline_at
                - clock.now().unwrap().utc).num_milliseconds();
            assert!(remaining > 0);
            clock.advance(remaining as u64);
            broker.wait_controlled_stop().await;
            broker.stop_entries(crate::bot::runtime::ControlledStop::Deadline);
            assert_eq!(broker.entry_stop_reason(), Some("DEADLINE"));
            let state = broker.state.lock();
            let run = state.live.controlled.as_ref().unwrap();
            assert!(clock.now().unwrap().elapsed_ms >= run.run_deadline_elapsed_ms);
            assert_eq!(clock.now().unwrap().utc, run.options.deadline_at);
            assert_eq!(state.live.attempts[&1].lock().submission, crate::service::venue::Submission::Unknown);
            assert!(state.live.reservations.values().any(|amount| *amount > U256::ZERO));
            assert_eq!(run.control.lock().stop.as_ref().unwrap().reason, "FACT_INCOMPLETE");
            assert_eq!(trace.signed.lock().unwrap().len(), 1);
            assert_eq!(trace.posted.lock().unwrap().len(), 1);
            eprintln!("RR27_UNKNOWN_AT_DEADLINE={}", json!({"utc":clock.now().unwrap().utc,
                "elapsed_ms":clock.now().unwrap().elapsed_ms,"signed":1,"posted":1,
                "first_reason":run.control.lock().stop.as_ref().unwrap().reason,
                "reserved":state.live.reservations.values().map(|amount|amount.to_string()).collect::<Vec<_>>() }));
        } else {
        assert_eq!(trace.signed.lock().unwrap().len(),2);
        assert_eq!(trace.posted.lock().unwrap().len(),2);
        if case == "expiry-cash" {
            let remaining = (broker.state.lock().live.controlled.as_ref().unwrap().options.deadline_at
                - clock.now().unwrap().utc).num_milliseconds();
            assert!(remaining > 0);
            clock.advance(remaining as u64);
            broker.wait_controlled_stop().await;
            // WaitCash may end the wait first. Record the actual scheduled
            // stop through the original broker at the reached deadline.
            broker.stop_entries(crate::bot::runtime::ControlledStop::Deadline);
            assert_eq!(broker.entry_stop_reason(), Some("DEADLINE"));
            assert!(crate::bot::runtime::live_control::ControlledLiveState::planned_expiry_at(
                &broker.state.lock().live.controlled.as_ref().unwrap().control.lock()).is_some());
            eprintln!("RR27_CASH_PENDING_AT_DEADLINE={}", json!({
                "utc":clock.now().unwrap().utc,"elapsed_ms":clock.now().unwrap().elapsed_ms,
                "signed":trace.signed.lock().unwrap().len(),"posted":trace.posted.lock().unwrap().len()}));
        }
        facts.round(r16_cash_drive::resolved(markets.remove(0),0.0));
        facts.round(r16_cash_drive::resolved(markets.remove(0),1.0));
        let actual = if case == "expiry-cash" {
            clock.now().unwrap().utc
        } else if test_utc.is_some() {
            clock.now().unwrap().utc + chrono::Duration::milliseconds(1)
        } else { restart::restart_utc_now() };
        let elapsed = if case == "expiry-cash" { 0 } else {
            (actual-clock.now().unwrap().utc).num_milliseconds().max(1) as u64 };
        clock.advance(elapsed);
        clock.set_utc(actual);
        broker.settle_resolved(r16_fixture::data(&trader).as_ref()).await.unwrap();
        // Reconcile the official outcomes before the final cleanup reconciliation.
        live::sync_predict(&broker).await.unwrap();
        }
    } else {
        let remaining = (broker.state.lock().live.controlled.as_ref().unwrap().options.deadline_at
            - clock.now().unwrap().utc).num_milliseconds();
        assert!(remaining > 0);
        if case == "expiry-fault-before" {
            broker.state.lock().live.controlled.as_mut().unwrap()
                .stop("CONTROL_CHANNEL",true,clock.now().unwrap().utc);
        }
        if case == "expiry-parent-before" {
            broker.stop_entries(crate::bot::runtime::ControlledStop::ParentLost);
        }
        if case == "expiry-manual" {
            broker.state.lock().live.controlled.as_mut().unwrap()
                .stop("MANUAL_STOP",true,clock.now().unwrap().utc);
        }
        match case.as_str() {
            "expiry-early" => broker.stop_entries(crate::bot::runtime::ControlledStop::Deadline),
            "expiry-early-then-deadline" => {
                broker.stop_entries(crate::bot::runtime::ControlledStop::Deadline);
                clock.advance(remaining as u64);
            }
            "expiry-utc-only" => clock.set_utc(clock.now().unwrap().utc
                +chrono::Duration::milliseconds(remaining)),
            "expiry-elapsed-only" => {
                let utc = clock.now().unwrap().utc;
                clock.advance(remaining as u64);
                clock.set_utc(utc);
            }
            _ => clock.advance(remaining as u64),
        }
        broker.wait_controlled_stop().await;
        if case == "expiry-fault-after" {
            broker.state.lock().live.controlled.as_mut().unwrap()
                .stop("CONTROL_CHANNEL",true,clock.now().unwrap().utc);
        }
        if case == "expiry-parent-after" {
            broker.stop_entries(crate::bot::runtime::ControlledStop::ParentLost);
        }
        if case == "expiry-loss" {
            broker.state.lock().live.controlled.as_mut().unwrap().loss_latched = true;
        }
        if case == "expiry-halted" { broker.state.lock().halted = true; }
        if case == "expiry-read-error" {
            // The original cleanup reads the latest header, not the redemption
            // census's fixed 0x125. Inject an actual authoritative cash drift.
            *facts.cash_offset.lock().unwrap() = 1;
        }
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        if rotation {
            let stopped = clock.now().unwrap();
            assert_eq!(stopped.utc, run.options.deadline_at);
            assert_eq!(stopped.elapsed_ms, run.run_deadline_elapsed_ms);
            assert!(crate::bot::runtime::live_control::ControlledLiveState::planned_expiry_at(
                &run.control.lock()).is_some());
        }
        eprintln!("RR27_EXPIRY_STOP={}", json!({
            "witness": crate::bot::runtime::live_control::ControlledLiveState::planned_expiry_at(&run.control.lock()).is_some(),
            "utc":clock.now().unwrap().utc,"elapsed_ms":clock.now().unwrap().elapsed_ms,
            "deadline_at":run.options.deadline_at,"deadline_elapsed_ms":run.run_deadline_elapsed_ms}));
    }
    // This schedule is fixed by the test before any approval is read. Finish
    // must see the later sample too, not the scope's opening-time sample.
    let finish_utc = if standalone_unknown { Some(clock.now().unwrap().utc) } else {
        finish_utc.or_else(|| test_utc.map(|sample| if case == "normal-origin" {
            sample + chrono::Duration::hours(6)
        } else { sample }))
    };
    if let Some(sample) = finish_utc {
        eprintln!("RR27_TEST_CLOCK_FINISH={}", json!({
            "sample":sample,"window_clock":clock.now().unwrap().utc}));
        assert_eq!(sample, clock.now().unwrap().utc);
    }
    restart::with_restart_test_utc(finish_utc, Box::pin(async {
    let data = r16_fixture::data(&trader);
    let rpc_before_finish = facts.rpc_calls.lock().unwrap().len();
    if case == "expiry-cleanup-timeout" {
        // Block the original sync_predict operation lane, not a substitute
        // future: cleanup cannot complete before its nonzero budget expires.
        let lane = broker.live_operation_lane().unwrap();
        let held = lane.lock().await;
        let budget = std::time::Duration::from_millis(25);
        let began = std::time::Instant::now();
        let mut finish = Box::pin(broker.finish_controlled_live_with(
            data.as_ref(), budget, std::time::Duration::ZERO));
        std::future::poll_fn(|context| {
            assert!(std::future::Future::poll(finish.as_mut(), context).is_pending());
            std::task::Poll::Ready(())
        }).await;
        // Poll after the timer has elapsed while the lane is still held:
        // timeout cancels cleanup and full finish waits on its final lane.
        tokio::time::sleep(budget + std::time::Duration::from_millis(10)).await;
        std::future::poll_fn(|context| {
            assert!(std::future::Future::poll(finish.as_mut(), context).is_pending());
            std::task::Poll::Ready(())
        }).await;
        assert!(began.elapsed() >= budget);
        drop(held);
        finish.await;
        eprintln!("RR27_CLEANUP_PENDING_TIMEOUT={}", json!({
            "budget_ms":budget.as_millis(),"held_ms":began.elapsed().as_millis(),
            "first_poll_pending":true,"post_budget_poll_pending":true}));
    } else if unknown {
        use crate::service::venue::AttemptPhase;
        let (hash, before, reserve) = {
            let state = broker.state.lock();
            assert!(state.live.baseline.as_ref().unwrap().complete);
            assert!(!state.live.watermarks.contains_key(&1));
            let record = state.live.attempts[&1].lock();
            assert_eq!(record.phase, AttemptPhase::MayHaveSubmitted);
            let run = state.live.controlled.as_ref().unwrap();
            assert_eq!(record.identity.signed_hash.as_ref(), Some(&run.channel.confirmed()[0].signed_hash));
            (record.identity.signed_hash.clone().unwrap(), run.account_read.clone(), state.live.reservations[&1])
        };
        assert!(reserve > U256::ZERO);
        let budget = std::time::Duration::from_secs(1);
        let began = tokio::time::Instant::now();
        let (_, counts) = PredictFunTrader::rr27_transport_measure(
            broker.finish_controlled_live_with(data.as_ref(), budget, std::time::Duration::ZERO)
        ).await;
        let elapsed = began.elapsed();
        let state = broker.state.lock();
        let run = state.live.controlled.as_ref().unwrap();
        let after = run.account_read.as_ref();
        let stamp = |read: &crate::bot::runtime::live_control::LiveAccountRead| {
            assert_eq!(read.snapshot.identity, run.identity);
            json!({"checked_at":read.checked.utc,"checked_elapsed_ms":read.checked.elapsed_ms,
                "next_attempt_id":read.next_attempt_id,"generations":read.generations})
        };
        let prior = before.as_ref().map(stamp);
        let current = after.map(stamp);
        let calls = facts.rpc_calls.lock().unwrap();
        let fresh = &calls[rpc_before_finish..];
        let record = state.live.attempts[&1].lock();
        assert_eq!(state.live.attempts.len(), 1);
        assert_eq!(record.identity.signed_hash.as_ref(), Some(&hash));
        assert!(state.live.baseline.as_ref().unwrap().complete);
        assert_eq!(state.live.watermarks[&1].is_complete(), !unproven);
        let reads = counts[format!("rest_success:GET:/orders/{hash}")].as_u64().unwrap();
        let missing = counts[format!("unavailable_matches:{hash}")].as_u64().unwrap_or(0);
        let accounts = counts["rest_request:GET:/account"].as_u64().unwrap_or(0);
        assert!(reads > 0);
        assert_eq!(accounts > 0, !unproven);
        if unproven {
            // live.rs:1222 would overwrite this adapter reason on a failed consume.
            assert_eq!(record.last_reason.as_deref(), Some("RR27 synthetic match page unavailable"));
            // live.rs:1253 skips the account batch at :978 for this non-Closed attempt.
            assert!(elapsed < budget);
            assert!(missing > 0 && state.halted);
            assert_eq!(record.phase, AttemptPhase::MayHaveSubmitted);
            assert_eq!(state.live.reservations[&1], reserve);
            assert!(!state.live.applied_q.contains_key(&1));
            assert_eq!(prior, current);
            assert_eq!(before.as_ref().map(|read| &read.snapshot), after.map(|read| &read.snapshot));
            assert!(!fresh.iter().any(|method| method == "eth_getBalance"));
        } else {
            assert_eq!(missing, 0);
            assert_eq!(record.phase, AttemptPhase::Closed);
            assert_eq!(state.live.applied_q[&1], record.request_gross_atoms);
            assert_eq!(state.live.reservations[&1], U256::ZERO);
            assert!(fresh.iter().any(|method| method == "eth_getBlockByNumber"));
            let read = after.unwrap();
            assert_ne!(prior, current);
            assert!(read.snapshot.complete);
            assert_eq!(read.generations, state.live.generation);
            assert_eq!(read.checked.utc, clock.now().unwrap().utc);
            assert_eq!(read.checked.elapsed_ms, clock.now().unwrap().elapsed_ms);
        }
        eprintln!("RR27_UNKNOWN_FINISH_ACCOUNT_READ={}", json!({
            "rpc_calls":fresh,"before":prior,"after":current,"signed_hash":hash,
            "order_reads":reads,"account_requests":accounts,"missing_pages":missing,
            "finish_ms":elapsed.as_millis(),
            "checked_at":after.map(|read|read.checked.utc),
            "checked_elapsed_ms":after.map(|read|read.checked.elapsed_ms)}));
    } else {
        broker.finish_controlled_live_with(data.as_ref(),std::time::Duration::from_secs(1),std::time::Duration::ZERO).await;
    }
    if case == "expiry-no-fresh" {
        let calls = facts.rpc_calls.lock().unwrap();
        assert_eq!(calls.len(), rpc_before_finish);
        eprintln!("RR27_FINISH_ACCOUNT_READ_UNAVAILABLE={}", json!({
            "opening_complete":true,"fresh_rpc_calls":calls.len()-rpc_before_finish,
            "cleanup_venue_present":broker.taker.is_some()}));
    }
    if case == "expiry-read-error" {
        let calls = facts.rpc_calls.lock().unwrap();
        assert!(calls[rpc_before_finish..].iter().any(|method| method == "eth_getBlockByNumber"));
        eprintln!("RR27_FINISH_ACCOUNT_READ_DRIFT={}", json!({"fault":"cash_offset_plus_one_atom",
            "rpc_calls_during_finish":&calls[rpc_before_finish..]}));
    }
    })).await;
    let state = broker.state.lock();
    assert!(state.live.controlled.as_ref().unwrap().emitter.is_finished());
    if rotation {
        let run = state.live.controlled.as_ref().unwrap();
        let closing = run.account_read.as_ref().unwrap();
        let opening = state.live.baseline.as_ref().unwrap();
        assert_eq!(closing.checked.utc, run.options.deadline_at);
        assert_eq!(closing.checked.elapsed_ms, run.run_deadline_elapsed_ms);
        assert_eq!(closing.snapshot.collateral_atoms, opening.collateral_atoms);
        assert_eq!(closing.snapshot.gas_atoms, opening.gas_atoms);
        assert!(state.live.applied_collateral_fee.is_empty() && state.live.applied_share_fee.is_empty());
        assert!(state.live.net_cash.is_empty() && state.live.net_inventory.is_empty());
    }
    if unknown {
        let run = state.live.controlled.as_ref().unwrap();
        let control = run.control.lock();
        assert!(control.stop.as_ref().unwrap().takeover_required);
        assert_eq!(control.stop.as_ref().unwrap().reason, "FACT_INCOMPLETE");
        assert_eq!(control.state, crate::bot::runtime::live_control::LiveRunState::Handoff);
        drop(control);
        assert_eq!(crate::bot::runtime::live_events::state_accounting(&state).status, "INCOMPLETE");
        assert_eq!(trace.signed.lock().unwrap().len(), 1);
        assert_eq!(trace.posted.lock().unwrap().len(), 1);
        assert_eq!(state.live.attempts[&1].lock().submission, crate::service::venue::Submission::Unknown);
        if unproven {
            assert!(state.live.reservations.values().any(|value| *value > U256::ZERO));
        } else {
            assert!(state.live.reservations.values().all(|value| value.is_zero()));
        }
        eprintln!("RR27_UNKNOWN_FINISH={}", json!({"emitter_finished":true,"signed":1,"posted":1,
            "takeover_required":true,"rpc_calls":facts.rpc_calls.lock().unwrap().len(),
            "reserved":state.live.reservations.values().map(|value|value.to_string()).collect::<Vec<_>>()}));
    } else { assert!(state.live.reservations.values().all(|value|*value==U256::ZERO)); }
    assert!(facts.paid.lock().unwrap().is_empty());
    let hashes: Vec<_> = trace.orders.lock().unwrap().iter().map(|order|order.hash.clone()).collect();
    if unknown { assert_eq!(hashes.len(), 1); }
    else { assert_eq!(hashes.len(),if matches!(case.as_str(), "cash-target" | "expiry-cash") {2}else{0}); }
    let ledger = json!({"run_id":run_id,"seed_orders":seed_orders,"live_hashes":hashes,
        "signed":*trace.signed.lock().unwrap(),"posted":*trace.posted.lock().unwrap()});
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(config.parent().unwrap().join("rr27-independent-ledger.json")).unwrap();
    file.write_all(serde_json::to_string(&ledger).unwrap().as_bytes()).unwrap();
    })).await;
}
