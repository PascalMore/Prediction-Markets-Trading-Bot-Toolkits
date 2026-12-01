//! Startup history regressions through the original account consumer.
use super::*;

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires the empty protected scratch overlay at the compiled fixture root"]
fn checkpoint_original_controller_reads_companion_before_seed() {
    use crate::config::{controlled_live::*, ControlledRun};
    use crate::service::clob::sha256;
    use chrono::{SecondsFormat, TimeDelta, Utc};
    use std::{fs, io::Write, os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt}, path::Path,
        process::{Command, Stdio}};

    const CASE: &str = "service::predict_fun::account::startup_history_tests::checkpoint_original_controller_reads_companion_before_seed";
    let bot = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = bot.ancestors().nth(5).unwrap();
    assert!(root.to_string_lossy().contains("/.hermes/profiles/yquantdeveloper/cache/scratch/"));
    if std::env::var_os("BTC5M_TEST_CONTEXT_PIPE_CHILD").is_none() {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([CASE, "--exact", "--ignored", "--nocapture"])
            .env("BTC5M_TEST_CONTEXT_PIPE_CHILD", "1").stdin(Stdio::piped())
            .spawn().unwrap();
        drop(child.stdin.take());
        assert!(child.wait().unwrap().success());
        return;
    }
    require_control_pipe().unwrap();
    assert!(root.ancestors().all(|path| fs::symlink_metadata(path).is_ok_and(|metadata|
        metadata.is_dir() && metadata.permissions().mode() & 0o022 == 0)));
    assert!(fs::read_dir(root).unwrap().next().is_none(), "fixture overlay must start empty");
    struct Cleanup<'a>(&'a Path);
    impl Drop for Cleanup<'_> {
        fn drop(&mut self) {
            for leaf in ["skills", "data"] {
                let _ = fs::remove_dir_all(self.0.join(leaf));
            }
        }
    }
    let _cleanup = Cleanup(root);
    let write = |path: &Path, bytes: &[u8]| {
        fs::DirBuilder::new().recursive(true).mode(0o700).create(path.parent().unwrap()).unwrap();
        fs::OpenOptions::new().write(true).create_new(true).mode(0o600)
            .open(path).unwrap().write_all(bytes).unwrap();
    };
    let digest = |bytes: &[u8]| hex::encode(sha256(bytes));
    let utc = |time: chrono::DateTime<Utc>| time.to_rfc3339_opts(SecondsFormat::Secs, true);
    let now = Utc::now();
    let started = utc(now - TimeDelta::seconds(12));
    let deadline = utc(now + TimeDelta::minutes(15));
    let run_id = "btc5m-live-1d6a-cp-rust-fixture";
    let authorization = "1d6a-cp-rust-fixture";
    let window = "window-fixture";
    let options = ControlledLiveOptions::from_arguments(Some(LIVE_CONTRACT), Some("supervised"),
        Some(window), Some(authorization), Some(&deadline), &started).unwrap().unwrap();
    let run = ControlledRun::from_live_arguments(Some("signed-future-live"), Some(run_id),
        Some(&started), Some(&deadline), options).unwrap();
    let context_path = live_manifest_path(&run);
    let attempt = context_path.parent().unwrap().parent().unwrap().join("launch-attempts").join(run_id);
    let signer = "0x2222222222222222222222222222222222222222";
    let identity = json!({"venue":"PREDICT_FUN","chain_id":56,"account_mode":"predict-account",
        "trading_address":"0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2","signer_address":signer});
    let config = b"{}\n"; // This probe stops before the public config is parsed for runtime.
    let anchor = json!({"chain":56,"number":136428933,"hash":B256::repeat_byte(1),
        "timestamp":utc(now - TimeDelta::seconds(10))});
    let mut binding = json!({"run_id":run_id,"risk_window_id":window,"authorization_ref":authorization,
        "deployment_id":"fixture-deployment","account_identity":identity,"budget_atoms":"66872000000000000002",
        "C":anchor,"cash_C":"500","U_old_atoms":"1","L_old_atoms":"20000000000000000000",
        "declared_orders":[B256::repeat_byte(9)],"slot_public_config_sha256":digest(config)});
    // Serialize these protected wire fields as JSON integers, not Value's default u64/f64 numbers.
    let atoms = |value: &Value| {
        let mut raw = value.to_string();
        for name in ["budget_atoms", "cash_C", "U_old_atoms", "L_old_atoms"] {
            if let Some(text) = value[name].as_str() {
                raw = raw.replace(&format!("\"{name}\":\"{text}\""), &format!("\"{name}\":{text}"));
            }
        }
        raw
    };
    let manifest = atoms(&binding);
    let manifest_sha = digest(manifest.as_bytes());
    write(&root.join("data/reports/2026-11-29-btc5m-takeover-evidence-sample/evidence/public-bsc-1d6a-checkpoint-current.json"), manifest.as_bytes());
    let candidate = "a".repeat(64);
    let approval = atoms(&json!({"schema":"btc5m-1d6a-checkpoint-approval.v1","run_id":run_id,
        "risk_window_id":window,"authorization_ref":authorization,"account_identity":identity,
        "deployment_id":"fixture-deployment","budget_atoms":binding["budget_atoms"],
        "checkpoint_manifest_bytes":manifest.len(),"checkpoint_manifest_sha256":manifest_sha,
        "effective_at_utc":started,"valid_until_utc":deadline,"candidate_sha256":candidate}));
    let tools = bot.join("tools/predictfun");
    write(&tools.join("btc5m-live-1d6a-checkpoint-approval.json"), approval.as_bytes());
    binding["approval_sha256"] = json!(digest(approval.as_bytes()));
    binding["checkpoint_manifest_sha256"] = json!(manifest_sha);
    for file in [attempt.join("account-read-config.json"), attempt.join("public-config.json"),
        context_path.with_file_name("public-config.json")] { write(&file, config); }
    let mut prior = None;
    let mut witness_sha = String::new();
    let mut summary = Vec::new();
    for slot in [1u64, 2] {
        let end = now - TimeDelta::seconds(8 - (slot as i64) * 2);
        let finalized = json!({"number":136428933 + slot,"hash":B256::repeat_byte((slot + 1) as u8),
            "timestamp":end.timestamp() - 1});
        let witness = json!({"finalized":finalized,"state":[],"declared_receipts":[]});
        witness_sha = digest(&serde_json::to_vec(&witness).unwrap());
        let legs_sha = digest(b"[]");
        let mut receipt = json!({"schema_version":"btc5m-reconciliation-1d6a.v1","read_only":true,
            "binding":binding,"slot":slot,"input_sha256":"b".repeat(64),"observation":{
                "started_at":utc(end - TimeDelta::seconds(1)),"finished_at":utc(end),"finalized":finalized},
            "account":{"collateral_atoms":"500","gas_atoms":"8","positions":[],"open_orders":[],
                "positions_explained":true,"settled_zero":[],"claimed_win":[],"pagination_complete":true},
            "reconciliation":{"declared_orders":binding["declared_orders"],"positions_match_history":true,"complete":true},
            "proof":{"cash_F":"500","legs":[],"state":[],"declared_receipts":[],
                "legs_sha256":legs_sha,"witness_sha256":witness_sha}});
        if let Some(previous) = prior.take() { receipt["previous"] = previous; }
        let raw = serde_json::to_string_pretty(&receipt).unwrap() + "\n";
        write(&attempt.join(format!("reconciliation-pass-{slot}.json")), raw.as_bytes());
        let sha = digest(raw.as_bytes());
        prior = Some(json!({"receipt_sha256":sha,"finalized":finalized}));
        summary.push(json!({"receipt_sha256":sha,"finalized":finalized,"legs_sha256":legs_sha}));
    }
    let companion = json!({"schema_version":"btc5m-checkpoint-1d6a-handoff.v1","binding":binding,
        "first":summary[0],"second":summary[1],"cash_F":"500","witness_sha256":witness_sha}).to_string() + "\n";
    let gas = json!({"payer_address":signer,"minimum_balance_atoms":"1","maximum_consumption_atoms":"2"});
    let context = json!({"schema_version":"btc5m-live-context/1","run_id":run_id,"risk_window_id":window,
        "authorization_ref":authorization,"operations_mode":"supervised","started_at":started,"deadline_at":deadline,
        "candidate_digest":candidate,"account_identity":identity,"gas_policy":gas,
        "recovery_policy":RECOVERY_POLICY,"cash_recovery_policy":CASH_RECOVERY_POLICY,"asset_units":{
            "collateral_symbol":"USDT","collateral_decimals":18,"share_decimals":18,"gas_symbol":"BNB","gas_decimals":18}});
    write(&context_path, context.to_string().as_bytes());
    let mut activation = context.clone();
    for key in ["run_id","started_at","recovery_policy","cash_recovery_policy","asset_units"] {
        activation.as_object_mut().unwrap().remove(key);
    }
    activation["schema_version"] = json!("btc5m-live-activation/1");
    activation["not_before"] = json!(started);
    activation["takeover_ref"] = json!(checkpoint_1d6a::handoff::takeover_ref(companion.as_bytes()));
    activation["storage_binding"] = json!({"deployment_id":"fixture-deployment","database":"tradingagents",
        "collection":"07_trading_btc5m_live_guard","credential_env":"YQUANT_BTC5M_GUARD_MONGO_URI",
        "endpoint_id":{"scheme":"mongodb","hosts":["127.0.0.1:27017"],"replica_set":null,"tls":false}});
    write(&tools.join("btc5m-live-activation.json"), activation.to_string().as_bytes());
    let path = context_path.with_file_name(checkpoint_1d6a::handoff::COMPANION);
    let check = |expected: &str| {
        let mut run = run.clone();
        assert_eq!(read_live_context(&mut run, &context_path).unwrap_err().to_string(), expected);
        assert!(run.live.unwrap().account_identity.is_none());
        println!("original read_live_context stopped at {expected}");
    };
    check("CHECKPOINT_HANDOFF_REQUIRED");
    write(&path, (companion.clone() + " ").as_bytes());
    check("CHECKPOINT_HANDOFF_DIGEST");
    fs::write(&path, companion).unwrap();
    let mut accepted = run.clone();
    read_live_context(&mut accepted, &context_path).expect("verified handoff is retained for seed");
    let options = accepted.live.unwrap();
    assert!(options.account_identity.is_some());
    assert_eq!(options.checkpoint_startup.unwrap().raw_config(), config);
    fs::OpenOptions::new().append(true).open(attempt.join("reconciliation-pass-2.json"))
        .unwrap().write_all(b" ").unwrap();
    check("CHECKPOINT_RECEIPT_DIGEST");
}

#[cfg(target_os = "linux")]
#[test]
fn checkpoint_handoff_receipt_binds_slot_two_original_bytes_and_f1() {
    use checkpoint_1d6a::{handoff::read_receipt, Block};
    use chrono::{SecondsFormat, TimeDelta, Utc};
    use crate::service::clob::sha256;
    let finished = Utc::now() - TimeDelta::seconds(1);
    let started = finished - TimeDelta::seconds(1);
    let first = Block { number: 100, hash: B256::repeat_byte(1), timestamp: (started.timestamp() - 1) as u64 };
    let second = Block { number: 101, hash: B256::repeat_byte(2), timestamp: started.timestamp() as u64 };
    let block = |head: Block| json!({"number":head.number,"hash":head.hash,"timestamp":head.timestamp});
    let binding = json!({"declared_orders":[],"U_old_atoms":"9"});
    let digest = |raw: &[u8]| hex::encode(sha256(raw));
    let previous = json!({"receipt_sha256":"1".repeat(64),"finalized":block(first)});
    let witness = json!({"finalized":block(second),"state":[],"declared_receipts":[]});
    let receipt = json!({"schema_version":"btc5m-reconciliation-1d6a.v1","read_only":true,
        "binding":binding,"slot":2,"input_sha256":"2".repeat(64),"previous":previous,
        "account":{"collateral_atoms":"120","gas_atoms":"8","positions":[],"open_orders":[],
            "positions_explained":true,"settled_zero":[],"claimed_win":[],"pagination_complete":true},
        "reconciliation":{"declared_orders":[],"positions_match_history":true,"complete":true},
        "observation":{"started_at":started.to_rfc3339_opts(SecondsFormat::Micros,true),
            "finished_at":finished.to_rfc3339_opts(SecondsFormat::Micros,true),"finalized":block(second)},
        "proof":{"cash_F":"120","legs":[],"state":[],"declared_receipts":[],
            "legs_sha256":digest(b"[]"),"witness_sha256":digest(&serde_json::to_vec(&witness).unwrap())}});
    let directory = std::env::temp_dir().join(format!("checkpoint-handoff-{}-{}", std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap()));
    std::fs::create_dir(&directory).unwrap();
    let config = directory.join("public-config.json");
    let path = directory.join("reconciliation-pass-2.json");
    let mut raw = serde_json::to_vec_pretty(&receipt).unwrap();
    raw.push(b'\n');
    let sha = digest(&raw);
    let read = |sha: &str, prior: &Value, expected: &Value| read_receipt(&config, sha, &binding, expected,
        first, Some((prior, first, started - TimeDelta::seconds(1))));
    assert!(read(&sha, &previous, &block(second)).is_err());
    std::fs::write(&path, &raw).unwrap();
    assert_eq!(read(&sha, &previous, &block(second)).unwrap().1, second);
    let mut wrong_prior = previous.clone();
    wrong_prior["finalized"] = block(second);
    assert!(read(&sha, &wrong_prior, &block(second)).is_err());
    assert!(read(&sha, &previous, &block(first)).is_err());
    raw.push(b'\n');
    std::fs::write(&path, &raw).unwrap();
    assert!(read(&sha, &previous, &block(second)).is_err());
    assert!(read(&digest(&raw), &previous, &block(second)).is_err());
    std::fs::remove_file(path).unwrap();
    std::fs::remove_dir(directory).unwrap();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn checkpoint_handoff_state_requires_complete_ordered_plan_and_typed_results() {
    use checkpoint_1d6a::{handoff::decode_state, StatePlan};
    let (trader, _, _) = history_fixture("history_settled_zero").await;
    let owner = trader.trading_address();
    let signer = trader.identity().signer_address.parse::<Address>().unwrap();
    let (usdt, _, _) = assets(56, false, false);
    let plan = StatePlan::parse(&trader, json!([]), &[]).unwrap();
    let mut rows = [
        (usdt, TokenRead::decimalsCall {}.abi_encode(), U256::from(18)),
        (usdt, TokenRead::balanceOfCall { owner }.abi_encode(), U256::from(120)),
        (ECDSA_VALIDATOR, ValidatorRead::isInitializedCall { smartAccount: owner }.abi_encode(), U256::from(1)),
        (ECDSA_VALIDATOR, ValidatorRead::ecdsaValidatorStorageCall { smartAccount: owner }.abi_encode(),
            U256::from_be_slice(signer.as_slice())),
    ].map(|(address, calldata, result)| json!({"method":"eth_call", "address":format!("{address:#x}"),
        "data":format!("0x{}", hex::encode(calldata)), "result":format!("0x{result:064x}")})).to_vec();
    rows.sort_by_key(|row| (row["address"].to_string(), row["data"].to_string()));
    rows.push(json!({"method":"eth_getBalance", "address":format!("{signer:#x}"), "data":null, "result":"0x8"}));
    let (calls, gas) = decode_state(&plan, &json!(rows)).unwrap();
    assert_eq!(calls.len(), 4);
    assert_eq!(gas, "0x8");
    for invalid in ["missing", "reordered", "duplicate", "unplanned", "abi", "gas", "wrong_signer", "extra"] {
        let mut changed = rows.clone();
        match invalid {
            "missing" => { changed.pop(); }
            "reordered" => changed.swap(0, 1),
            "duplicate" => changed[1] = changed[0].clone(),
            "unplanned" => changed[0]["data"] = json!("0x00000000"),
            "abi" => changed[1]["result"] = json!("0x01"),
            "gas" => changed[4]["result"] = json!("0x08"),
            "wrong_signer" => changed[4]["address"] = json!(Address::ZERO),
            "extra" => changed[0]["url"] = json!("unexpected"),
            _ => unreachable!(),
        }
        assert!(decode_state(&plan, &json!(changed)).is_err(), "{invalid}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn checkpoint_handoff_tail_slices_preserve_declaration_and_f2_boundary() {
    use checkpoint_1d6a::{handoff::decode_tail_receipts, Block, DeclaredReceipts};
    use crate::service::clob::sha256;
    let c = Block { number: 100, hash: B256::repeat_byte(1), timestamp: 1 };
    let f2 = Block { number: 101, hash: B256::repeat_byte(2), timestamp: 2 };
    let tx = B256::repeat_byte(3);
    let order = B256::repeat_byte(4);
    let other_order = B256::repeat_byte(5);
    let declared = [format!("{order:#x}"), format!("{other_order:#x}")];
    let slice = json!({"transactionHash":tx,"transactionIndex":"0x0","blockHash":f2.hash,
        "blockNumber":"0x65","status":"0x1","logs":[]});
    let source = hex::encode(sha256(&serde_json::to_vec(&slice).unwrap()));
    let row = json!({"tx_hash":tx,"block_number":f2.number,"block_hash":f2.hash,"tx_index":0,
        "order_hashes":[order],"source_evidence_sha256":source,"receipt":slice});
    let parsed = decode_tail_receipts(json!([row]), &declared, c, f2).unwrap();
    assert_eq!(parsed.get(order, tx).unwrap().0, &slice);
    assert!(parsed.get(other_order, tx).is_none());
    assert!(DeclaredReceipts::parse(json!([row]), &declared, &source, c).is_err());
    let mut changed = row.clone();
    changed["source_evidence_sha256"] = json!("f".repeat(64));
    assert!(decode_tail_receipts(json!([changed]), &declared, c, f2).is_err());
    let wrong_f2 = Block { hash: B256::repeat_byte(6), ..f2 };
    assert!(decode_tail_receipts(json!([row]), &declared, c, wrong_f2).is_err());
    assert!(decode_tail_receipts(json!([row]), &declared, f2, f2).is_err());
    assert!(decode_tail_receipts(json!([row]), &declared, c, c).is_err());
    assert!(decode_tail_receipts(json!([row, row]), &declared, c, f2).is_err());
    changed = row;
    changed["order_hashes"] = json!([other_order, order]);
    assert!(decode_tail_receipts(json!([changed]), &declared, c, f2).is_err());
}

#[test]
fn checkpoint_stdin_binds_exact_atoms_and_rejects_wrong_wire() {
    use crate::service::clob::sha256;
    let account = json!({"venue":"PREDICT_FUN", "chain_id":56, "account_mode":"predict-account",
        "trading_address":format!("0x{}", "1".repeat(40)), "signer_address":format!("0x{}", "2".repeat(40))});
    let run = "btc5m-live-1d6a-cp-wire";
    let orders = vec![format!("0x{}", "3".repeat(64)), format!("0x{}", "4".repeat(64))];
    let anchor = json!({"chain":56,"number":100,"hash":format!("0x{}", "5".repeat(64)),
        "timestamp":"2026-12-01T00:00:00Z"});
    let slot_digest = "6".repeat(64);
    let common = format!(r#""run_id":"{run}","risk_window_id":"window","authorization_ref":"synthetic","deployment_id":"bsc","account_identity":{account},"budget_atoms":66872000000000000002"#);
    let approval = format!("{{{common}}}\n");
    let manifest = format!(r#"{{{common},"C":{anchor},"cash_C":70000000000000000001,"U_old_atoms":19999999999999999999,"L_old_atoms":20000000000000000000,"declared_orders":{},"slot_public_config_sha256":"{slot_digest}"}}"#,
        serde_json::to_string(&orders).unwrap());
    let input = json!({"schema_version":"btc5m-checkpoint-slot-input-1d6a.v1","slot":1,
        "binding": {"run_id":run,"risk_window_id":"window","authorization_ref":"synthetic",
        "deployment_id":"bsc","account_identity":account,"budget_atoms":"66872000000000000002",
        "approval_sha256":hex::encode(sha256(approval.as_bytes())),
        "checkpoint_manifest_sha256":hex::encode(sha256(manifest.as_bytes())),
        "slot_public_config_sha256":slot_digest,"C":anchor,"cash_C":"70000000000000000001",
        "U_old_atoms":"19999999999999999999","L_old_atoms":"20000000000000000000","declared_orders":orders}});
    let exact = format!("{input}\n");
    let decoded = decode_checkpoint_input(exact.as_bytes(), run, 1, &orders).unwrap();
    let without_lf = decode_checkpoint_input(exact.trim_end().as_bytes(), run, 1, &orders).unwrap();
    assert_eq!(decoded.sha256, sha256(exact.as_bytes()));
    assert_eq!(without_lf.sha256, sha256(exact.trim_end().as_bytes()));
    assert_ne!(decoded.sha256, without_lf.sha256);
    verify_checkpoint_input_binding(&decoded.input.binding, approval.as_bytes(), manifest.as_bytes()).unwrap();
    assert!(verify_checkpoint_input_binding(&decoded.input.binding, approval.trim_end().as_bytes(), manifest.as_bytes()).is_err());
    let mut altered = input.clone();
    altered["binding"]["cash_C"] = json!("70000000000000000000");
    let mutated = decode_checkpoint_input(altered.to_string().as_bytes(), run, 1, &orders).unwrap();
    assert!(verify_checkpoint_input_binding(&mutated.input.binding, approval.as_bytes(), manifest.as_bytes()).is_err());
    altered = input.clone();
    altered["previous"] = Value::Null;
    for invalid in [altered.to_string(), format!("{input}{{}}"),
        input.to_string().replacen("\"slot\":1", "\"slot\":1,\"slot\":1", 1),
        format!("{exact}{}", " ".repeat(65536))] {
        assert!(decode_checkpoint_input(invalid.as_bytes(), run, 1, &orders).is_err());
    }
    let mut positional = input.clone();
    positional["binding"]["C"] = json!([56, 100, anchor["hash"], anchor["timestamp"]]);
    assert!(decode_checkpoint_input(positional.to_string().as_bytes(), run, 1, &orders).is_err());
    assert!(decode_checkpoint_input(exact.as_bytes(), run, 1, &[orders[1].clone(), orders[0].clone()]).is_err());
    altered["slot"] = json!(2);
    altered["previous"] = json!({"receipt_sha256":"7".repeat(64),"finalized":{
        "number":101,"hash":format!("0x{}", "8".repeat(64)),"timestamp":1796083201}});
    assert!(decode_checkpoint_input(altered.to_string().as_bytes(), run, 2, &orders).is_ok());
    assert!(decode_checkpoint_input(altered.to_string().as_bytes(), run, 1, &orders).is_err());
    altered["previous"]["finalized"]["number"] = json!(99);
    assert!(decode_checkpoint_input(altered.to_string().as_bytes(), run, 2, &orders).is_err());
}

#[test]
fn checkpoint_anchor_rejects_wrong_chain_time_and_age() {
    let mut anchor = CheckpointAnchor {
        chain: 56,
        number: 136_428_933,
        hash: format!("0x{}", "ab".repeat(32)),
        timestamp: "2026-12-01T00:00:00Z".into(),
    };
    let now = chrono::DateTime::parse_from_rfc3339(&anchor.timestamp).unwrap().to_utc();
    assert_eq!(anchor.verify(now).unwrap().number, anchor.number);
    assert!(anchor.verify(now + chrono::TimeDelta::milliseconds(59_999)).is_ok());
    for offset in [-1, 60_000] {
        assert_eq!(anchor.verify(now + chrono::TimeDelta::milliseconds(offset)).unwrap_err().to_string(),
            "CHECKPOINT_ANCHOR_AGE");
    }
    anchor.chain = 1;
    assert!(anchor.verify(now).is_err());
    anchor.chain = 56;
    anchor.hash.make_ascii_uppercase();
    assert!(anchor.verify(now).is_err());
}

mod checkpoint_vectors {
    use super::*;
    use super::super::checkpoint_1d6a::{Block, CashLeg, Header, validate_cash, validate_tail, verify_receipts};
    use tokio::time::{Duration, Instant};

    // Fixed synthetic hashes independently calculated with Python rlp + eth_hash.
    const ROOT: &str = "0xf78dfb743fbd92ade140711c8bbc542b5e307f0ab7984eff35d751969fe57efa";
    const HASH: &str = "0x97ffd003bf4467791fabfe3b46d0c5711d580251dc76588297da853880ea61d9";

    fn vector() -> (Value, Value, Block) {
        let blank = |n: usize| format!("0x{}", "00".repeat(n));
        let parent = format!("0x{}", "11".repeat(32));
        let tx = format!("0x{}", "33".repeat(32));
        let header = json!({"hash": HASH, "parentHash": parent, "sha3Uncles": blank(32),
            "miner": blank(20), "stateRoot": blank(32), "transactionsRoot": blank(32),
            "receiptsRoot": ROOT, "logsBloom": blank(256), "difficulty": "0x2", "number": "0x65",
            "gasLimit": "0x1c9c380", "gasUsed": "0x5208", "timestamp": "0x3e9", "extraData": "0x",
            "mixHash": blank(32), "nonce": blank(8), "baseFeePerGas": "0x0",
            "withdrawalsRoot": "0x56e81f171bcc55a6ff8345e692c0f86e5b48e01b996cadc001622fb5e363b421",
            "blobGasUsed": "0x0", "excessBlobGas": "0x0", "parentBeaconBlockRoot": blank(32),
            "requestsHash": blank(32), "transactions": [tx]});
        let receipts = json!([{"blockNumber": "0x65", "blockHash": HASH, "transactionIndex": "0x0",
            "transactionHash": tx, "type": "0x2", "status": "0x1", "cumulativeGasUsed": "0x5208",
            "logsBloom": blank(256), "logs": []}]);
        (header, receipts, Block {hash: parent.parse().unwrap(), number: 100, timestamp: 1000})
    }

    #[test]
    fn checkpoint_native_hash_tail_root_and_exact_cash() {
        let deadline = Instant::now() + Duration::from_secs(20);
        let (head, receipts, anchor) = vector();
        let parsed = Header::parse(&head, deadline).unwrap();
        parsed.cross_check(&Header::parse(&head, deadline).unwrap()).unwrap();
        let owner = Address::repeat_byte(1);
        let token = Address::repeat_byte(2);
        assert!(!parsed.is_candidate(token, owner));
        let legs = verify_receipts(&parsed, &receipts, token, owner, deadline).unwrap();
        assert!(legs.is_empty());
        let finalized = parsed.block;
        validate_tail(anchor, finalized, Some(anchor), &[parsed], deadline).unwrap();
        validate_cash(U256::from(100u64), U256::from(100u64), owner, &legs, deadline).unwrap();
    }

    #[test]
    fn checkpoint_native_rejects_bad_hash_gap_and_wrong_receipts() {
        let deadline = Instant::now() + Duration::from_secs(20);
        let (mut head, mut receipts, anchor) = vector();
        let parsed = Header::parse(&head, deadline).unwrap();
        assert_eq!(validate_tail(anchor, parsed.block, None, &[], deadline).unwrap_err().to_string(),
            "CHECKPOINT_TAIL_LENGTH");
        let fork = Block { hash: B256::ZERO, ..parsed.block };
        assert_eq!(validate_tail(anchor, parsed.block, Some(fork), &[Header::parse(&head, deadline).unwrap()], deadline)
            .unwrap_err().to_string(), "CHECKPOINT_TAIL_ANCHOR");
        assert_eq!(verify_receipts(&parsed, &json!([]), Address::ZERO, Address::ZERO, deadline)
            .unwrap_err().to_string(), "CHECKPOINT_RECEIPT_COVERAGE");
        receipts[0]["cumulativeGasUsed"] = json!("0x5209");
        assert_eq!(verify_receipts(&parsed, &receipts, Address::ZERO, Address::ZERO, deadline)
            .unwrap_err().to_string(), "CHECKPOINT_RECEIPT_ROOT");
        head["timestamp"] = json!("0x3ea");
        assert_eq!(Header::parse(&head, deadline).err().unwrap().to_string(), "CHECKPOINT_HEADER_HASH");
    }

    #[test]
    fn checkpoint_native_checks_multi_receipt_trie_and_two_source_transaction_order() {
        use super::super::checkpoint_1d6a::receipt_root;
        let deadline = Instant::now() + Duration::from_secs(20);
        let (mut head, _, _) = vector();
        let given = Header::parse(&head, deadline).unwrap();
        // Transaction hashes are not part of the header preimage. They must
        // agree across the sources before a receipt leg can use them.
        head["transactions"][0] = json!(format!("0x{}", "44".repeat(32)));
        let independent = Header::parse(&head, deadline).unwrap();
        assert_eq!(given.cross_check(&independent).unwrap_err().to_string(), "CHECKPOINT_CROSS_SOURCE");
        let receipt = |tag: &[u8], gas: &str| {
            hex::decode(format!("{}f901080182{gas}b90100{}c0", hex::encode(tag), "00".repeat(256))).unwrap()
        };
        let receipts = vec![receipt(&[2], "5208"), receipt(&[], "a410")];
        let expected: B256 = "0x6b8d156f8dea2883adbdf64d9c047e688223a718aafeb7e43cb8fbae7c8447ce".parse().unwrap();
        assert_eq!(receipt_root(receipts.clone(), deadline).unwrap(), expected);
        assert_ne!(receipt_root(receipts.into_iter().rev().collect(), deadline).unwrap(), expected);
    }

    #[test]
    fn checkpoint_native_transport_meter_and_wire_reject_partial_or_ambiguous_replies() {
        use super::super::checkpoint_1d6a::test_transport_limits;
        test_transport_limits();
    }

    #[test]
    fn checkpoint_native_checks_atoms_not_budget_and_rejects_exact_deadline() {
        let deadline = Instant::now() + Duration::from_secs(20);
        let owner = Address::repeat_byte(1);
        let peer = Address::repeat_byte(2);
        let legs = [CashLeg { transaction: B256::repeat_byte(1), log_index: 0, from: owner, to: peer, atoms: U256::from(4) },
            CashLeg { transaction: B256::repeat_byte(2), log_index: 1, from: peer, to: owner, atoms: U256::from(3) }];
        validate_cash(U256::from(100), U256::from(99), owner, &legs, deadline).unwrap();
        assert_eq!(validate_cash(U256::from(100), U256::from(100), owner, &legs, deadline)
            .unwrap_err().to_string(), "CHECKPOINT_CASH_MISMATCH");
        assert_eq!(validate_cash(U256::from(100), U256::from(99), owner, &legs, Instant::now())
            .unwrap_err().to_string(), "CHECKPOINT_CHAIN_DEADLINE");
    }
}
use crate::service::predict_fun::fills::tests::{
    historical_trader, history_record, record_history, Scenario,
};
use crate::service::venue::OrderVenue;
use parking_lot::Mutex as Lock;
use reqwest::Method;
use crate::service::predict_fun::fills::{self, BoundOrder};
use crate::service::venue::{AttemptRecord, Closure, Field, OrderIdentity, Submission};

/// Historical economic inputs with synthetic account/hash/receipt identities.
async fn r20_fixture(mode: &'static str) -> (PredictFunTrader, Arc<Scenario>, String, BoundOrder) {
    let (trader, transport, [hash, _]) = historical_trader(mode).await;
    let mut record = history_record(&transport, &hash);
    record["order"]["status"] = json!(if mode == "history_r20_open" { "OPEN" } else { "CANCELLED" });
    record["order"]["amountFilled"] = json!("2629999999999999999");
    record["order"]["order"]["makerAmount"] = json!("999400000000000000");
    record["order"]["order"]["takerAmount"] = json!("2630000000000000000");
    for (index, (quantity, fee)) in [
        ("349533875338742820", "6990677506774856"),
        ("2280466124661257179", "45609322493225143"),
    ].into_iter().enumerate() {
        let leg = &mut record["matches"][index]["taker"];
        leg["amount"] = json!(quantity);
        leg["price"] = json!("380000000000000000");
        leg["fee"] = json!({"amount":fee,"type":"SHARES"});
    }
    let requested = U256::from(2630000000000000000u128);
    let maker = U256::from(999400000000000000u128);
    let bound = BoundOrder {
        handle: Arc::new(Lock::new(AttemptRecord {
            identity: OrderIdentity {
                local_attempt_id: 0,
                signed_hash: Some(hash.clone()),
                venue_order_id: Some(record["order"]["id"].as_str().unwrap().into()),
                market_id: 1,
                token_id: "77".into(),
                side: crate::models::Side::Buy,
                account: trader.identity(),
            },
            request_gross_atoms: requested,
            r0: maker,
            reserved_sell: U256::ZERO,
            phase: AttemptPhase::Submitted,
            submission: Submission::Unknown,
            last_reason: None,
        })),
        market: trader.client.market_for_token("77").unwrap(),
        requested,
        maker_amount: maker,
        taker_amount: requested,
        expiration: record["order"]["order"]["expiration"].as_i64().unwrap(),
    };
    record_history(&transport, &hash, record);
    // This case declares only the economic order, not the unrelated zero-fill fixture.
    trader.run_context.write().as_mut().unwrap().reconciled_orders = vec![hash.clone()];
    assert!(trader.bound_orders.read().is_empty());
    assert!(trader.history_proven.read().is_empty());
    transport.paths.lock().clear();
    (trader, transport, hash, bound)
}

#[tokio::test]
async fn r20_non_atomic_cash_original_consumers() {
    for mode in ["history_r20", "history_r20_open"] {
        let (trader, transport, hash, bound) = r20_fixture(mode).await;
        let record = history_record(&transport, &hash);
        let matches = serde_json::from_value::<Vec<super::super::ApiMatch>>(record["matches"].clone()).unwrap();
        let legs = fills::own_legs(&matches, &hash, &trader.identity().trading_address).unwrap();
        let facts = fills::cumulative(&legs, U256::from(2629999999999999999u128));
        let execution = trader.read_order_execution(&hash, &bound).await.unwrap();
        let reason = bound.handle.lock().last_reason.clone();
        // No successful execution is inserted into history_proven before this cold read.
        let history = trader.reconcile_account_history().await;
        println!("D20-01 mode={mode} cumulative={facts:?} pages={} accounting={} closure={:?} reason={reason:?} history_error={:?}",
            execution.pages_complete, execution.accounting_complete(), execution.closure,
            history.as_ref().err().map(ToString::to_string));
        let facts = facts.unwrap();
        assert_eq!(facts.gross_cash_atoms, U256::from(999399999999999999u128));
        assert!(execution.pages_complete && execution.accounting_complete());
        assert_eq!(execution.accounting.net_cash.value(), Some(&U256::from(999399999999999999u128)));
        assert_eq!(execution.accounting.share_fee.value(), Some(&U256::from(52599999999999999u128)));
        assert_eq!(execution.accounting.net_inventory.value(), Some(&U256::from(2577400000000000000u128)));
        for tx in 1..=2 {
            assert_eq!(transport.paths.lock().iter().filter(|p| **p == format!("receipt:0x{tx:064x}")).count(), 2);
        }
        if mode == "history_r20_open" {
            assert_eq!(execution.closure, Closure::Open);
            assert_eq!(history.err().unwrap().to_string(), "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED");
        } else {
            assert!(matches!(execution.closure, Closure::Final { final_gross_q, .. } if final_gross_q == bound.requested - U256::from(1)));
            assert_eq!(history.unwrap().totals["77"], U256::from(2577400000000000000u128));
        }
        let mut atomic = legs[..1].to_vec();
        atomic[0].q_atoms = U256::from(super::super::WEI);
        assert_eq!(fills::cumulative(&atomic, atomic[0].q_atoms).unwrap().gross_cash_atoms,
            U256::from(380000000000000000u128));
        // Prove per-leg floor, not floor after summing the products.
        let mut tiny = legs.clone();
        for leg in &mut tiny { leg.q_atoms = U256::from(2); }
        assert_eq!(fills::cumulative(&tiny, U256::from(4)).unwrap().gross_cash_atoms, U256::ZERO);
    }
}

#[tokio::test]
async fn r20_non_atomic_cash_mismatch_stays_unproven() {
    for mode in [
        "history_r20_event_cash_minus", "history_r20_event_cash_plus",
        "history_r20_transfer_cash_minus", "history_r20_transfer_cash_plus",
        "history_r20_offset", "history_r20_event_fee_minus", "history_r20_event_fee_plus",
        "history_r20_inventory_minus", "history_r20_inventory_plus",
    ] {
        let (trader, transport, hash, bound) = r20_fixture(mode).await;
        let execution = trader.read_order_execution(&hash, &bound).await.unwrap();
        assert!(execution.pages_complete, "{mode}");
        assert!(matches!(execution.closure, Closure::Final { .. }), "{mode}");
        assert!(!execution.accounting_complete(), "{mode}");
        assert_eq!(execution.accounting.net_cash, Field::Unknown("SETTLEMENT_UNPROVEN".into()));
        assert_eq!(execution.accounting.net_inventory, Field::Unknown("SETTLEMENT_UNPROVEN".into()));
        let before = transport.paths.lock().iter().filter(|p| p.starts_with("receipt:")).count();
        assert!(before > 0, "{mode} must read actual receipt");
        let error = trader.reconcile_account_history().await.err().unwrap();
        assert_eq!(error.to_string(), "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED", "{mode}");
        let after = transport.paths.lock().iter().filter(|p| p.starts_with("receipt:")).count();
        assert!(after > before, "{mode} cold history must reread receipt");
        assert!(trader.history_proven.read().is_empty());
        println!("D20-02 mode={mode} receipt_reads={before}->{after} error={error}");
    }
}

/// Raw-DTO overlay and route counter; never a second account/settlement model.
pub(crate) struct HistoryTransport {
    inner: Arc<Scenario>,
    pub(crate) calls: Lock<Vec<String>>,
    pub(crate) fault: Lock<&'static str>,
    cash: Lock<Option<U256>>,
    positions: std::sync::atomic::AtomicUsize,
    hashes: Vec<String>,
}
impl HistoryTransport {
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let calls = self.calls.lock();
        (
            calls
                .iter()
                .filter(|p| p.starts_with("/markets/") || p.starts_with("/categories/"))
                .count(),
            calls
                .iter()
                .filter(|p| p.starts_with("/orders/") && !p.starts_with("/orders/matches?"))
                .count(),
            calls
                .iter()
                .filter(|p| p.starts_with("/orders/matches?") && !p.contains("orderHashes="))
                .count(),
        )
    }
}
impl SyntheticTransport for HistoryTransport {
    fn auth_token(&self) -> String {
        self.inner.auth_token()
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        if method == "eth_call"
            && params[0]["data"]
                .as_str()
                .unwrap()
                .starts_with("0x70a08231")
        {
            if let Some(cash) = *self.cash.lock() {
                return Ok(json!(format!("0x{cash:064x}")));
            }
        }
        self.inner.rpc(method, params)
    }
    fn rest(
        &self,
        method: &Method,
        path: &str,
        bearer: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<String> {
        assert_eq!(*method, Method::GET, "history-only reads cannot POST");
        self.calls.lock().push(path.into());
        let fault = *self.fault.lock();
        if (fault == "page_failure" && path.contains("signerAddress=") && path.contains("after="))
            || (fault == "account_failure" && path == "/account")
        {
            return Err(VenueError::new(
                VenueErrorCode::ReadUnavailable,
                "synthetic",
                "READ_FAILED",
            )
            .into());
        }
        if path.starts_with("/markets/") && fault == "http503" {
            return Err(crate::service::predict_fun::ApiError {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                body: "synthetic".into(),
            }
            .into());
        }
        if path == "/markets/1" && fault == "schema" {
            return Ok(json!({"data":{"id":"invalid"}}).to_string());
        }
        if path == "/markets/1" && fault == "transport" {
            return Err(reqwest::Client::new()
                .get("http://[synthetic")
                .build()
                .unwrap_err()
                .into());
        }
        if path == "/categories/sports" && fault == "category_http503" {
            return Err(crate::service::predict_fun::ApiError {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                body: "synthetic".into(),
            }
            .into());
        }
        if path == "/categories/sports" && fault == "category_schema" {
            return Ok(json!({"data":{"variantData":{"endPrice":"invalid"}}}).to_string());
        }
        let mut raw: Value = serde_json::from_str(&self.inner.rest(method, path, bearer, body)?)?;
        // The old Scenario only supports two pages. This overlay has a real
        // numeric cursor so additional economic legs reach the original reader.
        if let Some(query) = path.strip_prefix("/orders/matches?") {
            if !matches!(
                *self.inner.mode.lock(),
                "history_missing_page" | "history_loop" | "history_missing_fee"
            ) {
                let params: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
                let filtered = params.get("orderHashes").map(|v| v.as_ref());
                let page: usize = params.get("after").map(|v| v.parse().unwrap()).unwrap_or(0);
                let events: Vec<_> = self
                    .hashes
                    .iter()
                    .filter(|hash| filtered.is_none_or(|wanted| wanted == hash.as_str()))
                    .flat_map(|hash| {
                        history_record(&self.inner, hash)["matches"]
                            .as_array()
                            .unwrap()
                            .clone()
                    })
                    .collect();
                raw = json!({"data": events.get(page).cloned().into_iter().collect::<Vec<_>>(),
                    "cursor": (page + 1 < events.len()).then(|| (page + 1).to_string())});
            }
        }
        if path == "/markets/1" {
            raw["data"]["decimalPrecision"] = json!(2);
            match fault {
                "variant" => raw["data"]["marketVariant"] = json!("SPORTS"),
                "unpublished" => raw["data"]["status"] = json!("REGISTERED"),
                "contested" => raw["data"]["status"] = json!("PRICE_DISPUTED"),
                "pair" => raw["data"]["outcomes"][1]["onChainId"] = json!("99"),
                _ => {}
            }
        }
        if path == "/categories/sports" {
            raw["data"]["startsAt"] = json!("2026-01-01T00:00:00Z");
            raw["data"]["endsAt"] = json!("2026-01-01T00:05:00Z");
            match fault {
                "legacy" => {
                    raw["data"].as_object_mut().unwrap().remove("startsAt");
                    raw["data"].as_object_mut().unwrap().remove("endsAt");
                }
                "start" => {
                    raw["data"].as_object_mut().unwrap().remove("startsAt");
                }
                "end" => {
                    raw["data"].as_object_mut().unwrap().remove("endsAt");
                }
                "duration" => raw["data"]["endsAt"] = json!("2026-01-01T00:06:00Z"),
                "feed" => raw["data"]["variantData"]["priceFeedSymbol"] = json!("ETHUSDT"),
                "provider" => raw["data"]["variantData"]["priceFeedProvider"] = json!("OTHER"),
                "round" => raw["data"]["variantData"] = Value::Null,
                "remote_revision" => raw["data"]["variantData"]["endPrice"] = json!(110),
                _ => {}
            }
        }
        if path.starts_with("/positions?") {
            let n = self
                .positions
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if fault == "position" || (fault == "second_position" && n > 0) {
                raw = serde_json::from_str(&self.inner.base.rest(method, path, bearer, body)?)?;
                raw["data"][0]["amount"] = json!("1");
            }
        }
        if path.contains("signerAddress=") {
            match fault {
                "route" => {
                    for event in raw["data"].as_array_mut().unwrap() {
                        event["market"]["isYieldBearing"] = json!(true);
                    }
                }
                "observed_result" => {
                    for event in raw["data"].as_array_mut().unwrap() {
                        event["market"]["outcomes"][0]["status"] = json!("WON");
                    }
                }
                "description" => {
                    for event in raw["data"].as_array_mut().unwrap() {
                        event["market"]["question"] = json!("unrelated description changed");
                    }
                }
                _ => {}
            }
        }
        Ok(raw.to_string())
    }
}

pub(crate) async fn history_fixture(
    mode: &'static str,
) -> (PredictFunTrader, Arc<HistoryTransport>, [String; 2]) {
    let (mut trader, inner, hashes) = historical_trader(mode).await;
    let transport = Arc::new(HistoryTransport {
        inner,
        calls: Lock::new(vec![]),
        fault: Lock::new(""),
        cash: Lock::new(None),
        positions: Default::default(),
        hashes: hashes.to_vec(),
    });
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport.clone());
    (trader, transport, hashes)
}

#[cfg(target_os = "linux")]
pub(crate) async fn with_f2_seed_fixture<T, F: std::future::Future<Output = T>>(
    trader: &PredictFunTrader, transport: &HistoryTransport,
    fault: &'static str, run: impl FnOnce(Arc<StartupHandoff>, U256) -> F,
) -> T {
    use checkpoint_1d6a::{Block, handoff::FIXTURE_STATE};
    let hash = transport.hashes[0].clone();
    let record = history_record(&transport.inner, &hash);
    let contract = &record["order"]["order"];
    let expiry = contract["expiration"].as_u64().unwrap();
    let exchange = trader.client.deployment.exchange(false, false);
    let anchor = Block { number: 0x122, hash: B256::repeat_byte(0xbb), timestamp: expiry - 1 };
    let finalized = Block { number: 0x123, hash: B256::repeat_byte(0xcc), timestamp: expiry + 1 };
    let source = "d".repeat(64);
    let slices: Vec<_> = record["matches"].as_array().unwrap().iter().enumerate().map(|(index, leg)| {
        let tx = &leg["transactionHash"];
        let mut receipt = transport.rpc("eth_getTransactionReceipt", &json!([tx])).unwrap();
        let number = 0x120 + index;
        let block_hash = format!("0x{number:064x}");
        receipt.as_object_mut().unwrap().retain(|key, _| matches!(key.as_str(),
            "transactionHash" | "blockNumber" | "blockHash" | "transactionIndex" | "status" | "logs"));
        for (key, value) in [("transactionIndex", json!("0x0")), ("blockNumber", json!(format!("{number:#x}"))), ("blockHash", json!(block_hash))] {
            receipt[key] = value.clone();
            for log in receipt["logs"].as_array_mut().unwrap() { log[key] = value.clone(); }
        }
        json!({"tx_hash":tx,"block_number":number,"block_hash":block_hash,"tx_index":0,
            "order_hashes":[hash],"source_evidence_sha256":source,"receipt":receipt})
    }).collect();
    let manifest = json!({"coverage":{"evidence_sha256":source},"declared_receipts":slices,
        "state_keys":[{"kind":"registry","order_hash":hash,"market_id":1,"token_id":"77","is_neg_risk":false,"is_yield_bearing":false}],
        "signed_expiries":[{"order_hash":hash,"maker":contract["maker"].as_str().unwrap().to_ascii_lowercase(),
            "signer":contract["signer"].as_str().unwrap().to_ascii_lowercase(),"market_id":1,"token_id":"77",
            "side":0,"exchange":exchange,"expiration":expiry,
            "original_signed_order_sha256":hex::encode(crate::service::clob::sha256(&serde_json::to_vec(contract).unwrap()))}]});
    let budget = U256::from(66_872_000_000_000_000_002u128);
    {
        let mut context = trader.run_context.write();
        let context = context.as_mut().unwrap();
        context.reconciled_orders = vec![hash.clone()];
        context.budget_atoms = Some(budget);
    }
    let identity = trader.identity();
    let owner = trader.trading_address();
    let signer: Address = identity.signer_address.parse().unwrap();
    let cash = U256::from(95_380_000_000_000_000_000u128);
    let registry = ExchangeRead::registryCall { token: U256::from(77) }.abi_encode();
    let registry_raw = transport.rpc("eth_call", &json!([{"to":exchange,"data":format!("0x{}",hex::encode(&registry))},"0x123"])).unwrap();
    let usdt = assets(56, false, false).0;
    let cash_key = format!("0x{}",hex::encode(TokenRead::balanceOfCall { owner }.abi_encode()));
    let mut rows: Vec<_> = [(usdt, TokenRead::decimalsCall {}.abi_encode(), U256::from(18)),
        (usdt, TokenRead::balanceOfCall { owner }.abi_encode(), cash),
        (ECDSA_VALIDATOR, ValidatorRead::isInitializedCall { smartAccount: owner }.abi_encode(), U256::from(1)),
        (ECDSA_VALIDATOR, ValidatorRead::ecdsaValidatorStorageCall { smartAccount: owner }.abi_encode(), U256::from_be_slice(signer.as_slice())),
    ].into_iter().map(|(address, data, word)| (address, format!("0x{}",hex::encode(data)), json!(format!("0x{word:064x}")))).collect();
    rows.push((exchange, format!("0x{}",hex::encode(registry)), registry_raw));
    rows.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    let mut state: Vec<_> = rows.iter().map(|(address,data,result)| json!({"method":"eth_call","address":address,"data":data,"result":result})).collect();
    state.push(json!({"method":"eth_getBalance","address":signer,"data":null,"result":"0x100"}));
    let receipt = json!({"account":{"collateral_atoms":cash.to_string(),"gas_atoms":"256","settled_zero":[],
        "claimed_win":[{"token":"77","market_id":1,"oracle_status":"RESOLVED","trading_status":"CLOSED","outcome_status":"WON",
        "payout_millionths":1_000_000,"inventory_atoms":"9900000000000000000","claim_atoms":"9900000000000000000"}]},
        "proof":{"state":state,"declared_receipts":[]}});
    let binding = CheckpointBinding { run_id: "btc5m-live-1d6a-cp-seed".into(), risk_window_id: "risk-window".into(),
        authorization_ref: "1d6a-cp-fixture".into(), account_identity: CheckpointAccount { venue: "PREDICT_FUN".into(), chain_id: 56,
        account_mode: "predict-account".into(), trading_address: identity.trading_address, signer_address: identity.signer_address },
        deployment_id: "fixture".into(), budget_atoms: budget.to_string(), approval_sha256: String::new(),
        checkpoint_manifest_sha256: String::new(), slot_public_config_sha256: String::new(),
        anchor: CheckpointAnchor { chain: 56, number: anchor.number, hash: format!("{:#x}",anchor.hash), timestamp: String::new() },
        cash: cash.to_string(), old_risk: "1".into(), old_limit: "20000000000000000000".into(), declared_orders: vec![hash] };
    let handoff = Arc::new(StartupHandoff::new(binding, &serde_json::to_vec(&manifest).unwrap(), vec![], anchor, finalized, receipt).unwrap());
    let rpc = move |method: &str, params: &Value| -> anyhow::Result<Value> {
        assert_eq!(params[1], json!({"blockHash":finalized.hash,"requireCanonical":true}));
        if fault == "reorg" { anyhow::bail!("SYNTHETIC_NONCANONICAL_F2"); }
        if method == "eth_getBalance" {
            assert_eq!(params[0], json!(signer));
            return Ok(json!("0x100"));
        }
        assert_eq!(method, "eth_call");
        let (_, data, result) = rows.iter().find(|(address, data, _)|
            params[0]["to"] == json!(address) && params[0]["data"] == *data).expect("only planned state keys");
        if fault == "one_atom" && data == &cash_key { return Ok(json!(format!("0x{:064x}",cash + U256::from(1)))); }
        Ok(result.clone())
    };
    FIXTURE_STATE.scope(Box::new(rpc), run(handoff, cash)).await
}

#[tokio::test]
async fn checkpoint_native_declared_old_fills_reach_original_history() {
    use super::checkpoint_1d6a::{Block, DeclaredReceipts, FrozenRead, FROZEN_READ};
    for fault in ["", "account_observation", "missing_state", "unbound_market", "missing_receipt", "wrong_order", "amount", "fee",
        "expiry_equal", "expiry_absent", "expiry_changed", "expiry_missing_order", "expiry_wrong_exchange"] {
        let (trader, transport, [hash, zero]) = history_fixture("history_settled_zero").await;
        let mut record = history_record(&transport.inner, &hash);
        let contract = &record["order"]["order"];
        let expiry = contract["expiration"].as_u64().filter(|&value| value > 0).unwrap();
        let original_digest = hex::encode(crate::service::clob::sha256(&serde_json::to_vec(contract).unwrap()));
        let expiry_rows = if fault == "expiry_missing_order" { json!([]) } else { json!([{
            "order_hash": hash, "maker": contract["maker"].as_str().unwrap().to_ascii_lowercase(),
            "signer": contract["signer"].as_str().unwrap().to_ascii_lowercase(),
            "market_id": 1, "token_id":"77", "side":0, "expiration":expiry,
            "original_signed_order_sha256":original_digest,
            "exchange":trader.client.deployment.exchange(fault == "expiry_wrong_exchange", false),
        }]) };
        if fault == "expiry_absent" || fault == "expiry_changed" {
            record["order"]["order"]["expiration"] = if fault == "expiry_absent" { Value::Null } else { json!(expiry + 1) };
            record_history(&transport.inner, &hash, record.clone());
        }
        trader.run_context.write().as_mut().unwrap().reconciled_orders = vec![hash.clone()];
        let source = "d".repeat(64);
        let mut slices = Vec::new();
        for (index, leg) in record["matches"].as_array().unwrap().iter().enumerate() {
            let tx = leg["transactionHash"].as_str().unwrap();
            let mut receipt = transport.rpc("eth_getTransactionReceipt", &json!([tx])).unwrap();
            let height = 0x120 + index;
            let block_hash = format!("0x{:064x}", height);
            receipt.as_object_mut().unwrap().retain(|key, _| matches!(key.as_str(),
                "transactionHash" | "blockNumber" | "blockHash" | "transactionIndex" | "status" | "logs"));
            receipt["transactionIndex"] = json!("0x0");
            receipt["blockNumber"] = json!(format!("{height:#x}"));
            receipt["blockHash"] = json!(block_hash);
            let logs = receipt["logs"].as_array_mut().unwrap();
            for log in logs.iter_mut() {
                log["transactionIndex"] = json!("0x0");
                log["blockNumber"] = json!(format!("{height:#x}"));
                log["blockHash"] = json!(block_hash);
            }
            if fault == "amount" && index == 0 {
                let log = logs.iter_mut().find(|log| log["address"] == json!(assets(56, false, false).0)).unwrap();
                log["data"] = json!(format!("0x{:064x}", 1));
            }
            if fault == "missing_receipt" && index == 1 { continue; }
            slices.push(json!({"tx_hash":tx,"block_number":height,"block_hash":block_hash,"tx_index":0,
                "order_hashes":[if fault == "wrong_order" { &zero } else { &hash }],
                "source_evidence_sha256":source,"receipt":receipt}));
        }
        if fault == "fee" {
            record["matches"][0]["taker"]["fee"]["amount"] = json!("20000000000000001");
            record_history(&transport.inner, &hash, record);
        }
        let anchor = Block { number: 0x122, hash: B256::repeat_byte(0xbb), timestamp: expiry - 1 };
        let declared = DeclaredReceipts::parse(json!(slices), &[hash.clone(), zero], &source, anchor).unwrap();
        let exchange = trader.client.deployment.exchange(false, false);
        let call = ExchangeRead::registryCall { token: U256::from(77) }.abi_encode();
        let result = transport.rpc("eth_call", &json!([{"to":exchange,
            "data":format!("0x{}",hex::encode(&call))},"0x123"])).unwrap();
        let calls = if fault == "missing_state" { HashMap::new() }
            else { HashMap::from([((exchange, call), result)]) };
        let state = json!([{"kind":"registry","order_hash":hash,"market_id":if fault == "unbound_market" { 2 } else { 1 },
            "token_id":"77","is_neg_risk":false,"is_yield_bearing":false}]);
        let finalized = Block { number: 0x123, hash: B256::repeat_byte(0xcc),
            timestamp: if fault == "expiry_equal" { expiry } else { expiry + 1 } };
        let view = FrozenRead::fixture(&trader, finalized, calls, declared, state, &[hash.clone()], expiry_rows);
        if let Some(reason) = match fault {
            "expiry_equal" => Some("CHECKPOINT_FINALIZED_TIME"),
            "expiry_missing_order" => Some("CHECKPOINT_EXPIRY_COVERAGE"),
            _ => None,
        } {
            assert_eq!(view.err().unwrap().to_string(), reason);
            continue;
        }
        let view = view.unwrap();
        if fault == "account_observation" {
            FrozenRead::assert_fixture_observation(&trader, view, U256::from(100u128 * 10u128.pow(18))).await;
            continue;
        }
        use futures_util::FutureExt;
        let history = FROZEN_READ.scope(futures_util::future::ready(Ok(Arc::new(view))).boxed().shared(), async {
            assert_eq!(trader.rpc("eth_chainId", json!([])).await.unwrap_err().reason, "CHECKPOINT_UNPLANNED_RPC");
            trader.reconcile_account_history().await
        }).await;
        if fault.is_empty() {
            assert_eq!(history.unwrap().totals["77"], U256::from(9_900_000_000_000_000_000u128));
        } else {
            let reason = if fault.starts_with("expiry_") { "CHECKPOINT_EXPIRY_BINDING" }
                else { "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED" };
            assert_eq!(history.err().unwrap().to_string(), reason, "{fault}");
        }
    }
}

#[tokio::test]
async fn cold_reads_require_commit_and_hot_reads_skip_cleared_history() {
    for mode in [
        "history_settled_zero",
        "history_claimed_win",
        "history_claimed_tie",
    ] {
        let (trader, transport, _) = history_fixture(mode).await;
        trader.begin_startup_history("run", "window").unwrap();
        let first = trader.account_snapshot().await.unwrap();
        assert!(first.positions_explained);
        let cold = transport.counts();
        let uncommitted = trader.account_snapshot().await.unwrap();
        assert_eq!(first, uncommitted);
        let before = transport.counts();
        assert!(before.0 > cold.0, "pending is not active");
        trader
            .commit_startup_history("run", "window", &uncommitted)
            .unwrap();
        for _ in 0..2 {
            let next = trader.account_snapshot().await.unwrap();
            assert_eq!(next, first);
        }
        let after = transport.counts();
        assert_eq!((after.0, after.1), (before.0, before.1));
        assert!(after.2 > before.2, "full account matches still read");
        assert!(
            transport
                .calls
                .lock()
                .iter()
                .filter(|p| p.as_str() == "/account")
                .count()
                >= 4
        );
        println!("R18_COUNTS mode={mode} cold={cold:?} pending={before:?} hot2={after:?}");
    }
}

#[tokio::test]
async fn only_complete_final_official_and_exact_cash_can_commit() {
    for fault in [
        "legacy", "provider", "feed", "variant", "start", "end", "duration",
    ] {
        let (trader, transport, _) = history_fixture("history_claimed_win").await;
        trader.begin_history("run", "window").unwrap();
        *transport.fault.lock() = fault;
        let snapshot = trader.account_snapshot().await.unwrap();
        assert!(
            snapshot.positions_explained,
            "metadata cannot strengthen admission: {fault}"
        );
        trader.commit_history("run", "window", &snapshot).unwrap();
        let before = transport.counts();
        assert_eq!(trader.account_snapshot().await.unwrap(), snapshot);
        assert!(
            transport.counts().0 > before.0,
            "noneligible target must still GET: {fault}"
        );
    }
    for fault in [
        "unpublished",
        "contested",
        "pair",
        "round",
        "http503",
        "page_failure",
    ] {
        let (trader, transport, _) = history_fixture("history_claimed_win").await;
        trader.begin_history("run", "window").unwrap();
        *transport.fault.lock() = fault;
        let result = trader.account_snapshot().await;
        match result {
            Ok(snapshot) => {
                assert!(!snapshot.positions_explained, "{fault}");
                assert!(
                    trader.commit_history("run", "window", &snapshot).is_err(),
                    "{fault}"
                );
            }
            Err(_) => {}
        }
        *transport.fault.lock() = "";
        let valid = trader.account_snapshot().await.unwrap();
        assert!(valid.positions_explained, "{fault}");
        let mut altered = valid.clone();
        altered.collateral_atoms = altered.collateral_atoms.map(|v| v + U256::from(1));
        assert!(trader.commit_history("run", "window", &altered).is_err());
        assert!(trader
            .commit_history("other-run", "window", &valid)
            .is_err());
        trader.commit_history("run", "window", &valid).unwrap();
        trader.commit_history("run", "window", &valid).unwrap();
    }
    for drift in [-1i128, 1] {
        let (trader, transport, _) = history_fixture("history_claimed_tie").await;
        trader.begin_history("run", "window").unwrap();
        let cash = U256::from(95_380_000_000_000_000_000u128);
        *transport.cash.lock() = Some(if drift < 0 {
            cash - U256::from(1)
        } else {
            cash + U256::from(1)
        });
        let snapshot = trader.account_snapshot().await.unwrap();
        assert!(!snapshot.positions_explained);
        assert!(trader.commit_history("run", "window", &snapshot).is_err());
    }
    for mode in [
        "history_open",
        "history_missing_fee",
        "history_missing_page",
        "history_loop",
    ] {
        let (trader, _, _) = history_fixture(mode).await;
        trader.begin_history("run", "window").unwrap();
        assert!(trader.account_snapshot().await.is_err(), "{mode}");
    }
}

#[tokio::test]
async fn unpolled_revision_is_not_claimed_detected_but_observed_conflicts_stop() {
    for fault in [
        "remote_revision",
        "route",
        "observed_result",
        "description",
        "position",
    ] {
        let (trader, transport, _) = history_fixture("history_settled_zero").await;
        trader.begin_history("run", "window").unwrap();
        let snapshot = trader.account_snapshot().await.unwrap();
        trader.commit_history("run", "window", &snapshot).unwrap();
        let before = transport.counts();
        *transport.fault.lock() = fault;
        let result = trader.account_snapshot().await;
        if matches!(fault, "remote_revision" | "description") {
            assert_eq!(result.unwrap(), snapshot);
            assert_eq!(transport.counts().0, before.0);
        } else {
            assert_eq!(
                result
                    .unwrap_err()
                    .downcast_ref::<VenueError>()
                    .unwrap()
                    .code,
                VenueErrorCode::ReconciliationRequired,
                "{fault}"
            );
            *transport.fault.lock() = "";
            assert!(
                trader.account_snapshot().await.is_err(),
                "conflict remains sticky"
            );
            assert!(trader.commit_history("run", "window", &snapshot).is_err());
        }
    }
}

#[tokio::test]
async fn complete_matches_detect_new_or_changed_history() {
    for fault in [
        "new_hash",
        "missing",
        "amount",
        "fee",
        "unknown_fee",
        "more",
        "reverse",
    ] {
        let (trader, transport, [hash, _]) = history_fixture("history_settled_zero").await;
        trader.begin_history("run", "window").unwrap();
        let snapshot = trader.account_snapshot().await.unwrap();
        trader.commit_history("run", "window", &snapshot).unwrap();
        let mut record = history_record(&transport.inner, &hash);
        let events = record["matches"].as_array_mut().unwrap();
        match fault {
            "new_hash" => events[1]["taker"]["hash"] = json!(format!("0x{}", "e".repeat(64))),
            "missing" => {
                events.pop();
            }
            "amount" => events[0]["taker"]["amount"] = json!("1"),
            "fee" => events[0]["taker"]["fee"]["amount"] = json!("1"),
            "unknown_fee" => {
                events[0]["taker"].as_object_mut().unwrap().remove("fee");
            }
            "more" => {
                let mut event = events[0].clone();
                event["executedAt"] = json!("2030-01-01T00:00:00Z");
                events.push(event);
            }
            "reverse" => events.reverse(),
            _ => unreachable!(),
        }
        record_history(&transport.inner, &hash, record);
        let result = trader.account_snapshot().await;
        if fault == "reverse" {
            assert_eq!(result.unwrap(), snapshot);
        } else if fault == "new_hash" {
            assert_eq!(
                result.unwrap_err().to_string(),
                "RECONCILIATION_REQUIRED:UNEXPLAINED_HISTORY"
            );
        } else {
            assert_eq!(
                result
                    .unwrap_err()
                    .downcast_ref::<VenueError>()
                    .unwrap()
                    .code,
                VenueErrorCode::ReconciliationRequired,
                "{fault}"
            );
        }
    }
    let (trader, transport, _) = history_fixture("history_settled_zero").await;
    trader.begin_history("run", "window").unwrap();
    let snapshot = trader.account_snapshot().await.unwrap();
    trader.commit_history("run", "window", &snapshot).unwrap();
    *transport.fault.lock() = "page_failure";
    assert!(trader.account_snapshot().await.is_err());
    *transport.fault.lock() = "";
    let reads = transport.counts();
    assert_eq!(trader.account_snapshot().await.unwrap(), snapshot);
    assert_eq!(
        transport.counts().0,
        reads.0,
        "transient failure must not discard committed members"
    );
}

/// Eleven independent declared markets, raw order/match DTOs and corresponding
/// receipt/registry ABI facts. Optional current-run transport is the original R16 one.
pub(crate) struct GroupTransport {
    source: Arc<HistoryTransport>,
    original: [String; 2],
    live: Option<Arc<dyn SyntheticTransport>>,
    pub(crate) calls: Lock<Vec<String>>,
    pub(crate) fault: Lock<&'static str>,
}
impl GroupTransport {
    fn hash(index: usize, zero: bool) -> String {
        format!("0x{:064x}", 10_000 + index * 2 + usize::from(zero))
    }
    fn token(index: usize, no: bool) -> u64 {
        10_000 + index as u64 * 100 + if no { 88 } else { 77 }
    }
    pub(crate) fn opening_cash(&self) -> U256 {
        U256::from(49_500_000_000_000_000_000u128)
    }
    pub(crate) fn counts(&self) -> (usize, usize, usize) {
        let calls = self.calls.lock();
        (
            calls
                .iter()
                .filter(|p| {
                    p.strip_prefix("/markets/")
                        .and_then(|id| id.parse::<u64>().ok())
                        .is_some_and(|id| (1000..1011).contains(&id))
                        || p.starts_with("/categories/old-")
                })
                .count(),
            calls
                .iter()
                .filter(|p| {
                    (0..11).any(|i| {
                        p.as_str() == format!("/orders/{}", Self::hash(i, false))
                            || p.as_str() == format!("/orders/{}", Self::hash(i, true))
                    })
                })
                .count(),
            calls
                .iter()
                .filter(|p| p.starts_with("/orders/matches?") && !p.contains("orderHashes="))
                .count(),
        )
    }
    fn raw(&self, value: &mut Value, index: usize) {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields.iter_mut() {
                    match key.as_str() {
                        "marketId" => *value = json!(1000 + index),
                        "id" if value == &json!(1) => *value = json!(1000 + index),
                        "onChainId" | "tokenId" if value == "77" => {
                            *value = json!(Self::token(index, false).to_string())
                        }
                        "onChainId" | "tokenId" if value == "88" => {
                            *value = json!(Self::token(index, true).to_string())
                        }
                        "hash" if value == &json!(self.original[0]) => {
                            *value = json!(Self::hash(index, false))
                        }
                        "hash" if value == &json!(self.original[1]) => {
                            *value = json!(Self::hash(index, true))
                        }
                        "transactionHash" => {
                            let original = U256::from_str_radix(
                                value.as_str().unwrap().trim_start_matches("0x"),
                                16,
                            )
                            .unwrap()
                            .to::<usize>();
                            *value = json!(format!("0x{:064x}", 100_000 + index * 10 + original));
                        }
                        "categorySlug" => *value = json!(format!("old-{index}")),
                        _ => self.raw(value, index),
                    }
                }
            }
            Value::Array(values) => {
                for value in values {
                    self.raw(value, index);
                }
            }
            _ => {}
        }
    }
    fn receipt(&self, value: &mut Value, index: usize, tx: &str) {
        // Replace complete ABI words only; quantities and unrelated topics stay exact.
        for log in value["logs"].as_array_mut().unwrap() {
            for field in ["data", "topics"] {
                let encoded = serde_json::to_string(&log[field])
                    .unwrap()
                    .replace(
                        self.original[0].trim_start_matches("0x"),
                        Self::hash(index, false).trim_start_matches("0x"),
                    )
                    .replace(
                        &format!("{:064x}", 77),
                        &format!("{:064x}", Self::token(index, false)),
                    )
                    .replace(
                        &format!("{:064x}", 88),
                        &format!("{:064x}", Self::token(index, true)),
                    );
                log[field] = serde_json::from_str(&encoded).unwrap();
            }
            log["transactionHash"] = json!(tx);
        }
        value["transactionHash"] = json!(tx);
    }
}
impl SyntheticTransport for GroupTransport {
    fn auth_token(&self) -> String {
        self.source.auth_token()
    }
    fn sign(&self, order: &crate::service::predict_fun::Order) -> anyhow::Result<(B256, String)> {
        self.live
            .as_ref()
            .expect("history-only fixture cannot sign")
            .sign(order)
    }
    fn rpc(&self, method: &str, params: &Value) -> Result<Value, VenueError> {
        use alloy_sol_types::SolCall;
        if method == "eth_getTransactionReceipt" {
            let tx = params[0].as_str().unwrap();
            let number = U256::from_str_radix(tx.trim_start_matches("0x"), 16).unwrap();
            if number >= U256::from(100_000) && number < U256::from(100_110) {
                let number = number.to::<usize>() - 100_000;
                let mut receipt = self
                    .source
                    .rpc(method, &json!([format!("0x{:064x}", number % 10)]))?;
                self.receipt(&mut receipt, number / 10, tx);
                return Ok(receipt);
            }
        }
        if method == "eth_call" {
            let data = params[0]["data"].as_str().unwrap();
            if data.starts_with(&format!(
                "0x{}",
                hex::encode(ExchangeRead::registryCall::SELECTOR)
            )) {
                let token = U256::from_str_radix(&data[data.len() - 64..], 16)
                    .unwrap()
                    .to::<u64>();
                for index in 0..11 {
                    for no in [false, true] {
                        if token == Self::token(index, no) {
                            return Ok(json!(format!(
                                "0x{:064x}{}",
                                Self::token(index, !no),
                                hex::encode(B256::repeat_byte(0xcc))
                            )));
                        }
                    }
                }
            }
            if data.starts_with("0x70a08231") {
                let cash = if let Some(live) = &self.live {
                    let value = live.rpc(method, params)?;
                    U256::from_str_radix(value.as_str().unwrap().trim_start_matches("0x"), 16)
                        .unwrap()
                } else {
                    U256::from(98) * U256::from(super::super::WEI)
                };
                return Ok(json!(format!("0x{:064x}", cash + self.opening_cash())));
            }
        }
        match &self.live {
            Some(live) => live.rpc(method, params),
            None => self.source.rpc(method, params),
        }
    }
    fn rest(
        &self,
        method: &Method,
        path: &str,
        bearer: Option<&str>,
        body: Option<&Value>,
    ) -> anyhow::Result<String> {
        self.calls.lock().push(path.into());
        let fault = *self.fault.lock();
        if let Some(index) = path
            .strip_prefix("/markets/")
            .and_then(|id| id.parse::<usize>().ok())
            .and_then(|id| id.checked_sub(1000))
            .filter(|i| *i < 11)
        {
            let mut raw: Value =
                serde_json::from_str(&self.source.rest(method, "/markets/1", bearer, body)?)?;
            if index >= 5 {
                raw["data"]["outcomes"][0]["status"] = json!("LOST");
                raw["data"]["outcomes"][1]["status"] = json!("WON");
            }
            self.raw(&mut raw, index);
            return Ok(raw.to_string());
        }
        if let Some(index) = path
            .strip_prefix("/categories/old-")
            .and_then(|id| id.parse::<usize>().ok())
        {
            let mut raw: Value = serde_json::from_str(&self.source.rest(
                method,
                "/categories/sports",
                bearer,
                body,
            )?)?;
            if index >= 5 {
                raw["data"]["variantData"]["endPrice"] = json!(90);
            }
            if fault == "partial" && index == 10 {
                raw["data"]["variantData"]["priceFeedProvider"] = json!("OTHER");
            }
            return Ok(raw.to_string());
        }
        for index in 0..11 {
            for zero in [false, true] {
                if path == format!("/orders/{}", Self::hash(index, zero)) {
                    let mut raw: Value = serde_json::from_str(&self.source.rest(
                        method,
                        &format!("/orders/{}", self.original[usize::from(zero)]),
                        bearer,
                        body,
                    )?)?;
                    self.raw(&mut raw, index);
                    return Ok(raw.to_string());
                }
            }
        }
        if let Some(query) = path.strip_prefix("/orders/matches?") {
            let params: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
            let wanted = params.get("orderHashes").map(|v| v.as_ref());
            let mut events = Vec::new();
            for index in 0..11 {
                if wanted.is_some_and(|hash| hash != Self::hash(index, false)) {
                    continue;
                }
                for mut event in history_record(&self.source.inner, &self.original[0])["matches"]
                    .as_array()
                    .unwrap()
                    .clone()
                {
                    self.raw(&mut event, index);
                    events.push(event);
                }
            }
            if let Some(live) = &self.live {
                let raw: Value = serde_json::from_str(&live.rest(method, path, bearer, body)?)?;
                events.extend(raw["data"].as_array().unwrap().iter().cloned());
            }
            let page: usize = params.get("after").map(|v| v.parse().unwrap()).unwrap_or(0);
            let start = page * 2;
            return Ok(
                json!({"data": events.iter().skip(start).take(2).cloned().collect::<Vec<_>>(),
                "cursor": (start + 2 < events.len()).then(|| (page + 1).to_string())})
                .to_string(),
            );
        }
        match &self.live {
            Some(live) => live.rest(method, path, bearer, body),
            None => self.source.rest(method, path, bearer, body),
        }
    }
}

pub(crate) async fn group_fixture(
    current: bool,
) -> (
    PredictFunTrader,
    Arc<GroupTransport>,
    Option<Arc<crate::service::predict_fun::controlled::r16_fixture::Facts>>,
) {
    let (mut trader, source, original) = history_fixture("history_claimed_win").await;
    let (live, facts) = if current {
        let (new_trader, _, _, facts) =
            crate::service::predict_fun::controlled::r16_fixture::trader();
        trader = new_trader;
        (trader.client.synthetic.clone(), Some(facts))
    } else {
        (None, None)
    };
    let transport = Arc::new(GroupTransport {
        source,
        original,
        live,
        calls: Lock::new(vec![]),
        fault: Lock::new(""),
    });
    Arc::get_mut(&mut trader.client).unwrap().synthetic = Some(transport.clone());
    {
        let mut context = trader.run_context.write();
        let context = context.as_mut().unwrap();
        context.budget_atoms = Some(U256::from(98) * U256::from(super::super::WEI));
        context.reconciled_orders = (0..11)
            .flat_map(|index| {
                [
                    GroupTransport::hash(index, false),
                    GroupTransport::hash(index, true),
                ]
            })
            .collect();
    }
    (trader, transport, facts)
}

fn canonical(mut snapshot: AccountSnapshot) -> AccountSnapshot {
    snapshot
        .settled_zero
        .sort_by(|left, right| left.token.cmp(&right.token));
    snapshot
        .claimed_win
        .sort_by(|left, right| left.token.cmp(&right.token));
    snapshot
}

#[tokio::test]
async fn eleven_targets_and_partial_eligibility_keep_strict_fallback() {
    for partial in [false, true] {
        let (trader, transport, _) = group_fixture(false).await;
        if partial {
            *transport.fault.lock() = "partial";
        }
        trader.begin_startup_history("run", "window").unwrap();
        let first = trader.account_snapshot().await.unwrap();
        assert!(first.positions_explained);
        assert_eq!((first.claimed_win.len(), first.settled_zero.len()), (5, 6));
        let cold = transport.counts();
        let pending = trader.account_snapshot().await.unwrap();
        assert_eq!(canonical(pending.clone()), canonical(first.clone()));
        let strict = transport.counts();
        assert_eq!(strict.0 - cold.0, 22);
        assert_eq!(
            strict.1, cold.1,
            "existing history_proven already saved details"
        );
        trader
            .commit_startup_history("run", "window", &pending)
            .unwrap();
        let mut intervals = Vec::new();
        for _ in 0..2 {
            let before = transport.counts();
            let start = transport.calls.lock().len();
            assert_eq!(
                canonical(trader.account_snapshot().await.unwrap()),
                canonical(first.clone())
            );
            let after = transport.counts();
            assert_eq!(after.0 - before.0, if partial { 2 } else { 0 });
            assert_eq!(after.1, before.1);
            assert_eq!(after.2 - before.2, 11);
            let routes = transport.calls.lock()[start..].iter().fold(
                std::collections::BTreeMap::<String, usize>::new(),
                |mut counts, path| {
                    *counts.entry(format!("GET {path}")).or_default() += 1;
                    counts
                },
            );
            intervals.push(routes);
        }
        for index in 0..11 {
            println!(
                "R18_TARGET market={} token={} payout={} eligible={}",
                1000 + index,
                GroupTransport::token(index, false),
                if index < 5 { 1 } else { 0 },
                !partial || index != 10
            );
        }
        println!(
            "R18_SCALE partial={partial} cold={cold:?} strict2={strict:?} hot2={:?} intervals={}",
            transport.counts(),
            serde_json::to_string(&intervals).unwrap()
        );
    }
}

#[tokio::test]
async fn observed_known_bindings_and_deployment_cannot_be_overwritten_by_hot_rows() {
    for fault in ["known_pair", "known_result", "deployment"] {
        let (mut trader, _, _) = history_fixture("history_settled_zero").await;
        trader.begin_startup_history("run", "window").unwrap();
        let snapshot = trader.account_snapshot().await.unwrap();
        trader
            .commit_startup_history("run", "window", &snapshot)
            .unwrap();
        if fault == "deployment" {
            Arc::get_mut(&mut trader.client).unwrap().deployment = &super::super::TESTNET;
        } else {
            let mut market = trader.client.market_for_token("77").unwrap();
            if fault == "known_pair" {
                market.outcomes[1].on_chain_id = "99".into();
            } else {
                market.outcomes[0].status = Some("WON".into());
            }
            trader.client.remember_market(&market);
        }
        let error = trader.account_snapshot().await.unwrap_err();
        let code = error.downcast_ref::<VenueError>().unwrap().code;
        assert_eq!(
            code,
            if fault == "deployment" {
                VenueErrorCode::AccountMismatch
            } else {
                VenueErrorCode::ReconciliationRequired
            },
            "{fault}"
        );
        assert!(trader
            .commit_startup_history("run", "window", &snapshot)
            .is_err());
    }
}

#[tokio::test]
async fn ineligible_history_keeps_original_typed_official_failures() {
    for fault in [
        "http503",
        "transport",
        "schema",
        "category_http503",
        "category_schema",
    ] {
        let (trader, transport, _) = history_fixture("history_settled_zero").await;
        trader.begin_startup_history("run", "window").unwrap();
        *transport.fault.lock() = "legacy";
        let snapshot = trader.account_snapshot().await.unwrap();
        trader
            .commit_startup_history("run", "window", &snapshot)
            .unwrap();
        *transport.fault.lock() = fault;
        let before = transport.counts();
        let error = trader.account_snapshot().await.unwrap_err();
        assert!(transport.counts().0 > before.0);
        assert_eq!(
            error.downcast_ref::<VenueError>().unwrap().code,
            if fault.contains("schema") {
                VenueErrorCode::FactIncomplete
            } else {
                VenueErrorCode::ReadUnavailable
            },
            "{fault}"
        );
    }
}
