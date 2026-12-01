//! Private proof primitives for the bounded 1d6a startup tail.
use alloy_primitives::{keccak256, Address, B256, U256};
use anyhow::{anyhow, ensure, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};
#[cfg(target_os = "linux")] pub(super) mod handoff;
const OFFICIAL: &str = "https://bsc-dataseed.bnbchain.org";
const PUBLIC_NODE: &str = "https://bsc-rpc.publicnode.com";
const MAX_BATCH: usize = 16;
const MAX_DISPATCH: usize = 200;
const MAX_RESPONSE: usize = 4 * 1024 * 1024;
const MAX_RESPONSES: usize = 32 * 1024 * 1024;

#[cfg(target_os = "linux")]
pub(super) fn read_slot_input(path: &std::path::Path, limit: usize, protected: bool) -> Result<Vec<u8>> {
    use std::{fs::{File, OpenOptions}, io::Read, os::{fd::AsRawFd, unix::fs::{MetadataExt, OpenOptionsExt}}, path::{Component, PathBuf}};
    // Linux UAPI flags; keep the dependency and platform boundary unchanged.
    const NOFOLLOW: i32 = 0o400000;
    const DIRECTORY: i32 = 0o200000;
    const NONBLOCK: i32 = 0o4000;
    unsafe extern "C" { fn getuid() -> u32; }
    // SAFETY: getuid has no preconditions, arguments or pointer results.
    let uid = unsafe { getuid() };
    let mut components = path.components();
    ensure!(components.next() == Some(Component::RootDir), "CHECKPOINT_PATH");
    let mut dir = File::open("/")?;
    let mut rest = components.peekable();
    while let Some(Component::Normal(component)) = rest.next() {
        let parent = dir.metadata()?;
        ensure!(parent.is_dir() && (!protected || ((parent.uid() == 0 || parent.uid() == uid)
            && parent.mode() & 0o022 == 0)), "CHECKPOINT_PATH");
        let next = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd())).join(component);
        if rest.peek().is_some() {
            dir = OpenOptions::new().read(true).custom_flags(NOFOLLOW | DIRECTORY).open(next)?;
            continue;
        }
        ensure!(!protected || parent.uid() == uid, "CHECKPOINT_PATH");
        let mut file = OpenOptions::new().read(true).custom_flags(NOFOLLOW | NONBLOCK).open(next)?;
        let before = file.metadata()?;
        ensure!(before.is_file() && before.nlink() == 1 && 0 < before.len()
            && before.len() <= limit as u64 && (!protected || (before.uid() == uid
                && before.mode() & 0o022 == 0)), "CHECKPOINT_PATH");
        let mut raw = Vec::new();
        (&mut file).take(limit as u64 + 1).read_to_end(&mut raw)?;
        let after = file.metadata()?;
        ensure!(raw.len() as u64 == before.len() && before.len() == after.len() && after.nlink() == 1
            && (before.ctime(), before.ctime_nsec(), before.mtime(), before.mtime_nsec())
                == (after.ctime(), after.ctime_nsec(), after.mtime(), after.mtime_nsec()), "CHECKPOINT_PATH");
        return Ok(raw);
    }
    Err(anyhow!("CHECKPOINT_PATH"))
}

pub(super) struct BoundSlotConfig(Vec<u8>);

pub(super) struct SlotFiles {
    pub(super) approval: Vec<u8>,
    pub(super) manifest: Vec<u8>,
    pub(super) config: BoundSlotConfig,
}

impl BoundSlotConfig {
    pub(super) fn money(&self) -> Result<crate::config::RunParameters> {
        crate::config::RunParameters::from_raw(std::str::from_utf8(&self.0)?)
    }
    pub(super) fn parse(&self) -> Result<crate::config::AppConfig> {
        crate::config::AppConfig::load_controlled_bytes(
            &self.0, crate::config::ControlledMode::SignedFutureLive,
        )
    }
}

pub(super) fn prebind_slot_config(config: &std::path::Path) -> Result<SlotFiles> {
    #[cfg(target_os = "linux")]
    {
        use std::path::Path;
        let bot = Path::new(env!("CARGO_MANIFEST_DIR"));
        let root = bot.ancestors().nth(5).ok_or_else(|| anyhow!("CHECKPOINT_PATH"))?;
        let approval = read_slot_input(&bot.join("tools/predictfun/btc5m-live-1d6a-checkpoint-approval.json"), 65536, true)
            .map_err(|_| anyhow!("CHECKPOINT_APPROVAL_UNAVAILABLE"))?;
        let manifest = read_slot_input(&root.join("data/reports/2026-11-29-btc5m-takeover-evidence-sample/evidence/public-bsc-1d6a-checkpoint-current.json"), 1024 * 1024, false)
            .map_err(|_| anyhow!("CHECKPOINT_MANIFEST_BINDING"))?;
        let bytes = read_slot_input(config, 1024 * 1024, false)
            .map_err(|_| anyhow!("CHECKPOINT_SLOT_CONFIG"))?;
        let config = bind_slot_config(&approval, &manifest, bytes)?;
        Ok(SlotFiles { approval, manifest, config })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = config;
        Err(anyhow!("CHECKPOINT_APPROVAL_UNAVAILABLE"))
    }
}

fn bind_slot_config(approval: &[u8], manifest: &[u8], bytes: Vec<u8>) -> Result<BoundSlotConfig> {
    verify_slot_config(approval, manifest, &bytes, None)?;
    Ok(BoundSlotConfig(bytes))
}

// This step binds bytes only. The caller must first establish the protected
// approval's provenance and subsequently check the complete slot semantics.
pub(super) fn verify_slot_config(
    approval: &[u8], manifest: &[u8], config: &[u8], supplied: Option<&str>,
) -> Result<()> {
    use crate::service::clob::sha256;
    #[derive(serde::Deserialize)]
    struct ManifestBinding {
        checkpoint_manifest_bytes: usize,
        checkpoint_manifest_sha256: String,
    }
    #[derive(serde::Deserialize)]
    struct ConfigBinding {
        slot_public_config_sha256: String,
    }
    let binding: ManifestBinding = serde_json::from_slice(approval)
        .map_err(|_| anyhow!("CHECKPOINT_MANIFEST_BINDING"))?;
    ensure!(!manifest.is_empty() && manifest.len() <= 1024 * 1024
        && binding.checkpoint_manifest_bytes == manifest.len()
        && binding.checkpoint_manifest_sha256 == hex::encode(sha256(manifest)),
        "CHECKPOINT_MANIFEST_BINDING");
    let bound: ConfigBinding = serde_json::from_slice(manifest)
        .map_err(|_| anyhow!("CHECKPOINT_SLOT_CONFIG"))?;
    ensure!(!config.is_empty() && config.len() <= 1024 * 1024
        && bound.slot_public_config_sha256 == hex::encode(sha256(config))
        && supplied.is_none_or(|digest| digest == bound.slot_public_config_sha256),
        "CHECKPOINT_SLOT_CONFIG");
    Ok(())
}

#[cfg(test)]
#[test]
fn checkpoint_native_binds_slot_config_original_bytes() {
    use crate::service::clob::sha256;
    let config = b"{\"bot\":{}}\n";
    let digest = hex::encode(sha256(config));
    let manifest = json!({"slot_public_config_sha256": digest}).to_string();
    let approve = |raw: &str| json!({"checkpoint_manifest_bytes":raw.len(),
        "checkpoint_manifest_sha256":hex::encode(sha256(raw.as_bytes()))}).to_string();
    let approval = approve(&manifest);
    for supplied in [None, Some(digest.as_str())] {
        verify_slot_config(approval.as_bytes(), manifest.as_bytes(), config, supplied).unwrap();
    }
    for supplied in [None, Some(hex::encode(sha256(b"{\"bot\":{}}")).as_str())] {
        let err = verify_slot_config(approval.as_bytes(), manifest.as_bytes(), b"{\"bot\":{}}", supplied);
        assert_eq!(err.unwrap_err().to_string(), "CHECKPOINT_SLOT_CONFIG");
    }
    for raw in ["{}".to_owned(), format!("{{\"slot_public_config_sha256\":\"{digest}\",\"slot_public_config_sha256\":\"{digest}\"}}" )] {
        let err = verify_slot_config(approve(&raw).as_bytes(), raw.as_bytes(), config, None);
        assert_eq!(err.unwrap_err().to_string(), "CHECKPOINT_SLOT_CONFIG");
    }
    let replacement = manifest.replace(&digest, &"1".repeat(64));
    let err = verify_slot_config(approval.as_bytes(), replacement.as_bytes(), config, None);
    assert_eq!(err.unwrap_err().to_string(), "CHECKPOINT_MANIFEST_BINDING");
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn checkpoint_native_slot_file_checks_real_bytes_and_rejects_aliases() {
    use std::{fs, os::unix::fs::symlink};
    let dir = std::env::temp_dir().join(format!("btc5m-slot-read-{}-{}", std::process::id(), chrono::Utc::now().timestamp_nanos_opt().unwrap()));
    fs::create_dir(&dir).unwrap();
    let path = dir.join("public-config.json");
    let raw = br#"{"venue":"predict_fun","bot":{"enable_trading":true,"enable_trading":false}}"#;
    fs::write(&path, raw).unwrap();
    let config = read_slot_input(&path, 1024, false).unwrap();
    let manifest = json!({"slot_public_config_sha256": hex::encode(crate::service::clob::sha256(&config))}).to_string();
    let approval = json!({"checkpoint_manifest_bytes": manifest.len(),
        "checkpoint_manifest_sha256": hex::encode(crate::service::clob::sha256(manifest.as_bytes()))}).to_string();
    let bound = bind_slot_config(approval.as_bytes(), manifest.as_bytes(), config).unwrap();
    use crate::config::{AppConfig, ControlledMode};
    assert_eq!(AppConfig::load_controlled(&path, ControlledMode::SignedFutureLive).unwrap_err().to_string(), "PUBLIC_CONFIG");
    // A path reopen would now observe a different, valid JSON document and
    // fail the venue check instead of the approved bytes' duplicate-key check.
    fs::write(&path, b"{}\n").unwrap();
    assert_eq!(bound.parse().unwrap_err().to_string(), "PUBLIC_CONFIG");
    assert_eq!(AppConfig::load_controlled(&path, ControlledMode::SignedFutureLive).unwrap_err().to_string(),
        "PUBLIC_CONFIG: venue must be predict_fun");
    assert_eq!(bind_slot_config(approval.as_bytes(), manifest.as_bytes(), read_slot_input(&path, 3, false).unwrap())
        .err().unwrap().to_string(), "CHECKPOINT_SLOT_CONFIG");
    assert_eq!(read_slot_input(&path, 3, false).unwrap(), b"{}\n");
    assert!(read_slot_input(&path, 2, false).is_err());

    let mut valid: Value = serde_json::from_str(include_str!(
        "../../../../tools/predictfun/btc5m-controlled-paper.json"
    )).unwrap();
    valid["bot"]["enable_trading"] = json!(true);
    valid["bot"]["mock_trading"] = json!(false);
    valid.as_object_mut().unwrap().remove("controlled_paper");
    valid["controlled_run"] = json!({"budget_usdt": "66.872000000000000002",
        "duration_seconds": 21600, "operations_mode": "supervised"});
    let raw = serde_json::to_vec(&valid).unwrap();
    fs::write(&path, &raw).unwrap();
    let manifest = json!({"slot_public_config_sha256": hex::encode(crate::service::clob::sha256(&raw))}).to_string();
    let approval = json!({"checkpoint_manifest_bytes": manifest.len(),
        "checkpoint_manifest_sha256": hex::encode(crate::service::clob::sha256(manifest.as_bytes()))}).to_string();
    let bound = bind_slot_config(approval.as_bytes(), manifest.as_bytes(), read_slot_input(&path, 1 << 20, false).unwrap()).unwrap();
    valid["controlled_run"]["unknown"] = json!(true);
    fs::write(&path, serde_json::to_vec(&valid).unwrap()).unwrap();
    assert_eq!(AppConfig::load_controlled(&path, ControlledMode::SignedFutureLive).err().unwrap().to_string(), "PUBLIC_CONFIG");
    if std::env::var("PM_PREDICT_ACCOUNT").is_ok_and(|s| s.eq_ignore_ascii_case("0xfc9eb66e6f22f96608058c0a711ed048eed8c2e2")) {
        let parsed = bound.parse().unwrap();
        assert!(parsed.live_trading_allowed());
        assert_eq!(parsed.controlled_run.unwrap().budget_atoms().unwrap(), U256::from(66872000000000000002u128));
    } else {
        assert_eq!(bound.parse().err().unwrap().to_string(), "CONTROLLED_MODE: ACCOUNT");
    }
    fs::write(&path, b"{}\n").unwrap();
    let alias = dir.join("alias.json");
    symlink(&path, &alias).unwrap();
    assert!(read_slot_input(&alias, 3, false).is_err());
    let alias_dir = dir.join("alias-dir");
    symlink(&dir, &alias_dir).unwrap();
    assert!(read_slot_input(&alias_dir.join("public-config.json"), 3, false).is_err());
    fs::hard_link(&path, dir.join("hardlink.json")).unwrap();
    assert!(read_slot_input(&path, 3, false).is_err());
    fs::remove_dir_all(&dir).unwrap();
}

type CachedResponse = futures_util::future::Shared<
    futures_util::future::BoxFuture<'static, Result<Arc<Value>, &'static str>>,
>;

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
enum Bin { Anchor, Head, Receipts, Transactions, State }

impl Bin {
    fn spec(self) -> (usize, usize, bool) {
        match self {
            Self::Anchor => (0, 8, true),
            Self::Head => (1, 96, true),
            Self::Receipts => (2, 32, true),
            Self::Transactions => (3, 32, false),
            Self::State => (4, 32, false),
        }
    }
}

#[derive(Default)]
struct Meter {
    methods: usize,
    http: usize,
    bins: [usize; 5],
    bytes: usize,
}

impl Meter {
    fn dispatch(&mut self, bin: Bin, count: usize, deadline: Instant) -> Result<()> {
        check_deadline(deadline)?;
        let (index, max, _) = bin.spec();
        ensure!((1..=MAX_BATCH).contains(&count) && self.http < MAX_DISPATCH &&
            self.methods + count <= MAX_DISPATCH && self.bins[index] + count <= max,
            "CHECKPOINT_RPC_BUDGET");
        self.http += 1;
        self.methods += count;
        self.bins[index] += count;
        Ok(())
    }

    fn chunk(&mut self, current: usize, chunk: usize) -> Result<usize> {
        let next = current.checked_add(chunk).ok_or_else(|| anyhow!("CHECKPOINT_RESPONSE_LIMIT"))?;
        let total = self.bytes.checked_add(chunk).ok_or_else(|| anyhow!("CHECKPOINT_RESPONSE_LIMIT"))?;
        ensure!(next <= MAX_RESPONSE && total <= MAX_RESPONSES, "CHECKPOINT_RESPONSE_LIMIT");
        self.bytes = total;
        Ok(next)
    }
}

// Raw result permits a JSON null to be identified (and rejected) as a
// present result. Deserialize the envelope before interpreting its payload.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RpcReply {
    jsonrpc: String,
    id: u64,
    result: Value,
}

fn decode_batch(bytes: &[u8], count: usize) -> Result<Vec<Value>> {
    let replies: Vec<RpcReply> = if count == 1 {
        vec![serde_json::from_slice(bytes).map_err(|_| anyhow!("CHECKPOINT_RPC_REPLY"))?]
    } else {
        serde_json::from_slice(bytes).map_err(|_| anyhow!("CHECKPOINT_RPC_REPLY"))?
    };
    ensure!(replies.len() == count, "CHECKPOINT_RPC_REPLY_COUNT");
    let mut results = vec![Value::Null; count];
    for reply in replies {
        let index = reply.id.checked_sub(1).and_then(|id| usize::try_from(id).ok())
            .and_then(|id| results.get_mut(id)).ok_or_else(|| anyhow!("CHECKPOINT_RPC_REPLY_ID"))?;
        ensure!(index.is_null() && reply.jsonrpc == "2.0" && !reply.result.is_null(),
            "CHECKPOINT_RPC_REPLY");
        *index = reply.result;
    }
    Ok(results)
}

pub(super) struct Transport {
    http: reqwest::Client,
    deadline: Instant,
    meter: Arc<parking_lot::Mutex<Meter>>,
    cache: parking_lot::Mutex<HashMap<(Bin, bool, &'static str, String), CachedResponse>>,
}

impl Transport {
    pub(super) fn new(deadline: Instant) -> Result<Self> {
        let http = reqwest::Client::builder().no_proxy().retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none()).build().map_err(|_| anyhow!("CHECKPOINT_RPC_CLIENT"))?;
        Ok(Self { http, deadline, meter: Default::default(), cache: Default::default() })
    }

    async fn one(&self, bin: Bin, official: bool, method: &'static str, params: Value) -> Result<Arc<Value>> {
        use futures_util::FutureExt;
        check_deadline(self.deadline)?;
        ensure!(match bin {
            Bin::Anchor => matches!(method, "eth_chainId" | "eth_getBlockByNumber"),
            Bin::Head | Bin::Transactions => method == "eth_getBlockByNumber",
            Bin::Receipts => method == "eth_getBlockReceipts",
            Bin::State => matches!(method, "eth_call" | "eth_getBalance"),
        } && (bin == Bin::Anchor || bin.spec().2 == official), "CHECKPOINT_RPC_METHOD");
        #[cfg(all(test, target_os = "linux"))] if let Ok(reply) = handoff::FIXTURE_STATE.try_with(|rpc| rpc(method, &params)) { return reply.map(Arc::new); }
        let key = (bin, official, method, params.to_string());
        let pending = self.cache.lock().entry(key).or_insert_with(|| {
            let http = self.http.clone();
            let meter = Arc::clone(&self.meter);
            let deadline = self.deadline;
            async move {
                timeout_at(deadline, async {
                    meter.lock().dispatch(bin, 1, deadline).map_err(|_| "CHECKPOINT_RPC_BUDGET_OR_DEADLINE")?;
                    let payload = json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params});
                    crate::bot::runtime::timing::net_call();
                    let mut response = super::chain_rpc_request(&http,
                        if official { OFFICIAL } else { PUBLIC_NODE }, &payload)
                        .header(reqwest::header::ACCEPT_ENCODING, "identity").send().await
                        .map_err(|_| "CHECKPOINT_RPC_TRANSPORT")?;
                    if !response.status().is_success() { return Err("CHECKPOINT_RPC_HTTP"); }
                    let encodings = response.headers().get_all(reqwest::header::CONTENT_ENCODING);
                    let mut encodings = encodings.iter();
                    if encodings.next().is_some_and(|encoding| encoding != "identity") ||
                        encodings.next().is_some() { return Err("CHECKPOINT_RPC_ENCODING"); }
                    let mut body = Vec::new();
                    loop {
                        check_deadline(deadline).map_err(|_| "CHECKPOINT_CHAIN_DEADLINE")?;
                        let Some(chunk) = response.chunk().await.map_err(|_| "CHECKPOINT_RPC_BODY")? else { break; };
                        check_deadline(deadline).map_err(|_| "CHECKPOINT_CHAIN_DEADLINE")?;
                        meter.lock().chunk(body.len(), chunk.len()).map_err(|_| "CHECKPOINT_RESPONSE_LIMIT")?;
                        body.extend_from_slice(&chunk);
                    }
                    // Complete HTTP framing/EOF precedes strict JSON parsing.
                    check_deadline(deadline).map_err(|_| "CHECKPOINT_CHAIN_DEADLINE")?;
                    let mut reply = decode_batch(&body, 1).map_err(|_| "CHECKPOINT_RPC_REPLY")?;
                    check_deadline(deadline).map_err(|_| "CHECKPOINT_CHAIN_DEADLINE")?;
                    Ok(Arc::new(reply.remove(0)))
                }).await.map_err(|_| "CHECKPOINT_CHAIN_DEADLINE")?
            }.boxed().shared()
        }).clone();
        pending.await.map_err(|message| anyhow!(message))
    }
    async fn header(&self, bin: Bin, official: bool, height: &str) -> Result<Header> {
        let json = self.one(bin, official, "eth_getBlockByNumber", json!([height, false])).await?;
        let header = Header::parse(&json, self.deadline)?;
        if height != "finalized" {
            ensure!(height == format!("{:#x}", header.block.number), "CHECKPOINT_RPC_HEIGHT");
        }
        Ok(header)
    }

    async fn chain_anchor(&self, official: bool) -> Result<Header> {
        let (chain, finalized) = tokio::try_join!(
            self.one(Bin::Anchor, official, "eth_chainId", json!([])),
            self.header(Bin::Anchor, official, "finalized"),
        )?;
        ensure!(quantity(&chain)? == U256::from(56), "CHECKPOINT_CHAIN_ID");
        Ok(finalized)
    }
}

type CallKey = (Address, Vec<u8>);
type Decode = fn(&Value) -> Result<()>;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum StateKind { Registry, Inventory, OrderStatus, ValidNonce }

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StateWire {
    kind: StateKind,
    order_hash: String,
    market_id: u64,
    token_id: String,
    is_neg_risk: bool,
    is_yield_bearing: bool,
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct StateBinding {
    kind: StateKind,
    order: B256,
    market: u64,
    token: U256,
    neg: bool,
    yield_bearing: bool,
}

// This projection is taken from the independently verified signed declarations,
// never from REST. The original execution read still checks the venue's order.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedExpiry {
    order_hash: String,
    #[serde(deserialize_with = "wire_address")]
    maker: Address,
    #[serde(deserialize_with = "wire_address")]
    signer: Address,
    market_id: u64,
    token_id: String,
    side: i32,
    #[serde(deserialize_with = "wire_address")]
    exchange: Address,
    expiration: i64,
    original_signed_order_sha256: String,
}

fn wire_address<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Address, D::Error> {
    let raw = <String as serde::Deserialize>::deserialize(input)?;
    if raw.len() != 42 || !raw.strip_prefix("0x").is_some_and(lower_hex) {
        return Err(serde::de::Error::custom("CHECKPOINT_ADDRESS"));
    }
    raw.parse().map_err(serde::de::Error::custom)
}

fn lower_hex(raw: &str) -> bool {
    raw.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) struct SignedExpiries {
    orders: HashMap<B256, SignedExpiry>,
    maximum: u64,
}

impl SignedExpiries {
    pub(super) fn parse(rows: Value, declared: &[String], trader: &super::PredictFunTrader) -> Result<Self> {
        let rows: Vec<SignedExpiry> = serde_json::from_value(rows)?;
        ensure!(!rows.is_empty() && rows.len() == declared.len() && rows.len() <= 256,
            "CHECKPOINT_EXPIRY_COVERAGE");
        let owner = trader.trading_address();
        let mut orders = HashMap::new();
        let mut maximum = 0;
        for (row, expected) in rows.into_iter().zip(declared) {
            let hash = wire_hash(&row.order_hash)?;
            let token = U256::from_str_radix(&row.token_id, 10)?;
            ensure!(&row.order_hash == expected && row.maker == owner && row.signer == owner
                && row.market_id != 0 && token.to_string() == row.token_id
                && matches!(row.side, 0 | 1) && row.expiration > 0
                && row.original_signed_order_sha256.len() == 64 && lower_hex(&row.original_signed_order_sha256)
                && [(false, false), (true, false), (false, true), (true, true)].into_iter()
                    .any(|(neg, yields)| trader.client.deployment.exchange(neg, yields) == row.exchange),
                "CHECKPOINT_EXPIRY_BINDING");
            maximum = maximum.max(u64::try_from(row.expiration)?);
            ensure!(orders.insert(hash, row).is_none(), "CHECKPOINT_EXPIRY_COVERAGE");
        }
        Ok(Self { orders, maximum })
    }

    pub(super) fn verify_order(&self, trader: &super::PredictFunTrader, hash: &str,
        data: &super::super::ApiOrderData, market: &super::ApiMarket) -> Result<()> {
        let row = self.orders.get(&wire_hash(hash)?)
            .ok_or_else(|| anyhow!("CHECKPOINT_EXPIRY_COVERAGE"))?;
        let order = data.order.as_ref().ok_or_else(|| anyhow!("CHECKPOINT_EXPIRY_BINDING"))?;
        let address = |value: Option<&str>| value.and_then(|value| value.parse::<Address>().ok());
        ensure!(order.hash.as_deref().is_some_and(|value| value.eq_ignore_ascii_case(hash))
            && address(order.maker.as_deref()) == Some(row.maker)
            && address(order.signer.as_deref()) == Some(row.signer)
            && data.market_id == row.market_id && market.id == row.market_id
            && order.token_id.as_deref() == Some(&row.token_id)
            && order.side == Some(row.side) && order.expiration == Some(row.expiration)
            && trader.client.deployment.exchange(market.is_neg_risk, market.is_yield_bearing) == row.exchange,
            "CHECKPOINT_EXPIRY_BINDING");
        Ok(())
    }
}

pub(super) struct StatePlan {
    calls: HashMap<CallKey, Decode>,
    bindings: HashSet<StateBinding>,
    signer: Address,
}

impl StatePlan {
    pub(super) fn parse(trader: &super::PredictFunTrader, rows: Value, declared: &[String]) -> Result<Self> {
        use super::{assets, AccountMode, CtfRead, ExchangeRead, TokenRead, ValidatorRead, ECDSA_VALIDATOR};
        let identity = trader.identity();
        ensure!(identity.chain_id == 56 && identity.mode == AccountMode::PredictAccount, "CHECKPOINT_ACCOUNT_MODE");
        let owner = trader.trading_address();
        let signer = identity.signer_address.parse()?;
        let orders: HashSet<_> = declared.iter().map(|hash| wire_hash(hash)).collect::<Result<_>>()?;
        ensure!(orders.len() == declared.len(), "CHECKPOINT_DECLARED_ORDERS");
        let (usdt, _, _) = assets(56, false, false);
        let mut plan = Self { calls: HashMap::new(), bindings: HashSet::new(), signer };
        plan.insert(usdt, TokenRead::decimalsCall {});
        plan.insert(usdt, TokenRead::balanceOfCall { owner });
        plan.insert(ECDSA_VALIDATOR, ValidatorRead::isInitializedCall { smartAccount: owner });
        plan.insert(ECDSA_VALIDATOR, ValidatorRead::ecdsaValidatorStorageCall { smartAccount: owner });
        for row in serde_json::from_value::<Vec<StateWire>>(rows)? {
            let order = wire_hash(&row.order_hash)?;
            let token = U256::from_str_radix(&row.token_id, 10)?;
            ensure!(orders.contains(&order) && row.market_id != 0 && token.to_string() == row.token_id,
                "CHECKPOINT_STATE_BINDING");
            let binding = StateBinding { kind: row.kind, order, market: row.market_id, token,
                neg: row.is_neg_risk, yield_bearing: row.is_yield_bearing };
            ensure!(plan.bindings.insert(binding), "CHECKPOINT_STATE_DUPLICATE");
            let exchange = trader.client.deployment.exchange(binding.neg, binding.yield_bearing);
            let (_, ctf, _) = assets(56, binding.neg, binding.yield_bearing);
            match row.kind {
                StateKind::Registry => plan.insert(exchange, ExchangeRead::registryCall { token }),
                StateKind::Inventory => plan.insert(ctf, CtfRead::balanceOfCall { owner, id: token }),
                StateKind::OrderStatus => plan.insert(exchange, ExchangeRead::getOrderStatusCall { hash: order }),
                StateKind::ValidNonce => plan.insert(exchange, ExchangeRead::isValidNonceCall { maker: owner, nonce: U256::ZERO }),
            }
            ensure!(plan.calls.len() + 1 <= Bin::State.spec().1, "CHECKPOINT_STATE_BUDGET");
        }
        Ok(plan)
    }

    fn insert<C: super::SolCall>(&mut self, to: Address, call: C) {
        fn validate<C: super::SolCall>(raw: &Value) -> Result<()> {
            let bytes = data(raw, None)?;
            C::abi_decode_returns(&bytes, true).map_err(|_| anyhow!("CHECKPOINT_STATE_ABI"))?;
            Ok(())
        }
        self.calls.entry((to, call.abi_encode())).or_insert(validate::<C>);
    }
    async fn freeze(self, transport: &Transport, finalized: Block, declared: DeclaredReceipts,
        expiries: SignedExpiries) -> Result<FrozenRead> {
        ensure!(finalized.timestamp > expiries.maximum, "CHECKPOINT_FINALIZED_TIME");
        use futures_util::{stream, StreamExt, TryStreamExt};
        let block = json!({"blockHash":finalized.hash,"requireCanonical":true});
        let calls = stream::iter(self.calls).map(|(key, decode)| {
            let params = json!([{"to":key.0,"data":format!("0x{}",hex::encode(&key.1))}, block]);
            async move {
                let raw = transport.one(Bin::State, false, "eth_call", params).await?;
                decode(&raw)?;
                check_deadline(transport.deadline)?;
                Ok((key, (*raw).clone()))
            }
        }).buffer_unordered(8).try_collect::<HashMap<_, _>>();
        let (calls, gas) = tokio::try_join!(calls,
            transport.one(Bin::State, false, "eth_getBalance", json!([self.signer, block])))?;
        quantity(&gas)?;
        check_deadline(transport.deadline)?;
        Ok(FrozenRead { finalized, calls, gas: (self.signer, (*gas).clone()), declared, bindings: self.bindings, expiries, tail: FrozenTail::default() })
    }
}

pub(super) struct FrozenRead {
    pub(super) finalized: Block,
    pub(super) calls: HashMap<CallKey, Value>,
    pub(super) gas: (Address, Value),
    pub(super) declared: DeclaredReceipts,
    bindings: HashSet<StateBinding>,
    pub(super) expiries: SignedExpiries,
    pub(super) tail: FrozenTail,
}

impl FrozenRead {
    pub(super) fn require(&self, kind: StateKind, order: Option<B256>, market: &super::ApiMarket, token: U256)
        -> Result<(), super::VenueError>
    {
        if self.bindings.iter().any(|entry| entry.kind == kind && entry.market == market.id
            && entry.token == token && order.is_none_or(|order| order == entry.order)
            && entry.neg == market.is_neg_risk && entry.yield_bearing == market.is_yield_bearing) {
            Ok(())
        } else {
            Err(super::read_error("CHECKPOINT_STATE_UNBOUND"))
        }
    }

    #[cfg(test)]
    pub(super) async fn assert_fixture_observation(trader: &super::PredictFunTrader, view: Self, cash: U256) {
        let view = Arc::new(view.with_fixture_balances(trader, cash));
        let source = Arc::clone(&view);
        let (snapshot, consumed) = observe_frozen(trader, async move { Ok(source) }).await.unwrap();
        assert!(snapshot.complete && snapshot.positions_explained && snapshot.open_orders.is_empty());
        assert_eq!(snapshot.collateral_atoms, Some(cash));
        assert!(Arc::ptr_eq(&view, &consumed));
    }

    #[cfg(test)]
    fn with_fixture_balances(mut self, trader: &super::PredictFunTrader, cash: U256) -> Self {
        use super::{assets, SolCall, TokenRead, ValidatorRead, ECDSA_VALIDATOR};
        let owner = trader.trading_address();
        let signer: Address = trader.identity().signer_address.parse().unwrap();
        let (usdt, _, _) = assets(56, false, false);
        for (address, calldata, word) in [
            (usdt, TokenRead::decimalsCall {}.abi_encode(), U256::from(18)),
            (usdt, TokenRead::balanceOfCall { owner }.abi_encode(), cash),
            (ECDSA_VALIDATOR, ValidatorRead::isInitializedCall { smartAccount: owner }.abi_encode(), U256::from(1)),
            (ECDSA_VALIDATOR, ValidatorRead::ecdsaValidatorStorageCall { smartAccount: owner }.abi_encode(),
                U256::from_be_slice(signer.as_slice())),
        ] {
            self.calls.insert((address, calldata), json!(format!("0x{word:064x}")));
        }
        self.gas = (signer, json!("0x100"));
        self
    }

    #[cfg(test)]
    pub(super) fn fixture(trader: &super::PredictFunTrader, finalized: Block, calls: HashMap<CallKey, Value>,
        declared: DeclaredReceipts, state: Value, orders: &[String], expiry_rows: Value) -> Result<Self>
    {
        let plan = StatePlan::parse(trader, state, orders)?;
        let expiries = SignedExpiries::parse(expiry_rows, orders, trader)?;
        ensure!(finalized.timestamp > expiries.maximum, "CHECKPOINT_FINALIZED_TIME");
        Ok(Self { finalized, calls, gas: (Address::ZERO, Value::Null), declared, bindings: plan.bindings, expiries, tail: FrozenTail::default() })
    }
}

type FrozenFuture = futures_util::future::Shared<
    futures_util::future::BoxFuture<'static, Result<Arc<FrozenRead>, super::VenueError>>,
>;

tokio::task_local! {
    pub(super) static FROZEN_READ: FrozenFuture;
}

pub(super) async fn read_frozen() -> Result<Option<Arc<FrozenRead>>, super::VenueError> {
    match FROZEN_READ.try_with(Clone::clone) {
        Ok(pending) => pending.await.map(Some),
        Err(_) => Ok(None),
    }
}

// Drive the original observation and the chain leg together. Only the old
// consumers that need chain facts await the shared immutable result.
pub(super) async fn observe_frozen(
    trader: &super::PredictFunTrader,
    chain_leg: impl std::future::Future<Output = Result<Arc<FrozenRead>, super::VenueError>> + Send + 'static,
) -> Result<(super::AccountSnapshot, Arc<FrozenRead>)> {
    use futures_util::FutureExt;
    let pending = chain_leg.boxed().shared();
    let native = FROZEN_READ.scope(pending.clone(), trader.read_runtime_account_observation(None));
    let (account, view) = tokio::try_join!(native, async { Ok::<_, anyhow::Error>(pending.await?) })?;
    Ok((account.snapshot, view))
}

#[derive(Default)]
pub(super) struct FrozenTail {
    pub(super) legs: Vec<(Block, CashLeg)>,
    pub(super) receipts: HashMap<B256, (Value, Value)>,
}

impl Transport {
    pub(super) async fn freeze_slot_chain(&self, anchor: Block, previous: Option<Block>, plan: StatePlan,
        declared: DeclaredReceipts, expiries: SignedExpiries, owner: Address, cash: U256) -> Result<FrozenRead> {
        let (official, public) = self.select_finalized(anchor, expiries.maximum).await?;
        let (usdt, _, _) = super::assets(56, false, false);
        let (mut view, tail) = tokio::try_join!(plan.freeze(self, official.block, declared, expiries),
            self.frozen_tail(anchor, previous, official, public, usdt, owner))?;
        let key = (usdt, super::SolCall::abi_encode(&super::TokenRead::balanceOfCall { owner }));
        let observed = view.calls.get(&key).ok_or_else(|| anyhow!("CHECKPOINT_STATE_UNBOUND"))?;
        validate_cash(cash, U256::from_be_slice(&fixed::<32>(observed)?), owner, tail.legs.iter().map(|(_, leg)| leg), self.deadline)?;
        view.tail = tail;
        Ok(view)
    }

    async fn select_finalized(&self, anchor: Block, expiry: u64) -> Result<(Header, Header)> {
        check_anchor_age(anchor)?;
        let (mut official, mut public) = tokio::try_join!(self.chain_anchor(true), self.chain_anchor(false))?;
        match official.block.number.cmp(&public.block.number) {
            std::cmp::Ordering::Less => {
                public = self.header(Bin::Anchor, false, &format!("{:#x}", official.block.number)).await?;
            }
            std::cmp::Ordering::Greater => {
                official = self.header(Bin::Anchor, true, &format!("{:#x}", public.block.number)).await?;
            }
            std::cmp::Ordering::Equal => (),
        }
        official.cross_check(&public)?;
        let finalized = official.block;
        let now = check_anchor_age(anchor)?;
        ensure!(finalized.timestamp > expiry && finalized.timestamp <= now, "CHECKPOINT_FINALIZED_TIME");
        let span = finalized.number.checked_sub(anchor.number).ok_or_else(|| anyhow!("CHECKPOINT_HEIGHT"))?;
        ensure!(span <= MAX_HEADS, "CHECKPOINT_TAIL_LENGTH");
        Ok((official, public))
    }

    async fn frozen_tail(&self, anchor: Block, previous: Option<Block>, official: Header, public: Header,
        usdt: Address, owner: Address) -> Result<FrozenTail> {
        use futures_util::{stream, StreamExt, TryStreamExt};
        let finalized = official.block;
        if finalized.number == anchor.number {
            ensure!(finalized == anchor && previous.is_none_or(|block| block == anchor), "CHECKPOINT_TAIL_ANCHOR");
            return Ok(FrozenTail::default());
        }
        let c = format!("{:#x}", anchor.number);
        let (left, right) = tokio::try_join!(self.header(Bin::Anchor, true, &c), self.header(Bin::Anchor, false, &c))?;
        left.cross_check(&right)?;
        ensure!(left.block == anchor, "CHECKPOINT_TAIL_ANCHOR");
        let mut headers: Vec<_> = stream::iter((anchor.number + 1)..finalized.number)
            .map(|height| async move { self.header(Bin::Head, true, &format!("{height:#x}")).await })
            .buffered(8).try_collect().await?;
        headers.push(official);
        validate_tail(anchor, finalized, previous, &headers, self.deadline)?;
        let candidates: Vec<_> = (0..headers.len()).filter(|&i| headers[i].is_candidate(usdt, owner)).collect();
        ensure!(candidates.len() <= 32, "CHECKPOINT_CANDIDATE_LIMIT");
        let headers = &headers;
        let results = stream::iter(candidates).map(|index| async move {
            let body = self.one(Bin::Receipts, true, "eth_getBlockReceipts", json!([headers[index].block.hash])).await?;
            Ok::<_, anyhow::Error>((&headers[index], body))
        }).buffered(4);
        futures_util::pin_mut!(results);
        let mut proof = FrozenTail::default();
        let mut receipt_count = 0;
        let mut log_count = 0;
        while let Some((header, body)) = results.try_next().await? {
            let entries = body.as_array().ok_or_else(|| anyhow!("CHECKPOINT_RECEIPTS"))?;
            receipt_count += entries.len();
            ensure!(receipt_count <= MAX_RECEIPTS, "CHECKPOINT_RECEIPT_LIMIT");
            for entry in entries {
                check_deadline(self.deadline)?;
                log_count += entry["logs"].as_array().ok_or_else(|| anyhow!("CHECKPOINT_LOGS"))?.len();
                ensure!(log_count <= MAX_LOGS, "CHECKPOINT_LOG_LIMIT");
            }
            let legs = verify_receipts(header, &body, usdt, owner, self.deadline)?;
            if !legs.is_empty() {
                if header.block == finalized {
                    header.cross_check(&public)?;
                } else {
                    let independent = self.header(Bin::Transactions, false, &format!("{:#x}", header.block.number)).await?;
                    header.cross_check(&independent)?;
                }
                proof.legs.extend(legs.into_iter().map(|leg| (header.block, leg)));
                for (tx, receipt) in header.transactions.iter().zip(entries) {
                    check_deadline(self.deadline)?;
                    ensure!(proof.receipts.insert(*tx, (receipt.clone(), json!({"hash":header.block.hash,"number":receipt["blockNumber"]}))).is_none(), "CHECKPOINT_TX_DUPLICATE");
                }
            }
        }
        check_deadline(self.deadline)?;
        Ok(proof)
    }
}

#[cfg(test)]
pub(super) fn test_transport_limits() {
    let deadline = Instant::now() + std::time::Duration::from_secs(20);
    let mut meter = Meter::default();
    for (bin, count) in [(Bin::Anchor, 8), (Bin::Head, 96), (Bin::Receipts, 32),
        (Bin::Transactions, 32), (Bin::State, 32)] {
        for _ in 0..count { meter.dispatch(bin, 1, deadline).unwrap(); }
    }
    assert_eq!((meter.methods, meter.http), (200, 200));
    assert!(meter.dispatch(Bin::State, 1, deadline).is_err());
    let mut meter = Meter::default();
    assert!(meter.dispatch(Bin::Head, 17, deadline).is_err());
    assert!(meter.dispatch(Bin::Head, 1, Instant::now()).is_err());
    assert_eq!(meter.http, 0);
    meter.dispatch(Bin::Head, 16, deadline).unwrap();
    assert_eq!((meter.methods, meter.http), (16, 1));
    for _ in 0..8 {
        assert_eq!(meter.chunk(0, MAX_RESPONSE).unwrap(), MAX_RESPONSE);
    }
    assert_eq!(meter.bytes, MAX_RESPONSES);
    assert!(meter.chunk(0, 1).is_err());
    assert!(Meter::default().chunk(MAX_RESPONSE, 1).is_err());
    assert_eq!(decode_batch(br#"[{"jsonrpc":"2.0","id":2,"result":"b"},{"jsonrpc":"2.0","id":1,"result":"a"}]"#, 2).unwrap(),
        vec![json!("a"), json!("b")]);
    for invalid in [
        r#"[{"jsonrpc":"2.0","id":1,"result":"a"}]"#,
        r#"[{"jsonrpc":"2.0","id":1,"result":"a"},{"jsonrpc":"2.0","id":1,"result":"b"}]"#,
        r#"[{"jsonrpc":"2.0","id":1,"result":"a"},{"jsonrpc":"2.0","id":3,"result":"b"}]"#,
    ] { assert!(decode_batch(invalid.as_bytes(), 2).is_err(), "{invalid}"); }
    for invalid in [
        r#"{"jsonrpc":"2.0","id":1,"result":"a""#,
        r#"{"jsonrpc":"2.0","id":1,"id":1,"result":"a"}"#,
        r#"{"jsonrpc":"2.0","id":"1","result":"a"}"#,
        r#"{"jsonrpc":"2.0","id":1,"result":"a","error":null}"#,
        r#"{"jsonrpc":"2.0","id":1,"result":null}"#,
        r#"{"jsonrpc":"2.0","id":1,"result":"a"} {}"#,
    ] { assert!(decode_batch(invalid.as_bytes(), 1).is_err(), "{invalid}"); }
}

const MAX_HEADS: u64 = 96;
const MAX_RECEIPTS: usize = 2048;
const MAX_LOGS: usize = 32768;

fn check_anchor_age(anchor: Block) -> Result<u64> {
    let now = u64::try_from(chrono::Utc::now().timestamp())?;
    ensure!(now.checked_sub(anchor.timestamp).is_some_and(|age| age < 60), "CHECKPOINT_ANCHOR_AGE");
    Ok(now)
}

fn check_deadline(deadline: Instant) -> Result<()> {
    ensure!(Instant::now() < deadline, "CHECKPOINT_CHAIN_DEADLINE");
    Ok(())
}

fn quantity(value: &Value) -> Result<U256> {
    let digits = value.as_str().and_then(|s| s.strip_prefix("0x"))
        .ok_or_else(|| anyhow!("CHECKPOINT_QUANTITY"))?;
    ensure!(!digits.is_empty() && digits.len() <= 64 &&
        (digits.len() == 1 || !digits.starts_with('0')) &&
        digits.bytes().all(|b| b.is_ascii_hexdigit()), "CHECKPOINT_QUANTITY");
    U256::from_str_radix(digits, 16).map_err(|_| anyhow!("CHECKPOINT_QUANTITY"))
}

fn data(value: &Value, len: Option<usize>) -> Result<Vec<u8>> {
    let digits = value.as_str().and_then(|s| s.strip_prefix("0x"))
        .ok_or_else(|| anyhow!("CHECKPOINT_HEX_DATA"))?;
    ensure!(len.is_none_or(|n| digits.len() == 2 * n), "CHECKPOINT_HEX_WIDTH");
    hex::decode(digits).map_err(|_| anyhow!("CHECKPOINT_HEX_DATA"))
}

fn fixed<const N: usize>(value: &Value) -> Result<[u8; N]> {
    data(value, Some(N))?.try_into().map_err(|_| anyhow!("CHECKPOINT_HEX_WIDTH"))
}

fn bytes_rlp(input: &[u8]) -> Vec<u8> {
    if input.len() == 1 && input[0] < 0x80 { return input.to_vec(); }
    prefixed_rlp(0x80, input)
}

fn list_rlp(items: impl IntoIterator<Item = Vec<u8>>) -> Vec<u8> {
    let body: Vec<_> = items.into_iter().flatten().collect();
    prefixed_rlp(0xc0, &body)
}

fn prefixed_rlp(base: u8, body: &[u8]) -> Vec<u8> {
    let mut result = Vec::with_capacity(body.len() + 9);
    if body.len() < 56 {
        result.push(base + body.len() as u8);
    } else {
        let length = body.len().to_be_bytes();
        let first = length.iter().position(|&byte| byte != 0).unwrap();
        result.push(base + 55 + (length.len() - first) as u8);
        result.extend_from_slice(&length[first..]);
    }
    result.extend_from_slice(body);
    result
}

fn uint_rlp(value: U256) -> Vec<u8> {
    let value = value.to_be_bytes::<32>();
    bytes_rlp(&value[value.iter().position(|&byte| byte != 0).unwrap_or(32)..])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Block {
    pub(super) number: u64,
    pub(super) hash: B256,
    pub(super) timestamp: u64,
}

pub(super) struct Header {
    pub(super) block: Block,
    parent: B256,
    receipts_root: B256,
    bloom: [u8; 256],
    transactions: Vec<B256>,
}

// This order is consensus RLP, not JSON object order. Optional fork fields
// append to the preceding layout; blob-gas counters enter as an atomic pair.
const HEADER_FIELDS: [(&str, Option<usize>); 21] = [
    ("parentHash", Some(32)), ("sha3Uncles", Some(32)), ("miner", Some(20)),
    ("stateRoot", Some(32)), ("transactionsRoot", Some(32)), ("receiptsRoot", Some(32)),
    ("logsBloom", Some(256)), ("difficulty", None), ("number", None),
    ("gasLimit", None), ("gasUsed", None), ("timestamp", None), ("extraData", Some(0)),
    ("mixHash", Some(32)), ("nonce", Some(8)), ("baseFeePerGas", None),
    ("withdrawalsRoot", Some(32)), ("blobGasUsed", None), ("excessBlobGas", None),
    ("parentBeaconBlockRoot", Some(32)), ("requestsHash", Some(32)),
];

impl Header {
    pub(super) fn parse(value: &Value, deadline: Instant) -> Result<Self> {
        check_deadline(deadline)?;
        let object = value.as_object().ok_or_else(|| anyhow!("CHECKPOINT_HEADER"))?;
        for key in object.keys() {
            ensure!(HEADER_FIELDS.iter().any(|(name, _)| name == key) || matches!(key.as_str(),
                "hash" | "transactions" | "uncles" | "size" | "totalDifficulty" | "withdrawals"),
                "CHECKPOINT_HEADER_ENCODING");
        }
        let mut fields = Vec::with_capacity(HEADER_FIELDS.len());
        for (index, (name, width)) in HEADER_FIELDS.iter().enumerate() {
            match object.get(*name).filter(|v| !v.is_null()) {
                None if index >= 15 => continue,
                Some(field) if index == fields.len() => fields.push(match width {
                    Some(0) => bytes_rlp(&data(field, None)?),
                    Some(n) => bytes_rlp(&data(field, Some(*n))?),
                    None => uint_rlp(quantity(field)?),
                }),
                _ => anyhow::bail!("CHECKPOINT_HEADER_ENCODING"),
            }
        }
        ensure!(fields.len() != 18, "CHECKPOINT_HEADER_ENCODING");
        let hash = B256::from(fixed(&value["hash"])?);
        ensure!(keccak256(list_rlp(fields)) == hash, "CHECKPOINT_HEADER_HASH");
        let transactions = value["transactions"].as_array().ok_or_else(|| anyhow!("CHECKPOINT_TX_LIST"))?;
        let mut seen = HashSet::with_capacity(transactions.len());
        let transactions = transactions.iter().map(|tx| {
            check_deadline(deadline)?;
            let hash = B256::from(fixed(tx)?);
            ensure!(seen.insert(hash), "CHECKPOINT_TX_DUPLICATE");
            Ok(hash)
        }).collect::<Result<_>>()?;
        check_deadline(deadline)?;
        Ok(Self {
            block: Block {
                hash,
                number: quantity(&value["number"])?.try_into()?,
                timestamp: quantity(&value["timestamp"])?.try_into()?,
            },
            parent: B256::from(fixed(&value["parentHash"])?),
            receipts_root: B256::from(fixed(&value["receiptsRoot"])?),
            bloom: fixed(&value["logsBloom"])?,
            transactions,
        })
    }

    pub(super) fn cross_check(&self, independent: &Self) -> Result<()> {
        ensure!(self.block == independent.block && self.transactions == independent.transactions,
            "CHECKPOINT_CROSS_SOURCE");
        Ok(())
    }

    pub(super) fn is_candidate(&self, usdt: Address, owner: Address) -> bool {
        let owner = owner.into_word();
        let signature = keccak256(b"Transfer(address,address,uint256)");
        let items = [usdt.as_slice(), signature.as_slice(), owner.as_slice()];
        items.iter().all(|item| {
            let hash = keccak256(item);
            hash[..6].chunks_exact(2).all(|pair| {
                let bit = usize::from(u16::from_be_bytes([pair[0], pair[1]]) & 2047);
                self.bloom[255 - bit / 8] & (1u8 << (bit % 8)) != 0
            })
        })
    }
}

pub(super) fn validate_tail(
    anchor: Block, finalized: Block, previous: Option<Block>, headers: &[Header], deadline: Instant,
) -> Result<()> {
    let span = finalized.number.checked_sub(anchor.number).ok_or_else(|| anyhow!("CHECKPOINT_HEIGHT"))?;
    ensure!(span <= MAX_HEADS && span as usize == headers.len(), "CHECKPOINT_TAIL_LENGTH");
    let mut tip = anchor;
    let mut previous_seen = previous.is_none() || previous == Some(anchor);
    for header in headers {
        check_deadline(deadline)?;
        ensure!(tip.number.checked_add(1) == Some(header.block.number) && tip.hash == header.parent &&
            tip.timestamp <= header.block.timestamp, "CHECKPOINT_TAIL_CHAIN");
        tip = header.block;
        previous_seen |= previous == Some(tip);
    }
    ensure!(tip == finalized && previous_seen, "CHECKPOINT_TAIL_ANCHOR");
    check_deadline(deadline)
}

// Receipt trie with hex-prefix paths and inline children for encodings <32B.
// Keys are the nibbles of RLP(transactionIndex), not transaction hashes.
fn compact_path(path: &[u8], leaf: bool) -> Vec<u8> {
    let odd = path.len() % 2;
    let flags = ((if leaf { 2 } else { 0 }) + odd as u8) << 4;
    let mut result = vec![flags | if odd == 1 { path[0] } else { 0 }];
    result.extend(path[odd..].chunks_exact(2).map(|p| (p[0] << 4) | p[1]));
    result
}

fn trie_ref(encoded: Vec<u8>) -> Vec<u8> {
    if encoded.len() < 32 { encoded } else { bytes_rlp(keccak256(encoded).as_slice()) }
}

fn trie_node(entries: &[(Vec<u8>, Vec<u8>)], depth: usize, deadline: Instant) -> Result<Vec<u8>> {
    check_deadline(deadline)?;
    if let [(key, receipt)] = entries {
        return Ok(list_rlp([bytes_rlp(&compact_path(&key[depth..], true)), bytes_rlp(receipt)]));
    }
    let first = &entries[0].0;
    let last = &entries[entries.len() - 1].0;
    let shared = first[depth..].iter().zip(&last[depth..]).take_while(|(a,b)| a == b).count();
    if shared != 0 {
        return Ok(list_rlp([bytes_rlp(&compact_path(&first[depth..depth + shared], false)),
            trie_ref(trie_node(entries, depth + shared, deadline)?)]));
    }
    let (terminal, remaining) = if first.len() == depth {
        (bytes_rlp(&entries[0].1), &entries[1..])
    } else { (bytes_rlp(&[]), entries) };
    let mut branch = Vec::with_capacity(17);
    let mut remaining = remaining;
    for nibble in 0..16 {
        let count = remaining.partition_point(|(key, _)| key[depth] == nibble);
        let (group, rest) = remaining.split_at(count);
        remaining = rest;
        branch.push(if group.is_empty() { bytes_rlp(&[]) } else {
            trie_ref(trie_node(group, depth + 1, deadline)?)
        });
    }
    branch.push(terminal);
    Ok(list_rlp(branch))
}

pub(super) fn receipt_root(encoded: Vec<Vec<u8>>, deadline: Instant) -> Result<B256> {
    check_deadline(deadline)?;
    if encoded.is_empty() { return Ok(keccak256([0x80])); }
    let mut entries: Vec<_> = encoded.into_iter().enumerate().map(|(index, receipt)| {
        let key: Vec<u8> = uint_rlp(U256::from(index)).into_iter().flat_map(|b| [b >> 4, b & 15]).collect();
        (key, receipt)
    }).collect();
    entries.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    Ok(keccak256(trie_node(&entries, 0, deadline)?))
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct CashLeg {
    pub(super) transaction: B256,
    pub(super) log_index: usize,
    pub(super) from: Address,
    pub(super) to: Address,
    pub(super) atoms: U256,
}

pub(super) fn verify_receipts(
    header: &Header, response: &Value, usdt: Address, owner: Address, deadline: Instant,
) -> Result<Vec<CashLeg>> {
    let receipts = response.as_array().ok_or_else(|| anyhow!("CHECKPOINT_RECEIPTS"))?;
    ensure!(receipts.len() <= MAX_RECEIPTS && receipts.len() == header.transactions.len(),
        "CHECKPOINT_RECEIPT_COVERAGE");
    let signature = keccak256(b"Transfer(address,address,uint256)");
    let mut legs = Vec::new();
    let mut cumulative_gas = U256::ZERO;
    let mut block_log = 0usize;
    let mut raw_receipts = Vec::with_capacity(receipts.len());
    for (index, (receipt, tx)) in receipts.iter().zip(&header.transactions).enumerate() {
        check_deadline(deadline)?;
        check_location(receipt, header.block, *tx, index)?;
        let kind: u8 = quantity(&receipt["type"])?.try_into()?;
        ensure!(matches!(kind, 0..=4) && receipt["root"].is_null(), "CHECKPOINT_RECEIPT_ENCODING");
        let status = quantity(&receipt["status"])?;
        ensure!(status <= U256::ONE, "CHECKPOINT_RECEIPT_STATUS");
        let gas = quantity(&receipt["cumulativeGasUsed"])?;
        ensure!(gas > cumulative_gas, "CHECKPOINT_RECEIPT_GAS");
        cumulative_gas = gas;
        let logs = receipt["logs"].as_array().ok_or_else(|| anyhow!("CHECKPOINT_LOGS"))?;
        ensure!(status == U256::ONE || logs.is_empty(), "CHECKPOINT_REVERTED_LOG");
        let mut raw_logs = Vec::with_capacity(logs.len().min(MAX_LOGS));
        for log in logs {
            check_deadline(deadline)?;
            check_location(log, header.block, *tx, index)?;
            ensure!(block_log < MAX_LOGS && log["removed"] == false &&
                quantity(&log["logIndex"])? == U256::from(block_log), "CHECKPOINT_LOG_ORDER");
            let address = Address::from(fixed(&log["address"])?);
            let topics = log["topics"].as_array().ok_or_else(|| anyhow!("CHECKPOINT_LOG_TOPICS"))?;
            ensure!(topics.len() <= 4, "CHECKPOINT_LOG_TOPICS");
            let topics: Vec<B256> = topics.iter().map(|raw| Ok(B256::from(fixed(raw)?)))
                .collect::<Result<_>>()?;
            let payload = data(&log["data"], None)?;
            if address == usdt && topics.first() == Some(&signature) {
                ensure!(topics.len() == 3 && payload.len() == 32 &&
                    topics[1][..12] == [0; 12] && topics[2][..12] == [0; 12], "CHECKPOINT_TRANSFER_ABI");
                let from = Address::from_slice(&topics[1][12..]);
                let to = Address::from_slice(&topics[2][12..]);
                if from == owner || to == owner {
                    legs.push(CashLeg { transaction: *tx, log_index: block_log, from, to,
                        atoms: U256::from_be_slice(&payload) });
                }
            }
            raw_logs.push(list_rlp([bytes_rlp(address.as_slice()),
                list_rlp(topics.iter().map(|topic| bytes_rlp(topic.as_slice()))), bytes_rlp(&payload)]));
            block_log += 1;
        }
        let bloom = fixed::<256>(&receipt["logsBloom"])?;
        let mut encoded = list_rlp([uint_rlp(status), uint_rlp(gas), bytes_rlp(&bloom), list_rlp(raw_logs)]);
        if kind != 0 { encoded.insert(0, kind); }
        raw_receipts.push(encoded);
    }
    ensure!(receipt_root(raw_receipts, deadline)? == header.receipts_root, "CHECKPOINT_RECEIPT_ROOT");
    check_deadline(deadline)?;
    Ok(legs)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DeclaredReceipt {
    tx_hash: String,
    block_number: u64,
    block_hash: String,
    tx_index: usize,
    order_hashes: Vec<String>,
    source_evidence_sha256: String,
    receipt: Value,
}

#[derive(Default)]
pub(super) struct DeclaredReceipts(HashMap<B256, (HashSet<B256>, Value, Value)>);
fn exact_fields(value: &Value, fields: &[&str]) -> Result<()> {
    ensure!(value.as_object().is_some_and(|object| object.len() == fields.len()
        && fields.iter().all(|field| object.contains_key(*field))), "CHECKPOINT_DECLARED_FIELDS");
    Ok(())
}

fn wire_hash(raw: &str) -> Result<B256> {
    ensure!(raw.len() == 66 && raw.starts_with("0x") && raw[2..].bytes().all(|byte|
        byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)), "CHECKPOINT_DECLARED_HASH");
    raw.parse().map_err(|_| anyhow!("CHECKPOINT_DECLARED_HASH"))
}

impl DeclaredReceipts {
    pub(super) fn parse(rows: Value, declared: &[String], source: &str, anchor: Block) -> Result<Self> {
        Self::parse_bound(rows, declared, anchor, |row| Ok(row.source_evidence_sha256 == source))
    }
    fn parse_bound(rows: Value, declared: &[String], anchor: Block, source: impl Fn(&DeclaredReceipt) -> Result<bool>) -> Result<Self> {
        let ranks: HashMap<_, _> = declared.iter().enumerate()
            .map(|(rank, hash)| Ok((wire_hash(hash)?, rank))).collect::<Result<_>>()?;
        ensure!(ranks.len() == declared.len(), "CHECKPOINT_DECLARED_ORDERS");
        let mut cache = Self::default();
        let mut previous = None;
        let mut block_hashes = HashMap::new();
        let mut last_logs = HashMap::new();
        let receipt_fields = ["transactionHash", "transactionIndex", "blockNumber", "blockHash", "status", "logs"];
        let log_fields = ["transactionHash", "transactionIndex", "blockNumber", "blockHash", "removed",
            "logIndex", "address", "topics", "data"];
        for row in serde_json::from_value::<Vec<DeclaredReceipt>>(rows)? {
            let position = (row.block_number, row.tx_index);
            let hash = wire_hash(&row.block_hash)?;
            let tx = wire_hash(&row.tx_hash)?;
            ensure!(source(&row)? && row.block_number <= anchor.number
                && (row.block_number != anchor.number || hash == anchor.hash)
                && previous.is_none_or(|prior| prior < position)
                && *block_hashes.entry(row.block_number).or_insert(hash) == hash,
                "CHECKPOINT_DECLARED_RECEIPT_BINDING");
            previous = Some(position);
            let block = Block { number: row.block_number, hash, timestamp: 0 };
            let mut order_rank = None;
            let mut orders = HashSet::new();
            ensure!(!row.order_hashes.is_empty(), "CHECKPOINT_DECLARED_ORDERS");
            for order in row.order_hashes {
                let order = wire_hash(&order)?;
                let rank = *ranks.get(&order).ok_or_else(|| anyhow!("CHECKPOINT_DECLARED_ORDERS"))?;
                ensure!(order_rank.is_none_or(|prior| prior < rank), "CHECKPOINT_DECLARED_ORDERS");
                order_rank = Some(rank);
                orders.insert(order);
            }
            let receipt = row.receipt;
            exact_fields(&receipt, &receipt_fields)?;
            check_location(&receipt, block, tx, row.tx_index)?;
            ensure!(receipt["transactionHash"] == row.tx_hash && receipt["blockHash"] == row.block_hash
                && receipt["transactionIndex"] == format!("{:#x}", row.tx_index)
                && receipt["blockNumber"] == format!("{:#x}", block.number) && receipt["status"] == "0x1",
                "CHECKPOINT_DECLARED_RECEIPT_BINDING");
            for log in receipt["logs"].as_array().ok_or_else(|| anyhow!("CHECKPOINT_LOGS"))? {
                exact_fields(log, &log_fields)?;
                let log_index: u64 = quantity(&log["logIndex"])?.try_into()?;
                ensure!(receipt_fields[..4].iter().all(|&field| log[field] == receipt[field])
                    && log["removed"] == false && log["logIndex"] == format!("{log_index:#x}")
                    && last_logs.insert(block.number, log_index).is_none_or(|prior| prior < log_index),
                    "CHECKPOINT_LOG_ORDER");
                fixed::<20>(&log["address"])?;
                let topics = log["topics"].as_array().ok_or_else(|| anyhow!("CHECKPOINT_LOG_TOPICS"))?;
                ensure!(topics.len() <= 4, "CHECKPOINT_LOG_TOPICS");
                for topic in topics { fixed::<32>(topic)?; }
                data(&log["data"], None)?;
            }
            let block = json!({"hash": row.block_hash, "number": receipt["blockNumber"]});
            ensure!(cache.0.insert(tx, (orders, receipt, block)).is_none(), "CHECKPOINT_DECLARED_TX_DUPLICATE");
        }
        Ok(cache)
    }

    pub(super) fn get(&self, order: B256, tx: B256) -> Option<(&Value, &Value)> {
        let (orders, receipt, block) = self.0.get(&tx)?;
        orders.contains(&order).then_some((receipt, block))
    }
}

fn check_location(value: &Value, block: Block, tx: B256, index: usize) -> Result<()> {
    ensure!(B256::from(fixed(&value["blockHash"])?) == block.hash &&
        B256::from(fixed(&value["transactionHash"])?) == tx &&
        quantity(&value["blockNumber"])? == U256::from(block.number) &&
        quantity(&value["transactionIndex"])? == U256::from(index), "CHECKPOINT_RECEIPT_LOCATION");
    Ok(())
}

/// Arithmetic only. The caller must bind every leg to authoritative business
/// facts and independently cross-check the transaction lists before accepting it.
pub(super) fn validate_cash<'a>(
    anchor: U256, observed: U256, owner: Address, legs: impl IntoIterator<Item = &'a CashLeg>, deadline: Instant,
) -> Result<()> {
    let mut expected = anchor;
    for leg in legs {
        check_deadline(deadline)?;
        expected = match (leg.from == owner, leg.to == owner) {
            (true, true) => Some(expected),
            (true, false) => expected.checked_sub(leg.atoms),
            (false, true) => expected.checked_add(leg.atoms),
            (false, false) => None,
        }.ok_or_else(|| anyhow!("CHECKPOINT_CASH_RANGE"))?;
    }
    ensure!(expected == observed, "CHECKPOINT_CASH_MISMATCH");
    check_deadline(deadline)
}
