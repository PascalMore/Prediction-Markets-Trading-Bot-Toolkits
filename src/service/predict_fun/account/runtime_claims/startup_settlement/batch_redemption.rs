//! Fixed deployed helper's serial request grammar; only the cold verifier calls this leaf.
use super::*;

const HELPER: Address = alloy_primitives::address!("fca64d34859b120c36426d41f941e708ea47cbec");
const HELPER_SHA: &str = "8cfc20674e151c598ce69653c55e0ac1bce6ca7e939776dad931b256d967ec2f";
const CTF_SHA: &str = "2616346bc0ddba69ac455ba7b2e404b659e1022b3309ea471bcf777efea09ba1";
sol! {
    event CTFAutoRedemptionHelper__PayoutRedemption(address indexed user, bool isYieldBearing,
        bool isNegRisk, bytes32[] conditionIds, uint256[] indexSets, uint256[] amounts, uint256[] payouts);
    event CTFAutoRedemptionHelper__ContractNotApprovedForAll(address indexed user, address indexed ctf);
}
type Terminal = CTFAutoRedemptionHelper__PayoutRedemption;

/// Only a successful complete scan constructs the joint result. Positions correspond to bindings.
pub(in crate::service::predict_fun::account::runtime_claims) struct ColdRedemptions(
    Vec<Option<(u64, U256)>>,
);
impl ColdRedemptions {
    pub(in crate::service::predict_fun::account::runtime_claims) fn leg(
        &self,
        index: usize,
    ) -> Option<(u64, U256)> {
        self.0[index]
    }
}

fn invalid<T>() -> ProofResult<T> {
    Err(Conflict("REDEMPTION_BINDING"))
}

/// Validate dynamic array bounds before the ABI decoder can allocate from a U256 length.
fn arrays(data: &[u8], head: usize, offsets: &[usize]) -> ProofResult<()> {
    if data.len() % 32 != 0 || data.len() / 32 < head {
        return invalid();
    }
    let word = |offset: usize| -> ProofResult<usize> {
        let bytes = data
            .get(
                offset
                    ..offset
                        .checked_add(32)
                        .ok_or(Conflict("REDEMPTION_BINDING"))?,
            )
            .ok_or(Conflict("REDEMPTION_BINDING"))?;
        usize::try_from(U256::from_be_slice(bytes)).map_err(|_| Conflict("REDEMPTION_BINDING"))
    };
    for slot in offsets {
        let offset = word(slot * 32)?;
        if offset % 32 != 0 || offset / 32 < head {
            return invalid();
        }
        let length = word(offset)?;
        if length > data.len().saturating_sub(offset).saturating_sub(32) / 32 {
            return invalid();
        }
    }
    Ok(())
}

fn decode<E: SolEvent>(log: &CashLog, head: usize, offsets: &[usize]) -> ProofResult<E> {
    arrays(&log.data, head, offsets)?;
    let event = E::decode_raw_log(log.topics.iter().copied(), &log.data, true)
        .map_err(|_| Unavailable("REDEMPTION_ABI"))?;
    let encoded = event.encode_log_data();
    if encoded.topics() != log.topics.as_slice() || encoded.data != log.data {
        return invalid();
    }
    Ok(event)
}

enum Event {
    Shares {
        operator: Address,
        from: Address,
        to: Address,
        ids: Vec<U256>,
        values: Vec<U256>,
        batch: bool,
    },
    Cash(Transfer),
    Redeem(PayoutRedemption),
    End(Terminal),
    Unapproved(CTFAutoRedemptionHelper__ContractNotApprovedForAll),
}

fn related(
    tx: &CashTransaction,
    owner: Address,
    usdt: Address,
    ctf: Address,
    bindings: &[&CashTarget],
) -> ProofResult<Vec<(u64, Event)>> {
    let mut result = Vec::new();
    let mut indices = HashSet::new();
    let mut ordered: Vec<_> = tx.receipt.logs.iter().collect();
    ordered.sort_by_key(|log| log.index);
    for log in ordered {
        // This also applies to irrelevant logs; identity is never a reusable resource.
        if !indices.insert(log.index) {
            return Err(Conflict("DUPLICATE_PAYOUT_LEG"));
        }
        budget(|_| Ok(()))?;
        let sig = log.topics.first().copied();
        let event = if log.address == HELPER {
            if sig == Some(Terminal::SIGNATURE_HASH) {
                Event::End(decode(log, 6, &[2, 3, 4, 5])?)
            } else if sig
                == Some(CTFAutoRedemptionHelper__ContractNotApprovedForAll::SIGNATURE_HASH)
            {
                Event::Unapproved(decode(log, 0, &[])?)
            } else {
                return invalid();
            }
        } else if sig == Some(Terminal::SIGNATURE_HASH)
            || sig == Some(CTFAutoRedemptionHelper__ContractNotApprovedForAll::SIGNATURE_HASH)
        {
            // A forged helper event is not an unrelated event or a singleton fallback.
            return invalid();
        } else if log.address == ctf && sig == Some(TransferSingle::SIGNATURE_HASH) {
            let event: TransferSingle = decode(log, 2, &[])?;
            if event.from != HELPER && event.to != HELPER && event.operator != HELPER {
                if (event.from == owner || event.to == owner)
                    && bindings.iter().any(|b| b.token == event.id)
                {
                    return invalid();
                }
                continue;
            }
            Event::Shares {
                operator: event.operator,
                from: event.from,
                to: event.to,
                ids: vec![event.id],
                values: vec![event.value],
                batch: false,
            }
        } else if log.address == ctf && sig == Some(TransferBatch::SIGNATURE_HASH) {
            let event: TransferBatch = decode(log, 2, &[0, 1])?;
            if event.ids.len() != event.values.len() {
                return invalid();
            }
            if event.from != HELPER && event.to != HELPER && event.operator != HELPER {
                if (event.from == owner || event.to == owner)
                    && bindings.iter().any(|b| event.ids.contains(&b.token))
                {
                    return invalid();
                }
                continue;
            }
            Event::Shares {
                operator: event.operator,
                from: event.from,
                to: event.to,
                ids: event.ids,
                values: event.values,
                batch: true,
            }
        } else if log.address == ctf && sig == Some(PayoutRedemption::SIGNATURE_HASH) {
            let event: PayoutRedemption = decode(log, 3, &[1])?;
            if event.redeemer != HELPER {
                continue;
            }
            Event::Redeem(event)
        } else if log.address == usdt && sig == Some(Transfer::SIGNATURE_HASH) {
            let event: Transfer = decode(log, 1, &[])?;
            if event.from != HELPER && event.to != HELPER {
                continue;
            }
            Event::Cash(event)
        } else {
            if log.topics.iter().any(|topic| *topic == HELPER.into_word()) {
                return invalid();
            }
            continue;
        };
        result.push((log.index, event));
    }
    Ok(result)
}

/// The whole related stream is partitioned by terminal events, never by amount/nearest leg.
pub(super) fn parse(
    tx: &CashTransaction,
    bindings: &[&CashTarget],
    owner: Address,
    usdt: Address,
    ctf: Address,
) -> ProofResult<ColdRedemptions> {
    if tx.receipt.status != 1 {
        return invalid();
    }
    let events = related(tx, owner, usdt, ctf, bindings)?;
    let mut credited = vec![None; bindings.len()];
    let mut start = 0;
    for (end, (_, event)) in events.iter().enumerate() {
        let terminal = match event {
            Event::Unapproved(event) => {
                if start != end
                    || event.ctf != ctf
                    || [Address::ZERO, HELPER, ctf].contains(&event.user)
                {
                    return invalid();
                }
                start = end + 1;
                continue;
            }
            Event::End(event) => event,
            _ => continue,
        };
        let n = terminal.conditionIds.len();
        if n == 0
            || terminal.isYieldBearing
            || terminal.isNegRisk
            || terminal.indexSets.len() != n
            || terminal.amounts.len() != n
            || terminal.payouts.len() != n
            || [Address::ZERO, HELPER, ctf].contains(&terminal.user)
        {
            return invalid();
        }
        let mut conditions = HashSet::new();
        if terminal
            .conditionIds
            .iter()
            .any(|condition| !conditions.insert(*condition))
            || terminal
                .indexSets
                .iter()
                .any(|set| ![U256::from(1), U256::from(2)].contains(set))
        {
            return invalid();
        }
        let segment = &events[start..end];
        let Some((
            _,
            Event::Shares {
                operator,
                from,
                to,
                ids,
                values,
                batch,
            },
        )) = segment.first()
        else {
            return invalid();
        };
        if *operator != HELPER
            || *from != terminal.user
            || *to != HELPER
            || *batch != (n > 1)
            || ids.len() != n
            || values != &terminal.amounts
        {
            return invalid();
        }
        let mut positions = HashSet::new();
        if ids.iter().any(|id| !positions.insert(*id)) {
            return invalid();
        }
        let mut cursor = 1;
        let mut burned = Vec::with_capacity(n);
        let mut total = U256::ZERO;
        for j in 0..n {
            budget(|_| Ok(()))?;
            let mut burn = U256::ZERO;
            if let Some((
                _,
                Event::Shares {
                    operator,
                    from,
                    to,
                    ids: burn_ids,
                    values: burn_values,
                    batch,
                },
            )) = segment.get(cursor)
            {
                if *batch
                    || *operator != HELPER
                    || *from != HELPER
                    || *to != Address::ZERO
                    || burn_ids.as_slice() != [ids[j]]
                    || burn_values.len() != 1
                    || burn_values[0].is_zero()
                {
                    return invalid();
                }
                burn = burn_values[0];
                cursor += 1;
            }
            if burn < values[j] {
                return invalid();
            }
            burned.push(burn);
            let payout = terminal.payouts[j];
            if !payout.is_zero() {
                let Some((_, Event::Cash(cash))) = segment.get(cursor) else {
                    return invalid();
                };
                if cash.from != ctf || cash.to != HELPER || cash.value != payout {
                    return invalid();
                }
                cursor += 1;
            }
            let Some((_, Event::Redeem(redeem))) = segment.get(cursor) else {
                return invalid();
            };
            if redeem.redeemer != HELPER
                || redeem.collateralToken != usdt
                || redeem.parentCollectionId != B256::ZERO
                || redeem.conditionId != terminal.conditionIds[j]
                || redeem.indexSets.as_slice() != [terminal.indexSets[j]]
                || redeem.payout != payout
            {
                return invalid();
            }
            cursor += 1;
            total = total.checked_add(payout).ok_or(Conflict("CASH_OVERFLOW"))?;
        }
        let mut cash_index = None;
        if !total.is_zero() {
            let Some((index, Event::Cash(cash))) = segment.get(cursor) else {
                return invalid();
            };
            if cash.from != HELPER || cash.to != terminal.user || cash.value != total {
                return invalid();
            }
            cash_index = Some(*index);
            cursor += 1;
        }
        if cursor != segment.len() {
            return invalid();
        }
        if terminal.user == owner {
            for (binding_index, binding) in bindings.iter().enumerate() {
                if let Some(j) = terminal
                    .conditionIds
                    .iter()
                    .position(|condition| *condition == binding.condition)
                {
                    if n != 1
                        || ids[j] != binding.token
                        || values[j] != binding.quantity
                        || burned[j] != binding.quantity
                        || terminal.payouts[j] != binding.payout
                        || binding.quantity.is_zero()
                        || binding.payout.is_zero()
                        || credited[binding_index].is_some()
                    {
                        return invalid();
                    }
                    credited[binding_index] = Some((
                        cash_index.ok_or(Conflict("REDEMPTION_BINDING"))?,
                        terminal.indexSets[j],
                    ));
                }
            }
        }
        start = end + 1;
    }
    if start != events.len() {
        return invalid();
    }
    let mut cash_resources = HashSet::new();
    if credited
        .iter()
        .flatten()
        .any(|(index, _)| !cash_resources.insert(*index))
    {
        return invalid();
    }
    Ok(ColdRedemptions(credited))
}

/// Select only the fixed owner/direct route; malformed selected ABI never falls back.
fn direct_involved(tx: &CashTransaction, owner: Address, usdt: Address, ctf: Address) -> bool {
    let owner = owner.into_word();
    tx.receipt.logs.iter().any(|log| {
        let signature = log.topics.first();
        (log.address == ctf
            && ((signature == Some(&PayoutRedemption::SIGNATURE_HASH)
                && log.topics.get(1) == Some(&owner))
                || (signature == Some(&TransferSingle::SIGNATURE_HASH)
                    && log.topics.get(2) == Some(&owner)
                    && log.topics.get(3) == Some(&Address::ZERO.into_word()))))
            || (log.address == usdt
                && signature == Some(&Transfer::SIGNATURE_HASH)
                && log.topics.get(1) == Some(&ctf.into_word())
                && log.topics.get(2) == Some(&owner))
    })
}

/// Consume every fixed-CTF value event in serial B/C/R segments, including other users.
fn parse_direct(
    tx: &CashTransaction,
    bindings: &[&CashTarget],
    owner: Address,
    usdt: Address,
    ctf: Address,
) -> ProofResult<ColdRedemptions> {
    if tx.receipt.status != 1 {
        return invalid();
    }
    let mut ordered: Vec<_> = tx.receipt.logs.iter().collect();
    ordered.sort_by_key(|log| log.index);
    let mut indices = HashSet::new();
    let mut segment = Vec::new();
    let mut credited = vec![None; bindings.len()];
    let mut conditions = HashSet::new();
    for log in ordered {
        if !indices.insert(log.index) {
            return Err(Conflict("DUPLICATE_PAYOUT_LEG"));
        }
        budget(|_| Ok(()))?;
        let signature = log.topics.first();
        let event = if log.address == ctf {
            if signature == Some(&TransferSingle::SIGNATURE_HASH) {
                let burn: TransferSingle = decode(log, 2, &[])?;
                if burn.operator != burn.from || burn.to != Address::ZERO || burn.value.is_zero() {
                    return invalid();
                }
                Event::Shares {
                    operator: burn.operator,
                    from: burn.from,
                    to: burn.to,
                    ids: vec![burn.id],
                    values: vec![burn.value],
                    batch: false,
                }
            } else if signature == Some(&PayoutRedemption::SIGNATURE_HASH) {
                Event::Redeem(decode(log, 3, &[1])?)
            } else {
                // Batch, non-burn shares and unmodelled CTF events are not ignored.
                return invalid();
            }
        } else if log.address == usdt && signature == Some(&Transfer::SIGNATURE_HASH) {
            let cash: Transfer = decode(log, 1, &[])?;
            if cash.from != ctf && cash.to != ctf {
                continue;
            }
            Event::Cash(cash)
        } else {
            continue;
        };
        let Event::Redeem(redeem) = event else {
            segment.push((log.index, event));
            continue;
        };
        if redeem.collateralToken != usdt
            || redeem.parentCollectionId != B256::ZERO
            || redeem.indexSets.len() != 1
            || ![U256::from(1), U256::from(2)].contains(&redeem.indexSets[0])
            || [Address::ZERO, ctf, HELPER].contains(&redeem.redeemer)
        {
            return invalid();
        }
        let burn = match segment.first() {
            Some((
                _,
                Event::Shares {
                    from, ids, values, ..
                },
            )) if *from == redeem.redeemer => Some((ids[0], values[0])),
            _ => None,
        };
        let cash_index = if redeem.payout.is_zero() {
            if segment.len() != usize::from(burn.is_some()) {
                return invalid();
            }
            None
        } else {
            let Some((index, Event::Cash(cash))) = segment.get(1) else {
                return invalid();
            };
            if segment.len() != 2
                || burn.is_none()
                || cash.from != ctf
                || cash.to != redeem.redeemer
                || cash.value != redeem.payout
            {
                return invalid();
            }
            Some(*index)
        };
        if redeem.redeemer == owner {
            if !conditions.insert(redeem.conditionId) {
                return invalid();
            }
            for (index, binding) in bindings.iter().enumerate() {
                if binding.condition != redeem.conditionId {
                    continue;
                }
                if burn != Some((binding.token, binding.quantity))
                    || binding.quantity.is_zero()
                    || binding.payout.is_zero()
                    || redeem.payout != binding.payout
                    || credited[index].is_some()
                    || cash_index.is_none()
                {
                    return invalid();
                }
                credited[index] = Some((cash_index.unwrap(), redeem.indexSets[0]));
            }
        }
        segment.clear();
    }
    if !segment.is_empty() {
        return invalid();
    }
    let mut resources = HashSet::new();
    if credited
        .iter()
        .flatten()
        .any(|(index, _)| !resources.insert(*index))
    {
        return invalid();
    }
    Ok(ColdRedemptions(credited))
}

/// The RPC front door delegates only this fixed address/historical-block shape.
pub(super) fn code_params(params: &Value) -> Result<u64, VenueError> {
    let fail = || read_error("RPC_METHOD_NOT_ALLOWED");
    let params = params
        .as_array()
        .filter(|params| params.len() == 2)
        .ok_or_else(fail)?;
    let (_, ctf, _) = assets(56, false, false);
    let address: Address = params[0]
        .as_str()
        .ok_or_else(fail)?
        .parse()
        .map_err(|_| fail())?;
    let block = params[1].as_str().ok_or_else(fail)?;
    let height = block
        .strip_prefix("0x")
        .and_then(|tail| u64::from_str_radix(tail, 16).ok())
        .ok_or_else(fail)?;
    if ![HELPER, ctf].contains(&address) || height == 0 || block != format!("{height:#x}") {
        return Err(fail());
    }
    Ok(height)
}

fn check_code(value: &Value, expected: &str) -> ProofResult<()> {
    let text = value
        .as_str()
        .and_then(|s| s.strip_prefix("0x"))
        .ok_or(Unavailable("REDEMPTION_ABI"))?;
    if text.is_empty() || text.len() % 2 != 0 || !text.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return invalid();
    }
    let bytes = hex::decode(text).map_err(|_| Unavailable("REDEMPTION_ABI"))?;
    if super::super::super::manual_restart_1d6a::sha256_hex(&bytes) != expected {
        return invalid();
    }
    Ok(())
}

pub(in crate::service::predict_fun::account::runtime_claims) async fn cold_redemption_legs(
    chain: &ChainRead<'_>,
    tx: &CashTransaction,
    bindings: &[&CashTarget],
    owner: Address,
    usdt: Address,
    ctf: Address,
) -> ProofResult<ColdRedemptions> {
    if !active() {
        return invalid();
    }
    let involved = tx.receipt.logs.iter().any(|log| {
        log.address == HELPER
            || log.topics.iter().any(|topic| *topic == HELPER.into_word())
            || log.topics.first() == Some(&Terminal::SIGNATURE_HASH)
    });
    let direct = !involved && direct_involved(tx, owner, usdt, ctf);
    if !involved && !direct {
        return bindings
            .iter()
            .map(|binding| redemption_leg(tx, binding, owner, usdt, ctf))
            .collect::<ProofResult<Vec<_>>>()
            .map(ColdRedemptions);
    }
    budget(|counts| {
        if counts.code_txs.len() >= 16 || !counts.code_txs.insert(tx.tx) {
            return Err(read_error("STARTUP_PROOF_BUDGET"));
        }
        Ok(())
    })?;
    let codes = [(HELPER, HELPER_SHA), (ctf, CTF_SHA)];
    for (address, expected) in &codes[usize::from(direct)..] {
        let code = chain
            .trader
            .rpc(
                "eth_getCode",
                json!([address, format!("{:#x}", tx.block_number)]),
            )
            .await?;
        check_code(&code, expected)?;
    }
    if direct {
        parse_direct(tx, bindings, owner, usdt, ctf)
    } else {
        parse(tx, bindings, owner, usdt, ctf)
    }
}

#[cfg(test)]
pub(super) mod tests;
