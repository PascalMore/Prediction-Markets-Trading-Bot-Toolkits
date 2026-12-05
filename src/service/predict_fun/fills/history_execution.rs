//! The single immutable-order read implementation, shared by live and history reads.
use super::*;
use super::super::account::history_diagnostics::{DiagnosticReason, OrderReadNotes};

impl PredictFunTrader {
    pub(in crate::service::predict_fun) async fn read_order_execution_observed(
        &self,
        hash: &str,
        bound: &BoundOrder,
        notes: &mut OrderReadNotes,
    ) -> Result<ExecutionSnapshot> {
        let generation = {
            let mut generations = self.generations.write();
            let generation = generations.entry(hash.into()).or_default();
            *generation += 1;
            *generation
        };
        let before = notes.capture(self
            .authed::<ApiOrderData>(Method::GET, &format!("/orders/{hash}"), None)
            .await, false)?.data;
        notes.capture(bound.validate(&before, hash), true)?;
        let identity = bound.handle.lock().identity.clone();
        let check_id = |data: &ApiOrderData| -> Result<()> {
            if self.controlled_metadata.read().get(hash).is_some()
                && bound.handle.lock().submission == Submission::Accepted
                && identity.venue_order_id.as_deref() != Some(data.id.as_str())
            { return Err(VenueError::new(VenueErrorCode::AccountMismatch,
                "read_order_execution", "ORDER_IDENTITY_MISMATCH").into()); }
            Ok(())
        };
        notes.capture(check_id(&before), true)?;
        let q_before = notes.capture(venue_gross_q(&before), true)?;
        let unknown = || Field::Unknown("FACT_INCOMPLETE".into());
        let mut snapshot = ExecutionSnapshot {
            identity: identity.clone(),
            submission: submission_from_status(&before.status),
            quantity: Quantity::Known {
                gross_q_atoms: q_before,
                class: quantity_class(q_before, bound.requested),
            },
            accounting: Accounting {
                gross_cash: unknown(),
                collateral_fee: unknown(),
                share_fee: unknown(),
                net_cash: unknown(),
                net_inventory: unknown(),
                vwap: unknown(),
            },
            accounting_gross_q: None,
            closure: Closure::Unproven,
            generation,
            pages_complete: false,
            gross_q_before: q_before,
            gross_q_after: q_before,
            source: "Predict REST cumulative + same-chain receipts".into(),
            observed_at: chrono::Utc::now(),
            tx_hash: None,
        };
        let status_class = |status: &str| match status {
            "OPEN" => "OPEN", "FILLED" => "FILLED", "CANCELLED" => "CANCELLED",
            "EXPIRED" => "EXPIRED", "INVALIDATED" => "INVALIDATED", _ => "UNRECOGNIZED",
        };
        let mut venue_status = status_class(&before.status);
        let mut block_time = None;
        let result: Result<()> = async {
            let mut matches = Vec::new();
            let mut cursor: Option<String> = None;
            let mut cursors = HashSet::new();
            let mut fingerprints = HashSet::new();
            let mut complete = false;
            for _ in 0..MAX_PAGES {
                let mut url = url::Url::parse("https://synthetic.invalid/orders/matches").unwrap();
                {
                    let mut query = url.query_pairs_mut();
                    query
                        .append_pair("first", "100")
                        .append_pair("orderHashes", hash)
                        .append_pair("signerAddress", &identity.account.trading_address);
                    if let Some(cursor) = &cursor {
                        query.append_pair("after", cursor);
                    }
                }
                let path = format!("{}?{}", url.path(), url.query().unwrap());
                let page = notes.capture(self
                    .authed::<Vec<ApiMatch>>(Method::GET, &path, None)
                    .await, false)?;
                for item in page.data {
                    // Fingerprint is an ambiguity detector, not an invented fill id.
                    let fingerprint = format!("{:?}", item);
                    if !fingerprints.insert(fingerprint) {
                        notes.reasons.insert(DiagnosticReason::MatchDuplicate);
                        bail!("FACT_INCOMPLETE:AMBIGUOUS_MATCH_DUPLICATE");
                    }
                    if item.market.id != identity.market_id
                        || item.market.condition_id != bound.market.condition_id
                        || item.market.is_neg_risk != bound.market.is_neg_risk
                        || item.market.is_yield_bearing != bound.market.is_yield_bearing
                    {
                        notes.reasons.insert(DiagnosticReason::IdentityConflict);
                        bail!("ACCOUNT_MISMATCH:MARKET_MISMATCH");
                    }
                    chrono::DateTime::parse_from_rfc3339(&item.executed_at)
                        .map_err(|_| {
                            notes.reasons.insert(DiagnosticReason::FactInvalidOrMissing);
                            anyhow!("FACT_INCOMPLETE:EXECUTED_AT")
                        })?;
                    matches.push(item);
                }
                match page.cursor.filter(|s| !s.is_empty()) {
                    None => {
                        complete = true;
                        break;
                    }
                    Some(next) => {
                        if !cursors.insert(next.clone()) {
                            notes.reasons.insert(DiagnosticReason::PaginationLoop);
                            bail!("READ_UNAVAILABLE:PAGINATION_LOOP");
                        }
                        cursor = Some(next);
                    }
                }
            }
            if !complete {
                notes.reasons.insert(DiagnosticReason::PageCapReached);
                bail!("READ_UNAVAILABLE:PAGE_CAP");
            }
            let legs = notes.capture(own_legs(&matches, hash, &identity.account.trading_address), true)?;
            for leg in &legs {
                if leg.token_id != identity.token_id
                    || leg.quote_type
                        != if identity.side == Side::Buy {
                            "Bid"
                        } else {
                            "Ask"
                        }
                {
                    notes.reasons.insert(DiagnosticReason::IdentityConflict);
                    bail!("ACCOUNT_MISMATCH:LEG_IDENTITY_MISMATCH");
                }
            }
            let facts = notes.capture(cumulative(&legs, q_before), true)?;
            snapshot.accounting_gross_q = Some(facts.gross_q_atoms);
            snapshot.accounting = accounting(
                identity.side,
                facts.gross_q_atoms,
                facts.gross_cash_atoms,
                facts.collateral_fee_atoms,
                facts.share_fee_atoms,
            );
            snapshot.tx_hash = facts.tx_hashes.first().cloned();
            let after = notes.capture(self
                .authed::<ApiOrderData>(Method::GET, &format!("/orders/{hash}"), None)
                .await, false)?.data;
            notes.capture(bound.validate(&after, hash), true)?;
            notes.capture(check_id(&after), true)?;
            venue_status = status_class(&after.status);
            let q_after = notes.capture(venue_gross_q(&after), true)?;
            snapshot.gross_q_after = q_after;
            snapshot.quantity = Quantity::Known {
                gross_q_atoms: q_after,
                class: quantity_class(q_after, bound.requested),
            };
            let mut accounting = snapshot.accounting.clone();
            let matched = q_before == q_after && q_after == facts.gross_q_atoms;
            if !matched { notes.reasons.insert(DiagnosticReason::CumulativeMismatch); }
            // Preserve the original chain read and both boolean short circuits.
            let chain = notes.capture(self.chain_read().await.map_err(anyhow::Error::from), false)?;
            block_time = Some(chain.timestamp.to_string());
            let settled = if matched {
                let settled = notes.capture(chain.settled(&bound, &identity, &legs, &accounting).await.map_err(anyhow::Error::from), false)?;
                if !settled { notes.reasons.insert(DiagnosticReason::SettlementUnproven); }
                settled
            } else { false };
            if !matched || !settled {
                accounting.net_cash = Field::Unknown("SETTLEMENT_UNPROVEN".into());
                accounting.net_inventory = Field::Unknown("SETTLEMENT_UNPROVEN".into());
            }
            let closure = if matched && notes.capture(chain.closed(&bound, hash, &after.status, q_after).await.map_err(anyhow::Error::from), false)? {
                Closure::Final {
                    evidence: format!("RPC_FIXED_BLOCK:{}", chain.block),
                    final_gross_q: q_after,
                }
            } else if after.status == "OPEN" {
                Closure::Open
            } else {
                Closure::Unproven
            };
            snapshot.submission = submission_from_status(&after.status);
            snapshot.accounting = accounting;
            snapshot.closure = closure;
            snapshot.pages_complete = complete && matched;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            if error.downcast_ref::<VenueError>().is_some_and(|e| e.code == VenueErrorCode::AccountMismatch) { return Err(error); }
            notes.degraded = true;
            if notes.reasons.is_empty() { notes.error(&error, false); }
            let expiration = (bound.expiration > 0).then(|| bound.expiration.to_string());
            tracing::info!(venue_status, expiration = %expiration.as_deref().unwrap_or("null"),
                block_time = %block_time.as_deref().unwrap_or("null"),
                closure_branch = "READ_UNAVAILABLE", "order closure observation");
            // Preserve REST facts already obtained, but never turn an RPC or
            // parsing failure into settled inventory or authoritative closure.
            snapshot.pages_complete = false;
            snapshot.closure = Closure::Unproven;
            snapshot.accounting.net_cash = Field::Unknown("SETTLEMENT_UNPROVEN".into());
            snapshot.accounting.net_inventory = Field::Unknown("SETTLEMENT_UNPROVEN".into());
            bound.handle.lock().last_reason = Some(error.to_string());
        } else {
            super::super::account::runtime_claims::finish_fill_read(&snapshot);
        }
        Ok(snapshot)
    }
}
