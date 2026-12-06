//! Malicious map injection is deliberately below full history member proof.
use super::*;
use crate::service::predict_fun::account::manual_restart_1d6a::current_takeover::tests::capacity_tests::capacity_context;

#[tokio::test]
async fn cap25_map_over_capacity_has_no_partial_receipt_or_clearance() {
    let (trader, context, _) = capacity_context(50, 40, "mixed").await.unwrap();
    *trader.run_context.write() = Some(context);
    assert!(cold_required(&trader).unwrap());
    let chain = trader.chain_read().await.unwrap();
    let history = (0..51).map(|index| ((1000 + index * 2).to_string(), U256::from(1))).collect();
    let mut explanation = ExplainedPositions::default();
    let (result, receipt) = capture(true,
        qualify(&chain, &history, &mut explanation, &[], &[], U256::from(1), U256::from(1)), json!({})).await;
    assert_eq!(result.unwrap_err().to_string(), "RESTART_OCCUPANCY_UNKNOWN");
    assert!(receipt.is_none());
    assert!(!explanation.explained);
    assert!(cold_required(&trader).unwrap(), "no cleared stage/commit");
}

#[tokio::test]
async fn cap25_zero_quantity_map_has_no_partial_success() {
    let (trader, context, _) = capacity_context(50, 40, "mixed").await.unwrap();
    *trader.run_context.write() = Some(context);
    let chain = trader.chain_read().await.unwrap();
    let history = HashMap::from([("1000".to_string(), U256::ZERO)]);
    let mut explanation = ExplainedPositions::default();
    let (result, receipt) = capture(true,
        qualify(&chain, &history, &mut explanation, &[], &[], U256::from(1), U256::from(1)), json!({})).await;
    assert_eq!(result.unwrap_err().to_string(), "RESTART_OCCUPANCY_UNKNOWN");
    assert!(receipt.is_none() && !explanation.explained && cold_required(&trader).unwrap());
}
