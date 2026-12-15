use crate::common::*;
use url_finder::{
    config::Config,
    services::{deal_service::PieceSample, url_discovery_service::discover_url},
    types::{ClientAddress, ProviderAddress, ResultCode},
};

async fn setup_discovery_params(
    ctx: &TestContext,
    fixture: &ProviderFixture,
) -> (
    ProviderAddress,
    ClientAddress,
    Vec<PieceSample>,
    Config,
    Vec<String>,
) {
    let provider_address = fixture.provider_address.clone();
    let client_address = test_client_address();
    let pieces = ctx
        .sample_pieces(&provider_address, Some(&client_address))
        .await;
    let lotus_url = ctx.mocks.lotus_url();
    let lotus_base = lotus_url.trim_end_matches('/');
    let config = Config::new_for_test(format!("{lotus_base}/rpc/v1"), ctx.mocks.cid_contact_url());
    let endpoints = fixture.endpoints.clone();
    (provider_address, client_address, pieces, config, endpoints)
}

#[tokio::test]
async fn test_url_discovery_success() {
    let ctx = TestContext::new().await;

    let piece_cid = TEST_PIECE_CID;
    ctx.mocks.setup_piece_retrieval_mock(piece_cid, true).await;

    let fixture = ctx
        .setup_provider_with_deals_and_mock_server(
            TEST_PROVIDER_1_DB,
            Some(TEST_CLIENT_ID_DB),
            vec![piece_cid],
            1.0,
        )
        .await;

    let (provider_address, client_address, pieces, config, endpoints) =
        setup_discovery_params(&ctx, &fixture).await;

    let result = discover_url(
        &config,
        &provider_address,
        Some(client_address),
        pieces,
        endpoints,
        None,
    )
    .await;

    assert_eq!(result.result_code, ResultCode::Success, "Expected Success");

    let url = result
        .working_url
        .as_ref()
        .expect("Expected working URL to be present");
    assert!(
        url.contains(&ctx.mocks.piece_server_url()),
        "URL should contain mock server address"
    );
    assert!(url.contains(piece_cid), "URL should contain piece CID");

    assert_eq!(
        result.retrievability_percent,
        Some(100.0),
        "Should have 100% retrievability"
    );
}

#[tokio::test]
async fn test_url_discovery_partial_retrievability() {
    let ctx = TestContext::new().await;

    let fixture = ctx
        .setup_provider_with_deals_and_mock_server(
            TEST_PROVIDER_2_DB,
            Some(TEST_CLIENT_ID_DB),
            vec![TEST_PIECE_CID, TEST_PIECE_CID_2],
            0.5,
        )
        .await;

    let (provider_address, client_address, pieces, config, endpoints) =
        setup_discovery_params(&ctx, &fixture).await;

    let result = discover_url(
        &config,
        &provider_address,
        Some(client_address),
        pieces,
        endpoints,
        None,
    )
    .await;

    assert_eq!(
        result.result_code,
        ResultCode::Success,
        "Should succeed with partial retrievability"
    );

    let url = result
        .working_url
        .as_ref()
        .expect("Expected working URL to be present");
    assert!(
        url.contains(&ctx.mocks.piece_server_url()),
        "URL should contain mock server address"
    );
    assert!(
        url.contains(TEST_PIECE_CID) || url.contains(TEST_PIECE_CID_2),
        "URL should contain one of the piece CIDs"
    );

    assert_eq!(
        result.retrievability_percent,
        Some(50.0),
        "Should have 50% retrievability (1 of 2 pieces)"
    );
}

#[tokio::test]
async fn test_url_discovery_skips_expired_claims() {
    let ctx = TestContext::new().await;
    let fixture = ctx
        .setup_provider_with_deals_and_mock_server(
            TEST_PROVIDER_1_DB,
            Some(TEST_CLIENT_2_ID_DB),
            vec![TEST_PIECE_CID],
            1.0,
        )
        .await;
    ctx.mocks
        .seed_expired_claim(TEST_PROVIDER_1_DB, TEST_CLIENT_ID_DB, TEST_PIECE_CID_2);

    let (provider_address, client_address, pieces, config, endpoints) =
        setup_discovery_params(&ctx, &fixture).await;
    assert!(pieces.is_empty(), "expired claim should not be sampled");

    let result = discover_url(
        &config,
        &provider_address,
        Some(client_address),
        pieces,
        endpoints,
        None,
    )
    .await;

    assert_eq!(result.result_code, ResultCode::NoDealsFound);
}
