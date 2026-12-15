use std::sync::Arc;

use tokio_util::sync::CancellationToken;
use url_finder::{
    background::schedule_url_discoveries,
    config::Config,
    repository::{StorageProviderRepository, UrlResultRepository},
};

use crate::common::{mock_servers::ClaimsMode, *};

// Nothing listens on port 1, so every probe gets "connection refused".
const UNREACHABLE_ENDPOINT: &str = "http://127.0.0.1:1";
const OLD_WORKING_URL: &str = "https://old.example.io/piece/old";

#[derive(sqlx::FromRow, Debug)]
struct ProviderRow {
    last_working_url: Option<String>,
    url_discovery_status: Option<String>,
    rescheduled: Option<bool>,
}

#[derive(sqlx::FromRow, Debug)]
struct UrlResultRow {
    result_code: url_finder::ResultCode,
    working_url: Option<String>,
}

async fn set_chain_endpoints(ctx: &TestContext, endpoints: &[String]) {
    sqlx::query(
        r#"UPDATE
                storage_providers
           SET
                cached_http_endpoints = $2,
                endpoints_fetched_at = NOW(),
                endpoints_source = 'chain',
                endpoints_result_code = 'NoCidContactData',
                last_working_url = $3,
                next_url_discovery_at = NOW() - INTERVAL '1 minute'
           WHERE
                provider_id = $1"#,
    )
    .bind(TEST_PROVIDER_1_DB)
    .bind(endpoints)
    .bind(OLD_WORKING_URL)
    .execute(&ctx.dbs.app_pool)
    .await
    .expect("Failed to set chain endpoints");
}

async fn run_discovery(ctx: &TestContext) {
    run_discovery_with(ctx, &CancellationToken::new()).await;
}

async fn run_discovery_with(ctx: &TestContext, shutdown: &CancellationToken) {
    let lotus_url = ctx.mocks.lotus_url();
    let config = Arc::new(Config::new_for_test(
        format!("{}/rpc/v1", lotus_url.trim_end_matches('/')),
        ctx.mocks.cid_contact_url(),
    ));
    let sp_repo = Arc::new(StorageProviderRepository::new(ctx.dbs.app_pool.clone()));
    let url_repo = Arc::new(UrlResultRepository::new(ctx.dbs.app_pool.clone()));

    schedule_url_discoveries(&config, &sp_repo, &url_repo, shutdown)
        .await
        .expect("discovery batch should succeed");
}

async fn provider_row(ctx: &TestContext) -> ProviderRow {
    sqlx::query_as(
        r#"SELECT
                last_working_url,
                url_discovery_status,
                next_url_discovery_at > NOW() AS rescheduled
           FROM
                storage_providers
           WHERE
                provider_id = $1"#,
    )
    .bind(TEST_PROVIDER_1_DB)
    .fetch_one(&ctx.dbs.app_pool)
    .await
    .expect("provider should exist")
}

async fn client_results(ctx: &TestContext, client_id: &str) -> Vec<UrlResultRow> {
    sqlx::query_as(
        r#"SELECT
                result_code,
                working_url
           FROM
                url_results
           WHERE
                provider_id = $1
                AND client_id = $2
           ORDER BY
                tested_at DESC"#,
    )
    .bind(TEST_PROVIDER_1_DB)
    .bind(client_id)
    .fetch_all(&ctx.dbs.app_pool)
    .await
    .expect("url_results query should succeed")
}

async fn provider_results(ctx: &TestContext) -> Vec<UrlResultRow> {
    sqlx::query_as(
        r#"SELECT
                result_code,
                working_url
           FROM
                url_results
           WHERE
                provider_id = $1
                AND client_id IS NULL
           ORDER BY
                tested_at DESC"#,
    )
    .bind(TEST_PROVIDER_1_DB)
    .fetch_all(&ctx.dbs.app_pool)
    .await
    .expect("url_results query should succeed")
}

#[tokio::test]
async fn test_working_chain_endpoints_record_retrievability() {
    let ctx = TestContext::new().await;
    let fixture = ctx
        .setup_provider_with_deals_and_mock_server(
            TEST_PROVIDER_1_DB,
            Some(TEST_CLIENT_ID_DB),
            vec![TEST_PIECE_CID],
            1.0,
        )
        .await;
    set_chain_endpoints(&ctx, &fixture.endpoints).await;

    run_discovery(&ctx).await;

    let results = provider_results(&ctx).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].result_code, url_finder::ResultCode::Success);
    assert!(results[0].working_url.is_some());

    let provider = provider_row(&ctx).await;
    assert_eq!(provider.last_working_url, results[0].working_url);
    assert_eq!(provider.rescheduled, Some(true));
}

#[tokio::test]
async fn test_unreachable_chain_endpoints_keep_last_results() {
    let ctx = TestContext::new().await;
    ctx.setup_provider_with_deals_and_mock_server(
        TEST_PROVIDER_1_DB,
        Some(TEST_CLIENT_ID_DB),
        vec![TEST_PIECE_CID],
        1.0,
    )
    .await;
    seed_url_result(
        &ctx.dbs.app_pool,
        TEST_PROVIDER_1_DB,
        None,
        None,
        None,
        "NoCidContactData",
    )
    .await;
    set_chain_endpoints(&ctx, &[UNREACHABLE_ENDPOINT.to_string()]).await;

    run_discovery(&ctx).await;

    let results = provider_results(&ctx).await;
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0].result_code,
        url_finder::ResultCode::NoCidContactData
    );

    let provider = provider_row(&ctx).await;
    assert_eq!(provider.last_working_url.as_deref(), Some(OLD_WORKING_URL));
    assert_eq!(provider.url_discovery_status, None);
    assert_eq!(provider.rescheduled, Some(true));
}

#[tokio::test]
async fn test_unanswered_client_keeps_last_result_when_provider_works() {
    let ctx = TestContext::new().await;
    let fixture = ctx
        .setup_provider_with_deals_and_mock_server(
            TEST_PROVIDER_1_DB,
            Some(TEST_CLIENT_ID_DB),
            vec![TEST_PIECE_CID],
            1.0,
        )
        .await;
    // The second client's only piece gets HTTP 404 from the chain endpoint.
    ctx.mocks.seed_claims(
        TEST_PROVIDER_1_DB,
        Some(TEST_CLIENT_2_ID_DB),
        vec![TEST_PIECE_CID_2],
    );
    ctx.mocks
        .setup_piece_retrieval_mock(TEST_PIECE_CID_2, false)
        .await;
    seed_url_result(
        &ctx.dbs.app_pool,
        TEST_PROVIDER_1_DB,
        Some(TEST_CLIENT_2_ID_DB),
        Some(OLD_WORKING_URL),
        Some(100.0),
        "Success",
    )
    .await;
    set_chain_endpoints(&ctx, &fixture.endpoints).await;

    run_discovery(&ctx).await;

    let provider = provider_results(&ctx).await;
    assert_eq!(provider[0].result_code, url_finder::ResultCode::Success);

    let first_client = client_results(&ctx, TEST_CLIENT_ID_DB).await;
    assert_eq!(first_client.len(), 1);
    assert_eq!(first_client[0].result_code, url_finder::ResultCode::Success);

    let second_client = client_results(&ctx, TEST_CLIENT_2_ID_DB).await;
    assert_eq!(second_client.len(), 1);
    assert_eq!(
        second_client[0].working_url.as_deref(),
        Some(OLD_WORKING_URL)
    );
}

// OpenSSL reports TLS to a plain HTTP port as "ssl routines ... wrong version
// number". macOS Security.framework reports "record overflow", which the TLS
// classifier does not match, so this runs only on Linux (CI and production).
#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_tls_failure_on_chain_endpoint_is_recorded() {
    let ctx = TestContext::new().await;
    let fixture = ctx
        .setup_provider_with_deals_and_mock_server(
            TEST_PROVIDER_1_DB,
            Some(TEST_CLIENT_ID_DB),
            vec![TEST_PIECE_CID],
            1.0,
        )
        .await;
    let tls_endpoint = fixture.endpoints[0]
        .replace("http://", "https://")
        .replace("127.0.0.1", "localhost");
    set_chain_endpoints(&ctx, &[tls_endpoint]).await;

    run_discovery(&ctx).await;

    let results = provider_results(&ctx).await;
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0].result_code,
        url_finder::ResultCode::FailedToGetWorkingUrl
    );
    assert_eq!(provider_row(&ctx).await.last_working_url, None);
}

async fn assert_claims_failure_keeps_last_results(mode: ClaimsMode) {
    let ctx = TestContext::new().await;
    let fixture = ctx
        .setup_provider_with_deals_and_mock_server(
            TEST_PROVIDER_1_DB,
            Some(TEST_CLIENT_ID_DB),
            vec![TEST_PIECE_CID],
            1.0,
        )
        .await;
    seed_url_result(
        &ctx.dbs.app_pool,
        TEST_PROVIDER_1_DB,
        None,
        Some(OLD_WORKING_URL),
        Some(100.0),
        "Success",
    )
    .await;
    set_chain_endpoints(&ctx, &fixture.endpoints).await;
    ctx.mocks.set_claims_mode(mode);

    run_discovery(&ctx).await;

    let results = provider_results(&ctx).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].working_url.as_deref(), Some(OLD_WORKING_URL));

    let provider = provider_row(&ctx).await;
    assert_eq!(provider.last_working_url.as_deref(), Some(OLD_WORKING_URL));
    assert_eq!(provider.url_discovery_status, None);
    assert_eq!(provider.rescheduled, Some(true));
}

#[tokio::test]
async fn test_claims_lookup_failure_keeps_last_results() {
    assert_claims_failure_keeps_last_results(ClaimsMode::RpcError).await;
}

#[tokio::test]
async fn test_claims_response_without_result_keeps_last_results() {
    assert_claims_failure_keeps_last_results(ClaimsMode::NoResult).await;
}

#[tokio::test]
async fn test_shutdown_during_claims_lookup_clears_pending() {
    let ctx = TestContext::new().await;
    let fixture = ctx
        .setup_provider_with_deals_and_mock_server(
            TEST_PROVIDER_1_DB,
            Some(TEST_CLIENT_ID_DB),
            vec![TEST_PIECE_CID],
            1.0,
        )
        .await;
    set_chain_endpoints(&ctx, &fixture.endpoints).await;
    ctx.mocks.set_claims_mode(ClaimsMode::Slow);

    let shutdown = CancellationToken::new();
    let discovery = run_discovery_with(&ctx, &shutdown);
    let cancel_during_lookup = async {
        while ctx.mocks.claims_requests() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let provider = provider_row(&ctx).await;
        assert_eq!(provider.url_discovery_status.as_deref(), Some("pending"));
        shutdown.cancel();
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(discovery, cancel_during_lookup)
    })
    .await
    .expect("shutdown should end the claims lookup");

    let provider = provider_row(&ctx).await;
    assert_eq!(provider.url_discovery_status, None);
    assert_eq!(provider.rescheduled, Some(false));
    assert!(provider_results(&ctx).await.is_empty());
}
