use tokio_util::sync::CancellationToken;
use url_finder::{
    background::refresh_endpoints,
    config::Config,
    repository::{StorageProviderRepository, UrlResultRepository},
};

use crate::common::*;

const PROVIDER_ID: &str = "4321";
// /dns/mkt.example.io/tcp/443/wss as on-chain bytes, base64 like Lotus returns them
const CHAIN_WSS_MULTIADDR: &str = "NQ5ta3QuZXhhbXBsZS5pbwYBu94D";
// /ip4/1.2.3.4/tcp/24001 (a libp2p port)
const CHAIN_TCP_MULTIADDR: &str = "BAECAwQGXcE=";

#[derive(sqlx::FromRow, Debug)]
struct EndpointRow {
    cached_http_endpoints: Option<Vec<String>>,
    endpoints_source: Option<String>,
    endpoints_result_code: Option<url_finder::ResultCode>,
    succeeded_recently: Option<bool>,
}

async fn seed_cached_endpoints(ctx: &TestContext, succeeded_days_ago: i32) {
    sqlx::query(
        r#"INSERT INTO
                storage_providers (
                    provider_id,
                    cached_http_endpoints,
                    endpoints_fetched_at,
                    endpoints_succeeded_at,
                    endpoints_source,
                    endpoints_result_code
                )
           VALUES
                (
                    $1,
                    ARRAY['https://old.example.io:443'],
                    NOW() - INTERVAL '1 day',
                    NOW() - make_interval(days => $2),
                    'cid_contact',
                    'Success'
                )"#,
    )
    .bind(PROVIDER_ID)
    .bind(succeeded_days_ago)
    .execute(&ctx.dbs.app_pool)
    .await
    .expect("Failed to seed provider");
}

async fn refresh(ctx: &TestContext) {
    let lotus_url = ctx.mocks.lotus_url();
    let config = Config::new_for_test(
        format!("{}/rpc/v1", lotus_url.trim_end_matches('/')),
        ctx.mocks.cid_contact_url(),
    );
    let sp_repo = StorageProviderRepository::new(ctx.dbs.app_pool.clone());
    let url_repo = UrlResultRepository::new(ctx.dbs.app_pool.clone());

    refresh_endpoints(&config, &sp_repo, &url_repo, &CancellationToken::new())
        .await
        .expect("refresh should succeed");
}

async fn endpoint_row(ctx: &TestContext) -> EndpointRow {
    sqlx::query_as(
        r#"SELECT
                cached_http_endpoints,
                endpoints_source,
                endpoints_result_code,
                endpoints_succeeded_at > NOW() - INTERVAL '1 minute' AS succeeded_recently
           FROM
                storage_providers
           WHERE
                provider_id = $1"#,
    )
    .bind(PROVIDER_ID)
    .fetch_one(&ctx.dbs.app_pool)
    .await
    .expect("provider should exist")
}

async fn provider_failure_count(ctx: &TestContext) -> i64 {
    sqlx::query_scalar(
        r#"SELECT
                COUNT(*)
           FROM
                url_results
           WHERE
                provider_id = $1"#,
    )
    .bind(PROVIDER_ID)
    .fetch_one(&ctx.dbs.app_pool)
    .await
    .expect("count should succeed")
}

async fn mock_lotus(ctx: &TestContext, multiaddrs: &[&str]) {
    ctx.mocks
        .setup_lotus_peer_id_mock(
            &format!("f0{PROVIDER_ID}"),
            "12D3KooWTest",
            multiaddrs.iter().map(|addr| addr.to_string()).collect(),
        )
        .await;
}

#[tokio::test]
async fn test_cid_contact_success_records_source_and_success_time() {
    let ctx = TestContext::new().await;
    seed_provider(&ctx.dbs.app_pool, PROVIDER_ID).await;
    mock_lotus(&ctx, &[]).await;
    ctx.mocks
        .setup_cid_contact_mock(
            "12D3KooWTest",
            vec!["/dns/sp.example.io/tcp/443/https".to_string()],
        )
        .await;

    refresh(&ctx).await;

    let row = endpoint_row(&ctx).await;
    assert_eq!(
        row.cached_http_endpoints,
        Some(vec!["https://sp.example.io:443".to_string()])
    );
    assert_eq!(row.endpoints_source.as_deref(), Some("cid_contact"));
    assert_eq!(
        row.endpoints_result_code,
        Some(url_finder::ResultCode::Success)
    );
    assert_eq!(row.succeeded_recently, Some(true));
}

#[tokio::test]
async fn test_cid_contact_404_keeps_endpoints_from_last_week() {
    let ctx = TestContext::new().await;
    seed_cached_endpoints(&ctx, 3).await;
    mock_lotus(&ctx, &[CHAIN_WSS_MULTIADDR]).await;

    refresh(&ctx).await;

    let row = endpoint_row(&ctx).await;
    assert_eq!(
        row.cached_http_endpoints,
        Some(vec!["https://old.example.io:443".to_string()])
    );
    assert_eq!(row.endpoints_source.as_deref(), Some("cid_contact"));
    assert_eq!(
        row.endpoints_result_code,
        Some(url_finder::ResultCode::NoCidContactData)
    );
    assert_eq!(row.succeeded_recently, Some(false));
    assert_eq!(provider_failure_count(&ctx).await, 0);
}

#[tokio::test]
async fn test_cid_contact_404_with_old_endpoints_falls_back_to_chain() {
    let ctx = TestContext::new().await;
    seed_cached_endpoints(&ctx, 10).await;
    mock_lotus(&ctx, &[CHAIN_TCP_MULTIADDR, CHAIN_WSS_MULTIADDR]).await;

    refresh(&ctx).await;

    let row = endpoint_row(&ctx).await;
    assert_eq!(
        row.cached_http_endpoints,
        Some(vec!["https://mkt.example.io:443".to_string()])
    );
    assert_eq!(row.endpoints_source.as_deref(), Some("chain"));
    assert_eq!(
        row.endpoints_result_code,
        Some(url_finder::ResultCode::NoCidContactData)
    );
    assert_eq!(provider_failure_count(&ctx).await, 0);
}

#[tokio::test]
async fn test_cid_contact_404_without_http_on_chain_clears_endpoints() {
    let ctx = TestContext::new().await;
    seed_cached_endpoints(&ctx, 10).await;
    mock_lotus(&ctx, &[CHAIN_TCP_MULTIADDR]).await;

    refresh(&ctx).await;

    let row = endpoint_row(&ctx).await;
    assert_eq!(row.cached_http_endpoints, None);
    assert_eq!(row.endpoints_source, None);
    assert_eq!(
        row.endpoints_result_code,
        Some(url_finder::ResultCode::NoCidContactData)
    );
    assert_eq!(provider_failure_count(&ctx).await, 1);
}

#[tokio::test]
async fn test_cid_contact_without_http_address_clears_endpoints_without_fallback() {
    let ctx = TestContext::new().await;
    seed_cached_endpoints(&ctx, 3).await;
    mock_lotus(&ctx, &[CHAIN_WSS_MULTIADDR]).await;
    ctx.mocks
        .setup_cid_contact_mock(
            "12D3KooWTest",
            vec!["/ip4/1.2.3.4/udp/24001/quic-v1".to_string()],
        )
        .await;

    refresh(&ctx).await;

    let row = endpoint_row(&ctx).await;
    assert_eq!(row.cached_http_endpoints, None);
    assert_eq!(
        row.endpoints_result_code,
        Some(url_finder::ResultCode::MissingHttpAddrFromCidContact)
    );
    assert_eq!(provider_failure_count(&ctx).await, 1);
}

#[tokio::test]
async fn test_url_discovery_skips_chain_endpoints() {
    let ctx = TestContext::new().await;
    seed_cached_endpoints(&ctx, 10).await;
    mock_lotus(&ctx, &[CHAIN_WSS_MULTIADDR]).await;

    refresh(&ctx).await;

    let sp_repo = StorageProviderRepository::new(ctx.dbs.app_pool.clone());
    sqlx::query(
        r#"UPDATE
                storage_providers
           SET
                next_url_discovery_at = NOW() - INTERVAL '1 minute'
           WHERE
                provider_id = $1"#,
    )
    .bind(PROVIDER_ID)
    .execute(&ctx.dbs.app_pool)
    .await
    .expect("Failed to make provider due");

    let due = sp_repo
        .get_due_for_url_discovery(10)
        .await
        .expect("query should succeed");
    assert!(due.is_empty());
}
