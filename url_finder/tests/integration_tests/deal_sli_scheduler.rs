use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::sync::Arc;
use url_finder::{
    background::{
        DealSliSchedulerStats, create_bms_circuit_breaker, next_deal_sli_window_start,
        run_deal_sli_bms_result_poller_once, run_deal_sli_scheduler_once,
    },
    bms_client::BmsClient,
    config::Config,
    repository::{DealSliRepository, StorageProviderRepository},
    services::deal_sli_service::DealSliService,
};
use uuid::Uuid;
use wiremock::{
    Mock, MockServer, Request, Respond, ResponseTemplate,
    matchers::{body_partial_json, header, method, path},
};

use crate::common::*;

#[derive(sqlx::FromRow)]
struct StoredDealSliBmsJob {
    deal_id: String,
    run_id: Uuid,
    piece_index: i32,
    piece_cid: String,
    bms_job_id: Uuid,
    url_tested: String,
    status: String,
}

#[derive(sqlx::FromRow)]
struct StoredCompletedDealSliBmsJob {
    status: String,
    ping_avg_ms: Option<f64>,
    head_avg_ms: Option<f64>,
    ttfb_ms: Option<f64>,
    download_speed_mbps: Option<f64>,
    error_message: Option<String>,
    failure_code: Option<String>,
    failure_attribution: Option<String>,
    completed_at: Option<DateTime<Utc>>,
}

fn manifest_piece(piece_cid: &str, piece_size: u64, file_size: u64) -> Value {
    json!({
        "pieceType": "dag",
        "pieceCid": piece_cid,
        "pieceSize": piece_size,
        "fileSize": file_size,
        "rootCid": format!("bafy-{piece_cid}"),
        "storagePath": format!("{piece_cid}.car")
    })
}

async fn deal_request_with_manifest(ctx: &TestContext) -> Value {
    let manifest = json!([{
        "pieces": [
            manifest_piece("baga6ea4seaq", 1024, 16_000_000_000),
            manifest_piece("baga6ea4sear", 2048, 2048)
        ]
    }]);
    let manifest_body = manifest.to_string();

    Mock::given(method("GET"))
        .and(path("/scheduler-manifest.json"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/json")
                .set_body_string(manifest_body.clone()),
        )
        .mount(&ctx.mocks.piece_server)
        .await;

    json!({
        "deal_version": "v2",
        "provider_id": "1234",
        "client": "5678",
        "deal_size_bytes": "3072",
        "manifest_hash": url_finder::services::deal_manifest::compute_manifest_hash(manifest_body.as_bytes()),
        "manifest_location": format!("{}/scheduler-manifest.json", ctx.mocks.piece_server_url()),
        "requirements": {
            "retrievability_bps": 9500,
            "bandwidth_mbps": 200,
            "latency_ms": 150
        }
    })
}

#[tokio::test]
async fn test_scheduler_runs_deal_sli_before_bms_and_links_successful_piece_jobs() {
    let ctx = TestContext::new().await;
    let request = deal_request_with_manifest(&ctx).await;

    ctx.app
        .put("/deals/123")
        .authorization_bearer("test-token")
        .json(&request)
        .await
        .assert_status_ok();

    ctx.mocks
        .setup_piece_retrieval_mock("baga6ea4seaq", true)
        .await;
    ctx.mocks
        .setup_piece_retrieval_mock("baga6ea4sear", false)
        .await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;

    let bms_mock = MockServer::start().await;
    let bms_job_id = Uuid::new_v4();
    Mock::given(method("POST"))
        .and(path("/jobs"))
        .and(header("content-type", "application/json"))
        .and(body_partial_json(json!({
            "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
            "worker_count": 10
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": bms_job_id,
            "status": "Pending",
            "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
            "routing_key": "us_east"
        })))
        .expect(1)
        .mount(&bms_mock)
        .await;

    let mut config = Config::new_for_test(
        "http://lotus.invalid".to_string(),
        "http://cid.invalid".to_string(),
    );
    config.bms_url = bms_mock.uri();
    let config = Arc::new(config);
    let deal_sli_repo = Arc::new(DealSliRepository::new(ctx.dbs.app_pool.clone()));
    let storage_provider_repo = Arc::new(StorageProviderRepository::new(ctx.dbs.app_pool.clone()));
    let deal_sli_service = Arc::new(DealSliService::new(
        deal_sli_repo.clone(),
        storage_provider_repo,
        config.clone(),
    ));
    let bms_client = Arc::new(BmsClient::new(config.bms_url.clone()));
    let circuit_breaker = Arc::new(create_bms_circuit_breaker());

    let stats = run_deal_sli_scheduler_once(
        &config,
        &deal_sli_service,
        &deal_sli_repo,
        &bms_client,
        &circuit_breaker,
    )
    .await
    .expect("scheduler tick should succeed");

    assert_eq!(stats.targets_processed, 1);
    assert_eq!(stats.bms_jobs_created, 1);

    let rows = sqlx::query_as::<_, StoredDealSliBmsJob>(
        r#"SELECT
                deal_id,
                run_id,
                piece_index,
                piece_cid,
                bms_job_id,
                url_tested,
                status
           FROM
                deal_sli_bms_jobs
           WHERE
                deal_id = $1
           ORDER BY
                piece_index ASC
        "#,
    )
    .bind("123")
    .fetch_all(&ctx.dbs.app_pool)
    .await
    .expect("linked BMS jobs should load");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].deal_id, "123");
    assert_eq!(rows[0].piece_index, 0);
    assert_eq!(rows[0].piece_cid, "baga6ea4seaq");
    assert_eq!(rows[0].bms_job_id, bms_job_id);
    assert!(rows[0].url_tested.ends_with("/piece/baga6ea4seaq"));
    assert_eq!(rows[0].status, "Pending");

    let linked_run_piece_count: i64 = sqlx::query_scalar(
        r#"SELECT
                COUNT(*)
           FROM
                deal_sli_piece_results
           WHERE
                run_id = $1
                AND piece_cid = $2
                AND success
        "#,
    )
    .bind(rows[0].run_id)
    .bind(&rows[0].piece_cid)
    .fetch_one(&ctx.dbs.app_pool)
    .await
    .expect("linked run piece result should load");
    assert_eq!(linked_run_piece_count, 1);

    let second_stats = run_deal_sli_scheduler_once(
        &config,
        &deal_sli_service,
        &deal_sli_repo,
        &bms_client,
        &circuit_breaker,
    )
    .await
    .expect("second scheduler tick should succeed");

    assert_eq!(second_stats.targets_processed, 0);
    assert_eq!(second_stats.bms_jobs_created, 0);
}

#[tokio::test]
async fn test_deal_sli_bms_result_poller_stores_completed_job_metrics() {
    let ctx = TestContext::new().await;
    let request = deal_request_with_manifest(&ctx).await;

    ctx.app
        .put("/deals/123")
        .authorization_bearer("test-token")
        .json(&request)
        .await
        .assert_status_ok();

    ctx.mocks
        .setup_piece_retrieval_mock("baga6ea4seaq", true)
        .await;
    ctx.mocks
        .setup_piece_retrieval_mock("baga6ea4sear", false)
        .await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;

    let bms_mock = MockServer::start().await;
    let bms_job_id = Uuid::new_v4();
    let subjob_id = Uuid::new_v4();
    Mock::given(method("POST"))
        .and(path("/jobs"))
        .and(header("content-type", "application/json"))
        .and(body_partial_json(json!({
            "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
            "worker_count": 10,
            "log_interval_ms": 100
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": bms_job_id,
            "status": "Pending",
            "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
            "routing_key": "us_east"
        })))
        .expect(1)
        .mount(&bms_mock)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/jobs/{bms_job_id}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": bms_job_id,
            "status": "Completed",
            "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
            "routing_key": "us_east",
            "details": {
                "worker_count": 10,
                "size_mb": 15
            },
            "sub_jobs": [
                {
                    "id": Uuid::new_v4(),
                    "status": "Completed",
                    "type": "Scaling",
                    "worker_data": []
                },
                {
                    "id": subjob_id,
                    "status": "Completed",
                    "type": "CombinedDHP",
                    "worker_data": [
                        {
                            "ping": {"avg": 0.025, "min": 0.020, "max": 0.030},
                            "head": {"avg": 50.0, "min": 45.0, "max": 55.0},
                            "download": {
                                "download_speed": 500.0,
                                "time_to_first_byte_ms": 100.0,
                                "total_bytes": 104857600,
                                "elapsed_secs": 10.0
                            }
                        }
                    ]
                },
                {
                    "id": Uuid::new_v4(),
                    "status": "Completed",
                    "type": "CombinedDHP",
                    "worker_data": [
                        {
                            "ping": {"avg": 0.040, "min": 0.035, "max": 0.045},
                            "head": {"avg": 80.0, "min": 75.0, "max": 85.0},
                            "download": {
                                "download_speed": 120.0,
                                "time_to_first_byte_ms": 400.0,
                                "total_bytes": 104857600,
                                "elapsed_secs": 40.0
                            }
                        },
                        {
                            "ping": {"avg": 0.040, "min": 0.035, "max": 0.045},
                            "head": {"avg": 80.0, "min": 75.0, "max": 85.0},
                            "download": {
                                "download_speed": 130.0,
                                "time_to_first_byte_ms": 380.0,
                                "total_bytes": 104857600,
                                "elapsed_secs": 38.0
                            }
                        }
                    ]
                }
            ]
        })))
        .expect(1)
        .mount(&bms_mock)
        .await;

    let mut config = Config::new_for_test(
        "http://lotus.invalid".to_string(),
        "http://cid.invalid".to_string(),
    );
    config.bms_url = bms_mock.uri();
    let config = Arc::new(config);
    let deal_sli_repo = Arc::new(DealSliRepository::new(ctx.dbs.app_pool.clone()));
    let storage_provider_repo = Arc::new(StorageProviderRepository::new(ctx.dbs.app_pool.clone()));
    let deal_sli_service = Arc::new(DealSliService::new(
        deal_sli_repo.clone(),
        storage_provider_repo,
        config.clone(),
    ));
    let bms_client = Arc::new(BmsClient::new(config.bms_url.clone()));
    let circuit_breaker = Arc::new(create_bms_circuit_breaker());

    run_deal_sli_scheduler_once(
        &config,
        &deal_sli_service,
        &deal_sli_repo,
        &bms_client,
        &circuit_breaker,
    )
    .await
    .expect("scheduler tick should create a pending BMS job");

    run_deal_sli_bms_result_poller_once(&deal_sli_repo, &bms_client, &circuit_breaker)
        .await
        .expect("result poller should store completed metrics");
    run_deal_sli_bms_result_poller_once(&deal_sli_repo, &bms_client, &circuit_breaker)
        .await
        .expect("result poller should be idempotent after completion");

    let row = sqlx::query_as::<_, StoredCompletedDealSliBmsJob>(
        r#"SELECT
                status,
                ping_avg_ms::float8 AS ping_avg_ms,
                head_avg_ms::float8 AS head_avg_ms,
                ttfb_ms::float8 AS ttfb_ms,
                download_speed_mbps::float8 AS download_speed_mbps,
                error_message,
                failure_code,
                failure_attribution,
                completed_at
           FROM
                deal_sli_bms_jobs
           WHERE
                bms_job_id = $1
        "#,
    )
    .bind(bms_job_id)
    .fetch_one(&ctx.dbs.app_pool)
    .await
    .expect("completed BMS job should load");

    assert_eq!(row.status, "Completed");
    assert_eq!(row.ping_avg_ms, Some(25.0));
    assert_eq!(row.head_avg_ms, Some(50.0));
    assert_eq!(row.ttfb_ms, Some(100.0));
    assert_eq!(row.download_speed_mbps, Some(500.0));
    assert!(row.completed_at.is_some());

    let latest_response = ctx.app.get("/deals/123/latest").await;
    latest_response.assert_status_ok();
    let latest_body: Value = latest_response.json();
    assert_json_diff::assert_json_include!(
        actual: latest_body,
        expected: json!({
            "porep_slis": {
                "retrievability_bps": 5000,
                "bandwidth_mbps": 500,
                "latency_ms": 100,
                "indexing_pct": null
            },
            "bms_results": [
                {
                    "piece_index": 0,
                    "piece_cid": "baga6ea4seaq",
                    "bms_job_id": bms_job_id.to_string(),
                    "url_tested": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
                    "routing_key": "us_east",
                    "worker_count": 10,
                    "status": "Completed",
                    "ping_avg_ms": 25.0,
                    "head_avg_ms": 50.0,
                    "ttfb_ms": 100.0,
                    "download_speed_mbps": 500.0,
                    "error_message": null,
                    "failure_code": null,
                    "failure_attribution": null
                }
            ]
        })
    );
    assert!(
        latest_body["bms_results"][0]
            .get("completed_at")
            .and_then(Value::as_str)
            .is_some(),
        "completed BMS result should include completed_at"
    );

    let history_body: Value = ctx.app.get("/deals/123/history/sli").await.json();
    assert_eq!(
        only_history_run(&history_body)["bms_outcome"],
        json!({"completed_jobs": 1, "failed_jobs": 0, "failure_attribution": null})
    );

    // A row stored before attribution existed: Completed, but no worker measured.
    sqlx::query(
        r#"UPDATE
                deal_sli_bms_jobs
           SET
                ttfb_ms = NULL,
                download_speed_mbps = NULL
           WHERE
                bms_job_id = $1
        "#,
    )
    .bind(bms_job_id)
    .execute(&ctx.dbs.app_pool)
    .await
    .expect("BMS job should update");
    let history_body: Value = ctx.app.get("/deals/123/history/sli").await.json();
    assert_eq!(
        only_history_run(&history_body)["bms_outcome"],
        json!({"completed_jobs": 0, "failed_jobs": 1, "failure_attribution": "unknown"})
    );
}

fn only_history_run(history_body: &Value) -> Value {
    let runs = history_body["data"]
        .as_object()
        .expect("history data should be an object")
        .values()
        .flat_map(|runs| runs.as_array().expect("day should hold runs").clone())
        .collect::<Vec<_>>();
    assert_eq!(runs.len(), 1);
    runs[0].clone()
}

#[tokio::test]
async fn test_deal_sli_bms_result_poller_stores_failed_or_cancelled_job_without_fake_metrics() {
    for (terminal_status, failure_code) in [
        ("Failed", "JOB_FAILED"),
        ("Canceled", "JOB_CANCELED"),
        ("Cancelled", "JOB_CANCELED"),
    ] {
        let ctx = TestContext::new().await;
        let request = deal_request_with_manifest(&ctx).await;

        ctx.app
            .put("/deals/123")
            .authorization_bearer("test-token")
            .json(&request)
            .await
            .assert_status_ok();

        ctx.mocks
            .setup_piece_retrieval_mock("baga6ea4seaq", true)
            .await;
        ctx.mocks
            .setup_piece_retrieval_mock("baga6ea4sear", false)
            .await;
        seed_provider_with_cached_endpoints(
            &ctx.dbs.app_pool,
            "1234",
            &[ctx.mocks.piece_server_url()],
        )
        .await;

        let bms_mock = MockServer::start().await;
        let bms_job_id = Uuid::new_v4();
        Mock::given(method("POST"))
            .and(path("/jobs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": bms_job_id,
                "status": "Pending",
                "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
                "routing_key": "us_east"
            })))
            .expect(1)
            .mount(&bms_mock)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("/jobs/{bms_job_id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "id": bms_job_id,
                "status": terminal_status,
                "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
                "routing_key": "us_east",
                "details": null,
                "sub_jobs": []
            })))
            .expect(1)
            .mount(&bms_mock)
            .await;

        let mut config = Config::new_for_test(
            "http://lotus.invalid".to_string(),
            "http://cid.invalid".to_string(),
        );
        config.bms_url = bms_mock.uri();
        let config = Arc::new(config);
        let deal_sli_repo = Arc::new(DealSliRepository::new(ctx.dbs.app_pool.clone()));
        let storage_provider_repo =
            Arc::new(StorageProviderRepository::new(ctx.dbs.app_pool.clone()));
        let deal_sli_service = Arc::new(DealSliService::new(
            deal_sli_repo.clone(),
            storage_provider_repo,
            config.clone(),
        ));
        let bms_client = Arc::new(BmsClient::new(config.bms_url.clone()));
        let circuit_breaker = Arc::new(create_bms_circuit_breaker());

        run_deal_sli_scheduler_once(
            &config,
            &deal_sli_service,
            &deal_sli_repo,
            &bms_client,
            &circuit_breaker,
        )
        .await
        .expect("scheduler tick should create a pending BMS job");
        run_deal_sli_bms_result_poller_once(&deal_sli_repo, &bms_client, &circuit_breaker)
            .await
            .expect("result poller should store terminal status");

        let latest_response = ctx.app.get("/deals/123/latest").await;
        latest_response.assert_status_ok();
        let latest_body: Value = latest_response.json();
        assert_json_diff::assert_json_include!(
            actual: latest_body,
            expected: json!({
                "porep_slis": {
                    "retrievability_bps": 5000,
                    "bandwidth_mbps": null,
                    "latency_ms": null,
                    "indexing_pct": null
                },
                "bms_results": [
                    {
                        "bms_job_id": bms_job_id.to_string(),
                        "status": terminal_status,
                        "ping_avg_ms": null,
                        "head_avg_ms": null,
                        "ttfb_ms": null,
                        "download_speed_mbps": null,
                        "failure_code": failure_code,
                        "failure_attribution": "unknown"
                    }
                ]
            })
        );
        // The next iteration reuses this test's database name; free it first.
        ctx.dbs.app_pool.close().await;
    }
}

#[tokio::test]
async fn test_deal_sli_bms_result_poller_marks_stale_pending_job_timeout() {
    let ctx = TestContext::new().await;
    let request = deal_request_with_manifest(&ctx).await;

    ctx.app
        .put("/deals/123")
        .authorization_bearer("test-token")
        .json(&request)
        .await
        .assert_status_ok();

    ctx.mocks
        .setup_piece_retrieval_mock("baga6ea4seaq", true)
        .await;
    ctx.mocks
        .setup_piece_retrieval_mock("baga6ea4sear", false)
        .await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;

    let bms_mock = MockServer::start().await;
    let bms_job_id = Uuid::new_v4();
    Mock::given(method("POST"))
        .and(path("/jobs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": bms_job_id,
            "status": "Pending",
            "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
            "routing_key": "us_east"
        })))
        .expect(1)
        .mount(&bms_mock)
        .await;

    let mut config = Config::new_for_test(
        "http://lotus.invalid".to_string(),
        "http://cid.invalid".to_string(),
    );
    config.bms_url = bms_mock.uri();
    let config = Arc::new(config);
    let deal_sli_repo = Arc::new(DealSliRepository::new(ctx.dbs.app_pool.clone()));
    let storage_provider_repo = Arc::new(StorageProviderRepository::new(ctx.dbs.app_pool.clone()));
    let deal_sli_service = Arc::new(DealSliService::new(
        deal_sli_repo.clone(),
        storage_provider_repo,
        config.clone(),
    ));
    let bms_client = Arc::new(BmsClient::new(config.bms_url.clone()));
    let circuit_breaker = Arc::new(create_bms_circuit_breaker());

    run_deal_sli_scheduler_once(
        &config,
        &deal_sli_service,
        &deal_sli_repo,
        &bms_client,
        &circuit_breaker,
    )
    .await
    .expect("scheduler tick should create a pending BMS job");

    sqlx::query(
        r#"UPDATE
                deal_sli_bms_jobs
           SET
                created_at = NOW() - INTERVAL '49 hours'
           WHERE
                bms_job_id = $1
        "#,
    )
    .bind(bms_job_id)
    .execute(&ctx.dbs.app_pool)
    .await
    .expect("pending job should be made stale");

    run_deal_sli_bms_result_poller_once(&deal_sli_repo, &bms_client, &circuit_breaker)
        .await
        .expect("result poller should mark stale jobs timed out");

    let row = sqlx::query_as::<_, StoredCompletedDealSliBmsJob>(
        r#"SELECT
                status,
                ping_avg_ms::float8 AS ping_avg_ms,
                head_avg_ms::float8 AS head_avg_ms,
                ttfb_ms::float8 AS ttfb_ms,
                download_speed_mbps::float8 AS download_speed_mbps,
                error_message,
                failure_code,
                failure_attribution,
                completed_at
           FROM
                deal_sli_bms_jobs
           WHERE
                bms_job_id = $1
        "#,
    )
    .bind(bms_job_id)
    .fetch_one(&ctx.dbs.app_pool)
    .await
    .expect("timed out BMS job should load");

    assert_eq!(row.status, "Timeout");
    assert_eq!(row.failure_code.as_deref(), Some("JOB_TIMEOUT"));
    assert_eq!(row.failure_attribution.as_deref(), Some("infrastructure"));
    assert!(row.ping_avg_ms.is_none());
    assert!(row.head_avg_ms.is_none());
    assert!(row.ttfb_ms.is_none());
    assert!(row.download_speed_mbps.is_none());
    assert!(row.completed_at.is_some());
}

#[tokio::test]
async fn test_deal_sli_bms_result_poller_stores_provider_failure_and_history_outcome() {
    let ctx = TestContext::new().await;
    let request = deal_request_with_manifest(&ctx).await;

    ctx.app
        .put("/deals/123")
        .authorization_bearer("test-token")
        .json(&request)
        .await
        .assert_status_ok();

    ctx.mocks
        .setup_piece_retrieval_mock("baga6ea4seaq", true)
        .await;
    ctx.mocks
        .setup_piece_retrieval_mock("baga6ea4sear", false)
        .await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;

    let bms_mock = MockServer::start().await;
    let bms_job_id = Uuid::new_v4();
    Mock::given(method("POST"))
        .and(path("/jobs"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": bms_job_id,
            "status": "Pending",
            "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
            "routing_key": "us_east"
        })))
        .expect(1)
        .mount(&bms_mock)
        .await;
    // One worker from a BMS that sends only the error text, one from a BMS that sends codes.
    Mock::given(method("GET"))
        .and(path(format!("/jobs/{bms_job_id}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": bms_job_id,
            "status": "Completed",
            "url": format!("{}/piece/baga6ea4seaq", ctx.mocks.piece_server_url()),
            "routing_key": "us_east",
            "details": {"worker_count": 10, "size_mb": 100},
            "sub_jobs": [
                {
                    "id": Uuid::new_v4(),
                    "status": "Completed",
                    "worker_data": [
                        {
                            "is_success": false,
                            "download": {"error": "RequestFailed: 404 Not Found"}
                        },
                        {
                            "is_success": false,
                            "download": {
                                "error": "RequestError: error sending request",
                                "code": "CONNECT",
                                "http_status": null
                            }
                        }
                    ]
                }
            ]
        })))
        .expect(1)
        .mount(&bms_mock)
        .await;

    let mut config = Config::new_for_test(
        "http://lotus.invalid".to_string(),
        "http://cid.invalid".to_string(),
    );
    config.bms_url = bms_mock.uri();
    let config = Arc::new(config);
    let deal_sli_repo = Arc::new(DealSliRepository::new(ctx.dbs.app_pool.clone()));
    let storage_provider_repo = Arc::new(StorageProviderRepository::new(ctx.dbs.app_pool.clone()));
    let deal_sli_service = Arc::new(DealSliService::new(
        deal_sli_repo.clone(),
        storage_provider_repo,
        config.clone(),
    ));
    let bms_client = Arc::new(BmsClient::new(config.bms_url.clone()));
    let circuit_breaker = Arc::new(create_bms_circuit_breaker());

    run_deal_sli_scheduler_once(
        &config,
        &deal_sli_service,
        &deal_sli_repo,
        &bms_client,
        &circuit_breaker,
    )
    .await
    .expect("scheduler tick should create a pending BMS job");
    run_deal_sli_bms_result_poller_once(&deal_sli_repo, &bms_client, &circuit_breaker)
        .await
        .expect("result poller should store the failure");

    let row = sqlx::query_as::<_, StoredCompletedDealSliBmsJob>(
        r#"SELECT
                status,
                ping_avg_ms::float8 AS ping_avg_ms,
                head_avg_ms::float8 AS head_avg_ms,
                ttfb_ms::float8 AS ttfb_ms,
                download_speed_mbps::float8 AS download_speed_mbps,
                error_message,
                failure_code,
                failure_attribution,
                completed_at
           FROM
                deal_sli_bms_jobs
           WHERE
                bms_job_id = $1
        "#,
    )
    .bind(bms_job_id)
    .fetch_one(&ctx.dbs.app_pool)
    .await
    .expect("failed BMS job should load");

    assert_eq!(row.status, "Completed");
    assert_eq!(row.failure_code.as_deref(), Some("CONNECT"));
    assert_eq!(row.failure_attribution.as_deref(), Some("provider"));
    assert_eq!(row.error_message, None);
    assert!(row.download_speed_mbps.is_none());

    let history_response = ctx.app.get("/deals/123/history/sli").await;
    history_response.assert_status_ok();
    let history_body: Value = history_response.json();
    assert_json_diff::assert_json_include!(
        actual: only_history_run(&history_body),
        expected: json!({
            "porep_slis": {
                "bandwidth_mbps": null,
                "latency_ms": null
            },
            "bms_outcome": {
                "completed_jobs": 0,
                "failed_jobs": 1,
                "failure_attribution": "provider"
            },
            "bms_results": [
                {
                    "bms_job_id": bms_job_id.to_string(),
                    "status": "Completed",
                    "error_message": null,
                    "failure_code": "CONNECT",
                    "failure_attribution": "provider"
                }
            ]
        })
    );
}

const LARGE_FILE_SIZE: u64 = 16_000_000_000;
const BMS_RANGE_SIZE: u64 = 100 * 1024 * 1024;

/// Returns a new BMS job id per request, echoing the requested URL.
struct UniqueBmsJobResponder;

impl Respond for UniqueBmsJobResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&request.body).expect("BMS request body is JSON");
        ResponseTemplate::new(200).set_body_json(json!({
            "id": Uuid::new_v4(),
            "status": "Pending",
            "url": body["url"],
            "routing_key": "us_east"
        }))
    }
}

struct SchedulerDeps {
    config: Arc<Config>,
    deal_sli_service: Arc<DealSliService>,
    deal_sli_repo: Arc<DealSliRepository>,
    bms_client: Arc<BmsClient>,
    circuit_breaker: Arc<url_finder::circuit_breaker::CircuitBreaker>,
    _bms_mock: MockServer,
}

impl SchedulerDeps {
    async fn new(ctx: &TestContext, jobs_per_run: i64) -> Self {
        let bms_mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/jobs"))
            .respond_with(UniqueBmsJobResponder)
            .mount(&bms_mock)
            .await;

        let mut config = Config::new_for_test(
            "http://lotus.invalid".to_string(),
            "http://cid.invalid".to_string(),
        );
        config.bms_url = bms_mock.uri();
        config.deal_sli_bms_jobs_per_run = jobs_per_run;
        let config = Arc::new(config);
        let deal_sli_repo = Arc::new(DealSliRepository::new(ctx.dbs.app_pool.clone()));
        let storage_provider_repo =
            Arc::new(StorageProviderRepository::new(ctx.dbs.app_pool.clone()));
        let deal_sli_service = Arc::new(DealSliService::new(
            deal_sli_repo.clone(),
            storage_provider_repo,
            config.clone(),
        ));
        let bms_client = Arc::new(BmsClient::new(config.bms_url.clone()));

        Self {
            config,
            deal_sli_service,
            deal_sli_repo,
            bms_client,
            circuit_breaker: Arc::new(create_bms_circuit_breaker()),
            _bms_mock: bms_mock,
        }
    }

    async fn run_once(&self) -> DealSliSchedulerStats {
        run_deal_sli_scheduler_once(
            &self.config,
            &self.deal_sli_service,
            &self.deal_sli_repo,
            &self.bms_client,
            &self.circuit_breaker,
        )
        .await
        .expect("scheduler tick should succeed")
    }
}

async fn mount_piece_with_size(ctx: &TestContext, piece_cid: &str, total_size: u64) {
    Mock::given(method("GET"))
        .and(path(format!("/piece/{piece_cid}")))
        .and(header("Range", "bytes=0-4095"))
        .respond_with(
            ResponseTemplate::new(206)
                .insert_header("etag", "\"mock-etag\"")
                .insert_header("Content-Range", format!("bytes 0-4095/{total_size}"))
                .set_body_raw(vec![0u8; 4096], "application/piece"),
        )
        .mount(&ctx.mocks.piece_server)
        .await;
}

/// PUTs a deal whose manifest lists `pieces` as (piece_cid, file_size) and mounts a
/// piece mock that reports that size, so every piece is size-matched.
async fn put_deal_with_pieces(ctx: &TestContext, deal_id: &str, pieces: &[(&str, u64)]) {
    let manifest = json!([{
        "pieces": pieces
            .iter()
            .map(|(piece_cid, file_size)| manifest_piece(piece_cid, 1024, *file_size))
            .collect::<Vec<_>>()
    }]);
    let manifest_body = manifest.to_string();
    let manifest_path = format!("/manifest-{deal_id}.json");

    Mock::given(method("GET"))
        .and(path(manifest_path.clone()))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/json")
                .set_body_string(manifest_body.clone()),
        )
        .mount(&ctx.mocks.piece_server)
        .await;
    for (piece_cid, file_size) in pieces {
        mount_piece_with_size(ctx, piece_cid, *file_size).await;
    }

    let request = json!({
        "deal_version": "v2",
        "provider_id": "1234",
        "client": "5678",
        "deal_size_bytes": (1024 * pieces.len()).to_string(),
        "manifest_hash": url_finder::services::deal_manifest::compute_manifest_hash(manifest_body.as_bytes()),
        "manifest_location": format!("{}{manifest_path}", ctx.mocks.piece_server_url()),
        "requirements": {
            "retrievability_bps": 9500,
            "bandwidth_mbps": 200,
            "latency_ms": 150
        }
    });

    ctx.app
        .put(&format!("/deals/{deal_id}"))
        .authorization_bearer("test-token")
        .json(&request)
        .await
        .assert_status_ok();
}

async fn load_bms_jobs(ctx: &TestContext, deal_id: &str) -> Vec<StoredDealSliBmsJob> {
    sqlx::query_as::<_, StoredDealSliBmsJob>(
        r#"SELECT
                deal_id,
                run_id,
                piece_index,
                piece_cid,
                bms_job_id,
                url_tested,
                status
           FROM
                deal_sli_bms_jobs
           WHERE
                deal_id = $1
           ORDER BY
                piece_index ASC
        "#,
    )
    .bind(deal_id)
    .fetch_all(&ctx.dbs.app_pool)
    .await
    .expect("BMS jobs should load")
}

async fn load_run_ids(ctx: &TestContext, deal_id: &str) -> Vec<Uuid> {
    sqlx::query_scalar(
        r#"SELECT
                id
           FROM
                deal_sli_runs
           WHERE
                deal_id = $1
        "#,
    )
    .bind(deal_id)
    .fetch_all(&ctx.dbs.app_pool)
    .await
    .expect("runs should load")
}

async fn load_next_run_at(ctx: &TestContext, deal_id: &str) -> DateTime<Utc> {
    sqlx::query_scalar(
        r#"SELECT
                next_run_at
           FROM
                deal_sli_target_schedules
           WHERE
                deal_id = $1
        "#,
    )
    .bind(deal_id)
    .fetch_one(&ctx.dbs.app_pool)
    .await
    .expect("schedule should load")
}

fn large_pieces(count: usize) -> Vec<(String, u64)> {
    (0..count)
        .map(|i| (format!("baga6ea4large{i}"), LARGE_FILE_SIZE))
        .collect()
}

fn as_refs(pieces: &[(String, u64)]) -> Vec<(&str, u64)> {
    pieces
        .iter()
        .map(|(cid, size)| (cid.as_str(), *size))
        .collect()
}

#[tokio::test]
async fn test_scheduler_caps_bms_jobs_per_run() {
    let ctx = TestContext::new().await;
    let pieces = large_pieces(5);
    put_deal_with_pieces(&ctx, "123", &as_refs(&pieces)).await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;
    let deps = SchedulerDeps::new(&ctx, 3).await;

    let stats = deps.run_once().await;

    assert_eq!(stats.targets_processed, 1);
    assert_eq!(stats.targets_failed, 0);
    assert_eq!(stats.bms_jobs_created, 3);
    let jobs = load_bms_jobs(&ctx, "123").await;
    assert_eq!(jobs.len(), 3);
    let piece_indexes = jobs
        .iter()
        .map(|job| job.piece_index)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(piece_indexes.len(), 3);
    assert!(jobs.iter().all(|job| job.run_id == jobs[0].run_id));
}

#[tokio::test]
async fn test_scheduler_creates_one_job_per_eligible_piece_below_cap() {
    for eligible in 0..=2 {
        let ctx = TestContext::new().await;
        let mut pieces = large_pieces(eligible);
        pieces.push(("baga6ea4small".to_string(), 50_000_000));
        put_deal_with_pieces(&ctx, "123", &as_refs(&pieces)).await;
        seed_provider_with_cached_endpoints(
            &ctx.dbs.app_pool,
            "1234",
            &[ctx.mocks.piece_server_url()],
        )
        .await;
        let deps = SchedulerDeps::new(&ctx, 3).await;

        let stats = deps.run_once().await;

        assert_eq!(stats.targets_processed, 1, "eligible {eligible}");
        assert_eq!(stats.bms_jobs_created, eligible, "eligible {eligible}");
        assert_eq!(load_bms_jobs(&ctx, "123").await.len(), eligible);
        // The next iteration reuses this test's database name; free it first.
        ctx.dbs.app_pool.close().await;
    }
}

#[tokio::test]
async fn test_scheduler_skips_files_too_small_for_bms_range() {
    let ctx = TestContext::new().await;
    put_deal_with_pieces(
        &ctx,
        "123",
        &[
            ("baga6ea4small", 50_000_000),
            ("baga6ea4exact", BMS_RANGE_SIZE),
            ("baga6ea4above", BMS_RANGE_SIZE + 1),
            ("baga6ea4large", LARGE_FILE_SIZE),
        ],
    )
    .await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;
    let deps = SchedulerDeps::new(&ctx, 3).await;

    let stats = deps.run_once().await;

    assert_eq!(stats.bms_jobs_created, 2);
    let jobs = load_bms_jobs(&ctx, "123").await;
    let cids = jobs
        .iter()
        .map(|job| job.piece_cid.as_str())
        .collect::<Vec<_>>();
    assert_eq!(cids, vec!["baga6ea4above", "baga6ea4large"]);
}

#[tokio::test]
async fn test_scheduler_spreads_bms_jobs_across_hosts() {
    let ctx = TestContext::new().await;
    let pieces = large_pieces(4);
    put_deal_with_pieces(&ctx, "123", &as_refs(&pieces)).await;
    let ip_endpoint = ctx.mocks.piece_server_url();
    let localhost_endpoint = ip_endpoint.replace("127.0.0.1", "localhost");
    assert_ne!(ip_endpoint, localhost_endpoint);
    seed_provider_with_cached_endpoints(
        &ctx.dbs.app_pool,
        "1234",
        &[ip_endpoint, localhost_endpoint],
    )
    .await;
    let deps = SchedulerDeps::new(&ctx, 2).await;

    let stats = deps.run_once().await;

    assert_eq!(stats.bms_jobs_created, 2);
    let jobs = load_bms_jobs(&ctx, "123").await;
    let hosts = jobs
        .iter()
        .map(|job| {
            reqwest::Url::parse(&job.url_tested)
                .expect("job URL parses")
                .host_str()
                .expect("job URL has host")
                .to_string()
        })
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(hosts.len(), 2, "jobs should cover both hosts: {hosts:?}");
    assert_ne!(jobs[0].piece_index, jobs[1].piece_index);
}

#[tokio::test]
async fn test_scheduler_rejects_invalid_worker_count_before_claiming() {
    let ctx = TestContext::new().await;
    let pieces = large_pieces(1);
    put_deal_with_pieces(&ctx, "123", &as_refs(&pieces)).await;
    let mut deps = SchedulerDeps::new(&ctx, 3).await;
    let mut config = (*deps.config).clone();
    config.bms_default_worker_count = i64::from(i32::MAX) + 1;
    deps.config = Arc::new(config);
    let due_before = load_next_run_at(&ctx, "123").await;

    let result = run_deal_sli_scheduler_once(
        &deps.config,
        &deps.deal_sli_service,
        &deps.deal_sli_repo,
        &deps.bms_client,
        &deps.circuit_breaker,
    )
    .await;

    assert!(result.is_err());
    assert_eq!(load_next_run_at(&ctx, "123").await, due_before);
}

#[tokio::test]
async fn test_scheduler_continues_after_one_deal_fails() {
    let ctx = TestContext::new().await;
    let pieces = large_pieces(1);
    put_deal_with_pieces(&ctx, "123", &as_refs(&pieces)).await;
    put_deal_with_pieces(&ctx, "124", &as_refs(&pieces)).await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;
    // A cached-endpoint run without an active manifest snapshot is rejected.
    sqlx::query(
        r#"UPDATE
                deal_sli_targets
           SET
                active_manifest_snapshot_id = NULL
           WHERE
                deal_id = '123'
        "#,
    )
    .execute(&ctx.dbs.app_pool)
    .await
    .expect("deal 123 should lose its manifest snapshot");
    let deps = SchedulerDeps::new(&ctx, 3).await;

    let window_before = next_deal_sli_window_start(Utc::now(), 1, 20).unwrap();
    let stats = deps.run_once().await;
    let window_after = next_deal_sli_window_start(Utc::now(), 1, 20).unwrap();

    assert_eq!(stats.targets_processed, 2);
    assert_eq!(stats.targets_failed, 1);
    assert_eq!(stats.bms_jobs_created, 1);
    assert!(load_bms_jobs(&ctx, "123").await.is_empty());
    assert_eq!(load_bms_jobs(&ctx, "124").await.len(), 1);
    for deal_id in ["123", "124"] {
        let next_run_at = load_next_run_at(&ctx, deal_id).await;
        assert!(
            next_run_at == window_before || next_run_at == window_after,
            "deal {deal_id} next_run_at {next_run_at} should be the next window"
        );
    }
}

#[tokio::test]
async fn test_scheduler_schedules_next_run_at_window_start() {
    let ctx = TestContext::new().await;
    let pieces = large_pieces(1);
    put_deal_with_pieces(&ctx, "123", &as_refs(&pieces)).await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;
    let mut deps = SchedulerDeps::new(&ctx, 3).await;
    let mut config = (*deps.config).clone();
    config.deal_sli_interval_days = 2;
    config.deal_sli_window_utc_hour = 5;
    deps.config = Arc::new(config);

    let window_before = next_deal_sli_window_start(Utc::now(), 2, 5).unwrap();
    let stats = deps.run_once().await;
    let window_after = next_deal_sli_window_start(Utc::now(), 2, 5).unwrap();

    assert_eq!(stats.targets_processed, 1);
    let next_run_at = load_next_run_at(&ctx, "123").await;
    assert!(next_run_at == window_before || next_run_at == window_after);
    assert_eq!(next_run_at.format("%H:%M:%S").to_string(), "05:00:00");
    assert_eq!(deps.run_once().await.targets_processed, 0);
}

#[tokio::test]
async fn test_scheduler_uses_its_own_run_when_manual_run_is_newer() {
    let ctx = TestContext::new().await;
    let pieces = large_pieces(1);
    put_deal_with_pieces(&ctx, "123", &as_refs(&pieces)).await;
    seed_provider_with_cached_endpoints(&ctx.dbs.app_pool, "1234", &[ctx.mocks.piece_server_url()])
        .await;

    ctx.app
        .post("/deals/123/runs")
        .authorization_bearer("test-token")
        .await
        .assert_status_ok();
    let manual_run_ids = load_run_ids(&ctx, "123").await;
    assert_eq!(manual_run_ids.len(), 1);
    let manual_run_id = manual_run_ids[0];
    // Simulates a manual run that completes after the scheduled run is stored.
    sqlx::query(
        r#"UPDATE
                deal_sli_runs
           SET
                completed_at = NOW() + INTERVAL '1 hour'
           WHERE
                id = $1
        "#,
    )
    .bind(manual_run_id)
    .execute(&ctx.dbs.app_pool)
    .await
    .expect("manual run should move ahead");
    let deps = SchedulerDeps::new(&ctx, 3).await;

    let stats = deps.run_once().await;

    assert_eq!(stats.bms_jobs_created, 1);
    let scheduled_run_id = load_run_ids(&ctx, "123")
        .await
        .into_iter()
        .find(|id| *id != manual_run_id)
        .expect("scheduler should create its own run");
    let jobs = load_bms_jobs(&ctx, "123").await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].run_id, scheduled_run_id);
}
