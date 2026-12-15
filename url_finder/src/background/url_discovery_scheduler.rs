use crate::{
    config::Config,
    lotus_rpc,
    repository::{
        EndpointSource, StorageProvider, StorageProviderRepository, UrlResult, UrlResultRepository,
    },
    services::{
        deal_service::{PieceSample, ProviderPieces},
        url_discovery_service,
    },
    types::{ClientAddress, ClientId, ProviderAddress, ProviderId, ResultCode},
};
use chrono::Utc;
use color_eyre::Result;
use futures::future::join_all;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::{sync::Semaphore, time::sleep};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

const SCHEDULER_SLEEP_INTERVAL: Duration = Duration::from_secs(300);
const SCHEDULER_NEXT_INTERVAL: Duration = Duration::from_secs(60);
const BATCH_SIZE: i64 = 100;
const MAX_CONCURRENT_CLIENT_TESTS: usize = 5;

// --- Helper Structs ---

pub struct DiscoveryBatchStats {
    total: usize,
    ok: usize,
    failed: usize,
    skipped: usize,
    total_retrievability: f64,
    measured_count: usize,
    consistent: usize,
    started_at: Instant,
}

impl DiscoveryBatchStats {
    fn new() -> Self {
        Self {
            total: 0,
            ok: 0,
            failed: 0,
            skipped: 0,
            total_retrievability: 0.0,
            measured_count: 0,
            consistent: 0,
            started_at: Instant::now(),
        }
    }

    fn record(&mut self, outcome: &ProviderOutcome) {
        self.total += 1;
        match outcome {
            ProviderOutcome::Processed {
                success,
                retrievability,
                consistent,
            } => {
                if *success {
                    self.ok += 1;
                } else {
                    self.failed += 1;
                }
                if let Some(r) = retrievability {
                    self.total_retrievability += r;
                    self.measured_count += 1;
                }
                if consistent.unwrap_or(false) {
                    self.consistent += 1;
                }
            }
            ProviderOutcome::Skipped => self.skipped += 1,
        }
    }

    fn avg_retrievability(&self) -> f64 {
        if self.measured_count > 0 {
            self.total_retrievability / self.measured_count as f64
        } else {
            0.0
        }
    }

    fn elapsed(&self) -> Duration {
        self.started_at.elapsed()
    }

    fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn success_percent(&self) -> usize {
        (self.ok * 100).checked_div(self.total).unwrap_or(0)
    }
}

enum ProviderOutcome {
    Processed {
        success: bool,
        retrievability: Option<f64>,
        consistent: Option<bool>,
    },
    Skipped,
}

// --- Main Scheduler ---

pub async fn run_url_discovery_scheduler(
    config: Arc<Config>,
    sp_repo: Arc<StorageProviderRepository>,
    url_repo: Arc<UrlResultRepository>,
    shutdown: CancellationToken,
) {
    info!("Starting URL discovery scheduler loop");

    loop {
        let interval = match schedule_url_discoveries(&config, &sp_repo, &url_repo, &shutdown).await
        {
            Ok(stats) if stats.is_empty() => {
                info!("URL discovery: idle, sleeping 5m");
                SCHEDULER_SLEEP_INTERVAL
            }
            Ok(stats) => {
                info!(
                    "URL discovery: done {}/{} ({}%) in {:.0}s | avg_retri: {:.1}% consistent: {}/{} skipped: {}",
                    stats.ok,
                    stats.total,
                    stats.success_percent(),
                    stats.elapsed().as_secs_f64(),
                    stats.avg_retrievability(),
                    stats.consistent,
                    stats.total,
                    stats.skipped
                );
                SCHEDULER_NEXT_INTERVAL
            }
            Err(e) => {
                error!("URL discovery scheduler failed: {:?}", e);
                SCHEDULER_SLEEP_INTERVAL
            }
        };

        tokio::select! {
            _ = sleep(interval) => {}
            _ = shutdown.cancelled() => {
                info!("URL discovery scheduler received shutdown signal");
                break;
            }
        }
    }

    info!("URL discovery scheduler stopped");
}

/// Runs one batch of URL discovery.
pub async fn schedule_url_discoveries(
    config: &Arc<Config>,
    sp_repo: &Arc<StorageProviderRepository>,
    url_repo: &Arc<UrlResultRepository>,
    shutdown: &CancellationToken,
) -> Result<DiscoveryBatchStats> {
    let providers = sp_repo.get_due_for_url_discovery(BATCH_SIZE).await?;

    if !providers.is_empty() {
        let ready = providers
            .iter()
            .filter(|p| p.cached_http_endpoints.is_some())
            .count();
        let need_endpoints = providers.len() - ready;
        if need_endpoints > 0 {
            info!(
                "URL discovery: starting {} providers ({} ready, {} need endpoints)",
                providers.len(),
                ready,
                need_endpoints
            );
        } else {
            info!("URL discovery: starting {} providers", providers.len());
        }
    }

    let stats = Arc::new(tokio::sync::Mutex::new(DiscoveryBatchStats::new()));

    let semaphore = Arc::new(Semaphore::new(config.max_concurrent_providers));
    let mut tasks = vec![];

    for provider in providers {
        if shutdown.is_cancelled() {
            info!("URL discovery batch interrupted by shutdown before spawning");
            break;
        }

        let permit = semaphore.clone().acquire_owned().await?;
        let config = config.clone();
        let sp_repo = sp_repo.clone();
        let url_repo = url_repo.clone();
        let shutdown = shutdown.clone();
        let stats = stats.clone();

        tasks.push(tokio::spawn(async move {
            let outcome =
                process_single_provider(&config, &sp_repo, &url_repo, &provider, &shutdown).await;

            if let Ok(ref o) = outcome {
                let mut s = stats.lock().await;
                s.record(o);
            }

            drop(permit);
            outcome
        }));
    }

    let results = join_all(tasks).await;

    for result in results {
        match result {
            Ok(Err(e)) => error!("Provider processing error: {:?}", e),
            Err(e) => error!("Provider task panicked: {:?}", e),
            _ => {}
        }
    }

    let final_stats = stats.lock().await;
    Ok(DiscoveryBatchStats {
        total: final_stats.total,
        ok: final_stats.ok,
        failed: final_stats.failed,
        skipped: final_stats.skipped,
        total_retrievability: final_stats.total_retrievability,
        measured_count: final_stats.measured_count,
        consistent: final_stats.consistent,
        started_at: final_stats.started_at,
    })
}

async fn process_single_provider(
    config: &Config,
    sp_repo: &StorageProviderRepository,
    url_repo: &UrlResultRepository,
    provider: &StorageProvider,
    shutdown: &CancellationToken,
) -> Result<ProviderOutcome> {
    let provider_id = &provider.provider_id;

    // Endpoints and their source from one read, so an endpoint refresh during
    // the probes cannot pair on-chain results with a cid.contact source.
    let endpoint_state = sp_repo.get_endpoint_state(provider_id).await?;
    let endpoint_source = endpoint_state.as_ref().and_then(|state| state.source);
    let Some(cached_endpoints) = endpoint_state.and_then(|state| state.cached_http_endpoints)
    else {
        warn!(
            "Provider {} has no cached endpoints but was picked up by URL discovery - scheduling mismatch",
            provider_id
        );
        sp_repo
            .reschedule_url_discovery_delayed(provider_id)
            .await?;
        return Ok(ProviderOutcome::Skipped);
    };

    if provider.url_discovery_status.as_deref() == Some("pending") {
        warn!(
            "Recovering stale pending provider: {} (pending since {:?})",
            provider.provider_id, provider.url_discovery_pending_since
        );
    }

    sp_repo.set_url_discovery_pending(provider_id).await?;

    let provider_address: ProviderAddress = provider_id.clone().into();
    let claims = tokio::select! {
        claims = lotus_rpc::get_active_claims(config, &provider_address) => claims,
        _ = shutdown.cancelled() => {
            info!("Shutdown interrupted claims lookup for f0{provider_id}, preserving existing state");
            sp_repo.clear_pending_and_reschedule(provider_id).await?;
            return Ok(ProviderOutcome::Skipped);
        }
    };
    let pieces = match claims {
        Ok(claims) => ProviderPieces::new(claims),
        Err(e) => {
            warn!("Provider {provider_id}: claims lookup failed, retrying tomorrow: {e:?}");
            sp_repo.reset_url_discovery_pending(provider_id).await?;
            sp_repo
                .reschedule_url_discovery_delayed(provider_id)
                .await?;
            return Ok(ProviderOutcome::Skipped);
        }
    };
    let clients = pieces.clients();

    let client_ids_for_log: Vec<String> = clients
        .iter()
        .map(|c| format!("f0{}", c.as_str()))
        .collect();

    debug!("Provider {} has {} clients", provider_id, clients.len());

    // Sample now and free the claims: a large provider has over 100k of them,
    // and the tests below can run for many minutes.
    let provider_pieces = pieces.sample(None);
    let client_pieces: Vec<(ClientId, Vec<PieceSample>)> = clients
        .into_iter()
        .map(|client| {
            let sample = pieces.sample(Some(&client));
            (client, sample)
        })
        .collect();
    drop(pieces);

    let results = test_provider_with_clients(
        config,
        provider_id,
        provider_pieces,
        client_pieces,
        cached_endpoints,
        shutdown,
    )
    .await;

    // Shutdown interrupted mid-batch
    if results.is_empty() && shutdown.is_cancelled() {
        info!(
            "Shutdown interrupted discovery for f0{}, preserving existing state",
            provider_id
        );
        sp_repo.clear_pending_and_reschedule(provider_id).await?;
        return Ok(ProviderOutcome::Skipped);
    }

    // System errors (infrastructure failure, not provider issue) - don't persist
    let is_system_error = results
        .iter()
        .any(|r| r.client_id.is_none() && r.result_code == ResultCode::Error);

    if is_system_error {
        warn!(
            "System error for provider {} - delaying retry by 15m",
            provider_id
        );
        sp_repo
            .reschedule_url_discovery_delayed(provider_id)
            .await?;
        return Ok(ProviderOutcome::Skipped);
    }

    let (measured, unmeasured): (Vec<_>, Vec<_>) = results
        .into_iter()
        .partition(|r| !is_unmeasured_chain_result(endpoint_source, r));
    let provider_unmeasured = unmeasured.iter().any(|r| r.client_id.is_none());
    if !unmeasured.is_empty() {
        debug!(
            "On-chain endpoints of f0{provider_id} did not answer for {} results, keeping their last results",
            unmeasured.len()
        );
    }

    let provider_discovery = measured.iter().find(|r| r.client_id.is_none());
    let (last_working_url, is_consistent, is_reliable, url_metadata, outcome) =
        match provider_discovery {
            Some(r) => (
                r.working_url.clone(),
                r.is_consistent,
                r.is_reliable,
                r.url_metadata.clone(),
                ProviderOutcome::Processed {
                    success: r.working_url.is_some(),
                    retrievability: r.retrievability_percent,
                    consistent: r.is_consistent,
                },
            ),
            None => (
                None,
                None,
                None,
                None,
                ProviderOutcome::Processed {
                    success: false,
                    retrievability: None,
                    consistent: None,
                },
            ),
        };

    let url_results: Vec<UrlResult> = measured.into_iter().map(|r| r.into()).collect();

    match url_repo.insert_batch(&url_results).await {
        Ok(count) => debug!(
            "Inserted {} URL results for provider {}",
            count, provider_id
        ),
        Err(e) => error!("Failed to insert URL results: {:?}", e),
    }

    if provider_unmeasured {
        sp_repo.reset_url_discovery_pending(provider_id).await?;
        sp_repo
            .reschedule_url_discovery_delayed(provider_id)
            .await?;
        return Ok(ProviderOutcome::Skipped);
    }

    sp_repo
        .update_after_url_discovery(
            provider_id,
            last_working_url,
            is_consistent,
            is_reliable,
            url_metadata,
        )
        .await?;

    if let ProviderOutcome::Processed {
        success,
        retrievability,
        consistent,
    } = &outcome
    {
        let clients_count = client_ids_for_log.len();
        if *success {
            info!(
                "f0{} ({} clients): OK retri={:.1}% consistent={:?}",
                provider_id,
                clients_count,
                retrievability.unwrap_or(0.0),
                consistent
            );
        } else {
            debug!(
                "f0{} ({} clients): FAIL retri={:.1}%",
                provider_id,
                clients_count,
                retrievability.unwrap_or(0.0)
            );
        }
    }

    Ok(outcome)
}

/// As in deal SLI runs: failed probes of endpoints guessed from on-chain
/// multiaddrs say nothing about the provider, unless one reached its server.
/// Such a result must not replace the last stored one.
fn is_unmeasured_chain_result(
    endpoint_source: Option<EndpointSource>,
    result: &url_discovery_service::UrlDiscoveryResult,
) -> bool {
    endpoint_source == Some(EndpointSource::Chain)
        && result.result_code == ResultCode::FailedToGetWorkingUrl
        && !result.reached_provider
}

async fn test_provider_with_clients(
    config: &Config,
    provider_id: &ProviderId,
    provider_pieces: Vec<PieceSample>,
    client_pieces: Vec<(ClientId, Vec<PieceSample>)>,
    cached_http_endpoints: Vec<String>,
    shutdown: &CancellationToken,
) -> Vec<url_discovery_service::UrlDiscoveryResult> {
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_CLIENT_TESTS));
    let mut tasks = vec![];
    let provider_address: ProviderAddress = provider_id.clone().into();

    // Provider result always has an earlier tested_at than ProviderClient
    let provider_tested_at = Utc::now();

    let provider_task = {
        let cfg = config.clone();
        let addr = provider_address.clone();
        let endpoints = cached_http_endpoints.clone();
        tokio::spawn(async move {
            url_discovery_service::discover_url(
                &cfg,
                &addr,
                None,
                provider_pieces,
                endpoints,
                Some(provider_tested_at),
            )
            .await
        })
    };
    tasks.push(provider_task);

    for (client_id, client_pieces) in client_pieces {
        let permit = semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("Semaphore should never be closed");
        let cfg = config.clone();
        let provider_addr = provider_address.clone();
        let client_address: ClientAddress = client_id.into();
        let endpoints = cached_http_endpoints.clone();
        tasks.push(tokio::spawn(async move {
            let result = url_discovery_service::discover_url(
                &cfg,
                &provider_addr,
                Some(client_address),
                client_pieces,
                endpoints,
                None,
            )
            .await;
            drop(permit);
            result
        }));
    }

    tokio::select! {
        results = join_all(&mut tasks) => {
            results
                .into_iter()
                .filter_map(|r| {
                    r.map_err(|e| {
                        error!("URL discovery task panicked: {:?}", e);
                        e
                    })
                    .ok()
                })
                .collect()
        }
        _ = shutdown.cancelled() => {
            info!("Aborting {} URL discovery tasks for provider {}", tasks.len(), provider_id);
            for task in tasks {
                task.abort();
            }
            vec![]
        }
    }
}
