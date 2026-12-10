use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Days, Utc};
use color_eyre::{Result, eyre::eyre};
use rand::{Rng, seq::SliceRandom};
use reqwest::Url;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use super::bms_scheduler::extract_single_connection_results;
use crate::{
    bms_client::BmsClient,
    bms_failure::{BmsJobFailure, FailureCode, job_failure},
    circuit_breaker::CircuitBreaker,
    config::Config,
    repository::{
        DealSliBmsJobCompletion, DealSliRepository, DealSliSuccessfulPieceResult, NewDealSliBmsJob,
    },
    services::deal_sli_service::{DealSliService, DealSliServiceError},
};

const DEAL_SLI_SCHEDULER_INTERVAL: Duration = Duration::from_secs(300);
const DEAL_SLI_SCHEDULER_CATCHUP_INTERVAL: Duration = Duration::from_secs(30);
const DEAL_SLI_BMS_RESULT_POLLER_INTERVAL: Duration = Duration::from_secs(30);
const DEAL_SLI_SCHEDULER_BATCH_SIZE: i64 = 25;
const DEAL_SLI_BMS_JOB_TIMEOUT_HOURS: i64 = 48;
// BMS's finest progress log interval; fine logs let a later analysis cut the TCP ramp-up.
const DEAL_SLI_BMS_LOG_INTERVAL_MS: i64 = 100;
// BMS downloads a random 100 MiB range (its default size_mb). It rejects a smaller
// file and cannot pick a range in a file of exactly that size.
const BMS_RANGE_SIZE_BYTES: i64 = 100 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DealSliSchedulerStats {
    pub targets_processed: usize,
    pub targets_failed: usize,
    pub bms_jobs_created: usize,
}

pub async fn run_deal_sli_scheduler(
    config: Arc<Config>,
    deal_sli_service: Arc<DealSliService>,
    deal_sli_repo: Arc<DealSliRepository>,
    bms_client: Arc<BmsClient>,
    circuit_breaker: Arc<CircuitBreaker>,
    shutdown: CancellationToken,
) {
    info!("Starting Deal SLI scheduler");

    loop {
        let interval = match run_deal_sli_scheduler_once(
            &config,
            &deal_sli_service,
            &deal_sli_repo,
            &bms_client,
            &circuit_breaker,
        )
        .await
        {
            Ok(stats) if stats.targets_processed > 0 => {
                info!(
                    "Deal SLI scheduler processed {} targets and created {} BMS jobs",
                    stats.targets_processed, stats.bms_jobs_created
                );
                DEAL_SLI_SCHEDULER_CATCHUP_INTERVAL
            }
            Ok(_) => {
                debug!("No Deal SLI targets due for measurement");
                DEAL_SLI_SCHEDULER_INTERVAL
            }
            Err(error) => {
                error!("Deal SLI scheduler failed: {:?}", error);
                DEAL_SLI_SCHEDULER_INTERVAL
            }
        };

        tokio::select! {
            _ = sleep(interval) => {}
            _ = shutdown.cancelled() => {
                info!("Deal SLI scheduler received shutdown signal");
                break;
            }
        }
    }

    info!("Deal SLI scheduler stopped");
}

pub async fn run_deal_sli_bms_result_poller(
    deal_sli_repo: Arc<DealSliRepository>,
    bms_client: Arc<BmsClient>,
    circuit_breaker: Arc<CircuitBreaker>,
    shutdown: CancellationToken,
) {
    info!("Starting Deal SLI BMS result poller");

    loop {
        if let Err(error) =
            run_deal_sli_bms_result_poller_once(&deal_sli_repo, &bms_client, &circuit_breaker).await
        {
            error!("Deal SLI BMS result poller failed: {:?}", error);
        }

        tokio::select! {
            _ = sleep(DEAL_SLI_BMS_RESULT_POLLER_INTERVAL) => {}
            _ = shutdown.cancelled() => {
                info!("Deal SLI BMS result poller received shutdown signal");
                break;
            }
        }
    }

    info!("Deal SLI BMS result poller stopped");
}

pub async fn run_deal_sli_bms_result_poller_once(
    deal_sli_repo: &DealSliRepository,
    bms_client: &BmsClient,
    circuit_breaker: &CircuitBreaker,
) -> Result<usize> {
    let pending_jobs = deal_sli_repo.get_pending_deal_sli_bms_jobs().await?;
    let mut completed_jobs = 0;

    debug!("Polling {} pending Deal SLI BMS jobs", pending_jobs.len());

    for job in pending_jobs {
        if is_deal_sli_bms_job_timed_out(&job.created_at) {
            let hours = (Utc::now() - job.created_at).num_hours();
            let error_message = format!("BMS job timed out after {hours} hours");
            warn!(
                "Deal SLI BMS job {} for deal {} run {} piece {} timed out after {} hours",
                job.bms_job_id, job.deal_id, job.run_id, job.piece_cid, hours
            );
            deal_sli_repo
                .update_deal_sli_bms_job_completed(&DealSliBmsJobCompletion {
                    job_id: job.bms_job_id,
                    status: "Timeout",
                    ping_avg_ms: None,
                    head_avg_ms: None,
                    ttfb_ms: None,
                    download_speed_mbps: None,
                    error_message: Some(&error_message),
                    failure: Some(BmsJobFailure::new(FailureCode::JobTimeout)),
                })
                .await?;
            completed_jobs += 1;
            continue;
        }

        if let Err(error) = circuit_breaker.check_allowed() {
            debug!(
                "BMS circuit breaker open, skipping Deal SLI BMS job {}: {}",
                job.bms_job_id, error
            );
            continue;
        }

        match bms_client.get_job(job.bms_job_id).await {
            Ok(job_response) => {
                circuit_breaker.record_success();

                if BmsClient::is_job_finished(&job_response.status) {
                    let (ping_avg_ms, head_avg_ms, ttfb_ms, download_speed_mbps) =
                        extract_single_connection_results(&job_response);
                    deal_sli_repo
                        .update_deal_sli_bms_job_completed(&DealSliBmsJobCompletion {
                            job_id: job.bms_job_id,
                            status: &job_response.status,
                            ping_avg_ms,
                            head_avg_ms,
                            ttfb_ms,
                            download_speed_mbps,
                            error_message: None,
                            failure: job_failure(&job_response),
                        })
                        .await?;
                    completed_jobs += 1;
                } else {
                    debug!(
                        "Deal SLI BMS job {} for deal {} run {} piece {} still in progress: {}",
                        job.bms_job_id, job.deal_id, job.run_id, job.piece_cid, job_response.status
                    );
                }
            }
            Err(error) => {
                circuit_breaker.record_failure();
                warn!(
                    "Failed to fetch Deal SLI BMS job {} for deal {} run {} piece {}: {:?}",
                    job.bms_job_id, job.deal_id, job.run_id, job.piece_cid, error
                );
            }
        }
    }

    Ok(completed_jobs)
}

fn is_deal_sli_bms_job_timed_out(created_at: &chrono::DateTime<Utc>) -> bool {
    (Utc::now() - *created_at).num_hours() >= DEAL_SLI_BMS_JOB_TIMEOUT_HOURS
}

pub async fn run_deal_sli_scheduler_once(
    config: &Config,
    deal_sli_service: &DealSliService,
    deal_sli_repo: &DealSliRepository,
    bms_client: &BmsClient,
    circuit_breaker: &CircuitBreaker,
) -> Result<DealSliSchedulerStats> {
    // Validate config before the claim, which advances the schedule.
    let worker_count = i32::try_from(config.bms_default_worker_count)
        .map_err(|_| eyre!("BMS worker count exceeds i32::MAX"))?;
    let next_run_at = next_deal_sli_window_start(
        Utc::now(),
        config.deal_sli_interval_days,
        config.deal_sli_window_utc_hour,
    )?;
    let mut deal_ids = deal_sli_repo
        .claim_due_scheduled_targets(DEAL_SLI_SCHEDULER_BATCH_SIZE, next_run_at)
        .await?;
    deal_ids.shuffle(&mut rand::rng());

    let mut stats = DealSliSchedulerStats {
        targets_processed: deal_ids.len(),
        ..Default::default()
    };

    for deal_id in deal_ids {
        match process_scheduled_deal(
            config,
            deal_sli_service,
            deal_sli_repo,
            bms_client,
            circuit_breaker,
            &deal_id,
            worker_count,
        )
        .await
        {
            Ok(jobs_created) => stats.bms_jobs_created += jobs_created,
            Err(error) => {
                stats.targets_failed += 1;
                error!("Deal SLI scheduler failed for deal {deal_id}: {error:?}");
            }
        }
    }

    Ok(stats)
}

/// Start of the shared measurement window: `window_utc_hour` on the UTC date that is
/// `interval_days` after `now`'s UTC date. A deal claimed late still lines up with the others.
pub fn next_deal_sli_window_start(
    now: DateTime<Utc>,
    interval_days: i64,
    window_utc_hour: u32,
) -> Result<DateTime<Utc>> {
    let days = u64::try_from(interval_days)
        .map_err(|_| eyre!("Deal SLI interval days must not be negative: {interval_days}"))?;
    let date = now
        .date_naive()
        .checked_add_days(Days::new(days))
        .ok_or_else(|| eyre!("Deal SLI next run date overflows"))?;
    let start = date
        .and_hms_opt(window_utc_hour, 0, 0)
        .ok_or_else(|| eyre!("Invalid Deal SLI window hour: {window_utc_hour}"))?;
    Ok(start.and_utc())
}

async fn process_scheduled_deal(
    config: &Config,
    deal_sli_service: &DealSliService,
    deal_sli_repo: &DealSliRepository,
    bms_client: &BmsClient,
    circuit_breaker: &CircuitBreaker,
    deal_id: &str,
    worker_count: i32,
) -> Result<usize> {
    let run = deal_sli_service
        .create_completed_run(deal_id)
        .await
        .map_err(map_deal_sli_error)?;

    let eligible = deal_sli_repo
        .get_bms_eligible_piece_results(run.id, BMS_RANGE_SIZE_BYTES)
        .await?;
    let limit = usize::try_from(config.deal_sli_bms_jobs_per_run).unwrap_or(usize::MAX);
    let selected = select_bms_piece_results(eligible, limit, &mut rand::rng());
    debug!(
        "Deal SLI scheduler selected {} pieces for BMS on deal {deal_id} run {}",
        selected.len(),
        run.id
    );

    let mut jobs_created = 0;
    for piece_result in selected {
        if let Err(error) = circuit_breaker.check_allowed() {
            warn!(
                "BMS circuit breaker open, skipping deal {} run {} piece {}: {}",
                piece_result.deal_id, piece_result.run_id, piece_result.piece_cid, error
            );
            continue;
        }

        let entity = format!(
            "porep-deal:{}:run:{}:piece:{}",
            piece_result.deal_id, piece_result.run_id, piece_result.piece_cid
        );

        match bms_client
            .create_job(
                piece_result.url_tested.clone(),
                config.bms_default_worker_count,
                Some(entity),
                Some(DEAL_SLI_BMS_LOG_INTERVAL_MS),
            )
            .await
        {
            Ok(job) => {
                circuit_breaker.record_success();
                deal_sli_repo
                    .insert_deal_sli_bms_job(&NewDealSliBmsJob {
                        deal_id: piece_result.deal_id,
                        run_id: piece_result.run_id,
                        piece_index: piece_result.piece_index,
                        piece_cid: piece_result.piece_cid,
                        bms_job_id: job.id,
                        url_tested: job.url,
                        routing_key: job.routing_key,
                        worker_count,
                        status: job.status,
                    })
                    .await?;
                jobs_created += 1;
            }
            Err(error) => {
                circuit_breaker.record_failure();
                warn!(
                    "Failed to create BMS job for deal {} run {} piece {} URL {}: {:?}",
                    piece_result.deal_id,
                    piece_result.run_id,
                    piece_result.piece_cid,
                    piece_result.url_tested,
                    error
                );
            }
        }
    }

    Ok(jobs_created)
}

/// Picks up to `limit` results for distinct pieces: one per URL host first (hosts
/// in random order), then random fill.
fn select_bms_piece_results<R: Rng + ?Sized>(
    mut results: Vec<DealSliSuccessfulPieceResult>,
    limit: usize,
    rng: &mut R,
) -> Vec<DealSliSuccessfulPieceResult> {
    results.shuffle(rng);
    let result_hosts = results
        .iter()
        .map(|result| url_host(&result.url_tested))
        .collect::<Vec<_>>();
    // Sort before shuffling so the host order depends only on `rng`.
    let mut hosts = result_hosts
        .iter()
        .cloned()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    hosts.sort();
    hosts.shuffle(rng);

    let mut taken = vec![false; results.len()];
    let mut seen_pieces = HashSet::new();
    let mut picked = Vec::new();
    for host in &hosts {
        let candidate = (0..results.len())
            .find(|&i| result_hosts[i] == *host && !seen_pieces.contains(&results[i].piece_index));
        if let Some(i) = candidate {
            taken[i] = true;
            seen_pieces.insert(results[i].piece_index);
            picked.push(i);
        }
    }
    picked.truncate(limit);
    seen_pieces = picked.iter().map(|&i| results[i].piece_index).collect();

    for i in 0..results.len() {
        if picked.len() >= limit {
            break;
        }
        if !taken[i] && seen_pieces.insert(results[i].piece_index) {
            picked.push(i);
        }
    }

    let mut slots = results.into_iter().map(Some).collect::<Vec<_>>();
    picked.into_iter().filter_map(|i| slots[i].take()).collect()
}

fn url_host(url: &str) -> Option<String> {
    Url::parse(url)
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
}

fn map_deal_sli_error(error: DealSliServiceError) -> color_eyre::Report {
    match error {
        DealSliServiceError::InvalidRequest(message) => {
            eyre!("Deal SLI invalid request: {message}")
        }
        DealSliServiceError::NotFound(message) => eyre!("Deal SLI target not found: {message}"),
        DealSliServiceError::Internal(error) => error,
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use rand::{SeedableRng, rngs::StdRng};
    use uuid::Uuid;

    use super::*;

    fn at(y: i32, m: u32, d: u32, h: u32, min: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, m, d, h, min, 0).unwrap()
    }

    fn piece(index: i32, url: &str) -> DealSliSuccessfulPieceResult {
        DealSliSuccessfulPieceResult {
            run_id: Uuid::nil(),
            deal_id: "1".to_string(),
            piece_index: index,
            piece_cid: format!("cid{index}"),
            url_tested: url.to_string(),
        }
    }

    #[test]
    fn window_start_is_window_hour_interval_days_after_today() {
        assert_eq!(
            next_deal_sli_window_start(at(2026, 12, 8, 20, 0), 1, 20).unwrap(),
            at(2026, 12, 9, 20, 0)
        );
        assert_eq!(
            next_deal_sli_window_start(at(2026, 12, 8, 3, 15), 7, 20).unwrap(),
            at(2026, 12, 15, 20, 0)
        );
    }

    #[test]
    fn window_start_claimed_after_window_hour_stays_on_next_day_window() {
        assert_eq!(
            next_deal_sli_window_start(at(2026, 12, 8, 23, 59), 1, 20).unwrap(),
            at(2026, 12, 9, 20, 0)
        );
    }

    #[test]
    fn window_start_crosses_month_and_year_boundaries() {
        assert_eq!(
            next_deal_sli_window_start(at(2026, 1, 31, 21, 0), 1, 20).unwrap(),
            at(2026, 2, 1, 20, 0)
        );
        assert_eq!(
            next_deal_sli_window_start(at(2028, 2, 28, 22, 0), 1, 0).unwrap(),
            at(2028, 2, 29, 0, 0)
        );
        assert_eq!(
            next_deal_sli_window_start(at(2026, 12, 31, 20, 30), 1, 20).unwrap(),
            at(2027, 1, 1, 20, 0)
        );
    }

    #[test]
    fn window_start_rejects_invalid_hour() {
        assert!(next_deal_sli_window_start(at(2026, 12, 8, 0, 0), 1, 24).is_err());
    }

    #[test]
    fn selection_caps_at_limit() {
        let results = (0..10)
            .map(|i| piece(i, &format!("http://a.example/piece/{i}")))
            .collect::<Vec<_>>();
        for seed in 0..20 {
            let selected =
                select_bms_piece_results(results.clone(), 3, &mut StdRng::seed_from_u64(seed));
            assert_eq!(selected.len(), 3);
            let indexes = selected
                .iter()
                .map(|r| r.piece_index)
                .collect::<HashSet<_>>();
            assert_eq!(indexes.len(), 3);
        }
    }

    #[test]
    fn selection_returns_all_when_fewer_than_limit() {
        for count in 0..=2 {
            let results = (0..count)
                .map(|i| piece(i, &format!("http://a.example/piece/{i}")))
                .collect::<Vec<_>>();
            let selected = select_bms_piece_results(results, 3, &mut StdRng::seed_from_u64(1));
            assert_eq!(selected.len(), count as usize);
        }
    }

    #[test]
    fn selection_covers_each_host_before_filling() {
        let mut results = (0..8)
            .map(|i| piece(i, &format!("http://a.example:8080/piece/{i}")))
            .collect::<Vec<_>>();
        results.push(piece(8, "http://B.example/piece/8"));
        results.push(piece(9, "http://c.example/piece/9"));
        for seed in 0..50 {
            let selected =
                select_bms_piece_results(results.clone(), 3, &mut StdRng::seed_from_u64(seed));
            let hosts = selected
                .iter()
                .map(|r| url_host(&r.url_tested))
                .collect::<HashSet<_>>();
            assert_eq!(hosts.len(), 3, "seed {seed}");
        }
    }

    #[test]
    fn selection_never_spends_two_slots_on_one_piece() {
        let results = vec![
            piece(0, "http://a.example/piece/0"),
            piece(1, "http://a.example/piece/1"),
            piece(0, "http://b.example/piece/0"),
        ];
        for seed in 0..64 {
            let selected =
                select_bms_piece_results(results.clone(), 2, &mut StdRng::seed_from_u64(seed));
            let indexes = selected
                .iter()
                .map(|r| r.piece_index)
                .collect::<HashSet<_>>();
            assert_eq!(indexes, HashSet::from([0, 1]), "seed {seed}");
        }
    }

    #[test]
    fn selection_picks_hosts_uniformly_regardless_of_result_count() {
        let mut results = (0..20)
            .map(|i| piece(i, &format!("http://big.example/piece/{i}")))
            .collect::<Vec<_>>();
        results.push(piece(20, "http://small1.example/piece/20"));
        results.push(piece(21, "http://small2.example/piece/21"));
        let big_host_picks = (0..300)
            .filter(|seed| {
                let selected =
                    select_bms_piece_results(results.clone(), 1, &mut StdRng::seed_from_u64(*seed));
                url_host(&selected[0].url_tested).as_deref() == Some("big.example")
            })
            .count();
        assert!(
            (60..=140).contains(&big_host_picks),
            "big host picked {big_host_picks} of 300 times"
        );
    }

    #[test]
    fn selection_picks_random_hosts_when_more_hosts_than_limit() {
        let results = (0..5)
            .map(|i| piece(i, &format!("http://h{i}.example/piece/{i}")))
            .collect::<Vec<_>>();
        let mut picked = HashSet::new();
        for seed in 0..50 {
            let selected =
                select_bms_piece_results(results.clone(), 2, &mut StdRng::seed_from_u64(seed));
            assert_eq!(selected.len(), 2);
            assert_ne!(selected[0].url_tested, selected[1].url_tested);
            picked.extend(selected.into_iter().map(|r| r.piece_index));
        }
        assert_eq!(picked.len(), 5);
    }
}
