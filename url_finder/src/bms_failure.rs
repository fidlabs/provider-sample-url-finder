//! Why a BMS job failed and whose fault it was. BMS reports what happened;
//! url_finder decides the fault, because it picked the URL and its own check of
//! that URL passed just before the job.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::bms_client::{BmsFailureCode, BmsJobResponse, WorkerData};

/// Whose fault a failed BMS job was:
/// - `provider`: the storage provider failed the download. url_finder sends BMS only URLs
///   that passed its own size-matched check just before.
/// - `infrastructure`: BMS or url_finder failed to run the test.
/// - `unknown`: the evidence does not point at either side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum FailureAttribution {
    /// The storage provider failed the test.
    Provider,
    /// BMS or url_finder failed to run the test.
    Infrastructure,
    /// The evidence does not point at either side.
    Unknown,
}

impl FailureAttribution {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::Infrastructure => "infrastructure",
            Self::Unknown => "unknown",
        }
    }

    pub fn from_db(value: &str) -> Self {
        match value {
            "provider" => Self::Provider,
            "infrastructure" => Self::Infrastructure,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureCode {
    /// A failed BMS worker download.
    Worker(BmsFailureCode),
    /// url_finder stopped waiting for the BMS job.
    JobTimeout,
    /// BMS canceled the job.
    JobCanceled,
    /// BMS marked the job failed without a worker error.
    JobFailed,
    /// BMS finished the job without a successful or failed worker download.
    NoResult,
}

impl FailureCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Worker(code) => code.as_str(),
            Self::JobTimeout => "JOB_TIMEOUT",
            Self::JobCanceled => "JOB_CANCELED",
            Self::JobFailed => "JOB_FAILED",
            Self::NoResult => "NO_RESULT",
        }
    }
}

/// Deal SLI sends BMS only URLs that passed url_finder's own size-matched check
/// moments before, so a download that cannot reach or read that URL is on the provider.
pub fn attribute(code: FailureCode) -> FailureAttribution {
    use BmsFailureCode as Bms;
    match code {
        FailureCode::Worker(Bms::WorkerLate | Bms::Expired) | FailureCode::JobTimeout => {
            FailureAttribution::Infrastructure
        }
        FailureCode::Worker(
            Bms::Connect | Bms::Timeout | Bms::HttpStatus | Bms::Body | Bms::EmptyBody,
        ) => FailureAttribution::Provider,
        FailureCode::Worker(Bms::RequestOther | Bms::Unknown)
        | FailureCode::JobCanceled
        | FailureCode::JobFailed
        | FailureCode::NoResult => FailureAttribution::Unknown,
    }
}

/// One attribution for several failures: the shared one, or `Unknown` when they differ.
pub fn merge_attributions(
    attributions: impl IntoIterator<Item = FailureAttribution>,
) -> Option<FailureAttribution> {
    let mut attributions = attributions.into_iter();
    let first = attributions.next()?;
    if attributions.all(|attribution| attribution == first) {
        Some(first)
    } else {
        Some(FailureAttribution::Unknown)
    }
}

/// Code for a BMS that sends only the error text, from the worker's error prefixes.
pub fn code_from_error_text(text: &str) -> BmsFailureCode {
    let text = text.trim_start();
    if text.starts_with("TimeSyncError:") || text.starts_with("Start time is in the past") {
        BmsFailureCode::WorkerLate
    } else if text.starts_with("RequestFailed:") {
        BmsFailureCode::HttpStatus
    } else if text.starts_with("ChunkError:") {
        BmsFailureCode::Body
    } else if text.starts_with("Downloaded 0 bytes") {
        BmsFailureCode::EmptyBody
    } else if text.starts_with("RequestError:") {
        // reqwest's message names only the URL, not the cause, so connect and
        // timeout errors cannot be told apart from the text.
        BmsFailureCode::RequestOther
    } else {
        BmsFailureCode::Unknown
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BmsJobFailure {
    pub code: FailureCode,
    pub attribution: FailureAttribution,
}

impl BmsJobFailure {
    pub fn new(code: FailureCode) -> Self {
        Self {
            code,
            attribution: attribute(code),
        }
    }
}

/// `None` when the job completed and at least one worker download succeeded. The
/// stored metrics come from one worker only, so such a job can still lack them.
pub fn job_failure(job: &BmsJobResponse) -> Option<BmsJobFailure> {
    let workers = job
        .sub_jobs
        .iter()
        .flatten()
        .flat_map(|sub_job| sub_job.worker_data.iter().flatten())
        .collect::<Vec<_>>();
    if job.status == "Completed" && workers.iter().any(|worker| worker_succeeded(worker)) {
        return None;
    }
    if matches!(job.status.as_str(), "Canceled" | "Cancelled") {
        return Some(BmsJobFailure::new(FailureCode::JobCanceled));
    }

    let codes = workers
        .iter()
        .filter_map(|worker| worker_failure_code(worker))
        .collect::<Vec<_>>();
    let Some(&last_code) = codes.last() else {
        let code = if job.status == "Failed" {
            FailureCode::JobFailed
        } else {
            FailureCode::NoResult
        };
        return Some(BmsJobFailure::new(code));
    };
    let attribution = merge_attributions(
        codes
            .iter()
            .map(|code| attribute(FailureCode::Worker(*code))),
    )
    .unwrap_or(FailureAttribution::Unknown);
    Some(BmsJobFailure {
        code: FailureCode::Worker(last_code),
        attribution,
    })
}

fn worker_succeeded(worker: &WorkerData) -> bool {
    worker.is_success.unwrap_or_else(|| {
        worker
            .download
            .as_ref()
            .is_some_and(|download| download.error.is_none() && download.download_speed.is_some())
    })
}

fn worker_failure_code(worker: &WorkerData) -> Option<BmsFailureCode> {
    if worker_succeeded(worker) {
        return None;
    }
    let download = worker.download.as_ref()?;
    download
        .code
        .or_else(|| download.error.as_deref().map(code_from_error_text))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn job(status: &str, workers: serde_json::Value) -> BmsJobResponse {
        serde_json::from_value(json!({
            "id": "00000000-0000-4000-8000-000000000001",
            "status": status,
            "url": "http://sp.example/piece/a",
            "routing_key": "us_east",
            "details": null,
            "sub_jobs": [{
                "id": "00000000-0000-4000-8000-000000000002",
                "status": status,
                "worker_data": workers
            }]
        }))
        .unwrap()
    }

    fn ok_worker() -> serde_json::Value {
        json!({
            "is_success": true,
            "download": {"download_speed": 500.0, "time_to_first_byte_ms": 100.0}
        })
    }

    fn failed_worker(error: &str) -> serde_json::Value {
        json!({"is_success": false, "download": {"error": error}})
    }

    fn coded_worker(error: &str, code: &str) -> serde_json::Value {
        json!({
            "is_success": false,
            "download": {"error": error, "code": code, "http_status": null}
        })
    }

    #[test]
    fn error_text_prefixes_map_to_codes() {
        let cases = [
            (
                "TimeSyncError: Start time is in the past, now: x",
                BmsFailureCode::WorkerLate,
            ),
            ("Start time is in the past", BmsFailureCode::WorkerLate),
            (
                "RequestError: error sending request for url (http://sp.example/)",
                BmsFailureCode::RequestOther,
            ),
            ("RequestFailed: 404 Not Found", BmsFailureCode::HttpStatus),
            (
                "ChunkError: error decoding response body",
                BmsFailureCode::Body,
            ),
            ("Downloaded 0 bytes", BmsFailureCode::EmptyBody),
            ("something new", BmsFailureCode::Unknown),
            ("", BmsFailureCode::Unknown),
        ];
        for (text, code) in cases {
            assert_eq!(code_from_error_text(text), code, "{text}");
        }
    }

    #[test]
    fn codes_deserialize_and_unknown_code_falls_back() {
        let codes = [
            ("WORKER_LATE", BmsFailureCode::WorkerLate),
            ("TIMEOUT", BmsFailureCode::Timeout),
            ("CONNECT", BmsFailureCode::Connect),
            ("HTTP_STATUS", BmsFailureCode::HttpStatus),
            ("BODY", BmsFailureCode::Body),
            ("EMPTY_BODY", BmsFailureCode::EmptyBody),
            ("REQUEST_OTHER", BmsFailureCode::RequestOther),
            ("UNKNOWN", BmsFailureCode::Unknown),
            ("EXPIRED", BmsFailureCode::Expired),
            ("SOMETHING_NEW", BmsFailureCode::Unknown),
        ];
        for (raw, code) in codes {
            let parsed: BmsFailureCode = serde_json::from_value(json!(raw)).unwrap();
            assert_eq!(parsed, code, "{raw}");
            if raw != "SOMETHING_NEW" {
                assert_eq!(parsed.as_str(), raw);
            }
        }
    }

    #[test]
    fn download_without_new_fields_still_deserializes() {
        let job = job(
            "Failed",
            json!([{"download": {"error": "Downloaded 0 bytes"}}]),
        );
        let download = job.sub_jobs.unwrap()[0].worker_data.as_ref().unwrap()[0]
            .download
            .clone()
            .unwrap();
        assert_eq!(download.code, None);
        assert_eq!(download.http_status, None);
        assert_eq!(download.error.as_deref(), Some("Downloaded 0 bytes"));
    }

    #[test]
    fn attribution_rules() {
        use BmsFailureCode as Bms;
        use FailureAttribution::*;
        let cases = [
            (FailureCode::Worker(Bms::WorkerLate), Infrastructure),
            (FailureCode::Worker(Bms::Expired), Infrastructure),
            (FailureCode::JobTimeout, Infrastructure),
            (FailureCode::Worker(Bms::Connect), Provider),
            (FailureCode::Worker(Bms::Timeout), Provider),
            (FailureCode::Worker(Bms::HttpStatus), Provider),
            (FailureCode::Worker(Bms::Body), Provider),
            (FailureCode::Worker(Bms::EmptyBody), Provider),
            (FailureCode::Worker(Bms::RequestOther), Unknown),
            (FailureCode::Worker(Bms::Unknown), Unknown),
            (FailureCode::JobCanceled, Unknown),
            (FailureCode::JobFailed, Unknown),
            (FailureCode::NoResult, Unknown),
        ];
        for (code, attribution) in cases {
            assert_eq!(attribute(code), attribution, "{code:?}");
        }
    }

    #[test]
    fn merge_keeps_shared_attribution_and_mixes_to_unknown() {
        use FailureAttribution::*;
        assert_eq!(merge_attributions([]), None);
        assert_eq!(merge_attributions([Provider, Provider]), Some(Provider));
        assert_eq!(
            merge_attributions([Infrastructure, Provider]),
            Some(Unknown)
        );
    }

    #[test]
    fn completed_job_with_one_successful_worker_has_no_failure() {
        let job = job(
            "Completed",
            json!([
                failed_worker("RequestFailed: 503 Service Unavailable"),
                ok_worker()
            ]),
        );
        assert_eq!(job_failure(&job), None);
    }

    #[test]
    fn legacy_worker_without_is_success_counts_as_success_with_speed() {
        let job = job(
            "Completed",
            json!([{"download": {"download_speed": 500.0, "time_to_first_byte_ms": 100.0}}]),
        );
        assert_eq!(job_failure(&job), None);
    }

    #[test]
    fn provider_failures_from_old_bms_text() {
        let job = job(
            "Completed",
            json!([
                failed_worker("RequestFailed: 404 Not Found"),
                failed_worker("Downloaded 0 bytes")
            ]),
        );
        let failure = job_failure(&job).unwrap();
        assert_eq!(failure.code, FailureCode::Worker(BmsFailureCode::EmptyBody));
        assert_eq!(failure.attribution, FailureAttribution::Provider);
    }

    #[test]
    fn new_bms_code_wins_over_error_text() {
        let job = job(
            "Failed",
            json!([coded_worker(
                "RequestError: error sending request",
                "CONNECT"
            )]),
        );
        let failure = job_failure(&job).unwrap();
        assert_eq!(failure.code, FailureCode::Worker(BmsFailureCode::Connect));
        assert_eq!(failure.attribution, FailureAttribution::Provider);
    }

    #[test]
    fn mixed_provider_and_infrastructure_failures_are_unknown() {
        let job = job(
            "Completed",
            json!([
                coded_worker("late", "WORKER_LATE"),
                coded_worker("refused", "CONNECT")
            ]),
        );
        let failure = job_failure(&job).unwrap();
        assert_eq!(failure.code, FailureCode::Worker(BmsFailureCode::Connect));
        assert_eq!(failure.attribution, FailureAttribution::Unknown);
    }

    #[test]
    fn all_workers_late_is_infrastructure() {
        let job = job(
            "Completed",
            json!([
                failed_worker("TimeSyncError: Start time is in the past"),
                coded_worker("late", "WORKER_LATE")
            ]),
        );
        let failure = job_failure(&job).unwrap();
        assert_eq!(failure.attribution, FailureAttribution::Infrastructure);
    }

    #[test]
    fn canceled_job_is_unknown_even_with_worker_codes() {
        for status in ["Canceled", "Cancelled"] {
            let job = job(
                status,
                json!([coded_worker("refused", "CONNECT"), ok_worker()]),
            );
            let failure = job_failure(&job).unwrap();
            assert_eq!(failure.code, FailureCode::JobCanceled);
            assert_eq!(failure.attribution, FailureAttribution::Unknown);
        }
    }

    #[test]
    fn finished_job_without_worker_errors() {
        let failed = job_failure(&job("Failed", json!([]))).unwrap();
        assert_eq!(failed.code, FailureCode::JobFailed);
        assert_eq!(failed.attribution, FailureAttribution::Unknown);

        let empty = job_failure(&job("Completed", json!([]))).unwrap();
        assert_eq!(empty.code, FailureCode::NoResult);
        assert_eq!(empty.attribution, FailureAttribution::Unknown);
    }
}
