#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use wiremock::matchers::{body_partial_json, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// Client of claims seeded without one.
pub const DEFAULT_CLAIM_CLIENT: &str = "9000";
// TermStart + TermMax far past the current mainnet epoch, so claims are active.
const ACTIVE_TERM_START: i64 = 10_000_000;
const TERM_MAX: i64 = 5_256_000;
const CLAIM_PIECE_SIZE: i64 = 34_359_738_368;

type ClaimsByProvider = Arc<Mutex<HashMap<String, serde_json::Map<String, Value>>>>;

/// How the mocked `StateGetClaims` answers.
#[derive(Clone, Copy, Default)]
pub enum ClaimsMode {
    #[default]
    Seeded,
    RpcError,
    /// HTTP 200 without `result` or `error`, as a failing gateway may answer.
    NoResult,
    /// Seeded claims after a delay longer than any test waits.
    Slow,
}

/// Answers `Filecoin.StateGetClaims` with the claims seeded for the provider.
struct ClaimsResponder {
    claims: ClaimsByProvider,
    mode: Arc<Mutex<ClaimsMode>>,
    requests: Arc<AtomicUsize>,
}

impl Respond for ClaimsResponder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let mode = *self.mode.lock().unwrap();
        match mode {
            ClaimsMode::RpcError => {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "error": { "code": 1, "message": "lotus unavailable" }
                }));
            }
            ClaimsMode::NoResult => {
                return ResponseTemplate::new(200)
                    .set_body_json(json!({ "message": "upstream unavailable" }));
            }
            ClaimsMode::Seeded | ClaimsMode::Slow => {}
        }
        let body: Value = serde_json::from_slice(&request.body).unwrap_or_default();
        let provider = body["params"][0].as_str().unwrap_or_default();
        let claims = self
            .claims
            .lock()
            .unwrap()
            .get(provider)
            .cloned()
            .unwrap_or_default();

        let response = ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": claims
        }));
        match mode {
            ClaimsMode::Slow => response.set_delay(Duration::from_secs(60)),
            _ => response,
        }
    }
}

pub struct MockExternalServices {
    pub lotus: MockServer,
    pub cid_contact: MockServer,
    pub piece_server: MockServer,
    claims: ClaimsByProvider,
    claims_mode: Arc<Mutex<ClaimsMode>>,
    claims_requests: Arc<AtomicUsize>,
}

impl MockExternalServices {
    pub async fn start() -> Self {
        let services = Self {
            lotus: MockServer::start().await,
            cid_contact: MockServer::start().await,
            piece_server: MockServer::start().await,
            claims: ClaimsByProvider::default(),
            claims_mode: Arc::default(),
            claims_requests: Arc::default(),
        };
        services.mount_claims_responder().await;
        services
    }

    async fn mount_claims_responder(&self) {
        Mock::given(method("POST"))
            .and(path("/rpc/v1"))
            .and(body_partial_json(json!({
                "method": "Filecoin.StateGetClaims"
            })))
            .respond_with(ClaimsResponder {
                claims: self.claims.clone(),
                mode: self.claims_mode.clone(),
                requests: self.claims_requests.clone(),
            })
            .mount(&self.lotus)
            .await;
    }

    /// Seeds active claims of `provider_id` (DB form, no `f0`) for `StateGetClaims`.
    pub fn seed_claims(&self, provider_id: &str, client_id: Option<&str>, piece_cids: Vec<&str>) {
        let client: u64 = client_id
            .unwrap_or(DEFAULT_CLAIM_CLIENT)
            .parse()
            .expect("client id should be numeric");
        let mut all_claims = self.claims.lock().unwrap();
        let provider_claims = all_claims.entry(format!("f0{provider_id}")).or_default();

        for piece_cid in piece_cids {
            let claim_id = (provider_claims.len() + 1).to_string();
            provider_claims.insert(
                claim_id,
                json!({
                    "Provider": provider_id.parse::<u64>().unwrap_or_default(),
                    "Client": client,
                    "Data": { "/": piece_cid },
                    "Size": CLAIM_PIECE_SIZE,
                    "TermMin": 1_497_600,
                    "TermMax": TERM_MAX,
                    "TermStart": ACTIVE_TERM_START,
                    "Sector": 1
                }),
            );
        }
    }

    pub fn claims_requests(&self) -> usize {
        self.claims_requests.load(Ordering::SeqCst)
    }

    pub fn set_claims_mode(&self, mode: ClaimsMode) {
        *self.claims_mode.lock().unwrap() = mode;
    }

    /// Seeds a claim whose term has ended.
    pub fn seed_expired_claim(&self, provider_id: &str, client_id: &str, piece_cid: &str) {
        self.seed_claims(provider_id, Some(client_id), vec![piece_cid]);
        let mut all_claims = self.claims.lock().unwrap();
        let provider_claims = all_claims.get_mut(&format!("f0{provider_id}")).unwrap();
        let claim_id = provider_claims.len().to_string();
        provider_claims[&claim_id]["TermStart"] = json!(1_000);
    }

    pub fn lotus_url(&self) -> String {
        self.lotus.uri()
    }

    pub fn cid_contact_url(&self) -> String {
        self.cid_contact.uri()
    }

    pub fn piece_server_url(&self) -> String {
        self.piece_server.uri()
    }

    pub async fn setup_lotus_peer_id_mock(
        &self,
        provider: &str,
        peer_id: &str,
        multiaddrs: Vec<String>,
    ) {
        // force fallback to lotus
        Mock::given(method("POST"))
            .and(path("/rpc/v1"))
            .and(body_partial_json(json!({
                "method": "eth_call"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000000000008000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000"
            })))
            .mount(&self.lotus)
            .await;

        Mock::given(method("POST"))
            .and(path("/rpc/v1"))
            .and(body_partial_json(json!({
                "method": "Filecoin.StateMinerInfo",
                "params": [provider, null]
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "PeerId": peer_id,
                    "Multiaddrs": multiaddrs
                }
            })))
            .mount(&self.lotus)
            .await;
    }

    pub async fn setup_cid_contact_mock(&self, peer_id: &str, multiaddrs: Vec<String>) {
        let response_body = json!({
            "Publisher": {
                "ID": peer_id,
                "Addrs": multiaddrs
            }
        });

        Mock::given(method("GET"))
            .and(path(format!("/providers/{peer_id}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(response_body))
            .mount(&self.cid_contact)
            .await;
    }

    pub async fn setup_piece_retrieval_mock(&self, piece_cid: &str, should_succeed: bool) {
        if should_succeed {
            // Total file size must be >= 8GB (MIN_VALID_CONTENT_LENGTH) to pass URL validation
            // Using 16GB to be safely above the threshold
            let total_file_size: u64 = 16_000_000_000;

            // For GET requests WITH Range header (double-tap testing)
            // Returns 206 Partial Content with Content-Range header indicating total file size
            let range_body = vec![0u8; 4096]; // Just the requested range bytes
            Mock::given(method("GET"))
                .and(path(format!("/piece/{piece_cid}")))
                .and(wiremock::matchers::header("Range", "bytes=0-4095"))
                .respond_with(
                    ResponseTemplate::new(206) // Partial Content
                        .insert_header("etag", "\"mock-etag-12345\"")
                        .insert_header("Content-Range", format!("bytes 0-4095/{total_file_size}"))
                        .set_body_raw(range_body, "application/piece"),
                )
                .mount(&self.piece_server)
                .await;
        } else {
            Mock::given(method("GET"))
                .and(path(format!("/piece/{piece_cid}")))
                .respond_with(ResponseTemplate::new(404))
                .mount(&self.piece_server)
                .await;
        }
    }
}
