/// lib exports for integration testing
/// separated to simulate real api call: http request -> api handler -> service -> repo -> db
pub use std::sync::Arc;

pub mod api;
pub mod api_response;
pub mod auth;
pub mod background;
pub mod bms_client;
pub mod bms_failure;
pub mod car_header;
mod cid_contact;
pub mod circuit_breaker;
pub mod config;
mod http_client;
mod lotus_rpc;
mod multiaddr_parser;
mod pix_filspark;
pub mod provider_endpoints;
pub mod repository;
pub mod routes;
pub mod services;
pub mod types;
pub mod url_tester;
pub mod utils;

pub use types::{ErrorCode, ResultCode};

pub struct AppState {
    pub deal_repo: Arc<repository::DealRepository>,
    pub deal_sli_repo: Arc<repository::DealSliRepository>,
    pub storage_provider_repo: Arc<repository::StorageProviderRepository>,
    pub url_repo: Arc<repository::UrlResultRepository>,
    pub bms_repo: Arc<repository::BmsBandwidthResultRepository>,
    pub deal_sli_service: Arc<services::deal_sli_service::DealSliService>,
    pub provider_service: Arc<services::provider_service::ProviderService>,
    pub config: Arc<config::Config>,
    /// When each (provider, schedule) was last reset through the API.
    pub reset_cooldowns: api::providers::ResetCooldowns,
}
