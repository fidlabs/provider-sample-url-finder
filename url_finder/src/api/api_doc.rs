use crate::api_response::ErrorResponse;
use crate::bms_failure::FailureAttribution;
use utoipa::openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::{Modify, OpenApi};

use crate::api::deals::*;
use crate::api::providers::*;
use crate::api::*;

#[allow(dead_code)]
struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        if let Some(components) = openapi.components.as_mut() {
            let scheme =
                SecurityScheme::Http(HttpBuilder::new().scheme(HttpAuthScheme::Bearer).build());
            components.add_security_scheme("bearer_auth", scheme);
        }
    }
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Url Finder",
        description = r#"
This is the API documentation for the Random Piece Availability service.

RPA discovers HTTP endpoints for Filecoin storage providers, measures piece
retrievability, stores provider and BMS results, and exposes deal-level SLI
state for PoRep Market integrations.

## Deal SLI API

The `/deals/*` endpoints are the PoRep Market contract surface. Register a
deal target with a verified manifest, fetch the stored target and derived
pieces, read the latest measurement state, or trigger a manual run. Deal SLI
write endpoints require `Authorization: Bearer <AUTH_TOKEN>`.

## New Providers API

The `/providers/*` and `/clients/*` endpoints serve pre-computed data from the database with combined URL, retrievability, and performance metrics.

## Legacy URL API

The `/url/*` endpoints remain fully backward compatible.

### Result Codes
 - **NoPeerId** - No peer ID found for this provider
 - **NoCidContactData** - No entry in cid contact
 - **MissingAddrFromCidContact** - No entry point found in cid contact
 - **MissingHttpAddrFromCidContact** - No HTTP entry point in cid contact
 - **FailedToGetWorkingUrl** - None of the tested URLs are working
 - **NoDealsFound** - No deals found for given miner
 - **TimedOut** - Request timed out while discovering URL
 - **Success** - Found working URL
 - **Error** - Provider not indexed yet or error occurred
        "#,
        version = "1.0.0"
    ),
    paths(
        // Legacy API
        handle_find_url_sp,
        handle_find_url_sp_client,
        handle_find_retri_by_client_and_sp,
        handle_find_retri_by_sp,
        handle_find_client,
        handle_healthcheck,
        // New Providers API
        handle_get_provider,
        handle_get_provider_client,
        handle_get_client_providers,
        handle_list_providers,
        handle_bulk_providers,
        handle_reset_provider,
        handle_history_retrievability,
        handle_history_retrievability_client,
        handle_history_sli,
        handle_history_sli_client,
        // Deal SLI API
        handle_upsert_deal,
        handle_get_deal,
        handle_get_latest,
        handle_create_run,
        handle_deal_history_sli,
        handle_get_deal_run,
        handle_get_deal_run_bms,
    ),
    components(
        schemas(
            // Legacy URL
            FindUrlSpPath,
            FindUrlSpResponse,
            FindUrlSpClientPath,
            FindUrlSpClientResponse,

            // Legacy Retri
            FindRetriByClientAndSpPath,
            FindRetriByClientAndSpResponse,

            // Legacy Client
            FindByClientPath,
            FindByClientResponse,

            // New Providers API
            GetProviderPath,
            GetProviderClientPath,
            GetClientProvidersPath,
            ListProvidersQuery,
            BulkProvidersRequest,
            ProviderResponse,
            ProviderClientResponse,
            ClientProvidersResponse,
            ProvidersListResponse,
            BulkProvidersResponse,
            PerformanceResponse,
            BandwidthTestResponse,
            GeolocationTestResponse,
            ResetProviderPath,
            ResetProviderQuery,
            ScheduleType,
            HistoryProviderPath,
            HistoryProviderClientPath,
            HistoryQuery,
            RetrievabilityHistoryResponse,
            RetrievabilityDataPoint,
            SliHistoryQuery,
            SliHistoryResponse,
            SliHistoryEventResponse,
            // Extended response types
            ExtendedQuery,
            AnalysisResponse,
            DiagnosticsResponse,
            ScheduleStateResponse,
            SchedulingResponse,
            // Deal SLI API
            DealPath,
            DealVersion,
            MeasurementState,
            DealSliRequirements,
            DealPieceTarget,
            DealTargetUpsertRequest,
            DealTargetResponse,
            DealPorepSliResponse,
            DealBmsResultResponse,
            DealLatestMeasurementResponse,
            DealRunPath,
            DealSliHistoryQuery,
            DealRunDetailQuery,
            DealBmsHistoryQuery,
            DealSliHistoryResponse,
            DealSliRunDetailResponse,
            DealBmsHistoryResponse,
            DealSliRunResponse,
            DealSliBmsHistoryResponse,
            DealSliBmsOutcomeResponse,
            FailureAttribution,
            DealSliPieceResultResponse,

            // Misc
            HealthcheckResponse,

            // Common
            ErrorCode,
            ErrorResponse,
        ),
    ),
    tags(
        (name = "Providers", description = "New Providers API - pre-computed data with performance metrics"),
        (name = "Clients", description = "Client endpoints - providers for a specific client"),
        (name = "Deals", description = "PoRep V2 deal measurement API contract"),
        (name = "URL", description = "Legacy URL Finder APIs"),
        (name = "Healthcheck", description = "Health check endpoints"),
    ),
    modifiers(&SecurityAddon),
)]
pub struct ApiDoc;
