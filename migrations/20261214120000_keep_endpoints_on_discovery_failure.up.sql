ALTER TABLE storage_providers
    ADD COLUMN endpoints_succeeded_at TIMESTAMPTZ,
    ADD COLUMN endpoints_source TEXT,
    ADD COLUMN endpoints_result_code result_code,
    ADD CONSTRAINT storage_providers_endpoints_source_check CHECK (
        endpoints_source IS NULL
        OR endpoints_source IN ('cid_contact', 'chain')
    );

UPDATE storage_providers
SET
    endpoints_succeeded_at = endpoints_fetched_at,
    endpoints_source = 'cid_contact',
    endpoints_result_code = 'Success'
WHERE
    cached_http_endpoints IS NOT NULL;

-- Providers without endpoints are fetched again right after deploy, so the
-- on-chain fallback can fill them before the next deal SLI window.
UPDATE storage_providers
SET
    endpoints_fetched_at = NULL
WHERE
    cached_http_endpoints IS NULL;

-- cid.contact lost its provider index on 2026-12-11 around 13:23 UTC. Runs
-- written since then without a single probed piece did not measure the
-- provider, so they must not count against its SLA.
UPDATE deal_sli_runs
SET
    measurement_state = 'skipped',
    tested_at = NULL
WHERE
    state = 'completed'
    AND measurement_state = 'failed'
    AND result_code = 'MissingHttpAddrFromCidContact'
    AND sampled_piece_count = 0
    AND started_at >= '2026-12-11T13:00:00Z';
