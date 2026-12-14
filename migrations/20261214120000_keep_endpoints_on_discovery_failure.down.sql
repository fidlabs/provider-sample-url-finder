ALTER TABLE storage_providers
    DROP CONSTRAINT IF EXISTS storage_providers_endpoints_source_check,
    DROP COLUMN IF EXISTS endpoints_result_code,
    DROP COLUMN IF EXISTS endpoints_source,
    DROP COLUMN IF EXISTS endpoints_succeeded_at;
