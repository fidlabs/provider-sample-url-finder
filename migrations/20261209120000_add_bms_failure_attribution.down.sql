ALTER TABLE bms_bandwidth_results
    DROP COLUMN failure_attribution,
    DROP COLUMN failure_code;

ALTER TABLE deal_sli_bms_jobs
    DROP COLUMN failure_attribution,
    DROP COLUMN failure_code;
