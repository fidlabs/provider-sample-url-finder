-- TEXT, not an enum type: a new BMS failure code must never break decoding.
ALTER TABLE deal_sli_bms_jobs
    ADD COLUMN failure_code TEXT,
    ADD COLUMN failure_attribution TEXT;

ALTER TABLE bms_bandwidth_results
    ADD COLUMN failure_code TEXT,
    ADD COLUMN failure_attribution TEXT;
