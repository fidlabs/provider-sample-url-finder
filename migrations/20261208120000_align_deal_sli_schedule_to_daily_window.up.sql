-- Move Deal SLI schedules that are not due yet to the next daily window start,
-- 20:00 UTC. Due rows, such as targets that never ran, keep running now; the
-- scheduler aligns them on claim. 20 is the DEAL_SLI_WINDOW_UTC_HOUR default;
-- a deployment with another hour lines up after each deal's next run.
UPDATE
    deal_sli_target_schedules
SET
    next_run_at = CASE
        WHEN NOW() < (date_trunc('day', NOW() AT TIME ZONE 'UTC') + INTERVAL '20 hours') AT TIME ZONE 'UTC'
            THEN (date_trunc('day', NOW() AT TIME ZONE 'UTC') + INTERVAL '20 hours') AT TIME ZONE 'UTC'
        ELSE (date_trunc('day', NOW() AT TIME ZONE 'UTC') + INTERVAL '1 day 20 hours') AT TIME ZONE 'UTC'
    END,
    updated_at = NOW()
WHERE
    next_run_at > NOW();
