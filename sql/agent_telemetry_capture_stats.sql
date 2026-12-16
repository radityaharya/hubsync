-- Mean capture function call time in milliseconds per call since PostgreSQL
-- last reset the function statistics, from pg_stat_user_functions when
-- track_functions is pl or all; -1 when the statistics are unavailable.
-- No percentiles exist; this adds no instrumentation to the write path.
SELECT CASE
  WHEN current_setting('track_functions') IN ('pl', 'all') THEN (
    SELECT CASE WHEN sum(calls) > 0 THEN (sum(total_time) / sum(calls))::double precision ELSE -1 END
    FROM pg_stat_user_functions
    WHERE funcname IN ('hs_register', 'hs_capture_row') OR funcname LIKE 'hs_cap_%'
  )
  ELSE -1
END
