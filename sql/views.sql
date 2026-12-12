CREATE VIEW matched_calls AS
SELECT *
FROM api_call_audit
WHERE correlation_status = 'MATCHED';

CREATE VIEW global_latency AS
SELECT count(*) AS matched_calls,
       count(*) FILTER (WHERE duration_quality = 'VALID') AS valid_durations,
       avg(duration) FILTER (WHERE duration_quality = 'VALID') AS avg_duration,
       quantile_disc(duration, 0.95) FILTER (WHERE duration_quality = 'VALID') AS p95_discrete,
       quantile_cont(duration, 0.95) FILTER (WHERE duration_quality = 'VALID') AS p95_continuous,
       approx_quantile(duration, 0.95) FILTER (WHERE duration_quality = 'VALID') AS p95_duckdb_approx
FROM matched_calls;
