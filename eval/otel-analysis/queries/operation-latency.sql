WITH operation_spans AS (
    SELECT s.*,
        CASE
            WHEN lower(scope) = 'mysql connector/j'
                OR lower(scope) LIKE '%jdbc%'
                OR lower(scope) LIKE '%lettuce%'
                OR lower(scope) LIKE '%jedis%' THEN 'database'
            WHEN kind IN (4, 5) THEN 'messaging'
        END AS operation_type
    FROM steady_spans s
)
SELECT
    r.run_id, r.round, r.sample_rate,
    'steady' AS analysis_window, r.steady_start_ns, r.steady_end_ns,
    s.operation_type, s.scope, s.name, s.kind, count(*) AS sample_count,
    quantile_cont(s.duration_ms, 0.50) AS p50_ms,
    quantile_cont(s.duration_ms, 0.95) AS p95_ms,
    quantile_cont(s.duration_ms, 0.99) AS p99_ms
FROM operation_spans s
JOIN rounds r USING (run_id, round)
WHERE r.trace_status = 'present' AND s.operation_type IS NOT NULL
GROUP BY ALL
ORDER BY r.run_id, r.round, s.operation_type, p99_ms DESC, s.scope, s.name, s.kind
