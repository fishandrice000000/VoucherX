WITH routes(name) AS (
    VALUES ('POST /api/activities/{activityId}/claims'),
           ('POST /api/merchant/redemptions')
)
SELECT
    r.run_id, r.round, r.sample_rate, r.trace_status,
    'steady' AS analysis_window, r.steady_start_ns, r.steady_end_ns,
    routes.name AS route,
    CASE WHEN r.trace_status IN ('present', 'empty') THEN count(s.span_id) END AS sample_count,
    quantile_cont(s.duration_ms, 0.50) AS p50_ms,
    quantile_cont(s.duration_ms, 0.95) AS p95_ms,
    quantile_cont(s.duration_ms, 0.99) AS p99_ms
FROM rounds r
CROSS JOIN routes
LEFT JOIN voucherx_http s
    ON s.run_id = r.run_id AND s.round = r.round AND s.name = routes.name
    AND r.trace_status = 'present'
GROUP BY r.run_id, r.round, r.sample_rate, r.trace_status,
         r.steady_start_ns, r.steady_end_ns, routes.name
ORDER BY r.run_id, r.round, route
