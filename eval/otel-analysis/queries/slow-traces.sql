SELECT
    r.run_id, r.round, r.sample_rate,
    'steady' AS analysis_window, r.steady_start_ns, r.steady_end_ns,
    s.name AS route, s.trace_id, s.span_id, s.start_ns, s.duration_ms,
    count(*) OVER (PARTITION BY s.run_id, s.round, s.name) AS sample_count,
    row_number() OVER (
        PARTITION BY s.run_id, s.round, s.name ORDER BY s.duration_ms DESC, s.start_ns, s.span_id
    ) AS latency_rank
FROM voucherx_http s
JOIN rounds r USING (run_id, round)
WHERE r.trace_status = 'present'
QUALIFY latency_rank <= 5
ORDER BY r.run_id, r.round, route, latency_rank
