-- 修改这里的批次、轮次和相对稳态秒数；事件窗为 [start_s, end_s)。
-- 示例为 006-1 追加第三轮的短时抬升附近。业务日志保留未采样请求。
WITH parameters AS (
    SELECT 'vx006-confirm175-final' AS run_id, 'confirm' AS round,
           125.0 AS start_s, 140.0 AS end_s
), selected_round AS (
    SELECT r.*, p.start_s, p.end_s
    FROM rounds r JOIN parameters p USING (run_id, round)
), trace_counts AS (
    SELECT s.run_id, s.round, s.trace_id, count(*) AS exported_trace_spans
    FROM spans s JOIN selected_round r USING (run_id, round)
    GROUP BY s.run_id, s.round, s.trace_id
)
SELECT e.run_id, e.round, r.sample_rate, e.request_id, e.event, e.at_ns,
       e.trace_id, e.span_id AS event_span_id, e.app_log_line,
       (e.at_ns - r.steady_start_ns) / 1e9 AS event_steady_offset_s,
       coalesce(c.exported_trace_spans, 0) AS exported_trace_spans,
       h.span_id AS http_span_id, h.name AS route, h.start_ns, h.end_ns,
       (h.start_ns - r.steady_start_ns) / 1e9 AS http_steady_offset_s,
       (h.end_ns - h.start_ns) / 1e6 AS http_duration_ms
FROM business_events e
JOIN selected_round r USING (run_id, round)
LEFT JOIN trace_counts c USING (run_id, round, trace_id)
LEFT JOIN spans h ON h.run_id = e.run_id AND h.round = e.round AND h.trace_id = e.trace_id
    AND h.kind = 2 AND h.name IN (
        'POST /api/activities/{activityId}/claims',
        'POST /api/merchant/redemptions'
    )
WHERE e.at_ns >= r.steady_start_ns + CAST(r.start_s * 1e9 AS BIGINT)
  AND e.at_ns < r.steady_start_ns + CAST(r.end_s * 1e9 AS BIGINT)
ORDER BY e.at_ns, e.request_id, e.event, h.start_ns, h.span_id
