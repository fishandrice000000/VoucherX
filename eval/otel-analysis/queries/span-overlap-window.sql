-- 修改这里的批次、轮次和相对稳态秒数；保留与 [start_s, end_s) 相交的 span。
-- 使用整轮 spans，避免漏掉窗前开始、窗内结束的长 span。
WITH parameters AS (
    SELECT 'vx006-confirm175-final' AS run_id, 'confirm' AS round,
           132.2 AS start_s, 132.8 AS end_s
)
SELECT s.run_id, s.round, r.sample_rate, s.trace_id, s.span_id, s.parent_span_id,
       s.name, s.scope, s.kind,
       (s.start_ns - r.steady_start_ns) / 1e9 AS steady_start_s,
       (s.end_ns - r.steady_start_ns) / 1e9 AS steady_end_s,
       (s.end_ns - s.start_ns) / 1e6 AS duration_ms
FROM spans s JOIN rounds r USING (run_id, round)
JOIN parameters p USING (run_id, round)
WHERE s.start_ns < r.steady_start_ns + CAST(p.end_s * 1e9 AS BIGINT)
  AND s.end_ns > r.steady_start_ns + CAST(p.start_s * 1e9 AS BIGINT)
ORDER BY s.start_ns, s.end_ns, s.trace_id, s.span_id
