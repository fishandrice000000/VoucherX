-- 目标调用的 JDBC 子树和独立的采样成功分母，包含预热及排空。
WITH RECURSIVE calls AS (
    SELECT run_id, round, trace_id, span_id AS marker, span_id, parent_span_id,
           scope, name, start_ns, end_ns, attributes, CAST(NULL AS VARCHAR) AS jdbc_span
    FROM spans WHERE scope = 'voucherx.eval.sql'
    UNION ALL
    SELECT s.run_id, s.round, s.trace_id, c.marker, s.span_id, s.parent_span_id,
           s.scope, s.name, s.start_ns, s.end_ns, s.attributes,
           CASE WHEN s.scope = 'io.opentelemetry.jdbc' THEN s.span_id ELSE c.jdbc_span END
    FROM calls c JOIN spans s ON s.run_id = c.run_id AND s.round = c.round
        AND s.trace_id = c.trace_id AND s.parent_span_id = c.span_id
)
SELECT * FROM calls WHERE scope IN ('voucherx.eval.sql','io.opentelemetry.jdbc')
    OR (scope = 'MySQL Connector/J' AND name = 'Get variable ''@@session.transaction_read_only''')
UNION ALL
SELECT e.run_id, e.round, e.trace_id, NULL, s.span_id, s.parent_span_id,
       'terminal', e.request_id, s.start_ns, s.end_ns, NULL, NULL
FROM business_events e JOIN spans s USING (run_id, round, trace_id, span_id)
WHERE e.event = 'claim_terminal_confirmed' AND e.granted AND s.kind = 5
