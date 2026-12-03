-- 只沿首次受理确认所在的抢券 HTTP span 查后代，保留驱动的整数纳秒边界。
WITH RECURSIVE tree AS (
    SELECT e.run_id, e.round, e.request_id, e.trace_id, e.span_id AS entry_span,
           e.at_ns AS confirmed_ns, s.span_id, s.name, s.scope, s.start_ns, s.end_ns
    FROM business_events e
    JOIN spans s ON (s.run_id, s.round, s.trace_id, s.span_id)
                  = (e.run_id, e.round, e.trace_id, e.span_id)
    WHERE e.event = 'claim_acceptance_confirmed' AND s.kind = 2
      AND s.name = 'POST /api/activities/{activityId}/claims'
    UNION ALL
    SELECT p.run_id, p.round, p.request_id, p.trace_id, p.entry_span,
           p.confirmed_ns, s.span_id, s.name, s.scope, s.start_ns, s.end_ns
    FROM tree p
    JOIN spans s ON (s.run_id, s.round, s.trace_id, s.parent_span_id)
                  = (p.run_id, p.round, p.trace_id, p.span_id)
    WHERE s.start_ns < p.confirmed_ns
)
SELECT run_id, round, request_id, trace_id, entry_span, confirmed_ns, span_id, name, scope, start_ns, end_ns
FROM tree
WHERE span_id = entry_span OR scope IN ('io.opentelemetry.jdbc', 'MySQL Connector/J') OR scope LIKE '%lettuce%'
ORDER BY run_id, round, request_id, start_ns, end_ns DESC;
