WITH accepted AS (
    SELECT run_id, round, request_id, at_ns, trace_id, app_log_line
    FROM business_events
    WHERE event = 'claim_acceptance_confirmed'
    QUALIFY count(*) OVER (PARTITION BY run_id, round, request_id) = 1
), completed AS (
    SELECT run_id, round, request_id, at_ns, trace_id, span_id, app_log_line
    FROM business_events
    WHERE event = 'claim_terminal_confirmed' AND granted
    QUALIFY count(*) OVER (PARTITION BY run_id, round, request_id) = 1
), pairs AS (
    SELECT a.run_id, a.round, a.request_id, a.at_ns AS accepted_ns, c.at_ns AS terminal_ns,
           a.app_log_line AS acceptance_line, c.app_log_line AS terminal_line,
           p.name AS publish_name, p.start_ns AS publish_start_ns, p.end_ns AS publish_end_ns,
           s.start_ns AS process_start_ns, s.end_ns AS process_end_ns
    FROM accepted a
    JOIN completed c USING (run_id, round, request_id)
    JOIN spans s ON s.run_id = c.run_id AND s.round = c.round
        AND s.trace_id = c.trace_id AND s.span_id = c.span_id AND s.kind = 5 AND ends_with(s.name, ' process')
    JOIN spans p ON p.run_id = a.run_id AND p.round = a.round AND p.trace_id IN (a.trace_id, c.trace_id)
        AND p.kind = 4 AND p.name = replace(s.name, ' process', ' publish')
        AND p.end_ns BETWEEN a.at_ns AND s.start_ns
    WHERE c.at_ns BETWEEN s.start_ns AND s.end_ns
    QUALIFY count(*) OVER (PARTITION BY a.run_id, a.round, a.request_id) = 1
)
SELECT *,
       (terminal_ns - accepted_ns) / 1000000.0 AS terminal_ms,
       (publish_end_ns - accepted_ns) / 1000000.0 AS to_publish_end_ms,
       (process_start_ns - publish_end_ns) / 1000000.0 AS publish_to_process_ms,
       (terminal_ns - process_start_ns) / 1000000.0 AS process_to_terminal_ms,
       (process_end_ns - terminal_ns) / 1000000.0 AS terminal_to_process_end_ms
FROM pairs
ORDER BY run_id, round, accepted_ns, request_id
