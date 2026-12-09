-- 正式窗口内开始的一次 MQ 回调，且首桶扣减、插单、写申请和提交的 JDBC 序列齐全。
WITH calls AS (
    SELECT p.run_id, p.round, p.trace_id, p.span_id,
        s.name, s.start_ns, s.end_ns,
        s.name = 'SELECT bethere.purchase_request' AND EXISTS (
            SELECT 1 FROM json_each(s.attributes) a
            WHERE a.value->>'key' = 'db.statement'
              AND upper(a.value->'value'->>'stringValue') LIKE '%FOR UPDATE%'
        ) AS locks_request
    FROM steady_spans p JOIN spans s
      ON s.run_id = p.run_id AND s.round = p.round AND s.trace_id = p.trace_id
      AND s.parent_span_id = p.span_id
    WHERE p.name = 'BeThere_TicketWork process'
), first_bucket AS (
    SELECT run_id, round, trace_id, span_id,
        min(start_ns) FILTER (WHERE locks_request) AS lock_start,
        max(end_ns) FILTER (WHERE locks_request) AS lock_end,
        min(start_ns) FILTER (WHERE name = 'UPDATE bethere.inventory_bucket') AS debit_start,
        min(start_ns) FILTER (WHERE name = 'INSERT bethere.ticket_order') AS insert_start,
        max(end_ns) FILTER (WHERE name = 'UPDATE bethere.purchase_request') AS marked,
        max(start_ns) FILTER (WHERE name = 'Commit') AS commit_start,
        max(end_ns) FILTER (WHERE name = 'Commit') AS committed,
        count(*) FILTER (WHERE name = 'Commit') AS commits
    FROM calls GROUP BY run_id, round, trace_id, span_id
    HAVING count(*) FILTER (WHERE locks_request) = 1
       AND count(*) FILTER (WHERE name = 'UPDATE bethere.inventory_bucket') = 1
       AND count(*) FILTER (WHERE name = 'INSERT bethere.ticket_order') = 1
       AND count(*) FILTER (WHERE name = 'UPDATE bethere.purchase_request') = 1
       AND count(*) FILTER (WHERE name = 'Rollback') = 0
)
SELECT run_id, round, commits, count(*) AS samples,
    quantile_cont((lock_end - lock_start) / 1e6, 0.99) AS locking_select_p99_ms,
    quantile_cont((committed - lock_end) / 1e6, 0.50) AS after_select_to_commit_p50_ms,
    quantile_cont((committed - lock_end) / 1e6, 0.99) AS after_select_to_commit_p99_ms
FROM first_bucket
WHERE lock_end <= debit_start AND debit_start <= insert_start
  AND insert_start <= marked AND marked <= commit_start
GROUP BY run_id, round, commits ORDER BY run_id, round, commits
