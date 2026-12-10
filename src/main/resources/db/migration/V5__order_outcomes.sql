-- 切换前旧服务必须停写且所有原号已完成。先核对，不允许丢弃未决申请或错配的订单。
CREATE TEMPORARY TABLE c2_cutover_guard (
    inconsistent BIGINT NOT NULL,
    CONSTRAINT ck_c2_requires_drained_matching_orders CHECK (inconsistent = 0)
);
INSERT INTO c2_cutover_guard SELECT COUNT(*) FROM purchase_request r
    LEFT JOIN ticket_order o ON o.purchase_request_id=r.request_id
    WHERE r.status='PENDING' OR (r.status='SUCCEEDED') <> (o.id IS NOT NULL)
       OR o.account_id<>r.account_id OR o.session_id<>r.session_id OR o.id<=0;

ALTER TABLE ticket_order DROP FOREIGN KEY fk_ticket_order_purchase_request,
    DROP CHECK ck_order_state, DROP CHECK ck_order_amount,
    DROP FOREIGN KEY fk_order_bucket;
ALTER TABLE ticket_order
    ADD COLUMN reservation_version BIGINT,
    ADD COLUMN arrived_at DECIMAL(26,9),
    ADD COLUMN legacy_accepted_at DECIMAL(26,9),
    ADD COLUMN lock_decided_at DECIMAL(26,9),
    ADD COLUMN failure_reason VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    ADD COLUMN winning_request_id BINARY(16),
    MODIFY COLUMN source_bucket_no INT NULL,
    MODIFY COLUMN price_cents BIGINT NULL,
    MODIFY COLUMN locked_at DECIMAL(26,9) NULL,
    MODIFY COLUMN payment_window_seconds DECIMAL(26,9) NULL,
    MODIFY COLUMN payment_deadline DECIMAL(26,9) NULL,
    MODIFY COLUMN qualification TINYINT GENERATED ALWAYS AS
        (IF(status NOT IN ('LOCK_FAILED','REQUEST_CLOSED') AND returned_at IS NULL,1,NULL)) STORED,
    ADD KEY ix_order_decision(session_id,reservation_version,failure_reason),
    ADD CONSTRAINT fk_order_account FOREIGN KEY(account_id) REFERENCES audience_account(id),
    ADD CONSTRAINT fk_order_session FOREIGN KEY(session_id) REFERENCES ticket_session(id);

UPDATE ticket_order o JOIN purchase_request r ON o.purchase_request_id=r.request_id
    SET o.reservation_version=r.reservation_version,o.arrived_at=r.arrived_at,
        o.legacy_accepted_at=r.accepted_at,o.lock_decided_at=r.completed_at;

-- 历史未建单结果使用负的内部编号，不消耗原订单编号。
INSERT INTO ticket_order(id,purchase_request_id,session_id,account_id,reservation_version,arrived_at,
                         legacy_accepted_at,lock_decided_at,status,failure_reason,winning_request_id)
    SELECT -CAST(ROW_NUMBER() OVER(ORDER BY request_id) AS SIGNED),request_id,session_id,account_id,
           reservation_version,arrived_at,accepted_at,completed_at,
           IF(status='FAILED','LOCK_FAILED','REQUEST_CLOSED'),failure_reason,winning_request_id
    FROM purchase_request WHERE status IN ('FAILED','CLOSED');

ALTER TABLE ticket_order
    ADD CONSTRAINT fk_order_bucket FOREIGN KEY(session_id,source_bucket_no) REFERENCES inventory_bucket(session_id,bucket_no),
    MODIFY COLUMN reservation_version BIGINT NOT NULL,
    MODIFY COLUMN lock_decided_at DECIMAL(26,9) NOT NULL,
    ADD CONSTRAINT ck_order_version CHECK (reservation_version > 0),
    ADD CONSTRAINT ck_order_arrival CHECK ((arrived_at IS NULL) = (status='REQUEST_CLOSED')),
    ADD CONSTRAINT ck_order_winner CHECK ((winning_request_id IS NOT NULL) = (COALESCE(failure_reason,'')='ALREADY_ORDERED')),
    ADD CONSTRAINT ck_order_failure CHECK (
        (status='LOCK_FAILED' AND failure_reason IS NOT NULL AND failure_reason IN
          ('PAYMENT_WINDOW_TOO_SHORT','ALREADY_ORDERED','SOLD_OUT'))
        OR (status<>'LOCK_FAILED' AND failure_reason IS NULL)),
    ADD CONSTRAINT ck_order_outcome CHECK (
        (status IN ('REQUEST_CLOSED','LOCK_FAILED') AND source_bucket_no IS NULL AND price_cents IS NULL
         AND locked_at IS NULL AND payment_window_seconds IS NULL AND payment_deadline IS NULL
         AND return_sync_version IS NULL AND return_sync_server IS NULL AND return_sync_due IS NULL AND next_retry_at IS NULL)
        OR (status IN ('AWAITING_PAYMENT','PAYMENT_VERIFYING','CLOSE_VERIFYING','PAID_PENDING_ISSUE',
                      'ISSUED','CHECKED_IN','CLOSED','REFUND_PENDING','REFUNDED')
            AND source_bucket_no IS NOT NULL AND price_cents IS NOT NULL AND price_cents>0
            AND locked_at IS NOT NULL AND payment_window_seconds IS NOT NULL AND payment_window_seconds>0
            AND payment_deadline IS NOT NULL AND payment_deadline=locked_at+payment_window_seconds));

INSERT INTO c2_cutover_guard SELECT COUNT(*) FROM purchase_request r
    LEFT JOIN ticket_order o ON o.purchase_request_id=r.request_id
    WHERE o.id IS NULL OR NOT(o.lock_decided_at <=> r.completed_at)
        OR NOT(o.failure_reason <=> r.failure_reason) OR NOT(o.winning_request_id <=> r.winning_request_id)
        OR NOT(o.arrived_at <=> r.arrived_at) OR NOT(o.legacy_accepted_at <=> r.accepted_at)
        OR o.reservation_version<>r.reservation_version OR o.account_id<>r.account_id OR o.session_id<>r.session_id;
DROP TEMPORARY TABLE c2_cutover_guard;
DROP TABLE purchase_request;
