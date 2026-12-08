CREATE TABLE audience_account (
    id BIGINT NOT NULL,
    nickname VARCHAR(128) NOT NULL,
    PRIMARY KEY (id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE purchase_request (
    request_id BINARY(16) NOT NULL,
    session_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    reservation_version BIGINT NOT NULL,
    arrived_at DECIMAL(26, 9),
    accepted_at DECIMAL(26, 9),
    status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    next_retry_at DECIMAL(26, 9),
    completed_at DECIMAL(26, 9),
    failure_reason VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    winning_request_id BINARY(16),
    PRIMARY KEY (request_id),
    KEY ix_purchase_session_pending (session_id, status, reservation_version),
    KEY ix_purchase_session_terminal (session_id, reservation_version, status, failure_reason),
    CONSTRAINT ck_winning_request CHECK ((winning_request_id IS NOT NULL) = (COALESCE(failure_reason, '') = 'ALREADY_ORDERED')),
    KEY ix_purchase_request_due (status, next_retry_at, request_id),
    CONSTRAINT fk_purchase_request_session FOREIGN KEY (session_id) REFERENCES ticket_session (id),
    CONSTRAINT fk_purchase_request_user FOREIGN KEY (account_id) REFERENCES audience_account (id),
    CONSTRAINT ck_purchase_request_version CHECK (reservation_version > 0),
    CONSTRAINT ck_purchase_request_status CHECK (
        (status = 'PENDING' AND arrived_at IS NOT NULL AND accepted_at IS NOT NULL
            AND next_retry_at IS NOT NULL AND completed_at IS NULL AND failure_reason IS NULL)
        OR (status = 'SUCCEEDED' AND arrived_at IS NOT NULL AND accepted_at IS NOT NULL
            AND next_retry_at IS NULL AND completed_at IS NOT NULL AND failure_reason IS NULL)
        OR (status = 'FAILED' AND arrived_at IS NOT NULL AND accepted_at IS NOT NULL
            AND next_retry_at IS NULL AND completed_at IS NOT NULL AND failure_reason IS NOT NULL
            AND failure_reason IN ('PAYMENT_WINDOW_TOO_SHORT', 'ALREADY_ORDERED', 'SOLD_OUT'))
        OR (status = 'CLOSED' AND arrived_at IS NULL AND accepted_at IS NULL
            AND next_retry_at IS NULL AND completed_at IS NOT NULL AND failure_reason IS NULL)
    )
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE ticket_order (
    id BIGINT NOT NULL,
    purchase_request_id BINARY(16) NOT NULL,
    account_id BIGINT NOT NULL,
    session_id BIGINT NOT NULL,
    source_bucket_no INT NOT NULL,
    price_cents BIGINT NOT NULL,
    locked_at DECIMAL(26,9) NOT NULL,
    payment_window_seconds DECIMAL(26,9) NOT NULL,
    payment_deadline DECIMAL(26,9) NOT NULL,
    status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    returned_at DECIMAL(26,9),
    ticket_id BIGINT,
    return_sync_version BIGINT,
    return_sync_server CHAR(40) CHARACTER SET ascii COLLATE ascii_bin,
    return_sync_due DECIMAL(26,9),
    qualification TINYINT GENERATED ALWAYS AS (IF(returned_at IS NULL, 1, NULL)) STORED,
    PRIMARY KEY (id),
    CONSTRAINT uk_ticket_order_purchase_request UNIQUE (purchase_request_id),
    CONSTRAINT uk_ticket_order_session_user UNIQUE (session_id, account_id, qualification),
    CONSTRAINT fk_ticket_order_purchase_request FOREIGN KEY (purchase_request_id) REFERENCES purchase_request (request_id),
    CONSTRAINT fk_order_bucket FOREIGN KEY (session_id, source_bucket_no) REFERENCES inventory_bucket(session_id,bucket_no),
    CONSTRAINT ck_order_amount CHECK (price_cents > 0 AND payment_window_seconds > 0 AND payment_deadline = locked_at + payment_window_seconds),
    CONSTRAINT ck_order_state CHECK (status IN ('AWAITING_PAYMENT','PAYMENT_VERIFYING','CLOSE_VERIFYING','PAID_PENDING_ISSUE',
        'ISSUED','CHECKED_IN','CLOSED','REFUND_PENDING','REFUNDED')),
    CONSTRAINT ck_order_return CHECK ((returned_at IS NOT NULL) = (status IN ('CLOSED','REFUND_PENDING','REFUNDED'))),
    CONSTRAINT ck_order_ticket CHECK ((ticket_id IS NOT NULL) = (status IN ('ISSUED','CHECKED_IN'))),
    KEY ix_order_return_sync (return_sync_due,id),
    KEY ix_order_due (status, payment_deadline, id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
