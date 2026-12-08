ALTER TABLE ticket_order ADD COLUMN next_retry_at DECIMAL(26,9),
    ADD INDEX ix_ticket_issue_retry(status,next_retry_at);

CREATE TABLE ticket_payment (
    payment_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    order_id BIGINT NOT NULL UNIQUE,
    amount_cents BIGINT NOT NULL CHECK (amount_cents>0),
    deadline DECIMAL(26,9) NOT NULL,
    possibly_sent BOOLEAN NOT NULL DEFAULT FALSE,
    current_attempt VARBINARY(128),
    transaction_id VARCHAR(36) UNIQUE,
    paid_at DECIMAL(26,9),
    received_cents BIGINT,
    confirmed_at DECIMAL(26,9),
    confirmation_source VARCHAR(12),
    confirmation_notice_id VARCHAR(36),
    next_verify_at DECIMAL(26,9),
    verify_lease VARCHAR(36),
    verify_lease_until DECIMAL(26,9),
    INDEX ix_payment_verify(next_verify_at),
    FOREIGN KEY(order_id) REFERENCES ticket_order(id)
) ENGINE=InnoDB;
CREATE TABLE ticket_payment_attempt (
    payment_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    attempt_id VARBINARY(128) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at DECIMAL(26,9) NOT NULL,
    reported_transaction VARCHAR(36),
    reported_paid_at DECIMAL(26,9),
    reported_received_cents BIGINT,
    PRIMARY KEY(payment_id,attempt_id),
    FOREIGN KEY(payment_id) REFERENCES ticket_payment(payment_id)
) ENGINE=InnoDB;
CREATE TABLE ticket_payment_notice (
    notice_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    payment_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin,
    payload LONGTEXT NOT NULL CHECK (JSON_VALID(payload)),
    conflicting_payload LONGTEXT,
    status VARCHAR(16) NOT NULL,
    received_at DECIMAL(26,9) NOT NULL,
    next_retry_at DECIMAL(26,9),
    INDEX ix_notice_retry(status,next_retry_at),
    INDEX ix_notice_owner(payment_id,status)
) ENGINE=InnoDB;
CREATE TABLE ticket_refund (
    order_id BIGINT PRIMARY KEY,
    payment_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    transaction_id VARCHAR(36) NOT NULL UNIQUE,
    amount_cents BIGINT NOT NULL CHECK (amount_cents>0),
    attempts INT NOT NULL DEFAULT 0,
    next_retry_at DECIMAL(26,9),
    refund_id VARCHAR(36) UNIQUE,
    refunded_at DECIMAL(26,9),
    INDEX ix_refund_retry(next_retry_at),
    FOREIGN KEY(payment_id) REFERENCES ticket_payment(payment_id),
    FOREIGN KEY(order_id) REFERENCES ticket_order(id)
) ENGINE=InnoDB;
