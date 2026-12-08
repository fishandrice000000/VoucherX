CREATE TABLE channel_payment (
    payment_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    order_id BIGINT NOT NULL UNIQUE,
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    deadline DECIMAL(26,9) NOT NULL,
    status VARCHAR(12) NOT NULL DEFAULT 'OPEN',
    last_attempt VARBINARY(128),
    transaction_id VARCHAR(36) UNIQUE,
    paid_at DECIMAL(26,9),
    received_cents BIGINT,
    refund_id VARCHAR(36) UNIQUE,
    refunded_at DECIMAL(26,9),
    refunded_cents BIGINT,
    CHECK (received_cents IS NULL OR received_cents=amount_cents),
    CHECK (refunded_cents IS NULL OR refunded_cents=received_cents),
    CHECK ((received_cents IS NOT NULL) = (paid_at IS NOT NULL)),
    CHECK ((refunded_cents IS NOT NULL) = (refunded_at IS NOT NULL)),
    CHECK (status IN ('OPEN','CLOSED','PAID','REFUNDED')),
    CHECK ((status IN ('PAID','REFUNDED')) = (transaction_id IS NOT NULL AND paid_at IS NOT NULL)),
    CHECK ((status = 'REFUNDED') = (refund_id IS NOT NULL AND refunded_at IS NOT NULL))
) ENGINE=InnoDB;

CREATE TABLE channel_attempt (
    payment_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    attempt_id VARBINARY(128) NOT NULL,
    result VARCHAR(12) NOT NULL,
    PRIMARY KEY (payment_id, attempt_id),
    FOREIGN KEY (payment_id) REFERENCES channel_payment(payment_id)
) ENGINE=InnoDB;

CREATE TABLE channel_notification (
    notice_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    payment_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    attempt_id VARBINARY(128) NOT NULL,
    payload LONGTEXT NOT NULL CHECK (JSON_VALID(payload)),
    sent_count INT NOT NULL DEFAULT 0,
    next_send_at DATETIME(6),
    acknowledged BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE KEY uq_notice_attempt (payment_id, attempt_id),
    INDEX ix_callback_due (acknowledged, next_send_at),
    FOREIGN KEY (payment_id,attempt_id) REFERENCES channel_attempt(payment_id,attempt_id)
) ENGINE=InnoDB;
