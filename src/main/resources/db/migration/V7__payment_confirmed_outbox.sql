CREATE TABLE ticket_payment_outbox (
    event_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    event_type VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    event_version INT NOT NULL,
    payment_id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    order_id BIGINT NOT NULL,
    attempt_id VARBINARY(128) NOT NULL,
    transaction_id VARCHAR(36) NOT NULL,
    received_cents BIGINT NOT NULL CHECK (received_cents > 0),
    paid_at DECIMAL(26,9) NOT NULL,
    created_at DECIMAL(26,9) NOT NULL,
    next_publish_at DECIMAL(26,9),
    published_at DECIMAL(26,9),
    publish_failures INT NOT NULL DEFAULT 0,
    last_failure VARCHAR(32),
    UNIQUE KEY uk_payment_event(payment_id,event_type),
    INDEX ix_payment_publish(published_at,next_publish_at,event_id),
    FOREIGN KEY(payment_id) REFERENCES ticket_payment(payment_id)
) ENGINE=InnoDB;
