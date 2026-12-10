-- 仅实际进入锁票组死信队列的消息留证。每个原号的每轮只能被一个位点领取。
CREATE TABLE lock_dead_letter (
    dlq VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    queue_offset BIGINT NOT NULL,
    message_id VARCHAR(128) CHARACTER SET ascii NOT NULL,
    request_id BINARY(16),
    application VARCHAR(512) CHARACTER SET ascii COLLATE ascii_bin,
    source_round INT NOT NULL,
    claimed_round INT,
    state VARCHAR(16) CHARACTER SET ascii NOT NULL,
    due_at DATETIME(6) NOT NULL,
    PRIMARY KEY(dlq, queue_offset),
    UNIQUE KEY uk_redrive_round(request_id,claimed_round),
    KEY ix_dead_letter_due(state,due_at),
    CHECK (state IN ('WAITING','CLAIMED','SENT','UNKNOWN','MANUAL','DUPLICATE','RESOLVED','OTHER'))
) ENGINE=InnoDB;
