CREATE TABLE `user` (
    id BIGINT NOT NULL,
    nickname VARCHAR(128) NOT NULL,
    PRIMARY KEY (id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE claim_request (
    request_id BINARY(16) NOT NULL,
    activity_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    reservation_version BIGINT NOT NULL,
    arrived_at DECIMAL(26, 9),
    accepted_at DECIMAL(26, 9),
    status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    next_retry_at DECIMAL(26, 9),
    completed_at DECIMAL(26, 9),
    failure_reason VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    PRIMARY KEY (request_id),
    KEY ix_claim_request_due (status, next_retry_at, request_id),
    CONSTRAINT fk_claim_request_activity FOREIGN KEY (activity_id) REFERENCES coupon_activity (id),
    CONSTRAINT fk_claim_request_user FOREIGN KEY (user_id) REFERENCES `user` (id),
    CONSTRAINT ck_claim_request_version CHECK (reservation_version > 0),
    CONSTRAINT ck_claim_request_status CHECK (
        (status = 'PENDING' AND arrived_at IS NOT NULL AND accepted_at IS NOT NULL
            AND next_retry_at IS NOT NULL AND completed_at IS NULL AND failure_reason IS NULL)
        OR (status = 'SUCCEEDED' AND arrived_at IS NOT NULL AND accepted_at IS NOT NULL
            AND next_retry_at IS NULL AND completed_at IS NOT NULL AND failure_reason IS NULL)
        OR (status = 'FAILED' AND arrived_at IS NOT NULL AND accepted_at IS NOT NULL
            AND next_retry_at IS NULL AND completed_at IS NOT NULL AND failure_reason IS NOT NULL
            AND failure_reason IN ('USE_WINDOW_ENDED', 'ALREADY_CLAIMED', 'SOLD_OUT'))
        OR (status = 'CLOSED' AND arrived_at IS NULL AND accepted_at IS NULL
            AND next_retry_at IS NULL AND completed_at IS NOT NULL AND failure_reason IS NULL)
    )
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE user_coupon (
    id BIGINT NOT NULL,
    claim_request_id BINARY(16) NOT NULL,
    user_id BIGINT NOT NULL,
    activity_id BIGINT NOT NULL,
    granted_at DECIMAL(26, 9) NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT uk_user_coupon_claim_request UNIQUE (claim_request_id),
    CONSTRAINT uk_user_coupon_activity_user UNIQUE (activity_id, user_id),
    CONSTRAINT fk_user_coupon_claim_request FOREIGN KEY (claim_request_id) REFERENCES claim_request (request_id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
