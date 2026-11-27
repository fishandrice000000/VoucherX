ALTER TABLE coupon_activity
    ADD COLUMN redis_server_id CHAR(40) CHARACTER SET ascii COLLATE ascii_bin NULL;

CREATE INDEX ix_claim_request_activity_version_terminal
    ON claim_request (activity_id, reservation_version, status, failure_reason);
