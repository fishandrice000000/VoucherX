ALTER TABLE coupon_activity
    ADD COLUMN redis_prepare_quota BIGINT NULL;

-- Earlier applications could already have sent prepare for a bound version.
UPDATE coupon_activity activity
SET redis_prepare_quota = (SELECT COALESCE(SUM(bucket.remaining_quantity), 0)
                           FROM stock_bucket bucket WHERE bucket.activity_id = activity.id)
WHERE redis_server_id IS NOT NULL;

CREATE INDEX ix_claim_request_activity_pending_version
    ON claim_request (activity_id, status, reservation_version);
