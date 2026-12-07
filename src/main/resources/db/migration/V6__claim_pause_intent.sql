ALTER TABLE coupon_activity
    ADD COLUMN pause_requested BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN pause_target_server CHAR(40) CHARACTER SET ascii COLLATE ascii_bin NULL;
