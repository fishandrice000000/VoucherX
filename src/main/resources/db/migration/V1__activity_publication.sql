CREATE TABLE merchant (
    id BIGINT NOT NULL,
    name VARCHAR(128) NOT NULL,
    PRIMARY KEY (id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE coupon_activity (
    id BIGINT NOT NULL,
    merchant_id BIGINT NOT NULL,
    publish_request_no VARBINARY(128) NOT NULL,
    name VARCHAR(128) NOT NULL,
    face_value_cents BIGINT NOT NULL,
    total_quantity BIGINT NOT NULL,
    bucket_count INT NOT NULL,
    claim_start DECIMAL(26, 9) NOT NULL,
    claim_end DECIMAL(26, 9) NOT NULL,
    use_start DECIMAL(26, 9) NOT NULL,
    use_end DECIMAL(26, 9) NOT NULL,
    reservation_version BIGINT NOT NULL,
    entry_state VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT uk_coupon_activity_merchant_publish UNIQUE (merchant_id, publish_request_no),
    CONSTRAINT fk_coupon_activity_merchant FOREIGN KEY (merchant_id) REFERENCES merchant (id),
    CONSTRAINT ck_coupon_activity_request_no CHECK (OCTET_LENGTH(publish_request_no) > 0),
    CONSTRAINT ck_coupon_activity_face_value CHECK (face_value_cents > 0),
    CONSTRAINT ck_coupon_activity_quantity CHECK (total_quantity > 0),
    CONSTRAINT ck_coupon_activity_bucket_count CHECK (bucket_count BETWEEN 1 AND 256 AND bucket_count <= total_quantity),
    CONSTRAINT ck_coupon_activity_windows CHECK (claim_start < claim_end AND use_start < use_end AND claim_end <= use_end),
    CONSTRAINT ck_coupon_activity_version CHECK (reservation_version > 0),
    CONSTRAINT ck_coupon_activity_entry_state CHECK (entry_state IN ('OPEN', 'PAUSED_FOR_INSPECTION', 'REBUILDING'))
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE stock_bucket (
    activity_id BIGINT NOT NULL,
    bucket_no INT NOT NULL,
    remaining_quantity BIGINT NOT NULL,
    PRIMARY KEY (activity_id, bucket_no),
    CONSTRAINT fk_stock_bucket_activity FOREIGN KEY (activity_id) REFERENCES coupon_activity (id),
    CONSTRAINT ck_stock_bucket_number CHECK (bucket_no BETWEEN 0 AND 255),
    CONSTRAINT ck_stock_bucket_quantity CHECK (remaining_quantity >= 0)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
