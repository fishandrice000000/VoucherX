CREATE TABLE coupon_redemption (
    coupon_id BIGINT NOT NULL,
    merchant_id BIGINT NOT NULL,
    request_no VARBINARY(128) NOT NULL,
    redeemed_at DECIMAL(26, 9) NOT NULL,
    PRIMARY KEY (coupon_id),
    CONSTRAINT uk_coupon_redemption_merchant_request UNIQUE (merchant_id, request_no),
    CONSTRAINT fk_coupon_redemption_coupon FOREIGN KEY (coupon_id) REFERENCES user_coupon (id),
    CONSTRAINT fk_coupon_redemption_merchant FOREIGN KEY (merchant_id) REFERENCES merchant (id),
    CONSTRAINT ck_coupon_redemption_request CHECK (OCTET_LENGTH(request_no) > 0)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
