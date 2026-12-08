CREATE TABLE organizer (
    id BIGINT NOT NULL,
    name VARCHAR(128) NOT NULL,
    PRIMARY KEY (id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE ticket_session (
    id BIGINT NOT NULL,
    organizer_id BIGINT NOT NULL,
    publish_request_no VARBINARY(128) NOT NULL,
    name VARCHAR(128) NOT NULL,
    price_cents BIGINT NOT NULL,
    total_quantity BIGINT NOT NULL,
    bucket_count INT NOT NULL,
    defaulted_buckets BOOLEAN NOT NULL DEFAULT FALSE,
    sale_start DECIMAL(26, 9) NOT NULL,
    sale_end DECIMAL(26, 9) NOT NULL,
    admission_start DECIMAL(26, 9) NOT NULL,
    admission_end DECIMAL(26, 9) NOT NULL,
    reservation_version BIGINT NOT NULL,
    redis_server_id CHAR(40) CHARACTER SET ascii COLLATE ascii_bin,
    redis_prepare_quota BIGINT,
    pause_requested BOOLEAN NOT NULL DEFAULT FALSE,
    pause_target_server CHAR(40) CHARACTER SET ascii COLLATE ascii_bin,
    entry_state VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT uk_ticket_session_organizer_publish UNIQUE (organizer_id, publish_request_no),
    CONSTRAINT fk_ticket_session_organizer FOREIGN KEY (organizer_id) REFERENCES organizer (id),
    CONSTRAINT ck_ticket_session_request_no CHECK (OCTET_LENGTH(publish_request_no) > 0),
    CONSTRAINT ck_ticket_session_price CHECK (price_cents > 0),
    CONSTRAINT ck_ticket_session_quantity CHECK (total_quantity > 0),
    CONSTRAINT ck_ticket_session_bucket_count CHECK (bucket_count >= 1 AND bucket_count <= total_quantity),
    CONSTRAINT ck_ticket_session_windows CHECK (sale_start < sale_end AND admission_start < admission_end AND sale_end <= admission_end),
    CONSTRAINT ck_ticket_session_version CHECK (reservation_version > 0),
    CONSTRAINT ck_ticket_session_entry_state CHECK (entry_state IN ('OPEN', 'PAUSED_FOR_INSPECTION', 'REBUILDING'))
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE inventory_bucket (
    session_id BIGINT NOT NULL,
    bucket_no INT NOT NULL,
    remaining_quantity BIGINT NOT NULL,
    PRIMARY KEY (session_id, bucket_no),
    CONSTRAINT fk_inventory_bucket_session FOREIGN KEY (session_id) REFERENCES ticket_session (id),
    CONSTRAINT ck_inventory_bucket_number CHECK (bucket_no >= 0),
    CONSTRAINT ck_inventory_bucket_quantity CHECK (remaining_quantity >= 0)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
