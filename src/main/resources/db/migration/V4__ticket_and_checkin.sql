CREATE TABLE electronic_ticket (
    id BIGINT NOT NULL,
    order_id BIGINT NOT NULL,
    session_id BIGINT NOT NULL,
    account_id BIGINT NOT NULL,
    issued_at DECIMAL(26,9) NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT uk_electronic_ticket_order UNIQUE (order_id),
    CONSTRAINT fk_electronic_ticket_order FOREIGN KEY (order_id) REFERENCES ticket_order (id),
    CONSTRAINT fk_electronic_ticket_session FOREIGN KEY (session_id) REFERENCES ticket_session (id),
    CONSTRAINT fk_electronic_ticket_account FOREIGN KEY (account_id) REFERENCES audience_account (id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

CREATE TABLE ticket_checkin (
    ticket_id BIGINT NOT NULL,
    organizer_id BIGINT NOT NULL,
    request_no VARBINARY(128) NOT NULL,
    checked_in_at DECIMAL(26, 9) NOT NULL,
    PRIMARY KEY (ticket_id),
    CONSTRAINT uk_ticket_checkin_organizer_request UNIQUE (organizer_id, request_no),
    CONSTRAINT fk_ticket_checkin_ticket FOREIGN KEY (ticket_id) REFERENCES electronic_ticket (id),
    CONSTRAINT fk_ticket_checkin_organizer FOREIGN KEY (organizer_id) REFERENCES organizer (id),
    CONSTRAINT ck_ticket_checkin_request CHECK (OCTET_LENGTH(request_no) > 0)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
