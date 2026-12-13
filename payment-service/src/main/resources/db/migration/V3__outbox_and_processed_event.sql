-- Messages to send, written in the same transaction as the change they announce.
CREATE TABLE outbox (
    id           BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     UUID         NOT NULL UNIQUE,
    topic        VARCHAR(64)  NOT NULL,
    message_type VARCHAR(64)  NOT NULL,
    payload      TEXT         NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    sent_at      TIMESTAMPTZ
);
CREATE INDEX ix_outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

-- Messages already handled, so a repeat is ignored.
CREATE TABLE processed_event (
    event_id     UUID         PRIMARY KEY,
    processed_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);
