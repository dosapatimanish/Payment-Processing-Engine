ALTER TABLE payment ADD COLUMN transaction_id VARCHAR(64);
UPDATE payment SET transaction_id = 'TXN-LEGACY-' || id;
ALTER TABLE payment ALTER COLUMN transaction_id SET NOT NULL;
ALTER TABLE payment ADD CONSTRAINT uq_payment_transaction_id UNIQUE (transaction_id);

-- The steps each payment went through, in order.
CREATE TABLE payment_step (
    id         BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id UUID         NOT NULL REFERENCES payment (id) ON DELETE CASCADE,
    step       VARCHAR(32)  NOT NULL,
    detail     VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX ix_payment_step_payment ON payment_step (payment_id);
