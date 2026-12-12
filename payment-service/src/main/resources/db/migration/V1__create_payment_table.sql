CREATE TABLE payment (
    id              UUID          PRIMARY KEY,
    payer           VARCHAR(64)   NOT NULL,
    payee           VARCHAR(64)   NOT NULL,
    amount          NUMERIC(19,4) NOT NULL,
    currency        VARCHAR(3)    NOT NULL,
    status          VARCHAR(32)   NOT NULL,
    fee             NUMERIC(19,4),
    tax             NUMERIC(19,4),
    failure_reason  VARCHAR(255),
    idempotency_key VARCHAR(255)  NOT NULL,
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_payment_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT ck_payment_amount_positive CHECK (amount > 0),
    CONSTRAINT ck_payment_currency_format CHECK (currency ~ '^[A-Z]{3}$')
);
