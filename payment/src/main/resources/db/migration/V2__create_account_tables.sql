ALTER TABLE payment ADD COLUMN failure_reason VARCHAR(255);

CREATE TABLE account (
    id                    VARCHAR(64)   PRIMARY KEY,
    currency              VARCHAR(3)    NOT NULL,
    balance               NUMERIC(19,4) NOT NULL,
    held_amount           NUMERIC(19,4) NOT NULL DEFAULT 0,
    per_transaction_limit NUMERIC(19,4) NOT NULL,
    status                VARCHAR(32)   NOT NULL,

    CONSTRAINT ck_account_held CHECK (held_amount >= 0 AND held_amount <= balance)
);

CREATE TABLE funds_hold (
    id         UUID          PRIMARY KEY,
    payment_id UUID          NOT NULL,
    account_id VARCHAR(64)   NOT NULL REFERENCES account (id),
    amount     NUMERIC(19,4) NOT NULL,
    currency   VARCHAR(3)    NOT NULL,
    status     VARCHAR(32)   NOT NULL,

    CONSTRAINT uq_funds_hold_payment UNIQUE (payment_id),
    CONSTRAINT ck_funds_hold_amount CHECK (amount > 0)
);

-- account_id has no foreign key: fee income and GST are ledger-only system accounts.
CREATE TABLE ledger_entry (
    id         UUID          PRIMARY KEY,
    payment_id UUID          NOT NULL,
    account_id VARCHAR(64)   NOT NULL,
    direction  VARCHAR(6)    NOT NULL,
    amount     NUMERIC(19,4) NOT NULL,
    currency   VARCHAR(3)    NOT NULL,
    created_at TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_ledger_entry UNIQUE (payment_id, account_id, direction),
    CONSTRAINT ck_ledger_amount CHECK (amount > 0)
);

-- Demo accounts, so the API can be tried straight away.
INSERT INTO account (id, currency, balance, per_transaction_limit, status) VALUES
    ('alice', 'INR', 100000, 50000, 'ACTIVE'),
    ('bob',   'INR', 100000, 50000, 'ACTIVE'),
    ('carol', 'INR', 100000, 50000, 'ACTIVE');
