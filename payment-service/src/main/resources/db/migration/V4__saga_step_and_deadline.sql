ALTER TABLE payment ADD COLUMN saga_step VARCHAR(32);
ALTER TABLE payment ADD COLUMN deadline TIMESTAMPTZ;
ALTER TABLE payment ADD COLUMN resends INTEGER NOT NULL DEFAULT 0;
ALTER TABLE payment ADD COLUMN version BIGINT NOT NULL DEFAULT 0;

-- Payments already in flight are picked up from the last step they recorded.
UPDATE payment p SET deadline = now() + INTERVAL '3 minutes', saga_step = CASE (
        SELECT s.step FROM payment_step s WHERE s.payment_id = p.id ORDER BY s.id DESC LIMIT 1)
    WHEN 'FEE_CALCULATED' THEN 'HOLD_FUNDS'
    WHEN 'FUNDS_HELD' THEN 'SETTLE_WITH_BANK'
    WHEN 'BANK_ACCEPTED' THEN 'POST_LEDGER'
    WHEN 'BANK_REJECTED' THEN 'RELEASE_HOLD'
    ELSE 'CALCULATE_FEE'
    END
WHERE status = 'INITIATED';

UPDATE payment SET failure_reason = 'Rejected by bank' WHERE status = 'INITIATED' AND saga_step = 'RELEASE_HOLD';

CREATE INDEX ix_payment_deadline ON payment (deadline) WHERE status = 'INITIATED';
