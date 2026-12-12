-- The bank's own accounts, one pair per currency. Fees and GST used to exist only in the ledger.
UPDATE ledger_entry SET account_id = 'system:charges:' || currency WHERE account_id = 'system:fee-income';
UPDATE ledger_entry SET account_id = 'system:tax:' || currency WHERE account_id = 'system:gst';

INSERT INTO account (id, currency, balance, held_amount, per_transaction_limit, status)
SELECT kind || c.currency, c.currency,
       COALESCE((SELECT SUM(amount) FROM ledger_entry l WHERE l.account_id = kind || c.currency), 0),
       0, 0, 'ACTIVE'
FROM (SELECT currency FROM account UNION SELECT currency FROM ledger_entry) c
CROSS JOIN (VALUES ('system:charges:'), ('system:tax:')) k (kind);
