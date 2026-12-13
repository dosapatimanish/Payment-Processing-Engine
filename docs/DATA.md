# Tables

Part of the [payment flow](FLOW.md).

### Tables

```mermaid
erDiagram
    payment ||--o{ payment_step : has
    account ||--o{ funds_hold : "is held on"

    payment {
        uuid id PK
        string transaction_id UK
        string idempotency_key UK
        string payer
        string payee
        decimal amount
        string currency
        string status
        decimal fee
        decimal tax
        string failure_reason
        string saga_step
        timestamp deadline
        int resends
        bigint version
    }
    payment_step {
        bigint id PK
        uuid payment_id FK
        string step
        string detail
    }
    account {
        string id PK
        string currency
        decimal balance
        decimal held_amount
        decimal per_transaction_limit
        string status
    }
    funds_hold {
        uuid id PK
        uuid payment_id UK
        string account_id FK
        decimal amount
        string status
    }
    ledger_entry {
        uuid id PK
        uuid payment_id
        string account_id
        string direction
        decimal amount
    }
```

`payment` and `payment_step` are in schema `payment`. The other three are in schema `account`. All four schemas, `fee` and `settlement` included, also have `outbox` and `processed_event` (see [MESSAGING.md](MESSAGING.md)). `payment_id` in the account schema has no foreign key, because no service reads another's tables.

### Writes at each step, successful payment

| # | Kafka message or event | `payment` schema | `account` schema |
|---|---|---|---|
| 1 | Request received | insert `payment` (`INITIATED`), insert step `INITIATED` | |
| 2 | `FeeCalculated` | step `FEE_CALCULATED`, set `fee`, `tax` | |
| 3 | `HoldFunds` | | payer `held_amount` + total, insert `funds_hold` (`HELD`) |
| 4 | `FundsHeld` | step `FUNDS_HELD` | |
| 5 | `PaymentSettled` | step `BANK_ACCEPTED` | |
| 6 | `PostLedger` | | hold `CONSUMED`, payer `balance` and `held_amount` - total, payee `balance` + amount, `system:charges` `balance` + fee, `system:tax` `balance` + tax, insert ledger rows |
| 7 | `LedgerPosted` | step `LEDGER_POSTED`, `status` = `COMPLETED`, step `COMPLETED` | |

### Failure paths

| Event | `payment` schema | `account` schema |
|---|---|---|
| `FundsRejected` | step `FUNDS_REJECTED`, `status` = `FAILED` with reason, step `FAILED` | nothing written |
| `SettlementRejected` | step `BANK_REJECTED` | |
| `ReleaseHold` | | hold `RELEASED`, payer `held_amount` - total |
| `HoldReleased` | step `HOLD_RELEASED`, `status` = `FAILED`, step `FAILED` | |

### Example: alice pays bob 1000 INR

Fee is 1% (10.00) and GST is 18% of the fee (1.80), so the total is 1011.80. Both accounts start at 100000.

| Moment | alice balance | alice held | bob balance | charges | tax |
|---|---|---|---|---|---|
| Start | 100000.00 | 0.00 | 100000.00 | 0.00 | 0.00 |
| After hold | 100000.00 | 1011.80 | 100000.00 | 0.00 | 0.00 |
| After ledger posting | 98988.20 | 0.00 | 101000.00 | 10.00 | 1.80 |

| Ledger account | Direction | Amount |
|---|---|---|
| `alice` | DEBIT | 1011.80 |
| `bob` | CREDIT | 1000.00 |
| `system:charges:INR` | CREDIT | 10.00 |
| `system:tax:INR` | CREDIT | 1.80 |

The two `system:` accounts are the bank's own. There is one pair per currency, and they cannot pay or be paid.
