# Reliable messaging

Part of the [payment flow](FLOW.md).

Each service has an `outbox` and a `processed_event` table in its own schema.

- A handler records the event ID, makes its changes and writes the next message to the outbox in one transaction. A repeated event ID is ignored.
- A scheduled job sends unsent outbox rows, locking them with `FOR UPDATE SKIP LOCKED`, and marks each one sent after Kafka confirms it. A message can be sent twice but is not lost.
- The diagrams in [FLOW.md](FLOW.md) and the writes in [DATA.md](DATA.md) show a send as one step.
- A failed message is retried with backoff for about a minute, then moved to `<topic>-dlt`. Unreadable messages and broken business rules go there at once.

### Whole payment through outbox, scheduler and Kafka

Successful payment. Each self-arrow is one database transaction, which also records the received event ID in `processed_event`. The first one has no received event. "Scheduler" is that service's own `OutboxPublisher`.

```mermaid
sequenceDiagram
    autonumber
    participant P as payment-service
    participant K as Kafka
    participant F as fee-service
    participant A as account-service
    participant S as settlement-service
    P->>P: save payment INITIATED + CalculateFee into outbox
    P->>K: scheduler sends CalculateFee to fee-commands
    K->>F: CalculateFee
    F->>F: calculate fee and GST + FeeCalculated into outbox
    F->>K: scheduler sends FeeCalculated to payment-replies
    K->>P: FeeCalculated
    P->>P: save fee and tax + HoldFunds into outbox
    P->>K: scheduler sends HoldFunds to account-commands
    K->>A: HoldFunds
    A->>A: hold the money + FundsHeld into outbox
    A->>K: scheduler sends FundsHeld to payment-replies
    K->>P: FundsHeld
    P->>P: save step FUNDS_HELD + SettlePayment into outbox
    P->>K: scheduler sends SettlePayment to settlement-commands
    K->>S: SettlePayment
    S->>S: call the mock bank + PaymentSettled into outbox
    S->>K: scheduler sends PaymentSettled to payment-replies
    K->>P: PaymentSettled
    P->>P: save step BANK_ACCEPTED + PostLedger into outbox
    P->>K: scheduler sends PostLedger to account-commands
    K->>A: PostLedger
    A->>A: post the ledger, money moves + LedgerPosted into outbox
    A->>K: scheduler sends LedgerPosted to payment-replies
    K->>P: LedgerPosted
    P->>P: status COMPLETED
```

If Kafka is down, the row stays in `outbox` with `sent_at` null and the scheduler tries again. If the service stops after sending but before setting `sent_at`, the message is sent again and the receiver ignores the repeat.

### How one message is handled

```mermaid
sequenceDiagram
    participant K as Kafka
    participant L as Listener
    participant D as Database
    participant S as OutboxPublisher

    K->>L: message
    rect rgb(227, 242, 253)
        Note over L,D: one transaction
        L->>D: insert event ID into processed_event
        L->>D: business changes
        L->>D: insert next message into outbox
    end
    loop 200 ms after the previous run
        S->>D: lock unsent rows
        S->>K: send
        K-->>S: confirmed
        S->>D: set sent_at
    end
```

### Tables

| Table | Columns | Meaning |
|---|---|---|
| `outbox` | `id`, `event_id`, `topic`, `message_type`, `payload`, `created_at`, `sent_at` | `sent_at` is null until Kafka confirms |
| `processed_event` | `event_id`, `processed_at` | messages already handled |

### Classes, all in `common`

| Class | Does |
|---|---|
| `Outbox` | saves a message to send |
| `OutboxPublisher` | the scheduled job, run by every service; up to 50 rows at a time |
| `Inbox` | runs a handler once per event ID |
| `MessagingAutoConfiguration` | turns on scheduling, retries and dead-letter topics |

The delay between runs is set by `messaging.outbox.delay-ms`.
