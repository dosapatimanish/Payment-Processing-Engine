# Payment flow

Covers what is built today: phases 1 to 4 of the build plan, plus logging, the test screens and running in Docker. Phase 5 (saga recovery) and the AWS part of phase 6 are not built.

## 1. System overview

```mermaid
flowchart LR
    client["Browser or REST client"] -->|HTTP 8080| payment["payment-service<br/>coordinator"]
    admin["Browser"] -->|HTTP 8081, local only| account["account-service"]

    subgraph kafka["Kafka"]
        feeT[/"fee-commands"/]
        accT[/"account-commands"/]
        setT[/"settlement-commands"/]
        repT[/"payment-replies"/]
    end

    payment --> feeT --> fee["fee-service"]
    payment --> accT --> account
    payment --> setT --> settlement["settlement-service<br/>mock bank"]

    fee --> repT
    account --> repT
    settlement --> repT
    repT --> payment

    payment --> pdb[("schema payment")]
    account --> adb[("schema account")]
    fee --> fdb[("schema fee")]
    settlement --> sdb[("schema settlement")]
```

Every Kafka message is keyed by payment ID and carries the transaction ID. The fee and settlement services store only their outbox and processed events.

## 2. Transaction flow

### Successful payment

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant P as payment-service
    participant K as Kafka
    participant F as fee-service
    participant A as account-service
    participant S as settlement-service

    C->>P: POST /payments with Idempotency-Key
    P->>K: CalculateFee to fee-commands
    P-->>C: 201 INITIATED with transaction ID
    K->>F: CalculateFee
    F->>K: FeeCalculated to payment-replies
    K->>P: FeeCalculated (fee, tax)
    P->>K: HoldFunds to account-commands
    K->>A: HoldFunds (amount + fee + tax)
    Note over A: HOLD ONLY, no money moves<br/>payer held_amount + total
    A->>K: FundsHeld to payment-replies
    K->>P: FundsHeld
    P->>K: SettlePayment to settlement-commands
    K->>S: SettlePayment (amount)
    S->>K: PaymentSettled to payment-replies
    K->>P: PaymentSettled
    P->>K: PostLedger to account-commands
    K->>A: PostLedger
    rect rgb(255, 236, 179)
        Note over A: DEBIT payer: amount + fee + tax<br/>CREDIT payee: amount<br/>CREDIT system charges: fee<br/>CREDIT system tax: tax
    end
    A->>K: LedgerPosted to payment-replies
    K->>P: LedgerPosted
    Note over P: status = COMPLETED
    C->>P: GET /payments/{id}
    P-->>C: COMPLETED
```

The `201` response and the Kafka messages run independently: the flow continues after the client has its answer.

### Funds check fails

```mermaid
sequenceDiagram
    participant P as payment-service
    participant K as Kafka
    participant A as account-service

    P->>K: HoldFunds to account-commands
    K->>A: HoldFunds
    A->>K: FundsRejected to payment-replies
    K->>P: FundsRejected (reason)
    Note over P: status = FAILED, nothing was held
```

Reasons: payer and payee are the same, account not found, account not active, wrong currency, transaction limit exceeded, insufficient balance.

### Bank rejects

```mermaid
sequenceDiagram
    participant P as payment-service
    participant K as Kafka
    participant A as account-service
    participant S as settlement-service

    P->>K: SettlePayment to settlement-commands
    K->>S: SettlePayment
    S->>K: SettlementRejected to payment-replies
    K->>P: SettlementRejected
    P->>K: ReleaseHold to account-commands
    K->>A: ReleaseHold
    A->>K: HoldReleased to payment-replies
    K->>P: HoldReleased
    Note over P: status = FAILED, reason "Rejected by bank"
```

### Payment status

```mermaid
stateDiagram-v2
    [*] --> INITIATED
    INITIATED --> COMPLETED: LedgerPosted
    INITIATED --> FAILED: FundsRejected
    INITIATED --> FAILED: HoldReleased
    COMPLETED --> [*]
    FAILED --> [*]
```

A reply for a payment that is already `COMPLETED` or `FAILED` is ignored.

## 3. Table updates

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

`payment` and `payment_step` are in schema `payment`. The other three are in schema `account`. All four schemas, `fee` and `settlement` included, also have `outbox` and `processed_event` (section 5). `payment_id` in the account schema has no foreign key, because no service reads another's tables.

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

## 4. Method flow

```mermaid
flowchart TD
    subgraph pay1["payment-service"]
        filter["RequestLoggingFilter<br/>creates transaction ID"] --> api["PaymentController.create<br/>or PaymentPageController.create"]
        api --> service["PaymentService.create"] --> start["PaymentCoordinator.start"]
    end

    start --> k1[/"Kafka: fee-commands"/]
    k1 --> feeL["fee-service<br/>FeeListener.on(CalculateFee)"]
    feeL --> calc["PercentageFeeCalculator.calculate"]
    calc --> k2[/"Kafka: payment-replies<br/>FeeCalculated"/]
    k2 --> onFee["payment-service<br/>PaymentCoordinator.on(FeeCalculated)"]
    onFee --> k3[/"Kafka: account-commands<br/>HoldFunds"/]
    k3 --> accH["account-service<br/>AccountListener.on(HoldFunds)"]
    accH --> hold["AccountService.hold"]
    hold --> k4[/"Kafka: payment-replies<br/>FundsHeld"/]
    k4 --> onHeld["payment-service<br/>PaymentCoordinator.on(FundsHeld)"]
    onHeld --> k5[/"Kafka: settlement-commands<br/>SettlePayment"/]
    k5 --> setL["settlement-service<br/>SettlementListener.on(SettlePayment)"]
    setL --> bank["MockSettlementBank.settle"]
    bank --> k6[/"Kafka: payment-replies<br/>PaymentSettled"/]
    k6 --> onSettled["payment-service<br/>PaymentCoordinator.on(PaymentSettled)"]
    onSettled --> k7[/"Kafka: account-commands<br/>PostLedger"/]
    k7 --> accP["account-service<br/>AccountListener.on(PostLedger)"]
    accP --> post["AccountService.post"]
    post --> money["MONEY MOVES HERE<br/>DEBIT payer: amount + fee + tax<br/>CREDIT payee: amount<br/>CREDIT system charges: fee<br/>CREDIT system tax: tax"]
    style money fill:#ffecb3,stroke:#e6a100,stroke-width:3px,color:#000
    money --> k8[/"Kafka: payment-replies<br/>LedgerPosted"/]
    k8 --> onPosted["payment-service<br/>PaymentCoordinator.on(LedgerPosted)<br/>Payment.complete"]
```

Slanted boxes are Kafka topics. An arrow into a topic is a send, and an arrow out of one is delivery to the listener.

Failure methods:

| Message | Kafka topic | Handled by | Calls |
|---|---|---|---|
| `FundsRejected` | `payment-replies` | `PaymentCoordinator.on` | `Payment.fail` |
| `SettlementRejected` | `payment-replies` | `PaymentCoordinator.on` | sends `ReleaseHold` |
| `ReleaseHold` | `account-commands` | `AccountListener.on` | `AccountService.release` |
| `HoldReleased` | `payment-replies` | `PaymentCoordinator.on` | `Payment.fail` |

## 5. Reliable messaging

Each service has an `outbox` and a `processed_event` table in its own schema.

- A handler records the event ID, makes its changes and writes the next message to the outbox in one transaction. A repeated event ID is ignored.
- A scheduled job sends unsent outbox rows, locking them with `FOR UPDATE SKIP LOCKED`, and marks each one sent after Kafka confirms it. A message can be sent twice but is not lost.
- The diagrams and tables above show a send as one step, and leave out the two tables below.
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

## 6. Running

Everything in Docker:

```powershell
docker compose up -d --build
```

Payments are at http://localhost:8080 and accounts at http://localhost:8081, on this machine only.

To run the services from the IDE, start only the database and Kafka with `docker compose up -d db kafka`.

Kafka has two addresses: `localhost:9092` for programs on this machine and `kafka:19092` for containers.

## 7. Logs

Each service writes to the console and to `logs/<service>.log`, in Docker too.

| Line | Meaning |
|---|---|
| `Saved to outbox` | message stored, not yet sent |
| `Publishing N outbox row(s)` | scheduler found messages; idle runs are not logged |
| `SENT`, `Outbox row N marked sent` | Kafka confirmed |
| `RECEIVED`, `HANDLED` | listener got and finished a message |
| `New`, `Ignored repeat of` | first delivery, or a duplicate |
| `Attempt N failed`, `Moved to <topic>-dlt` | retry, then dead-letter |

The `dev` profile is the default and logs account data. Do not use it in production.

## 8. Known gaps

- A message in a dead-letter topic is not replayed, so its payment stays `INITIATED`, possibly with money held. Phase 5 addresses this.
- Sent outbox rows and processed events are never deleted.
- The mock bank could be called twice after a crash. A real bank needs the payment ID as its idempotency key.
- There is no login on either service.
