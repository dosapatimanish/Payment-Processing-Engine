# Payment flow

Covers what is built today: phases 1 to 5 of the build plan, plus logging, the test screens and running in Docker. The AWS part of phase 6 is not built.

| Document | Covers |
|---|---|
| this page | overview, transaction flow, method flow, known gaps |
| [DATA.md](DATA.md) | tables and what each step writes |
| [MESSAGING.md](MESSAGING.md) | Kafka, outbox, scheduler, duplicates, dead letters |
| [RESILIENCE.md](RESILIENCE.md) | calling the bank: timeout, retry, circuit breaker |
| [SAGA.md](SAGA.md) | compensation, deadlines, review |
| [RUNNING.md](RUNNING.md) | how to run it and read the logs |

## Master flow

One picture of a payment: the steps, how messages travel (outbox, scheduler, Kafka), the bank call (resilience) and the saga. Replies go back to `payment-service`, which sends the next command.

```mermaid
flowchart TD
    client(["Client: POST /payments"]) --> start

    subgraph main["Payment flow, directed by payment-service"]
        start["payment-service<br/>save payment INITIATED"]
        fee["fee-service<br/>calculate fee and GST"]
        hold["account-service<br/>check and hold the money"]
        settle["settlement-service<br/>settle with the bank"]
        post["account-service<br/>post ledger, money moves"]
        done(["COMPLETED"])

        start -->|CalculateFee| fee
        fee -->|FeeCalculated, then HoldFunds| hold
        hold -->|FundsHeld, then SettlePayment| settle
        settle -->|PaymentSettled, then PostLedger| post
        post -->|LedgerPosted| done
    end

    subgraph resilience["Resilience: the bank call"]
        bankcall["HTTP to bank<br/>2s timeout, 3 attempts,<br/>circuit breaker"]
        ask["ask the bank for the status"]
        again["no reply: Kafka redelivers,<br/>then dead-letter topic"]
        bankcall -->|timeout, error, circuit open| ask
        ask -->|unknown| again
    end

    subgraph saga["Saga: compensation and recovery"]
        release["account-service<br/>release the hold"]
        failed(["FAILED"])
        job{"OverduePaymentJob:<br/>no reply by the deadline<br/>waiting at which step?"}
        resend["send the step again,<br/>twice at most"]
        review(["NEEDS_REVIEW<br/>money stays held"])
        person["reviewer on /ui/review"]

        release -->|HoldReleased| failed
        job -->|fee| failed
        job -->|hold| release
        job -->|bank, ledger, release| resend
        resend -->|still silent| review
        review --> person
    end

    settle --> bankcall
    hold -->|FundsRejected| failed
    settle -->|SettlementRejected| release
    again -.-> job
    person -->|bank paid| post
    person -->|did not pay| release

    subgraph hop["How every message above travels"]
        direction LR
        tx["sender: change + outbox row,<br/>one transaction"] --> scheduler["scheduler<br/>OutboxPublisher"]
        scheduler --> kafka[/"Kafka topic"/]
        kafka --> inbox{"event ID in<br/>processed_event?"}
        inbox -->|yes| ignore["ignore"]
        inbox -->|no| work["receiver: work + next outbox row,<br/>one transaction"]
        work -->|fails| retry["retry with backoff,<br/>then dead-letter topic"]
    end

    done ~~~ hop

    classDef good fill:#e3f6ea,stroke:#13713a,color:#000
    classDef bad fill:#fdeaea,stroke:#b3261e,color:#000
    class done good
    class failed,review bad
```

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
    payment --> setT --> settlement["settlement-service"]

    fee --> repT
    account --> repT
    settlement --> repT
    repT --> payment

    payment --> pdb[("schema payment")]
    account --> adb[("schema account")]
    fee --> fdb[("schema fee")]
    settlement --> sdb[("schema settlement")]
    settlement -->|HTTP| bank["bank<br/>WireMock"]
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
    INITIATED --> FAILED: no fee in time
    INITIATED --> NEEDS_REVIEW: no reply after 2 resends
    NEEDS_REVIEW --> COMPLETED: late reply
    NEEDS_REVIEW --> FAILED: late reply
    COMPLETED --> [*]
    FAILED --> [*]
```

A reply for a payment that is already `COMPLETED` or `FAILED` is ignored.

## 3. Method flow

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
    setL --> bank["SettlementService.settle<br/>BankGateway: HTTP to the bank"]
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

## 4. Known gaps

- A message in a dead-letter topic is not replayed. The overdue job ([SAGA.md](SAGA.md)) sends the step again or flags the payment.
- Review is a browser page only, with no login and no REST API.
- Sent outbox rows and processed events are never deleted.
- The bank is a WireMock stand-in. A real bank must treat the payment ID as its idempotency key.
- There is no login on either service.
