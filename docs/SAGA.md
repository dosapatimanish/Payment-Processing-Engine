# Saga

Part of the [payment flow](FLOW.md).

A payment spans several services, so no single database transaction covers it. Each step commits on its own, and a later failure is undone by a new action, called compensation. `payment-service` directs the steps (orchestration) in `PaymentCoordinator`.

## Steps and compensation

| Step | Command | Compensation |
|---|---|---|
| Fee | `CalculateFee` | none needed |
| Hold | `HoldFunds` | `ReleaseHold` |
| Bank | `SettlePayment` | none: a transfer cannot simply be undone |
| Ledger | `PostLedger` | none: retried until it succeeds or is reviewed |

## Waiting step

```mermaid
stateDiagram-v2
    [*] --> CALCULATE_FEE
    CALCULATE_FEE --> HOLD_FUNDS: FeeCalculated
    HOLD_FUNDS --> SETTLE_WITH_BANK: FundsHeld
    HOLD_FUNDS --> RELEASE_HOLD: overdue
    SETTLE_WITH_BANK --> POST_LEDGER: PaymentSettled
    SETTLE_WITH_BANK --> RELEASE_HOLD: SettlementRejected
    POST_LEDGER --> [*]: LedgerPosted, COMPLETED
    RELEASE_HOLD --> [*]: HoldReleased, FAILED
    CALCULATE_FEE --> [*]: overdue, FAILED
    HOLD_FUNDS --> [*]: FundsRejected, FAILED
```

## Deadlines and recovery

The payment row stores the reply it is waiting for (`saga_step`), a `deadline`, a `resends` count and a `version`. Every 10 seconds `OverduePaymentJob` in `payment-service` locks the overdue payments and calls `PaymentCoordinator.recover`.

| Waiting at | When overdue | Why |
|---|---|---|
| `CALCULATE_FEE` | `FAILED` | nothing is held |
| `HOLD_FUNDS` | `ReleaseHold`, then `FAILED` | nothing has gone to the bank |
| `SETTLE_WITH_BANK` | send again, then `NEEDS_REVIEW` | the bank may have moved the money |
| `POST_LEDGER` | send again, then `NEEDS_REVIEW` | the money has moved |
| `RELEASE_HOLD` | send again, then `NEEDS_REVIEW` | the hold must not be forgotten |

- The deadline is `saga.step-timeout`, 3 minutes by default. In Docker it is `SAGA_STEP_TIMEOUT`, set to 20 seconds for testing. A step is sent again twice.
- A reply counts only for the step the payment is waiting at.
- Releasing a hold and posting the ledger do nothing if already done.

## When the bank stays silent

```mermaid
sequenceDiagram
    participant J as OverduePaymentJob
    participant P as PaymentCoordinator
    participant S as settlement-service
    actor R as Reviewer

    P->>S: SettlePayment
    Note over S: outcome unknown, no reply
    J->>P: overdue
    P->>S: SettlePayment again (resend 1)
    J->>P: overdue
    P->>S: SettlePayment again (resend 2)
    J->>P: overdue
    Note over P: NEEDS_REVIEW, money stays held
    R->>P: decides on the review page
```

## Review page

http://localhost:8080/ui/review lists `NEEDS_REVIEW` payments. Open one to decide.

| Action | Offered at | Result |
|---|---|---|
| Try this step again | any step | the command is sent again |
| Bank paid | `SETTLE_WITH_BANK` | ledger posted, `COMPLETED` |
| Bank did not pay | `SETTLE_WITH_BANK` | hold released, `FAILED` |

The two bank actions need the "I checked with the bank" box ticked.
