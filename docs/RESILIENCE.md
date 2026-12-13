# Resilience

Part of the [payment flow](FLOW.md).

## Layers

| Failure | Handled by |
|---|---|
| Service stops between saving and sending | outbox ([MESSAGING.md](MESSAGING.md)) |
| Message delivered twice | `processed_event` |
| A handler fails | Kafka retry with backoff, then dead-letter topic |
| The bank is slow or down | Resilience4j timeout, retry and circuit breaker |
| No reply at all | deadline and recovery ([SAGA.md](SAGA.md)) |

## Calling the bank

The bank is a WireMock container on port 8089. Its answers are in `bank/mappings`. Only `settlement-service` calls it, through `BankGateway`.

```mermaid
flowchart TD
    cmd["SettlePayment"] --> post["POST /transfers<br/>reference = payment ID<br/>timeout 2s, 3 attempts"]
    post -->|answered| reply["PaymentSettled or SettlementRejected"]
    post -->|timeout, error or circuit open| ask["GET /transfers/{reference}"]
    ask -->|answered| reply
    ask -->|cannot say| again["no reply: Kafka delivers the command again<br/>then settlement-commands-dlt"]
```

A timeout is never treated as a rejection, so the hold is not released.

## Settings

In `settlement-service/src/main/resources/application.properties`.

| Tool | Setting |
|---|---|
| Timeout | connect 1s, read 2s |
| Retry | 3 attempts, waiting 0.5s then 1s; only on timeouts, connection errors and 5xx |
| Circuit breaker | opens when half of the last 10 calls failed (at least 5), stays open 10s, then allows 2 trial calls |

## Circuit breaker states

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: half of recent calls failed
    OPEN --> HALF_OPEN: first call after 10s
    HALF_OPEN --> CLOSED: trial calls succeed
    HALF_OPEN --> OPEN: trial calls fail
```

While it is `OPEN`, the bank is not called and the outcome counts as unknown.

## Two levels of retry

Resilience4j retries the HTTP call. If the outcome is still unknown, Kafka delivers the command again, which starts a new set of HTTP attempts. Kafka waits 1, 2, 4, 8 and then 10 seconds, about a minute of waiting in total. With the bank calls added, a slow bank takes about 2 minutes to reach the dead-letter topic.

## Trying it

Create an account with one of these IDs at http://localhost:8081 and pay it.

| Payee | Bank behaviour | Payment |
|---|---|---|
| any other | accepts | `COMPLETED` |
| `reject` | rejects | `FAILED`, hold released |
| `slow` | answers after 5s | `NEEDS_REVIEW`, money held |
| `down` | returns 503 | `NEEDS_REVIEW`, money held |
