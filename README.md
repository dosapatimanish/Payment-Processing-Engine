# Payment Processing Engine

What happens when a bank stops responding after a payment has reserved funds? This Spring Boot project simulates that failure and shows how a payment coordinator can keep the funds on hold until the outcome is known.

Four Java 25 services exchange commands and replies over Kafka. Each service saves its state change and outgoing message in one PostgreSQL transaction. A background publisher sends the message, and consumers track processed events to handle redelivery.

[Payment sequence](docs/FLOW.md) · [Recovery scenarios](docs/SAGA.md) · [Postman collection](docs/payments.postman_collection.json)

## Run a ₹100 payment

Start Docker with Compose enabled. The build runs inside Docker.

```sh
git clone https://github.com/dosapatimanish/Payment-Processing-Engine.git
cd Payment-Processing-Engine
docker compose up -d --build
```

1. Wait for all four services to start. Follow startup with `docker compose logs -f`.
2. Open [Accounts](http://localhost:8081/) and check the balances for `alice` and `bob`. A fresh database includes both accounts with ₹100,000 each and a ₹50,000 transaction limit.
3. Open [Payments](http://localhost:8080/) and send ₹100 from `alice` to `bob`. Follow the payment until it reaches `COMPLETED`.
4. Refresh Accounts. On a fresh database Alice should have **₹99,898.82** and Bob **₹100,100**. The ledger also credits ₹1 to the fee account and ₹0.18 to the tax account for GST on the fee.

Run `docker compose down` to stop the demo. PostgreSQL keeps the accounts and payments in a named volume.

## Architecture

```mermaid
flowchart LR
    Client[Browser or REST client] --> P[Payment coordinator]
    P <-->|Commands and replies| K{Kafka}
    K <--> F[Fee and GST]
    K <--> A[Accounts and ledger]
    K <--> S[Settlement]
    S -->|HTTP| B[WireMock bank]
    P --> DB[(PostgreSQL)]
    F --> DB
    A --> DB
    S --> DB
```

The coordinator requests a fee quote, reserves the total debit, then requests settlement. Only after bank acceptance does it ask the account service to post the ledger entries. The [sequence diagrams](docs/FLOW.md) trace each command and reply.

## Try a failure

Create two more INR accounts named `reject` and `down` with the same settings as Bob. WireMock selects its response by payee ID. Try these in order with Alice as the payer.

| Payment | What to observe |
| --- | --- |
| ₹60,000 to `bob` | The account service rejects the request above Alice’s ₹50,000 limit. Settlement never starts. |
| ₹100 to `reject` | The bank declines. The coordinator releases the hold before marking the payment `FAILED`. Alice’s balance stays unchanged. |
| ₹100 to `down` | The bank returns HTTP 503. If the outcome remains unknown after retries and deadlines, the payment enters `NEEDS_REVIEW` with funds held. |

Open the [review queue](http://localhost:8080/ui/review) for the last case. To simulate a confirmed rejection, select the payment, check the bank confirmation box and choose **Bank did not pay**. Verify that the hold clears. See [saga recovery](docs/SAGA.md) for the other decisions.

## Check API idempotency

Once you have `alice`, `bob` and `reject`, import the [Postman collection](docs/payments.postman_collection.json). Send the requests individually in order. Each **Pay** request starts a new payment with a fresh key, so running the collection again can debit Alice again.

- `POST /payments` returns HTTP 201 with a payment ID and a `Location` header. Settlement runs asynchronously.
- Repeating the same body and `Idempotency-Key` returns the same ID. Changing the amount under that key returns HTTP 422.
- The **Check** requests call `GET /payments/{id}`. If the response still shows `INITIATED`, resend only the check after a few seconds.
- `GET /payments?page=0&size=20` lists recent payments.

## Tests

With JDK 25 and Docker running, use `./mvnw verify` on Unix (or `bash mvnw verify` if the wrapper lacks execute permission) and `.\mvnw.cmd verify` on Windows. Testcontainers starts isolated dependencies. The [CI workflow](.github/workflows/ci.yml) runs verification on pushes and pull requests.

The suite covers concurrent requests with the same key, fee rounding, account operations, message delivery, bank failures and saga recovery.

## Design notes and limits

- [Data model](docs/DATA.md) covers tables and ledger writes.
- [Messaging](docs/MESSAGING.md) explains the transactional outbox, duplicate detection and dead-letter topics.
- [Bank resilience](docs/RESILIENCE.md) covers timeouts, retries and the circuit breaker.
- [Running and logs](docs/RUNNING.md) explains how to trace a payment across services.

This is a local portfolio demo with a simulated bank. The pages have no authentication and development logs include account data. Use fictional accounts and keep the services local. Dead-letter replay and cleanup of historical outbox and processed-event records are still open work.
