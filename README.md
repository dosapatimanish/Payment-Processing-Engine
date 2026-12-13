# Payment-Processing-Engine
Event-driven payment processing engine: Spring Boot microservices, Kafka, PostgreSQL, Outbox and Saga patterns, Resilience4j.

## Run

Needs Docker.

```powershell
docker compose up -d --build
```

Payments: http://localhost:8080. Accounts: http://localhost:8081.

Tests need Java 25 and Docker: `.\mvnw test`.

Saga recovery, Resilience4j and AWS deployment are not built yet. See [docs/FLOW.md](docs/FLOW.md) for how it works.
