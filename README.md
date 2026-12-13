# Payment-Processing-Engine
Event-driven payment processing engine: Spring Boot microservices, Kafka, PostgreSQL, Outbox and Saga patterns, Resilience4j.

## Run

Needs Docker.

```powershell
docker compose up -d --build
```

Payments: http://localhost:8080. Accounts: http://localhost:8081.

Tests need Java 25 and Docker: `.\mvnw test`.

AWS deployment is not built yet.

## Documentation

- [Payment flow](docs/FLOW.md)
- [Tables](docs/DATA.md)
- [Reliable messaging](docs/MESSAGING.md)
- [Resilience](docs/RESILIENCE.md)
- [Saga](docs/SAGA.md)
- [Running and logs](docs/RUNNING.md)
