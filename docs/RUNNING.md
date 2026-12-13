# Running and logs

Part of the [payment flow](FLOW.md).

## Running

Everything in Docker:

```powershell
docker compose up -d --build
```

Payments are at http://localhost:8080 and accounts at http://localhost:8081, on this machine only.

To run the services from the IDE, start only the database and Kafka with `docker compose up -d db kafka bank`.

Kafka has two addresses: `localhost:9092` for programs on this machine and `kafka:19092` for containers.

## Logs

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
