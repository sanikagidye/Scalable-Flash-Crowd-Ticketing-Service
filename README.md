# Participant - Sanika Sudhakar Gidye
# Scalable Flash-Crowd Ticketing Service

The Flash-Crowd Ticketing Service runs FastAPI behind NGINX with PostgreSQL in Docker Compose. It supports PostgreSQL row locking (S1), Redis seat leases (S2), and RabbitMQ queue serialization (S3). A PostgreSQL unique index allows at most one confirmed booking per event and seat in every strategy.

## Run locally

Start Docker Desktop in Linux container mode on Windows, or a Docker Engine with Compose on Linux. Run these commands from the project directory.

```powershell
docker compose up --build --wait
docker compose exec -T api python scripts/verify_day1.py
```

The verifier creates a separate event, submits bookings over HTTP, checks the stored results in PostgreSQL, and cleans up its event. Each run checks a normal booking, repeated request IDs, and 100 simultaneous attempts for one seat. The expected race result is one confirmation and 99 conflicts.

The API serves Swagger UI at `http://localhost:8000/docs`. If port 8000 is in use, set `$env:TICKETING_PORT = '8001'` before starting Compose. A fresh database starts with demo event `1` and seat `1`.

### Run the Redis strategy (S2)

```powershell
$env:RESERVATION_STRATEGY = 'redis'
docker compose --profile redis up --build --wait
docker compose exec -T api python -m scripts.verify_day2
```

Redis issues an increasing fencing token each time it grants a seat lease. PostgreSQL records the token in the booking transaction and rejects a write carrying an older token after a newer one has been accepted. Redis persists its counter in a Docker volume. The verifier checks the one-seat race, lease expiration, safe release, and retries after a lock timeout.

The lease TTL defaults to 3,000 ms and the acquisition wait defaults to 5,000 ms. Override them with `REDIS_LOCK_TTL_MS` and `REDIS_LOCK_WAIT_MS`. A lock timeout, stale token, or Redis outage returns `503`. Retry with the same request ID.

### Run the RabbitMQ strategy (S3)

```powershell
$env:RESERVATION_STRATEGY = 'queue'
docker compose --profile queue up --build --wait
docker compose exec -T api python -m scripts.verify_day3
```

The API saves the request as `pending`, publishes it to a durable RabbitMQ queue, and returns `202` after the broker confirms receipt. The `Location` header points to the reservation status endpoint. Poll it until the decision is `confirmed` or `rejected`. If publishing returns `503`, retry with the same request ID so the API can publish the pending request again or return its saved result.

Each seat maps to one of four partitions. RabbitMQ allows one active consumer and one unacknowledged delivery per partition. The worker commits its decision before acknowledging the message. Redelivery uses the existing request ID and returns the stored outcome. The verifier checks both an asynchronous 100-request race and a redelivery after the first database commit.

RabbitMQ's management UI is at `http://localhost:15672` with username `ticketing` and password `ticketing-local` for this local stack.

To switch to S1, set `$env:RESERVATION_STRATEGY = 'postgres'` and run `docker compose up --wait`.

### Compare the three strategies with k6

Run from the project folder in PowerShell.

```powershell
.\scripts\run-smoke-load.ps1
```

The runner starts each strategy in turn and sends one request per virtual user to a fresh event. The default is 20 users competing for one seat. Use `-Strategy queue` to run only S3, or `-VirtualUsers 100 -Seats 10` to change the workload. Each run checks the client results against PostgreSQL and saves submission latency, time to final decision, and per-request receipts under `results/`. In S3, time to a final decision includes queueing and polling.

### Run the scaling and crash experiments

```powershell
.\scripts\run-smoke-load.ps1 -VirtualUsers 100 -Seats 1 -Replicas 1,2,4 -Repetitions 3
.\scripts\run-smoke-load.ps1 -VirtualUsers 100 -Seats 100 -Replicas 1 -Repetitions 3
.\scripts\run-api-crash.ps1
.\scripts\run-crash.ps1 -CrashService worker
.\scripts\run-smoke-load.ps1 -VirtualUsers 500 -Seats 1 -Replicas 1 -Repetitions 3 -AllowUnresolved
```

The scaling run uses NGINX as the single entry point and checks that every configured API replica served requests. The 100-seat run keeps one API replica and assigns each user a different seat. `scaling.csv` records decision and booking throughput, p50/p95/p99 final-decision latency, client errors and retries, and invariant results. Decisions per second include both confirmations and seat conflicts. Each repetition uses a new event. The containers and load generator share one Docker host's CPU and memory.

The crash run uses two API replicas and defaults to 50 requests per second for 30 seconds. After it observes traffic reaching the target replica, it sends `SIGKILL`, waits five seconds, and restarts the replica. `crash-summary.json` records decisions while the replica was down, errors and same-ID retries, and the time until NGINX routed a completed decision to the restarted replica. The PostgreSQL check reconciles every observed decision and reports requests that were unresolved on the client.

The worker crash uses the same arrival rate and duration in RabbitMQ mode. It leaves NGINX, the API, and the broker running during the worker outage. Its summary counts the `202 Accepted` responses received during the outage and measures the time from the restart request until the client receives the last decision for that group. The worker test polls every 250 ms to limit status traffic during the outage.

The 500-user burst uses the one-seat, one-replica baseline. `-AllowUnresolved` records timeouts and other incomplete requests while still requiring one receipt per attempt and reconciling the observed results against PostgreSQL. The CSV distinguishes Redis lease-wait timeouts, client timeouts, unresolved requests that PostgreSQL finalized, and broker-accepted requests. Final-decision latency is calculated from completed requests.

### Apply migrations and seed the demo seat

Compose runs the `migrate` service before starting the API. It records applied schema versions in `schema_migrations` and ensures the demo seat exists. To rerun the setup on an existing database, use the following command. Existing bookings are preserved.

```powershell
docker compose run --rm migrate
```

### Reservation API

| Method | Path | Result |
| --- | --- | --- |
| `GET` | `/health` | Checks PostgreSQL and the active Redis or RabbitMQ dependency. |
| `GET` | `/events/{event_id}/seats` | Lists seat IDs and availability for an event. |
| `POST` | `/events/{event_id}/reservations` | Returns `201` for a confirmation, `409` if the seat is booked, or `202` for a queued request. |
| `GET` | `/reservations/{request_id}` | Looks up the stored outcome for a request ID. |

Generate a UUID for each new booking attempt. Repeat the same UUID and payload when retrying. A replay returns the current stored status. Reusing a UUID for a different event, seat, or user returns `409`.

```powershell
$booking = @{
    seat_id = 1
    user_id = 'demo-user'
    request_id = [guid]::NewGuid().ToString()
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri 'http://localhost:8000/events/1/reservations' `
    -ContentType 'application/json' -Body $booking
```

Run `docker compose down` to stop the services and keep saved bookings in the PostgreSQL volume.
