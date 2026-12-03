# Zohal

Zohal is an asynchronous API gateway that accepts a JSON request, selects one of three upstream providers, and records request and response metadata through a background persistence pipeline.

## Requirements

- Docker Engine and the Docker Compose plugin
- Access to the configured mock provider endpoints
- Python 3.12+ and the packages in `requirements.txt` only if running tests or Locust from the host

## Setup and run

1. Create the local environment file:

   ```bash
   cp .env.example .env
   ```

2. Set the database, Redis, and RabbitMQ URLs for the environment where the app runs. For Docker Compose, use the service names as hosts:

   ```dotenv
   DATABASE_URL=postgresql+asyncpg://postgres:postgres@postgres:5432/zohal
   REDIS_URL=redis://redis:6379/0
   RABBITMQ_URL=amqp://guest:guest@rabbitmq:5672/
   ```

   The example file uses `localhost` for these services, which is suitable for a host-run app, not for containers. The provider URLs in `.env.example` point to the supplied mock providers; change them if your provider endpoints differ.

3. Build and start the services:

   ```bash
   docker compose up --build -d
   ```

4. Apply the schema once to a fresh database. Compose currently does not apply migrations automatically:

   ```bash
   docker compose exec -T postgres psql -U postgres -d zohal < migrations/001_initial_schema.sql
   ```

5. Check service and dependency health:

   ```bash
   curl -i http://localhost:8000/health
   curl -i http://localhost:8000/health/database
   curl -i http://localhost:8000/health/redis
   curl -i http://localhost:8000/health/rabbitmq
   ```

Submit a request:

```bash
curl -i http://localhost:8000/v1/process \
  -H 'Content-Type: application/json' \
  -d '{"message":"hello","amount":150000,"currency":"IRR"}'
```

Successful requests return the selected provider's JSON response and include an `X-Request-ID` response header. Provider, admission, or dependency failures are reported with a non-2xx response. API logs are available with `docker compose logs -f api`; persistence consumer logs are available with `docker compose logs -f consumer`.

Stop the stack with `docker compose down`. To remove the database volume and its data as well, use `docker compose down -v`.

## Architecture and request workflow

```mermaid
flowchart TD
    C[Caller] --> API[FastAPI<br/>POST /v1/process]
    API --> ADM{Redis admission<br/>capacity available?}
    ADM -- No --> REJ[503 api_capacity_exceeded]
    ADM -- Yes --> RECEIVED[Publish request.received]
    RECEIVED --> RMQ[(RabbitMQ<br/>request_events)]

    RECEIVED --> ROUTER[Select provider<br/>latency, load, circuit state]
    ROUTER --> STATE[(Redis<br/>concurrency, rate limit, circuit breaker)]
    STATE --> ROUTER

    ROUTER --> A[Provider A]
    ROUTER --> B[Provider B]
    ROUTER --> D[Provider C]

    A --> RESULT{Provider call succeeded?}
    B --> RESULT
    D --> RESULT
    RESULT -- Retryable failure --> ROUTER
    RESULT -- Success --> COMPLETED[Publish request.completed]
    RESULT -- Attempts exhausted --> COMPLETED
    COMPLETED --> RMQ

    A --> RESPONSE[Return provider result]
    B --> RESPONSE
    D --> RESPONSE
    RESPONSE --> C
    REJ --> C

    RMQ --> CONSUMER[Consumer<br/>collect events into batches]
    CONSUMER --> WRITER[Transactional batch write]
    WRITER --> PG[(PostgreSQL<br/>requests, responses, attempts, processed_events)]
    WRITER -- Write failure --> RETRY[Delayed retry queues]
    RETRY --> RMQ
    RETRY -- Retries exhausted --> DLQ[(Dead Letter Queue)]
```

### Component responsibilities

- **FastAPI** accepts `POST /v1/process`, performs API admission control, and returns the upstream result.
- **Provider router** scores available providers using observed latency and in-flight work, and avoids providers whose circuit is open. Per-provider concurrency limits and optional requests-per-minute limits are checked before dispatch.
- **Redis** stores shared admission leases and provider state so multiple API worker processes use common limits.
- **RabbitMQ** receives `request.received` and `request.completed` events. A separate consumer batches events and writes them to PostgreSQL, with delayed retries and a dead-letter queue for failed persistence.
- **PostgreSQL** stores request payloads, final responses, provider attempts, and processed event IDs for idempotent event handling.
- **HTTPX** provides a shared asynchronous HTTP client with connection pooling for the upstream requests.

### Technology rationale

- **FastAPI and asyncio** keep the request path asynchronous while it waits on network-bound providers.
- **HTTPX** supplies async calls, connection reuse, and request timeouts.
- **Redis** provides low-latency, atomic coordination for admission, provider concurrency, rate limiting, and circuit state across API workers.
- **RabbitMQ** decouples persistence from request handling and supports durable delivery, batching, retries, and dead lettering.
- **PostgreSQL with JSONB** provides transactional relational records and flexible storage for variable request and provider payloads.
- **Docker Compose** makes the API and its supporting services reproducible with one local command.

## Tests

The current integration test writes to PostgreSQL, so start the stack, apply the migration, then run it inside the Compose network:

```bash
docker compose exec api pytest -q
```

Running this test directly on the host requires a host-reachable Postgres URL (usually `localhost`) and an initialized schema. The Compose service hostname `postgres` only resolves from containers on the Compose network.

## Load benchmarking

The Locust scenario in `tests/load/locustfile.py` continuously posts a small JSON body to `/v1/process`. Run the stack first and make sure the providers are reachable. Then install the project requirements in a host virtual environment and start a headless run, for example:

```bash
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
locust -f tests/load/locustfile.py \
  --host http://localhost:8000 \
  --headless -u 20 -r 2 -t 2m \
  --csv=results/locust
```

Create the output directory first with `mkdir -p results`. Locust reports throughput, average and percentile response times, and failures in its terminal summary; it also writes CSV files prefixed with `results/locust`. Record the run date, user count, ramp-up rate, duration, provider availability, and the reported RPS, average, P95, P99, and failure rate when comparing runs. The measured result is end-to-end: it includes provider latency and dependency overhead, not just API processing time.

No benchmark has been run as part of this repository, so this README does not claim measured throughput or latency results. The mock providers have variable and sometimes multi-second latency, which will influence the results substantially.

## Trade-offs and known bottlenecks

- **Provider latency sets request latency.** Calls are synchronous from the caller's perspective, and the upstreams can take hundreds of milliseconds or several seconds. The API does not return an early job receipt.
- **Concurrency limits bound throughput.** The configured provider maxima total 40 concurrent calls (A: 20, B: 10, C: 10), while API admission defaults to 100 active requests. These are safety defaults, not demonstrated capacity figures; tune them to provider quotas and measured behavior.
- **Provider rate limits are disabled by default.** Each provider RPM setting defaults to `0`, which means no RPM cap is enforced by this service. Set explicit values to protect upstream quota when required.
- **Event publishing remains on the response path.** The API waits for RabbitMQ confirms when it publishes both received and completed events. This improves delivery guarantees but adds latency and means a broker outage can prevent or fail a request.
- **Persistence is eventually consistent.** The API can return after publishing the completion event, before the consumer has committed it to PostgreSQL. Consumers should allow a short delay before querying stored results.
- **One consumer processes batches serially.** Batching reduces database round trips, but a single consumer can become a persistence bottleneck at high write rates. Scale consumers and database connections together, while preserving the database's capacity and event ordering needs.
- **Redis is on the dispatch path.** Provider selection and limits depend on Redis availability; Redis latency or failure can delay or prevent provider selection.
- **In-memory and process-local configuration is not a full production control plane.** Provider weights, retry policy, timeouts, worker counts, database pools, and queue prefetch need measurement and tuning. The current service has no benchmark evidence supporting the 1,000–10,000 RPS target in the task brief.
- **Operational metrics are limited.** Request IDs and application logs are present, but a metrics endpoint/dashboard and a published benchmark report still need to be added for sustained capacity validation.
