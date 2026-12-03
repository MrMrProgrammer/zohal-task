# Load testing without local limits

Set `BENCHMARK_UNLIMITED=true` to disable API admission, provider concurrency and rate limits, and provider circuit breakers for the benchmark.

If PostgreSQL, Redis, and RabbitMQ are running locally and `.env` uses `localhost`, start the API on the host.

```bash
BENCHMARK_UNLIMITED=true uvicorn app.main:app --workers 4
```

To run the entire stack in Docker Compose, use `postgres`, `redis`, and `rabbitmq` as the respective service hosts in `.env`.

```bash
BENCHMARK_UNLIMITED=true docker compose up -d
```

Run the same Locust workload in both modes and compare requests per second, failure rate, and response times.

```bash
locust -f tests/load/locustfile.py --headless --host http://localhost:8000 -u 100 -r 10 -t 60s
```

Provider responses such as HTTP 429 and 5xx still use the usual fallback behavior.

Restart the API with `BENCHMARK_UNLIMITED=false` to restore the default limits.
