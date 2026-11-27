# Crashproof: local agent execution laboratory

A local-first, mock-workload execution engine for learning and testing durable coordination. The distributed version uses PostgreSQL, a transactional outbox, RabbitMQ, a weighted scheduler, a lease reaper, and worker processes. A separate HTTP mock provider enforces idempotency. This is a **research prototype**, not a public production service or a claim that one million tasks have been completed.

## Quickstart: PostgreSQL and RabbitMQ

Requires Docker with Compose and access to its image registry. All credentials below are local demo values.

```sh
make up-distributed
curl -s http://127.0.0.1:8080/v1/runs \
  -H 'Authorization: Bearer demo-token' \
  -H 'Idempotency-Key: first-run' -H 'Content-Type: application/json' \
  -d '{"query":"demo","steps":[{"type":"sleep","duration_ms":200},{"type":"fake_api"}]}'
# Replace RUN_ID with the returned run_id:
curl -s http://127.0.0.1:8080/v1/runs/RUN_ID -H 'Authorization: Bearer demo-token'
curl -s http://127.0.0.1:8080/v1/runs/RUN_ID/events -H 'Authorization: Bearer demo-token'
make down-distributed
```

`make observe-distributed` adds Prometheus at localhost:9090 and Grafana at localhost:3000 (`admin` / `local-demo-only`). `down-distributed` retains Docker volumes. See [the distributed design](docs/distributed.md) for configuration, guarantees, reproduction, and limitations. The Compose stack was started locally after correcting stale Docker Hub host entries; a 30-second, 12-submissions-per-second smoke run completed 360 of 360 synthetic tasks.

## Execution and safety

`POST /v1/runs` accepts `query`, `steps` (up to 20 `sleep`, `cpu`, or `fake_api` steps with `duration_ms`), `priority` (0–2), `timeout_seconds` (1–1800, including queue time), and `max_attempts` (1–10). A tenant-scoped `Idempotency-Key` is required. A per-tenant token bucket defaults to 100 new submissions per second with a burst of 1,000; throttled requests receive HTTP 429. Identical idempotent retries do not consume tokens. Poll `GET /v1/runs/{id}`; retrieve `/result`, `/events`, or `/effects`; request cancellation with `POST /v1/runs/{id}/cancel`. Cancellation cannot undo an already committed external action.

The scheduler reserves tenant capacity and writes an outbox event atomically. The relay publishes with confirms. Delivery and worker attempts may repeat; generation and lease checks fence stale database commits. Each mock effect has a stable operation ID; the mock provider deduplicates it in its own database. A terminal ambiguous effect becomes `NEEDS_RECONCILIATION`. This does not guarantee exactly-once effects for arbitrary providers. The HTTP adapter supports only the documented mock-compatible contract.

The server has demo credentials, no production authentication or TLS, and does not sandbox untrusted code. **Do not expose it publicly or run customer code with it.** Execution is synthetic; there is no LLM or arbitrary-code runtime. See [failure matrix](docs/failure-matrix.md).

## Test and experiment

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m unittest discover -s tests -v
```

The PostgreSQL tests skip unless `TEST_DATABASE_URL` is set. **They truncate all application tables in that database:** use a disposable database. For the broker and process-crash experiment, set `DATABASE_URL` and `QUEUE_URL` and run `.venv/bin/python experiments/distributed_e2e.py --load 100`. This creates a test tenant and queue; use disposable infrastructure. The existing [recorded result](results/distributed-e2e.json) is a short local run, not a throughput guarantee.

With a running API, `python3 benchmarks/sustained.py --rate 12 --duration 900` runs a 15-minute synthetic admission test and audits each accepted run after submission. The soak setting is `--rate 12 --duration 86400 --drain-timeout 3600`; it takes at least 24 hours and has **not been run**. Inspect dropped iterations, failures and pending work before drawing conclusions. The optional k6 script measures HTTP submission only.

An older dependency-free SQLite reference engine and its experiments remain available via `make demo`, `make chaos-worker`, `make chaos-payment`, and `make chaos-zombie`; they are distinct from the PostgreSQL engine. Results from one engine do not establish properties of the other.

## Current scope

The distributed engine has been exercised against local PostgreSQL and RabbitMQ, including a worker kill and a mock response dropped after commit. A [10,000-tenant dispatch-order experiment](results/fairness.json) compares the real scheduler with a FIFO order calculated from the synthetic insertion sequence; it does not measure task duration or latency. The project has not established a 24-hour completion rate, secure sandboxing, provider-specific integration, multi-node availability, or public-service readiness. Metrics, failure experiments, benchmarks, and operational controls remain incomplete compared with the full design brief. The [MIT license](LICENSE) applies to this project.

The fairness experiment uses an **empty disposable PostgreSQL database**: `DATABASE_URL=postgresql://... .venv/bin/python experiments/fairness.py --tenants 10000 --noisy-backlog 1000 --dispatches 100`. It seeds that database and does not delete its data.
