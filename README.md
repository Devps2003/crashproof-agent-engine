<div align="center">

# CRASHPROOF

### An agent execution engine you can break, inspect, and run locally.

**PostgreSQL · RabbitMQ · Durable steps · Tenant-aware scheduling · Chaos experiments**

[Read the design blog](https://dev-notekeep.vercel.app/designing-for-1-million-ai-agent-tasks) · [Start locally](#quickstart) · [Explore the architecture](#architecture) · [See the evidence](#measured-results) · [Replay the experiments](#reproduce-the-experiments) · [Read the guarantees](#guarantees--boundaries)

![Animated architecture showing the path from API through PostgreSQL, scheduler, RabbitMQ, workers, and a mock provider. A recovery path shows lease expiry, a new generation, checkpoints, and deduplicated mock effects.](docs/media/architecture.gif)

<sub>Local-first infrastructure lab · Synthetic workloads · No paid APIs</sub>

</div>

---

> [!IMPORTANT]
> **Design target ≠ verified throughput.** One million tasks/day is the scenario this project explores—not a capacity claim. The 24-hour run was interrupted, and its 11 timeouts and journal/database discrepancy remain unresolved. This is an open-source research prototype, not a public execution service.

## The problem

An agent may run for seconds or minutes. During that time, its worker can die, a message can arrive twice, a lease can expire while an old worker is still alive, or an external service can commit an action while its response is lost.

Crashproof turns those failure boundaries into a runnable local system. Submit a synthetic multi-step workflow, follow its progress, terminate a worker, and inspect the records left behind. The database is authoritative; the queue is a dispatch mechanism; a mock provider gives effects stable operation IDs.

📖 **Read the full design walkthrough:** [Designing for 1 Million AI Agent Tasks](https://dev-notekeep.vercel.app/designing-for-1-million-ai-agent-tasks).

[![Article preview: Designing for 1 Million AI Agent Tasks a Day](https://dev-notekeep.vercel.app/og/designing-for-1-million-ai-agent-tasks.png)](https://dev-notekeep.vercel.app/designing-for-1-million-ai-agent-tasks)

**Why one million?** It averages about **11.6 arrivals/second**. That arithmetic does not prove a system can sustain the workload: execution time, concurrency, retries, provider capacity, and durable writes all matter.

## At a glance

| Capability | Mechanism in the distributed engine |
| --- | --- |
| Durable acceptance | PostgreSQL transaction; tenant-scoped submission idempotency |
| Scheduling | Weighted virtual-finish selection, priorities within a tenant, concurrency reservations |
| Reliable dispatch | Transactional outbox, durable RabbitMQ messages, publisher confirms |
| Crash recovery | Leases, reaper, new ownership generation, durable step checkpoints |
| Duplicate protection | Conditional claims and a separately persisted idempotent mock provider |
| Flow control | Per-tenant queue cap and database-backed submission token bucket |
| Inspection | Run status, events, effects, Prometheus metrics, optional Grafana |

<details>
<summary><strong>What actually runs?</strong></summary>

Workflows are synthetic: `sleep`, `cpu`, and `fake_api` steps. There is no real model inference or untrusted-code sandbox. The repository also contains an older SQLite engine; its experiments are labeled separately and do not validate the PostgreSQL/RabbitMQ implementation.

</details>

## Measured results

These are recorded local synthetic experiments, not independent production benchmarks. See each artifact for the exact conditions and limitations.

| Experiment | Observed result | Scope & evidence |
| --- | --- | --- |
| **30-second baseline** | **360/360** succeeded; **0** dropped; API acceptance p95 **20.02 ms** | Target: 12 submissions/s. macOS ARM64; Python 3.9.6; load generator placement not recorded. [JSON](results/compose-baseline-30s.json) |
| **Crash + lost response** | Run recovered after worker termination; **1** provider effect; **100/100** additional HTTP runs succeeded | Local PostgreSQL, RabbitMQ, separate processes, mock provider. [Timeline & JSON](results/distributed-e2e.json) |
| **10,000-tenant ordering** | In the first 100 dispatches, **99** went to small tenants; calculated FIFO: **0** | Equal-cost dispatch order, not a second FIFO engine, execution-latency benchmark, or starvation proof. [JSON](results/fairness.json) |
| **Interrupted soak** | Journal: **385,197** acknowledgements. Later DB audit: **385,198** runs: **385,187** succeeded, **11** timed out. | Intended 24 hours at 12/s; stopped before completion or final audit. One-run discrepancy and interruption cause unresolved. [Audit summary](results/soak-interrupted-audit.json) |
| **10,000-task crash test** | **10,000/10,000** succeeded in that experiment | **SQLite reference engine**, in-process admission; not evidence for the distributed engine. [JSON](results/worker.json) |

The interrupted soak's first-to-last database creation timestamps span roughly **11 hours 15 minutes**. That span does not establish uninterrupted load or a sustained completion rate. The journal, DB query, timeouts, and interruption still need reconciliation; no one-million-completed-tasks claim follows from them.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|idempotency key| A[API]
    A -->|accept run| P[(PostgreSQL)]
    P --> S[Weighted scheduler]
    S -->|reservation + outbox| P
    P --> O[Outbox relay]
    O -->|publisher confirms| Q[RabbitMQ]
    Q --> W[Workers]
    W -->|lease + checkpoint| P
    W -->|stable operation key| M[Idempotent mock provider]
    R[Lease reaper] -->|recover expired work| P
    P -.->|metrics| G[Prometheus / Grafana]
```

1. **Accept:** The API stores the run and acceptance event before acknowledging it. Reusing a tenant/key with the same request returns the same run.
2. **Schedule:** A tenant-aware scheduler reserves capacity, assigns a generation, and records dispatch intent in the same database transaction.
3. **Deliver:** A relay publishes the intent to RabbitMQ. A crash around publication may duplicate a message; the database claim decides who owns the run.
4. **Execute:** A worker acknowledges after claiming, renews its lease, and checkpoints completed steps. The reaper recovers expired ownership.
5. **Protect effects:** A durable intent precedes the mock provider call. A retry reuses the operation key. If a terminal outcome remains ambiguous, the engine records `NEEDS_RECONCILIATION`.

[Design details and configuration →](docs/distributed.md) · [Failure matrix →](docs/failure-matrix.md)

## Quickstart

**Requirements:** Docker Desktop or another running Docker engine with Compose, `make`, and `curl`. Docker must be able to pull images. Commands below use **local demo credentials** and bind the API to localhost.

```bash
git clone https://github.com/Devps2003/crashproof-agent-engine.git
cd crashproof-agent-engine
make up-distributed
```

Wait until the API responds:

```bash
curl -s http://127.0.0.1:8080/health
# {"status": "ok"}
```

Submit a workflow. Use a **new idempotency key** for a different request:

```bash
curl -s http://127.0.0.1:8080/v1/runs \
  -H 'Authorization: Bearer demo-token' \
  -H 'Idempotency-Key: quickstart-1' \
  -H 'Content-Type: application/json' \
  -d '{"query":"test recovery","steps":[{"type":"sleep","duration_ms":200},{"type":"fake_api"}]}'
```

Copy the returned `run_id` and inspect its state and history:

```bash
RUN_ID='replace-with-returned-run-id'
curl -s "http://127.0.0.1:8080/v1/runs/$RUN_ID" -H 'Authorization: Bearer demo-token'
curl -s "http://127.0.0.1:8080/v1/runs/$RUN_ID/events" -H 'Authorization: Bearer demo-token'
curl -s "http://127.0.0.1:8080/v1/runs/$RUN_ID/effects" -H 'Authorization: Bearer demo-token'
```

Request cancellation with `POST /v1/runs/$RUN_ID/cancel`; retrieve the result from `/result` after success. A cancellation request cannot undo an already committed external effect.

```bash
make observe-distributed   # optional: Prometheus :9090; Grafana :3000
make down-distributed      # stop services; persistent volumes are retained
```

Grafana's local demo login is `admin` / `local-demo-only`. Metrics and demo credentials are **not suitable for public exposure**.

## Reproduce the experiments

### 1 · A short wall-clock throughput run

With the distributed stack running and Python 3 installed:

```bash
python3 benchmarks/sustained.py \
  --rate 12 --duration 30 --drain-timeout 180 \
  --output results/my-baseline.json
```

The generator submits synthetic tasks over real time, then polls acknowledged runs for terminal outcomes. Check the summary **and** its accompanying `.jsonl` submission journal: dropped iterations, errors, pending work, and failures invalidate a clean-run claim. This small test is not evidence of 24-hour performance.

For the intended 24-hour workload, use `--duration 86400 --drain-timeout 3600`; it takes at least a day and creates substantial persistent data. Keep the machine awake and account for disk use. **No successful 24-hour run is recorded in this repository.**

### 2 · Crash a worker and lose a provider response

The integration experiment starts its own API, scheduler, relay, reaper, workers, and mock provider; it needs reachable PostgreSQL and RabbitMQ. It creates a test tenant and a uniquely named queue. Use **disposable infrastructure**; do not point it at production. With the Compose stack running, create an isolated database and execute it inside a one-off container on the Compose network. The demo stack must not share the experiment database:

```bash
REPLAY_DB="crashproof_replay_$(date +%s)"
docker compose -f compose.distributed.yml exec -T postgres \
  createdb -U crashproof "$REPLAY_DB"
docker compose -f compose.distributed.yml run --rm --no-deps \
  -e "DATABASE_URL=postgresql://crashproof:crashproof@postgres:5432/$REPLAY_DB" \
  -v "$PWD:/workspace" -w /workspace \
  api python experiments/distributed_e2e.py --load 100
# Delete only the disposable database created above when finished:
docker compose -f compose.distributed.yml exec -T postgres \
  dropdb -U crashproof "$REPLAY_DB"
```

The script kills the owning worker after a checkpoint, lets a replacement recover the run, and has the mock provider drop the first response after committing. It checks for a successful terminal state and one provider effect. It writes `results/distributed-e2e.json`, replacing the existing result at that path; copy the original first if you want to preserve it.

### 3 · Run the tests

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m unittest discover -s tests -v
```

PostgreSQL integration tests **skip** unless `TEST_DATABASE_URL` is set. **Those tests truncate application tables in that database.** Point them only at a disposable database. They include duplicate claims, quota races, expired-lease fencing, outbox retry, and cancellation/completion races. See the [CI workflow](.github/workflows/ci.yml) for the service setup.

<details>
<summary><strong>More experiments: fairness, k6, and the SQLite reference</strong></summary>

- `experiments/fairness.py` seeds an **empty disposable PostgreSQL database** with tenants and compares actual scheduler selections with a FIFO order calculated from insertion order. It does not clean up the data. See [design notes](docs/distributed.md).
- `benchmarks/k6/submit.js` measures HTTP admission; independently audit completion and k6 dropped iterations.
- `make demo`, `make chaos-worker`, `make chaos-payment`, and `make chaos-zombie` exercise the separate SQLite reference engine. Do not mix their results with the distributed engine's evidence.

</details>

## Guarantees & boundaries

| What this implementation aims to preserve | Important boundary |
| --- | --- |
| One logical submission per tenant/idempotency key and request | Requires durable PostgreSQL state and clients to reuse the key |
| One **current** database ownership generation | An expired worker may still physically run; fencing protects conditional database commits |
| Completed step checkpoints survive a worker process crash | Work inside an unfinished step can repeat |
| Mock provider effects are deduplicated by stable operation ID | An arbitrary third-party API may not support idempotency or outcome lookup |
| Cancellation is durable and cooperative | Cancellation is not rollback and does not erase prior effects |
| Tenant admission and concurrency are bounded by configured policies | This is not a complete provider-aware budget or resource-cost scheduler |

**Not implemented or not established:** secure arbitrary-code execution, real LLM agents, automatic reconciliation/compensation for unknown third-party outcomes, production identity/TLS, multi-host failover, full tracing, and a verified 24-hour million-task result. The provider adapter speaks the documented mock-compatible HTTP contract; a queue URL must be RabbitMQ-compatible AMQP, not an arbitrary queue service.

## Project map

```text
distributed/        PostgreSQL engine, scheduler, relay, reaper, worker, API
platform_app/       SQLite reference engine and independent mock provider
experiments/        Failure-injection and fairness experiments
benchmarks/         Sustained HTTP and optional k6 workloads
observability/      Prometheus and Grafana configuration
results/            Recorded experiment artifacts
docs/               Design decisions, failure matrix, architecture animation
tests/              Unit, HTTP, and PostgreSQL integration tests
```

---

<div align="center">

**Build it. Break it. Measure what actually happened.**

[Read the design](docs/distributed.md) · [Inspect the results](results/) · [MIT License](LICENSE)

</div>
