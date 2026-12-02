# distributed-task-processing-platform

<a href="https://github.com/felzov/distributed-task-processing-platform/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/felzov/distributed-task-processing-platform/actions/workflows/ci.yml/badge.svg?branch=main"></a>

A background-job system built to make failure behaviour explicit: an HTTP API saves jobs in
PostgreSQL, a dispatcher publishes them to RabbitMQ, and separate workers run them with bounded
retries, so slow work stays out of the request path and every failure is recorded.

> **Status: all ten planned phases are done.** A portfolio project that runs on one machine
> with Docker Compose. It has not been used in production or load-tested, and it has no
> authentication. It has one job type, `notification.send`, whose provider is a fake that records
> each notification in PostgreSQL.

**Stack:** Python 3.12+, FastAPI, Pydantic v2, SQLAlchemy 2 (async, asyncpg), PostgreSQL 18,
Alembic, RabbitMQ 4 (aio-pika), pytest, Ruff, mypy, uv, Docker Compose, GitHub Actions.

## Documentation

| Page | What it covers |
|------|----------------|
| [Delivery guarantees](docs/delivery-guarantees.md) | What a `202` means, what is and is not guaranteed, and the tests behind each promise |
| [Failure modes](docs/failure-modes.md) | Each failure path (duplicates, crashes, retry exhaustion, bad input, outages, stuck jobs), what happens, and its tests |
| [API](docs/api.md) | Submitting a job with an `Idempotency-Key`, reading it, its attempts, and the failed-jobs list |
| [Operations](docs/operations.md) | Running, configuring, stopping and watching the processes; recovery, dead letters, logs, probes |
| [Development](docs/development.md) | Setup, tests, migrations and CI |
| [Scope and roadmap](docs/scope.md) | The MVP, its non-goals, and the ten phases the ADRs refer to |
| [Known limitations](docs/limitations.md) | Everything the project does not do, grouped by theme |
| [Decisions](docs/adr/README.md) | Eight ADRs |

## Architecture

```mermaid
flowchart LR
    Client -->|POST /jobs, GET /jobs/id| API[FastAPI API]
    API -->|insert job, read status| DB[(PostgreSQL<br/>source of truth)]
    Dispatcher -->|poll due jobs<br/>SKIP LOCKED| DB
    Dispatcher -->|publish job_id| MQ[RabbitMQ]
    MQ -->|deliver job_id| Worker
    Worker -->|claim, record result| DB
```

- The API only writes to PostgreSQL. A `202` response means the job is **saved**, not that it was
  published ([ADR 0002](docs/adr/0002-dual-write-strategy.md)).
- Messages carry only the job ID. Workers read the job from PostgreSQL.
- Delivery is at-least-once. Workers claim a job with an atomic conditional update, so a duplicate
  message cannot claim a job that is already claimed. Each claim holds a lease; jobs of crashed
  workers are recovered when the lease expires, and a stale worker's late result is rejected
  ([ADR 0001](docs/adr/0001-job-lifecycle.md)).
- The three processes run separately (`make run`, `make dispatcher`, `make worker`). Integration
  tests take jobs through all of them, and some failure-path tests run the dispatcher and the
  workers as real processes that are killed, cut off from the broker or fed bad messages
  ([failure modes](docs/failure-modes.md)).

## What it guarantees

In short ([full list, with tests](docs/delivery-guarantees.md)):

- A `202` means the job is saved in PostgreSQL. It is published at least once while a dispatcher
  runs and the broker is reachable. A crashed worker's job is recovered once its lease expires,
  and a lost message once the jobs queue has no ready messages.
- Delivery is at least once. A conditional claim lets each attempt be claimed once, and a fenced
  final update rejects a stale worker's result. A handler can still run more than once for one
  job.
- A job is claimed at most `max_attempts` times, and every attempt is recorded. Only failures a
  retry might fix are retried, with exponential backoff and full jitter (an expired lease is
  retried at once).
- `succeeded` and `failed` are final. Messages the worker cannot parse, and messages redelivered
  past the delivery limit (20), go to a dead-letter queue.
- Not guaranteed: exactly-once execution, that a failed job had no side effect, order, deadlines,
  or that every job ends.

## Getting started

Requires Docker with Compose, [uv](https://docs.astral.sh/uv/) (it installs Python 3.12) and GNU
Make.

```bash
cp .env.example .env          # then replace every change-me with a local password
make install                  # create .venv and install locked dependencies
make up                       # start PostgreSQL (127.0.0.1:5432) and RabbitMQ (127.0.0.1:5672)
make db-migrate               # apply migrations to the development database
make run                      # the API on 127.0.0.1:8000 (docs at /docs); its own terminal
make dispatcher               # publish saved jobs to RabbitMQ until Ctrl-C; its own terminal
make worker                   # run published jobs until Ctrl-C; its own terminal
make check                    # lint, format check, mypy --strict, unit tests
make test-integration         # tests against task_platform_test and the local RabbitMQ
```

## Try it

With `make up` and `make db-migrate` done, start each process in a terminal of its own:
`make run`, `make dispatcher` and `make worker`. Then, from a fourth:

```bash
curl -s -i -X POST http://127.0.0.1:8000/jobs -H 'Content-Type: application/json' \
  -d '{"type": "notification.send", "payload_version": 1,
       "payload": {"recipient": "max@example.com", "subject": "Hi", "body": "Hello"}}'
```

```http
HTTP/1.1 202 Accepted
location: /jobs/741c1437-9a8f-4490-8668-b4be15ff3a69

{"id":"741c1437-9a8f-4490-8668-b4be15ff3a69","status":"queued"}
```

The job is saved, not yet run (other response headers are left out above). Read it back with its
ID once the dispatcher's next poll (it pauses `DISPATCH_POLL_INTERVAL_S`, 1 s by default, between
polls) has published it and the worker has run it:

```bash
id=741c1437-9a8f-4490-8668-b4be15ff3a69   # the ID from your response
curl -s http://127.0.0.1:8000/jobs/$id
curl -s http://127.0.0.1:8000/jobs/$id/attempts
```

```json
{"id":"741c1437-…","type":"notification.send","payload_version":1,"status":"succeeded",
 "attempts":1,"max_attempts":5,"available_at":"…","created_at":"…","updated_at":"…",
 "result":{"provider":"fake","notification_id":"14903861-…"},"failure":null}
{"attempts":[{"attempt":1,"started_at":"…","finished_at":"…","outcome":"succeeded","failure":null}]}
```

A payload that does not match the schema is refused and nothing is saved:

```bash
curl -s -X POST http://127.0.0.1:8000/jobs -H 'Content-Type: application/json' \
  -d '{"type": "notification.send", "payload_version": 1, "payload": {"recipient": "max@example.com"}}'
```

```json
{"error":{"code":"invalid_payload","message":"payload does not match the schema for this job type",
 "details":["subject: missing","body: missing"]}}
```

The interactive API docs are at http://127.0.0.1:8000/docs. To see jobs wait for a worker, stop
the worker, submit a job (it stays `queued`), then start the worker again. The failure paths and
the tests that show them are in [docs/failure-modes.md](docs/failure-modes.md);
`make test-integration` runs them.

## License

[MIT](LICENSE)
