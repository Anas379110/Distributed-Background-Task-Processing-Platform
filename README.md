# Distributed Background Task Processing Platform

A background task service: submit tasks over a REST API, workers run them by priority, failed tasks retry with exponential backoff, and tasks that run out of retries land in a dead-letter queue you can inspect and requeue.

**Live:** https://distributed-background-task-processing.onrender.com/ (free Render instance: sleeps after 15 minutes idle and takes about a minute to wake; the disk resets, so SQLite data and in-memory rooms do not persist).

## What it does
- Priority queues: high, normal, low. A single worker always takes the highest-priority ready task first (covered by a test).
- Retries: up to `max_retries` (0-10), delay doubles on each attempt.
- Dead-letter queue: `GET /dlq`, `POST /tasks/{id}/requeue`.
- Monitoring: `GET /stats`, `GET /tasks?status=...`, and a live dashboard at `/`.
- Persistence: task state is written to SQLite; finished and dead tasks survive a restart, and unfinished ones are requeued on start.
- Task types: echo, sleep, flaky, fail, sum.

## Measured
- 10,000 echo tasks processed by 8 worker threads in about 0.3 s on a local machine (test `test_throughput_10000_tasks_processed`). This is an in-process engine, so it measures this design, not a multi-node cluster.

## Limits
- Workers run as threads inside one process. There is no Celery, Redis or PostgreSQL in this version.
- The hosted free instance has an ephemeral disk and sleeps when idle, so state may reset.

## Run
```
docker compose up --build        # http://localhost:8080
pip install -r requirements-dev.txt && python -m pytest -q
```

## Stack
Python, FastAPI, SQLite, Docker, GitHub Actions (tests and a container smoke test), Render.

## Future development
- Redis-backed queue and separate worker processes for horizontal scale.
- PostgreSQL storage, scheduled tasks, per-task timeouts, and authentication.
