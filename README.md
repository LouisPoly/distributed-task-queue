# Distributed Task Processing Engine & Job Queue

**Tech Stack:** TypeScript, Node.js (Fastify), Redis (Priority Lists, Sorted Sets, Lua, Pub/Sub), PostgreSQL 16, WebSockets, React, Vite, Docker Compose, k6

---

## Overview

An asynchronous distributed task processing engine and real-time observability dashboard built with TypeScript, Redis, and PostgreSQL. Designed for sub-20 ms API ingestion, exactly-once idempotent job creation, atomic Redis token-bucket rate limiting, fault-tolerant worker pools, and Dead-Letter Queue (DLQ) replay.

### Key Features
* **Idempotent Ingestion API:** Guarantees exactly-once task creation via `Idempotency-Key` headers backed by PostgreSQL `ON CONFLICT (idempotency_key) DO NOTHING`.
* **Atomic Token-Bucket Rate Limiting:** Executes rate checks in a single Redis Lua script, returning `HTTP 429 Too Many Requests` with `Retry-After` and `X-RateLimit-*` headers.
* **Priority & Delayed Queues:** Routes jobs into Redis priority queues (`queue:high`, `queue:default`, `queue:low`) or `delayed_jobs` sorted sets (`ZADD`).
* **Fault-Tolerant Worker Fleet:** Two-phase claiming (`RPOPLPUSH`/`BRPOPLPUSH` into `active_processing`), distributed Redis job locks, TTL heartbeats with orphan reclamation, execution timeout watchdogs, and graceful `SIGTERM`/`SIGINT` draining.
* **Full-Jitter Exponential Backoff & DLQ:** Retries transient failures with bounded jittered backoff and isolates poison-pill tasks into `dead_letter_queue` with one-click replay endpoints.
* **Real-Time WebSocket Dashboard:** React observability UI streaming live throughput, p50/p95 latencies, worker heartbeats, color-coded job states, burst simulation, and DLQ replay over `/ws/telemetry`.

---

## Quickstart

### 1. Run Full Distributed Stack (PostgreSQL, Redis, 2× API, 3× Workers, Dashboard)
```bash
docker compose up --build
```
Open the dashboard at **`http://localhost:8080`**.

### 2. Run Unit & Integration Tests Locally
```bash
cd api && npm install && npm run build && npm test
cd ../worker && npm install && npm run build && npm test
cd ../dashboard && npm install && npm run build
```

### 3. Run k6 Load Test
```bash
k6 run load-tests/stress_test.js
```

---

## System Architecture

```mermaid
flowchart TD
    subgraph Client_Layer ["Client & Ingestion Layer"]
        PRODUCER["External Clients / Microservices"]
        UI_DASH["Real-Time Web Dashboard\n(React + Vite + Nginx)"]
    end

    subgraph API_Gateway ["API Gateway & Ingestion Cluster"]
        API["Fastify API Gateway\n(Node.js / TypeScript)"]
        RATE_LIMIT["Token Bucket Rate Limiter\n(Atomic Redis Lua Script)"]
    end

    subgraph Storage_Brokers ["Message Broker & Storage Layer"]
        REDIS_PENDING[("Redis Priority Queues & Delayed ZSET")]
        REDIS_ACTIVE[("Redis Active List, Locks & Heartbeats")]
        PG_DB[("PostgreSQL 16\n(jobs & dead_letter_queue)")]
    end

    subgraph Worker_Cluster ["Distributed Worker Fleet"]
        WORKER_1["Worker Node 1..N\n(Concurrent Task Runners)"]
    end

    subgraph Realtime_Telemetry ["Live Observability Service"]
        WS_HUB["WebSocket Hub (/ws/telemetry)\n+ Redis Pub/Sub"]
    end

    PRODUCER -- "POST /api/v1/jobs\n(Idempotency-Key)" --> API
    API -- "1. Verify Quota" --> RATE_LIMIT
    RATE_LIMIT -- "Allowed / 429" --> API
    API -- "2. Idempotent Insert" --> PG_DB
    API -- "3. Enqueue Job ID" --> REDIS_PENDING
    API -- "HTTP 202 Accepted" --> PRODUCER

    REDIS_PENDING -- "RPOPLPUSH / BRPOPLPUSH" --> WORKER_1
    WORKER_1 -- "Distributed Lock & Heartbeat" --> REDIS_ACTIVE
    WORKER_1 -- "Update State / DLQ" --> PG_DB
    WORKER_1 -. "Job Events" .-> WS_HUB
    WS_HUB -- "Live Telemetry Stream" --> UI_DASH
    UI_DASH -- "POST /api/v1/dlq/:id/replay" --> API
```

---

## Core Design Details

### Job State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /api/v1/jobs
    PENDING --> ACTIVE: Worker Claims & Acquires Lock
    ACTIVE --> COMPLETED: Success
    ACTIVE --> FAILED: Error / Timeout
    FAILED --> PENDING: Retry < Max (Jittered Backoff)
    FAILED --> DEAD_LETTER: Retries Exhausted
    DEAD_LETTER --> PENDING: Manual Replay (DLQ API)
    COMPLETED --> [*]
```

### API & WebSocket Endpoints

| Method & Path | Description |
| :--- | :--- |
| `POST /api/v1/jobs` | Enqueue a job with optional `Idempotency-Key`, `priority`, and `delayMs` |
| `POST /api/v1/jobs/burst` | Enqueue a configurable batch of jobs (`1..500`) for load testing |
| `GET /api/v1/jobs` / `:id` | Inspect recent jobs or query individual job status and latency |
| `GET /api/v1/dlq` | List failed jobs in the Dead-Letter Queue with error traces |
| `POST /api/v1/dlq/:id/replay` | Replay a single DLQ job back onto the active queue (`POST /api/v1/dlq/replay` for all) |
| `GET /api/v1/metrics` | Current throughput, p50/p95 latency, queue depths, and worker heartbeats |
| `WS /ws/telemetry` | Streams `job:*` events and 500 ms `metrics:snapshot` updates |

### Repository Layout

```text
distributed-task-queue/
├── docker-compose.yml
├── api/
│   ├── Dockerfile
│   ├── package.json
│   ├── src/
│   │   ├── db/           # PostgreSQL pool & schema.sql
│   │   ├── middleware/   # Atomic Redis Lua rate limiter & idempotency
│   │   ├── routes/       # jobs, dlq, metrics
│   │   └── services/     # JobService & WebSocket TelemetryHub
│   └── tests/
├── worker/
│   ├── Dockerfile
│   ├── package.json
│   ├── src/
│   │   ├── consumer.ts   # Priority claimer, scheduler, orphan scavenger
│   │   ├── lock.ts       # Redis NX/PX distributed locks & heartbeats
│   │   ├── retry.ts      # Bounded full-jitter exponential backoff
│   │   ├── dlq.ts        # Dead-letter isolation
│   │   └── processors/
│   └── tests/
├── dashboard/
│   ├── Dockerfile
│   ├── nginx.conf
│   └── src/              # React live chart, job stream & DLQ manager
└── load-tests/
    └── stress_test.js    # k6 ramp-up script (100 -> 1,000 VUs)
```
