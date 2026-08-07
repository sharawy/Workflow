# Workflow Engine

> Event-driven DAG workflow orchestration — submit a JSON graph, get parallel execution, live status, and reliable delivery.

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![Django](https://img.shields.io/badge/Django-4.2-092E20?logo=django&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Streams-DC382D?logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Tests](https://img.shields.io/badge/Tests-90%20passing-brightgreen?logo=pytest)
![Coverage](https://img.shields.io/badge/Coverage-95%25-brightgreen?logo=pytest)
![License](https://img.shields.io/badge/License-MIT-yellow)

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [API Reference](#api-reference)
- [DAG Format](#dag-format)
- [Template Syntax](#template-syntax)
- [Handlers](#handlers)
- [Testing](#testing)
- [Core Scenarios](#core-scenarios)
- [Design Decisions](#design-decisions)

---

## Overview

**Workflow Engine** accepts JSON workflow definitions as Directed Acyclic Graphs (DAGs), validates them, and orchestrates distributed execution across worker processes using Redis Streams as the message broker and PostgreSQL for durable state.

Key properties:

| Property | Implementation |
|---|---|
| **Parallel execution** | Independent branches dispatched simultaneously |
| **Fan-in** | Atomic PostgreSQL decrement — race-condition-safe |
| **Idempotency** | `UPDATE WHERE status=PENDING` claim guard on every task |
| **No message loss** | Redis Streams PEL reaper + dead-letter stream |
| **Targeted retry** | Failed node + descendants only — siblings untouched |
| **Single writer** | Orchestrator owns all terminal state transitions |

---

## Architecture

![Architecture and data flow](docs/architecture.png)

```
                        ┌─────────────────────────────────┐
         HTTP           │      Django API  (port 8000)    │
Client ──────────────►  │  POST /workflows  (submit)      │
                        │  POST /trigger    (start)       │
                        └────────┬─────────────┬──────────┘
                     write rows  │             │ publish root nodes on trigger
                                 ▼             ▼
                        ┌────────────┐  ┌─────────────────────┐
                        │ PostgreSQL │  │   Redis Stream       │
                        │            │  │   workflow.tasks     │◄──────────────┐
                        │ Workflow   │  └──────────┬──────────┘               │
                        │ Execution  │             │ XREADGROUP               │
                        │ Node       │             ▼                          │ XADD ready
                        │ Execution  │  ┌──────────────────────┐             │ children
                        │            │  │    Worker × N        │             │
                        │            │◄─│  write input_data    │             │
                        │            │  └──────────┬───────────┘             │
                        │            │             │ publish completion       │
                        │            │             ▼                          │
                        │            │  ┌─────────────────────┐              │
                        │            │  │   Redis Stream       │              │
                        │            │  │ workflow.completions │              │
                        │            │  └──────────┬──────────┘              │
                        │            │             │ XREADGROUP               │
                        │            │             ▼                          │
                        │            │  ┌──────────────────────┐             │
                        │            │◄►│   Orchestrator       │─────────────┘
                        └────────────┘  │  UPDATE remaining_deps│
                                        │  single writer for    │
                                        │  terminal status      │
                                        └──────────┬────────────┘
                                                   │ max retries exceeded
                                                   ▼
                                        ┌─────────────────────┐
                                        │   Redis Stream       │
                                        │ workflow.dead_letters│
                                        └─────────────────────┘
```

**Single writer rule:** the orchestrator is the *only* component that writes `COMPLETED`/`FAILED` to `NodeExecution`. Workers publish completion events — they never touch terminal state. This keeps fan-in bookkeeping (`remaining_deps`) correct under concurrent delivery.

---

## Quick Start

```bash
cp .env.example .env
docker-compose up --build
```

API at `http://localhost:8000` · Swagger UI at `http://localhost:8000/api/docs`

Scale workers:
```bash
docker-compose up --build --scale worker=3
```

---

## API Reference

| Method | Path | Description |
|---|---|---|
| `GET` | `/workflows` | List executions (paginated, `?page=1&page_size=20`) |
| `POST` | `/workflows` | Submit workflow DAG → returns `execution_id` |
| `POST` | `/workflows/trigger/:id` | Start execution — publishes root nodes to task stream |
| `GET` | `/workflows/:id` | Full execution status + per-node states |
| `GET` | `/workflows/:id/results` | Aggregated node outputs (post-completion) |
| `POST` | `/workflows/:id/retry/:node_id` | Reset failed node + descendants, re-dispatch |
| `GET` | `/health` | Postgres + Redis connectivity — `{"status":"ok"}` |

### Interactive Docs

| Path | Description |
|---|---|
| `/api/docs` | Swagger UI |
| `/api/redoc` | ReDoc |
| `/api/schema` | Raw OpenAPI 3 schema (YAML) |

---

## DAG Format

```json
{
  "name": "My Workflow",
  "dag": {
    "nodes": [
      {
        "id": "fetch_data",
        "handler": "call_external_service",
        "dependencies": [],
        "config": { "url": "https://api.example.com/data" }
      },
      {
        "id": "summarise",
        "handler": "llm",
        "dependencies": ["fetch_data"],
        "config": { "prompt": "Summarise: {{ fetch_data.data }}" }
      },
      {
        "id": "done",
        "handler": "output",
        "dependencies": ["summarise"]
      }
    ]
  }
}
```

**Validation on submit:**
- All dependency IDs must reference existing nodes → `400`
- No cycles (DFS detection) → `400` with cycle path
- At least one root node (no dependencies) → `400`

---

## Template Syntax

Node configs support `{{ node_id.output_key }}` references resolved at dispatch time:

```json
{ "prompt": "User: {{ get_user.name }}, Posts: {{ get_posts.count }}" }
```

- References are replaced with the actual output values of completed upstream nodes
- Missing node or key → node immediately marked `FAILED` (hard-fail, no retry)

---

## Handlers

| Handler | Behaviour |
|---|---|
| `input` | Pass-through — returns `{"status": "received"}` |
| `output` | Aggregates direct parent outputs → `{"aggregated": {"node_id": output, ...}}` |
| `call_external_service` | Mocked HTTP call — sleeps 1–2s, returns `{"status": 200, "data": {...}}` |
| `llm` | Mocked LLM — sleeps 1–2s, returns `{"response": "Mock LLM output for: <prompt>"}` |

---

## Testing

### Unit tests — no infrastructure needed

```bash
poetry install
poetry run pytest -v
```

Runs **32 tests** against an in-memory SQLite database with mocked Redis. Covers:

| Module | Scenarios |
|---|---|
| `test_dag.py` | Valid DAG, fan-out, cycle detection, missing deps, isolated cycle islands |
| `test_templates.py` | Substitution, nested JSON, missing node/key hard-fail, multi-template strings |
| `test_orchestrator.py` | Fan-in counter, race condition (B+C→D), duplicate completion skip, workflow completion, failure propagation |
| `test_worker.py` | Idempotency claim guard, template failure path, handler dispatch, stuck-`RUNNING` reaper recovery, dead-letter after max deliveries |
| `test_api.py` | Paginated list, page navigation, response shape (no node detail in list view) |

### Integration tests — full stack

```bash
docker-compose up -d --build
poetry run pytest -m integration -v
docker-compose down
```

Exercises the live stack over HTTP. Covers: health check, Swagger/schema endpoints, linear DAG end-to-end, fan-out/fan-in parallel branches, template data passing, failed-node retry, DAG validation errors, duplicate-trigger rejection, 404 handling, and paginated listing.

---

## Core Scenarios

### Scenario A — Linear: A → B → C

```bash
# Submit
curl -X POST http://localhost:8000/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Linear Pipeline",
    "dag": { "nodes": [
      {"id": "A", "handler": "input",    "dependencies": []},
      {"id": "B", "handler": "llm",      "dependencies": ["A"], "config": {"prompt": "Process: {{ A.status }}"}},
      {"id": "C", "handler": "output",   "dependencies": ["B"]}
    ]}
  }'

curl -X POST http://localhost:8000/workflows/trigger/<execution_id>
curl http://localhost:8000/workflows/<execution_id>/results
```

### Scenario B — Fan-Out / Fan-In: input → [get_user, get_posts, get_comments] → output

```bash
curl -X POST http://localhost:8000/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Parallel API Fetcher",
    "dag": { "nodes": [
      {"id": "input",        "handler": "input",                "dependencies": []},
      {"id": "get_user",     "handler": "call_external_service","dependencies": ["input"], "config": {"url": "http://api/users"}},
      {"id": "get_posts",    "handler": "call_external_service","dependencies": ["input"], "config": {"url": "http://api/posts"}},
      {"id": "get_comments", "handler": "call_external_service","dependencies": ["input"], "config": {"url": "http://api/comments"}},
      {"id": "output",       "handler": "output",               "dependencies": ["get_user","get_posts","get_comments"]}
    ]}
  }'
```

`get_user`, `get_posts`, `get_comments` are dispatched simultaneously. `output` waits for all three via the atomic `remaining_deps` counter.

### Scenario C — Targeted Retry

```bash
# After a node fails:
curl -X POST http://localhost:8000/workflows/<execution_id>/retry/get_user
# Resets get_user + its descendants only. Completed siblings are untouched.
```

---

## Design Decisions

See [`DESIGN.md`](DESIGN.md) for full rationale. Quick summary:

| Decision | Why |
|---|---|
| Two Redis Streams (`tasks` / `completions`) | Clean separation — workers are dumb executors, orchestrator owns state |
| Atomic Postgres decrement for fan-in | One SQL statement eliminates the race condition without application locks |
| Single orchestrator instance | Avoids distributed locking on the fan-in counter |
| PEL reaper + dead-letter stream | No message ever lost — stuck workers reclaimed after 30s, max-retry exceeded → `workflow.dead_letters` |
| `UPDATE WHERE status=PENDING` claim | Idempotency without a distributed lock |
