# Workflow Engine — Design Spec
**Date:** 2026-08-03  
**Status:** Approved

---

## 1. Problem Statement

Build a production-grade Event-Driven Workflow Orchestration Engine that:
- Accepts JSON-based DAG workflow definitions
- Validates graph integrity (cycle detection, structure)
- Orchestrates task execution across distributed workers
- Supports parallel execution of independent branches
- Passes data between nodes via template syntax `{{ node_id.output_key }}`
- Manages asynchronous task lifecycles via a message broker
- Supports targeted retry of failed nodes and their descendants

API endpoints respond synchronously (acknowledge receipt); execution happens asynchronously in the background.

---

## 2. Stack

| Concern | Choice | Reason |
|---|---|---|
| Language | Python 3.10+ with full type hints | Required |
| Framework | Django + Django REST Framework | Required |
| Message broker | Redis Streams | Lightweight, no extra infrastructure vs Kafka |
| State store | PostgreSQL | Durable, atomic operations for fan-in |
| Package manager | Poetry | Deterministic lockfile |
| Containerisation | Docker + Docker Compose | Single `docker-compose up` to start everything |
| Testing | pytest + pytest-django | Unit tests only, no infrastructure required |
| Logging | structlog (JSON output) | Structured, correlation-ID-capable |

---

## 3. Architecture

```
┌──────────────┐   HTTP    ┌─────────────────────────────────────┐
│   Client     │ ────────► │  Django API  (DRF, port 8000)       │
└──────────────┘           └──────────────┬──────────────────────┘
                                          │ read/write
                                          ▼
                           ┌─────────────────────────────────────┐
                           │          PostgreSQL                  │
                           │  WorkflowExecution, NodeExecution   │
                           └───────────┬─────────────────────────┘
                                       │ read/write
                           ┌───────────┴─────────────────────────┐
                           │      Orchestrator Service            │
                           │  (manage.py run_orchestrator)        │
                           │  Reads  ← Redis Stream: completions  │
                           │  Writes → Redis Stream: tasks        │
                           │  Atomic fan-in via Postgres UPDATE   │
                           └───────────────┬─────────────────────┘
                                           │
                         ┌─────────────────▼────────────────────┐
                         │           Redis Streams               │
                         │   Stream: workflow.tasks              │
                         │   Stream: workflow.completions        │
                         └──────────────────┬────────────────────┘
                                            │
                           ┌───────────────┬┴──────────────────┐
                           ▼               ▼                    ▼
                      ┌─────────┐   ┌─────────┐          ┌─────────┐
                      │Worker-1 │   │Worker-2 │  ...     │Worker-N │
                      │(generic)│   │(generic)│          │(generic)│
                      └─────────┘   └─────────┘          └─────────┘
```

**Single Docker image, three roles.** The same image runs as `api`, `orchestrator`, or `worker` depending on the `command:` override in docker-compose.

---

## 4. Data Models

### WorkflowExecution
```
id              UUID PK          execution_id returned to client
name            VARCHAR
dag_json        JSONB            raw submitted DAG — source of truth for graph traversal
status          ENUM             PENDING | RUNNING | COMPLETED | FAILED
created_at      TIMESTAMPTZ
triggered_at    TIMESTAMPTZ?
completed_at    TIMESTAMPTZ?
```

### NodeExecution
```
id              UUID PK
execution       FK → WorkflowExecution
node_id         VARCHAR          matches "id" field in dag_json
handler         VARCHAR          call_external_service | llm | input | output
config          JSONB            node-level config (e.g. {"url": "..."})
status          ENUM             PENDING | RUNNING | COMPLETED | FAILED
remaining_deps  INTEGER          fan-in counter; init = len(dependencies)
input_data      JSONB?           resolved inputs written at dispatch time
output_data     JSONB?           result written by worker on completion
error_message   TEXT?
attempt_count   INTEGER DEFAULT 0
started_at      TIMESTAMPTZ?
completed_at    TIMESTAMPTZ?
```

**Invariants:**
- `remaining_deps = 0` → node is dispatchable
- Root nodes initialised with `remaining_deps = 0`
- No separate WorkflowDefinition table — DAG lives in `dag_json` on WorkflowExecution
- Targeted retry: reset failed node + all forward descendants to `PENDING`, null `output_data`, recalculate `remaining_deps`, increment `attempt_count`

---

## 5. API Endpoints

| Method | Path | Description | Response |
|---|---|---|---|
| `POST` | `/workflows` | Validate DAG, persist rows | `201 {"execution_id": "..."}` |
| `POST` | `/workflows/trigger/:id` | Mark RUNNING, publish root nodes | `202 {"status": "triggered"}` |
| `GET` | `/workflows/:id` | Execution + node status snapshot | `200 {...}` |
| `GET` | `/workflows/:id/results` | Aggregated `output_data` of all nodes | `200 {...}` |
| `POST` | `/workflows/:id/retry/:node_id` | Reset failed node + descendants, re-publish | `202` |
| `GET` | `/health` | Ping Postgres + Redis | `200 {"status": "ok", ...}` |

### DAG Validation (on POST /workflows)
1. All `dependency` IDs reference an existing node — else `400`
2. Cycle detection via DFS (visited + in-stack sets) — else `400 {"error": "cycle detected: A → B → A"}`
3. At least one root node (no dependencies) exists — else `400`

---

## 6. Orchestrator Logic

Runs as a blocking Redis Streams consumer group (`XREADGROUP`). Processes one completion event at a time — serial processing of the completions stream provides natural fan-in serialisation.

```
loop:
  messages = XREADGROUP workflow.completions (blocking, timeout=1s)
  for each message:
    node_exec = DB.get(node_execution_id from message)
    if node_exec.status != RUNNING:
      ACK and skip  # idempotency — duplicate message
    mark node COMPLETED, write output_data, set completed_at
    for each child_id of node_exec.node_id (from dag_json):
      updated = UPDATE node_execution
                SET remaining_deps = remaining_deps - 1
                WHERE execution_id = X AND node_id = child_id
                  AND remaining_deps > 0
                RETURNING remaining_deps
      if updated.remaining_deps == 0:
        XADD workflow.tasks {execution_id, node_id, handler, config}
    if all NodeExecutions for this execution are COMPLETED:
      mark WorkflowExecution COMPLETED
    ACK message
```

**Fan-in race condition (Scenario C):** If B and C complete simultaneously, two messages arrive on the completions stream. The orchestrator processes them serially (one consumer per group). Even with multiple orchestrator instances, the `UPDATE remaining_deps ... WHERE remaining_deps > 0 RETURNING remaining_deps` is atomic — only the transaction that returns `0` dispatches D. No application-level locking needed.

---

## 7. Worker Logic

Runs as a blocking Redis Streams consumer group (`XREADGROUP`). Multiple instances share the same consumer group — Redis distributes messages across them.

```
loop:
  message = XREADGROUP workflow.tasks (blocking)
  claimed = UPDATE node_execution
            SET status = 'RUNNING', started_at = NOW()
            WHERE id = X AND status = 'PENDING'
            RETURNING id
  if not claimed:
    ACK and skip  # idempotency — already picked up by another worker
  resolved_inputs = resolve_templates(node.config, execution outputs from DB)
  if resolution fails:
    publish {node_id, execution_id, status: FAILED, error: "..."} to completions
    ACK
    continue
  result = dispatch_handler(node.handler, resolved_inputs)
  publish {node_id, execution_id, status: COMPLETED, output: result} to completions
  ACK message
```

### Handlers (mocked)
| Handler | Behaviour |
|---|---|
| `call_external_service` | `time.sleep(uniform(1, 2))` → `{"status": 200, "data": {"mock": true, "url": config.url}}` |
| `llm` | `time.sleep(uniform(1, 2))` → `{"response": f"Mock LLM output for: {resolved_prompt}"}` |
| `input` | Immediate pass-through → `{"status": "received"}` |
| `output` | Collects all parent outputs from DB → `{"aggregated": {parent_id: output, ...}}` |

---

## 8. Template Resolution

Syntax: `{{ node_id.output_key }}`  
Regex: `\{\{\s*(\w+)\.(\w+)\s*\}\}`

Resolution steps:
1. Find all template placeholders in node `config` (recursive JSON walk)
2. For each `(node_id, output_key)`: look up `NodeExecution.output_data[output_key]` where `node_id` matches and `execution_id` matches
3. If referenced node is not `COMPLETED` or key is missing → **hard-fail** the current node (publish FAILED to completions)
4. Substitute all placeholders, return resolved config dict

---

## 9. Non-Functional Requirements

| NFR | Implementation |
|---|---|
| **Idempotency** | Worker claims node with atomic `UPDATE WHERE status=PENDING`. Orchestrator skips non-RUNNING completions. |
| **Crash recovery** | All state in Postgres. Redis Streams consumer groups re-deliver un-ACKed messages after worker restart. |
| **Horizontal scale** | Workers scale via `--scale worker=N`. Orchestrator single-instance (avoids distributed lock on fan-in counter). |
| **Startup ordering** | Postgres + Redis expose Docker healthchecks; all services use `depends_on: condition: service_healthy`. |
| **API latency** | Synchronous endpoints only touch Postgres — target < 200ms. |
| **Targeted retry** | `POST /workflows/:id/retry/:node_id` resets failed node + forward descendants in a single DB transaction, re-publishes to task stream. |

---

## 10. Observability

### Structured Logging (structlog, JSON)
Every log line includes:
```json
{
  "timestamp": "2026-08-03T10:00:00Z",
  "level": "info",
  "service": "worker",
  "execution_id": "abc-123",
  "node_id": "get_user",
  "event": "node_completed",
  "duration_ms": 1243
}
```
`execution_id` + `node_id` are bound into the structlog context at the start of each task — all downstream log calls inherit them automatically.

### Health Endpoint
`GET /health` checks Postgres (`SELECT 1`) and Redis (`PING`) connectivity:
```json
{"status": "ok", "postgres": "ok", "redis": "ok"}
```

---

## 11. Docker

### Dockerfile (multi-stage, python:3.10-slim)
- Stage 1: install Poetry, export requirements, install deps into `/install`
- Stage 2: copy `/install` + app code only — no Poetry, no build tools in final image

### docker-compose.yml services
```
postgres     official postgres:15, healthcheck: pg_isready
redis        official redis:7-alpine, healthcheck: redis-cli ping
api          ./  command: python manage.py runserver 0.0.0.0:8000  ports: 8000:8000
orchestrator ./  command: python manage.py run_orchestrator
worker       ./  command: python manage.py run_worker
             scale with: docker-compose up --scale worker=3
```

All app services share a single `.env` file for `DATABASE_URL`, `REDIS_URL`, `DJANGO_SECRET_KEY`, `DEBUG`.

---

## 12. Project Layout

```
workflow/
├── manage.py
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── config/                        Django settings package
│   ├── settings.py
│   └── urls.py
├── workflow_engine/               Django app
│   ├── models.py                  WorkflowExecution, NodeExecution, enums
│   ├── serializers.py             DRF serializers
│   ├── views.py                   API endpoint logic
│   ├── urls.py
│   ├── dag.py                     DAG validation + cycle detection
│   ├── templates.py               {{ }} resolver
│   ├── orchestrator.py            Orchestrator event loop logic
│   ├── worker.py                  Worker event loop logic
│   ├── handlers.py                Mocked handlers
│   ├── redis_client.py            Redis connection + stream helpers
│   └── management/
│       └── commands/
│           ├── run_orchestrator.py
│           └── run_worker.py
└── tests/
    ├── test_dag.py                cycle detection, structure validation, root node check
    ├── test_templates.py          resolution, hard-fail on missing node/key
    ├── test_orchestrator.py       state transitions, fan-in counter, race condition
    └── test_worker.py             idempotency guard, handler dispatch, template failure path
```

---

## 13. Test Coverage (unit tests, no infrastructure)

| File | Scenarios |
|---|---|
| `test_dag.py` | Valid DAG passes; cycle A→B→A rejected; missing dependency node rejected; no root node rejected; single node DAG |
| `test_templates.py` | Simple substitution; nested JSON substitution; missing node hard-fails; missing key hard-fails; no templates passes through unchanged |
| `test_orchestrator.py` | Root nodes dispatched on trigger; node completion decrements remaining_deps; fan-in: child dispatched only when last parent completes; workflow marked COMPLETED when all nodes done; duplicate completion message skipped |
| `test_worker.py` | Second claim on RUNNING node skipped; FAILED status published on template error; correct handler called per node type; output written to DB on success |

---

## 14. Example Payload Flow

Given the provided `Parallel API Fetcher` payload:
1. `POST /workflows` → validates DAG (input has 0 deps, get_user/get_posts/get_comments depend on input, output depends on all three) → `execution_id`
2. `POST /workflows/trigger/:id` → `input` published to tasks (remaining_deps=0)
3. Worker executes `input` → publishes completion
4. Orchestrator receives completion → decrements get_user(0), get_posts(0), get_comments(0) → all three published to tasks simultaneously
5. Three workers pick them up in parallel → each sleeps 1-2s → each publishes completion
6. Orchestrator receives each completion → decrements `output.remaining_deps`: 3→2→1→0 → `output` dispatched
7. `output` handler aggregates all three results → publishes completion
8. Orchestrator marks `WorkflowExecution` COMPLETED
