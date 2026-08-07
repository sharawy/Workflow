# Design Decisions

## Architecture Choice: Pure Event-Driven with Two Redis Streams

Two streams: `workflow.tasks` (orchestrator → workers) and `workflow.completions` (workers → orchestrator). The orchestrator is a blocking `XREADGROUP` consumer loop. No polling.

Rejected approaches:
- **Polling orchestrator**: simple but adds latency and wastes DB reads even when idle
- **Worker-driven fan-in**: workers dispatch children themselves, leaking orchestration logic into workers and violating the spec's "Orchestrator Service" requirement

## Fan-In Race Condition (Scenario C)

The core challenge: if B and C both complete at the same millisecond, D must be dispatched exactly once.

**Solution:** PostgreSQL atomic decrement with guard:
```sql
UPDATE node_executions
SET remaining_deps = remaining_deps - 1
WHERE execution_id = X AND node_id = D AND remaining_deps > 0
```
Only the transaction that decrements from 1→0 dispatches D. The `WHERE remaining_deps > 0` guard prevents double-dispatch — the second concurrent transaction sees `remaining_deps = 0` and gets `updated_count = 0`, returning False. No application-level locking, no Redis SETNX. One SQL statement.

## Idempotency

**Workers:** `UPDATE node_execution SET status='RUNNING' WHERE id=X AND status='PENDING'` — atomic claim. If nothing updated, another worker already claimed it; skip.

**Orchestrator:** Checks `node_exec.status != RUNNING` before processing a completion. Duplicate messages (Redis Streams re-delivery after crash) are silently skipped.

## Targeted Retry

When a node fails, only that node and its forward descendants need rerunning. Completed siblings are not disturbed.

Reset logic: for each node in `{failed_node} ∪ descendants(failed_node)`, set `remaining_deps = count of direct deps that are also in the reset set`. Deps that are NOT in the reset set are already COMPLETED, so they count as 0. The failed node itself has `remaining_deps = 0` (its deps are all done), so it's re-published immediately. Descendants are re-dispatched by the orchestrator as normal.

## Single Orchestrator Instance

The fan-in counter approach works safely with one orchestrator consuming the completions stream serially. Multiple instances would require distributed locking on the decrement step. The single-instance constraint trades theoretical throughput for correctness simplicity.

**Ceiling and upgrade path:** if completions exceed ~10k/sec, shard by `execution_id` hash across multiple orchestrator consumer group members, each owning a partition.

## State in PostgreSQL, Transport in Redis

All authoritative state lives in PostgreSQL (node status, outputs, remaining_deps). Redis Streams are pure transport — messages are ephemeral. If Redis is wiped, the system can recover by re-reading DB state and re-publishing pending tasks. If a worker crashes mid-task, the un-ACKed message is re-delivered by Redis consumer groups; the idempotency guard prevents double-execution.

## Trade-offs

| Decision | Trade-off |
|---|---|
| SQLite for tests | `select_for_update` not enforced in SQLite, but unit tests don't test concurrency — they test logic. PostgreSQL enforces row locking in production. |
| No Prometheus/Grafana | Structured JSON logs with `execution_id` correlation cover observability for this scope. Add when there's an SLA to instrument. |
| No message retry on repeated failure | Failed nodes stay FAILED in DB. The explicit retry endpoint gives operators control. Auto-retry with backoff can be added per-handler if needed. |
| Django `runserver` in docker-compose | Acceptable for a challenge submission. Replace with `gunicorn` for production. |
