import json
import time
import uuid
from typing import Any

import structlog
from django.utils import timezone

from workflow_engine import redis_client
from workflow_engine.handlers import dispatch_handler
from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus
from workflow_engine.templates import TemplateResolutionError, resolve_templates

logger = structlog.get_logger()

_STALE_MS = 30_000   # message idle > 30s = stuck worker
_MAX_DELIVERIES = 3  # after 3 attempts, dead-letter
_REAP_EVERY = 10     # check PEL every 10 seconds


def _claim_node(node_exec_id: str) -> bool:
    """Atomically claim a PENDING node. Returns True if this worker claimed it."""
    updated = NodeExecution.objects.filter(
        id=node_exec_id,
        status=WorkflowStatus.PENDING,
    ).update(status=WorkflowStatus.RUNNING, started_at=timezone.now())
    return updated > 0


def _get_execution_outputs(execution_id: str) -> dict[str, dict[str, Any]]:
    """Return {node_id: output_data} for all COMPLETED nodes in the execution."""
    rows = NodeExecution.objects.filter(
        execution_id=execution_id,
        status=WorkflowStatus.COMPLETED,
    ).values("node_id", "output_data")
    return {r["node_id"]: r["output_data"] or {} for r in rows}


def process_task(message: dict[str, str], worker_id: str) -> None:
    execution_id = message["execution_id"]
    node_id = message["node_id"]
    handler = message["handler"]
    config: dict[str, Any] = json.loads(message.get("config", "{}"))

    log = logger.bind(execution_id=execution_id, node_id=node_id, worker_id=worker_id)

    try:
        node_exec = NodeExecution.objects.select_related("execution").get(
            execution_id=execution_id, node_id=node_id
        )
    except NodeExecution.DoesNotExist:
        log.error("node_not_found")
        return

    if not _claim_node(str(node_exec.id)):
        log.info("node_already_claimed_skipping")
        return

    log.info("node_started")
    start = time.time()

    all_outputs = _get_execution_outputs(execution_id)

    try:
        resolved_config = resolve_templates(config, all_outputs)
    except TemplateResolutionError as exc:
        log.error("template_resolution_failed", error=str(exc))
        # NOTE: do NOT write terminal status here. The orchestrator is the sole
        # authority for COMPLETED/FAILED transitions (see orchestrator.process_completion),
        # which guards against duplicate/stale messages via `status != RUNNING`. If the
        # worker wrote FAILED itself, that guard would always skip and the workflow-level
        # status (and any fan-out bookkeeping) would never be updated.
        redis_client.publish_completion(execution_id, node_id, "FAILED", error=str(exc))
        return

    dag_json: dict[str, Any] = node_exec.execution.dag_json
    node_data = next(n for n in dag_json["nodes"] if n["id"] == node_id)
    direct_deps: set[str] = set(node_data.get("dependencies", []))
    parent_outputs = {k: v for k, v in all_outputs.items() if k in direct_deps}

    try:
        result = dispatch_handler(handler, config, resolved_config, parent_outputs)
    except Exception as exc:
        log.error("handler_failed", error=str(exc))
        # See note above: terminal status is owned by the orchestrator.
        redis_client.publish_completion(execution_id, node_id, "FAILED", error=str(exc))
        return

    try:
        # Persist resolved inputs for observability. Terminal status/output_data
        # are written by the orchestrator (single-writer rule).
        NodeExecution.objects.filter(id=node_exec.id).update(input_data=resolved_config)
        duration_ms = int((time.time() - start) * 1000)
        log.info("node_completed", duration_ms=duration_ms)
        redis_client.publish_completion(execution_id, node_id, "COMPLETED", output=result)
    except Exception as exc:
        # DB write or Redis publish failed after a successful handler execution.
        # Publish FAILED so the orchestrator can transition state; the result is
        # lost but the workflow is not permanently stuck.
        log.error("completion_publish_failed", error=str(exc))
        redis_client.publish_completion(execution_id, node_id, "FAILED", error=str(exc))


def _dead_letter(
    r: Any,
    stream: str,
    group: str,
    msg_id: str,
    fields: dict[str, str],
    delivery_count: int,
) -> None:
    """Move a message to workflow.dead_letters, mark node FAILED, ACK."""
    execution_id = fields.get("execution_id", "")
    node_id = fields.get("node_id", "")
    r.xadd(
        "workflow.dead_letters",
        {**fields, "original_stream": stream, "delivery_count": str(delivery_count)},
    )
    if execution_id and node_id:
        NodeExecution.objects.filter(
            execution_id=execution_id,
            node_id=node_id,
            status__in=[WorkflowStatus.PENDING, WorkflowStatus.RUNNING],
        ).update(
            status=WorkflowStatus.FAILED,
            error_message="Dead-lettered: exceeded max delivery attempts",
            completed_at=timezone.now(),
        )
        # This path bypasses the orchestrator's completion-event flow entirely (it acts
        # directly on a stuck *task* message, not a completion message), so the
        # workflow-level status must be marked FAILED here too — otherwise the
        # orchestrator would just skip the completion event below (node no longer RUNNING)
        # and the WorkflowExecution would be stuck RUNNING forever.
        WorkflowExecution.objects.filter(id=execution_id).update(status=WorkflowStatus.FAILED)
        redis_client.publish_completion(
            execution_id, node_id, "FAILED",
            error="Dead-lettered: exceeded max delivery attempts",
        )
    r.xack(stream, group, msg_id)
    logger.warning("message_dead_lettered", msg_id=msg_id, execution_id=execution_id, node_id=node_id)


def _reset_stuck_running_node(message: dict[str, str]) -> None:
    """Reset a RUNNING node back to PENDING so the reaper can re-claim it.
    Only called after xclaim confirms the message was idle > _STALE_MS — the
    original worker is definitively gone."""
    execution_id = message.get("execution_id", "")
    node_id = message.get("node_id", "")
    if execution_id and node_id:
        NodeExecution.objects.filter(
            execution_id=execution_id,
            node_id=node_id,
            status=WorkflowStatus.RUNNING,
        ).update(status=WorkflowStatus.PENDING, started_at=None)


def _reap_stale_tasks(r: Any, stream: str, group: str, worker_id: str) -> None:
    """Claim messages stuck in PEL > _STALE_MS. DLQ after _MAX_DELIVERIES, else reprocess."""
    try:
        pending = r.xpending_range(stream, group, min="-", max="+", count=100, idle=_STALE_MS)
    except Exception as exc:
        logger.warning("reap_xpending_failed", error=str(exc))
        return
    for entry in pending:
        msg_id: str = entry["message_id"]
        delivery_count: int = entry["times_delivered"]
        if delivery_count >= _MAX_DELIVERIES:
            msgs = r.xrange(stream, min=msg_id, max=msg_id)
            if msgs:
                _dead_letter(r, stream, group, msg_id, msgs[0][1], delivery_count)
            else:
                r.xack(stream, group, msg_id)  # already trimmed from stream
        else:
            claimed = r.xclaim(stream, group, worker_id, _STALE_MS, [msg_id])
            for claimed_id, claimed_msg in claimed:
                # Node may be stuck RUNNING (worker crashed after claim, before completion).
                # Reset to PENDING so _claim_node can re-acquire it.
                _reset_stuck_running_node(claimed_msg)
                try:
                    process_task(claimed_msg, worker_id)
                except Exception as exc:
                    logger.error("reclaimed_task_failed", error=str(exc), msg_id=claimed_id)
                finally:
                    r.xack(stream, group, claimed_id)


def run_worker_loop(worker_id: str) -> None:
    r = redis_client.get_redis()
    redis_client.ensure_consumer_groups()
    tasks_stream = "workflow.tasks"
    tasks_group = "workers"

    logger.info("worker_started", worker_id=worker_id)
    # NOTE: use time.monotonic() (not time.time()) for interval tracking. It's
    # immune to wall-clock adjustments and — importantly for tests — decoupled
    # from stdlib logging's LogRecord.created, which itself calls time.time()
    # and would otherwise silently eat entries when tests mock time.time().
    last_reap = time.monotonic()

    while True:
        try:
            results = r.xreadgroup(
                tasks_group,
                worker_id,
                {tasks_stream: ">"},
                count=1,
                block=1000,
            )
            if not results:
                if time.monotonic() - last_reap > _REAP_EVERY:
                    _reap_stale_tasks(r, tasks_stream, tasks_group, worker_id)
                    last_reap = time.monotonic()
                continue
            for _stream, messages in results:
                for msg_id, message in messages:
                    try:
                        process_task(message, worker_id)
                    except Exception as exc:
                        logger.error("task_processing_error", error=str(exc), msg_id=msg_id)
                    finally:
                        r.xack(tasks_stream, tasks_group, msg_id)
            if time.monotonic() - last_reap > _REAP_EVERY:
                _reap_stale_tasks(r, tasks_stream, tasks_group, worker_id)
                last_reap = time.monotonic()
        except Exception as exc:
            logger.error("worker_loop_error", error=str(exc))
            redis_client.reset()  # stale connection — force reconnect next iteration
            time.sleep(1)
