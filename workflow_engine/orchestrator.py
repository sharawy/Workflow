import json
import time
import uuid
from typing import Any

import structlog
from django.db import transaction
from django.db.models import F
from django.utils import timezone

from workflow_engine import redis_client
from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus

logger = structlog.get_logger()


def get_children(node_id: str, dag_json: dict[str, Any]) -> list[str]:
    """Return IDs of nodes whose dependencies include node_id."""
    return [
        n["id"]
        for n in dag_json["nodes"]
        if node_id in n.get("dependencies", [])
    ]


def decrement_and_check(execution_id: str, node_id: str) -> bool:
    """
    Atomically decrement remaining_deps for node_id.
    Returns True if it reached 0 — this caller should dispatch the node.
    WHERE remaining_deps > 0 prevents over-decrement under concurrency.
    """
    with transaction.atomic():
        updated = NodeExecution.objects.filter(
            execution_id=execution_id,
            node_id=node_id,
            remaining_deps__gt=0,
        ).update(remaining_deps=F("remaining_deps") - 1)

        if updated == 0:
            return False

        return NodeExecution.objects.filter(
            execution_id=execution_id,
            node_id=node_id,
            remaining_deps=0,
        ).exists()


def process_completion(message: dict[str, str]) -> None:
    execution_id = message["execution_id"]
    node_id = message["node_id"]
    status = message["status"]
    output: dict[str, Any] | None = (
        json.loads(message["output"]) if message.get("output") else None
    )
    error: str | None = message.get("error")

    log = logger.bind(execution_id=execution_id, node_id=node_id)

    try:
        node_exec = NodeExecution.objects.select_related("execution").get(
            execution_id=execution_id, node_id=node_id
        )
    except NodeExecution.DoesNotExist:
        log.error("node_not_found_in_completion")
        return

    update_fields: dict[str, Any] = {
        "status": WorkflowStatus(status),
        "completed_at": timezone.now(),
    }
    if output is not None:
        update_fields["output_data"] = output
    if error:
        update_fields["error_message"] = error

    # Atomic guard: UPDATE WHERE status=RUNNING ensures only the first concurrent
    # completion event for this node proceeds. A duplicate/stale event sees updated=0
    # and returns without double-decrementing remaining_deps or double-dispatching children.
    updated = NodeExecution.objects.filter(
        id=node_exec.id,
        status=WorkflowStatus.RUNNING,
    ).update(**update_fields)

    if updated == 0:
        log.info("skipping_non_running_completion")
        return

    log.info("node_status_updated", status=status)

    if status == "FAILED":
        WorkflowExecution.objects.filter(id=execution_id).update(
            status=WorkflowStatus.FAILED
        )
        log.error("workflow_failed_due_to_node", node_id=node_id)
        return

    dag_json: dict[str, Any] = node_exec.execution.dag_json
    for child_id in get_children(node_id, dag_json):
        if decrement_and_check(execution_id, child_id):
            child_data = next(n for n in dag_json["nodes"] if n["id"] == child_id)
            redis_client.publish_task(
                execution_id=execution_id,
                node_id=child_id,
                handler=child_data["handler"],
                config=child_data.get("config", {}),
            )
            log.info("node_dispatched", node_id=child_id)

    all_done = not NodeExecution.objects.filter(
        execution_id=execution_id
    ).exclude(status=WorkflowStatus.COMPLETED).exists()

    if all_done:
        WorkflowExecution.objects.filter(id=execution_id).update(
            status=WorkflowStatus.COMPLETED,
            completed_at=timezone.now(),
        )
        log.info("workflow_completed")


_STALE_MS = 30_000
_REAP_EVERY = 10


def _reap_stale_completions(r: Any, stream: str, group: str, orchestrator_id: str) -> None:
    """Reclaim completion messages stuck in PEL. Re-delivery is safe — orchestrator is idempotent."""
    try:
        pending = r.xpending_range(stream, group, min="-", max="+", count=100, idle=_STALE_MS)
    except Exception as exc:
        logger.warning("reap_xpending_failed", error=str(exc))
        return
    for entry in pending:
        msg_id: str = entry["message_id"]
        claimed = r.xclaim(stream, group, orchestrator_id, _STALE_MS, [msg_id])
        for claimed_id, claimed_msg in claimed:
            try:
                process_completion(claimed_msg)
            except Exception as exc:
                logger.error("reclaimed_completion_failed", error=str(exc), msg_id=claimed_id)
            finally:
                r.xack(stream, group, claimed_id)


def run_orchestrator_loop() -> None:
    orchestrator_id = f"orchestrator-{uuid.uuid4().hex[:8]}"
    r = redis_client.get_redis()
    redis_client.ensure_consumer_groups()
    completions_stream = "workflow.completions"
    completions_group = "orchestrators"

    logger.info("orchestrator_started", orchestrator_id=orchestrator_id)
    last_reap = time.time()

    while True:
        try:
            results = r.xreadgroup(
                completions_group,
                orchestrator_id,
                {completions_stream: ">"},
                count=1,
                block=1000,
            )
            if not results:
                if time.time() - last_reap > _REAP_EVERY:
                    _reap_stale_completions(r, completions_stream, completions_group, orchestrator_id)
                    last_reap = time.time()
                continue
            for _stream, messages in results:
                for msg_id, message in messages:
                    try:
                        process_completion(message)
                    except Exception as exc:
                        logger.error(
                            "completion_processing_error",
                            error=str(exc),
                            msg_id=msg_id,
                        )
                    finally:
                        r.xack(completions_stream, completions_group, msg_id)
            if time.time() - last_reap > _REAP_EVERY:
                _reap_stale_completions(r, completions_stream, completions_group, orchestrator_id)
                last_reap = time.time()
        except Exception as exc:
            logger.error("orchestrator_loop_error", error=str(exc))
            redis_client.reset()  # stale connection — force reconnect next iteration
            time.sleep(1)
