import json
import pytest
from unittest.mock import MagicMock, patch


@pytest.mark.django_db
def test_worker_skips_already_running_node(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.worker import process_task

    execution = WorkflowExecution.objects.create(
        name="test",
        dag_json={"nodes": [{"id": "A", "handler": "input", "dependencies": []}]},
        status=WorkflowStatus.RUNNING,
    )
    NodeExecution.objects.create(
        execution=execution,
        node_id="A",
        handler="input",
        status=WorkflowStatus.RUNNING,
        remaining_deps=0,
    )

    mock_publish = mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    process_task(
        {"execution_id": str(execution.id), "node_id": "A", "handler": "input", "config": "{}"},
        worker_id="w1",
    )

    mock_publish.assert_not_called()


@pytest.mark.django_db
def test_worker_publishes_failed_on_template_error(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.worker import process_task

    execution = WorkflowExecution.objects.create(
        name="test",
        dag_json={"nodes": [{"id": "A", "handler": "llm", "dependencies": []}]},
        status=WorkflowStatus.RUNNING,
    )
    NodeExecution.objects.create(
        execution=execution,
        node_id="A",
        handler="llm",
        status=WorkflowStatus.PENDING,
        config={"prompt": "{{ missing.key }}"},
        remaining_deps=0,
    )

    mock_publish = mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    process_task(
        {
            "execution_id": str(execution.id),
            "node_id": "A",
            "handler": "llm",
            "config": json.dumps({"prompt": "{{ missing.key }}"}),
        },
        worker_id="w1",
    )

    mock_publish.assert_called_once()
    # publish_completion(execution_id, node_id, status, ...) — status is 3rd positional arg
    assert mock_publish.call_args[0][2] == "FAILED"


@pytest.mark.django_db
def test_worker_calls_correct_handler(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.worker import process_task

    execution = WorkflowExecution.objects.create(
        name="test",
        dag_json={"nodes": [{"id": "A", "handler": "input", "dependencies": []}]},
        status=WorkflowStatus.RUNNING,
    )
    NodeExecution.objects.create(
        execution=execution,
        node_id="A",
        handler="input",
        status=WorkflowStatus.PENDING,
        remaining_deps=0,
    )

    mock_dispatch = mocker.patch(
        "workflow_engine.worker.dispatch_handler",
        return_value={"status": "received"},
    )
    mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    process_task(
        {"execution_id": str(execution.id), "node_id": "A", "handler": "input", "config": "{}"},
        worker_id="w1",
    )

    mock_dispatch.assert_called_once()
    assert mock_dispatch.call_args[0][0] == "input"


@pytest.mark.django_db
def test_worker_writes_output_to_db(mocker: MagicMock) -> None:
    """Worker persists resolved inputs and publishes the completion event, but does NOT
    write terminal status/output_data itself — that's the orchestrator's job (single
    writer for terminal state; see orchestrator.process_completion)."""
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.worker import process_task

    execution = WorkflowExecution.objects.create(
        name="test",
        dag_json={"nodes": [{"id": "A", "handler": "input", "dependencies": []}]},
        status=WorkflowStatus.RUNNING,
    )
    NodeExecution.objects.create(
        execution=execution,
        node_id="A",
        handler="input",
        status=WorkflowStatus.PENDING,
        remaining_deps=0,
    )

    mocker.patch(
        "workflow_engine.worker.dispatch_handler",
        return_value={"status": "received"},
    )
    mock_publish = mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    process_task(
        {"execution_id": str(execution.id), "node_id": "A", "handler": "input", "config": "{}"},
        worker_id="w1",
    )

    node = NodeExecution.objects.get(execution=execution, node_id="A")
    assert node.status == WorkflowStatus.RUNNING
    assert node.input_data == {}
    assert node.output_data is None

    mock_publish.assert_called_once_with(
        str(execution.id), "A", "COMPLETED", output={"status": "received"}
    )



@pytest.mark.django_db
def test_reaper_reclaims_stuck_running_node(mocker: MagicMock) -> None:
    """Node stuck in RUNNING (worker crashed post-claim) must be reset to PENDING
    so the reaper can re-execute it — not silently skipped forever."""
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.worker import _reap_stale_tasks, _STALE_MS

    execution = WorkflowExecution.objects.create(
        name="stuck-test",
        dag_json={"nodes": [{"id": "A", "handler": "input", "dependencies": []}]},
        status=WorkflowStatus.RUNNING,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input",
        status=WorkflowStatus.RUNNING,  # crashed worker left it here
        remaining_deps=0,
    )

    msg_id = "1000000000001-0"
    mock_r = MagicMock()
    mock_r.xpending_range.return_value = [
        {"message_id": msg_id, "times_delivered": 1,
         "name": "dead-worker", "time_since_delivered": 60_000},
    ]
    mock_r.xclaim.return_value = [
        (msg_id, {"execution_id": str(execution.id), "node_id": "A",
                  "handler": "input", "config": "{}"}),
    ]

    mocker.patch("workflow_engine.worker.dispatch_handler", return_value={"status": "received"})
    mock_publish = mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    _reap_stale_tasks(mock_r, "workflow.tasks", "workers", "reaper")

    # Worker publishes COMPLETED event (orchestrator writes the terminal DB status).
    # The key check: the node was re-executed, not silently skipped.
    mock_publish.assert_called_once()
    assert mock_publish.call_args[0][2] == "COMPLETED"


@pytest.mark.django_db
def test_stale_task_exceeding_max_deliveries_is_dead_lettered(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.worker import _reap_stale_tasks, _MAX_DELIVERIES

    execution = WorkflowExecution.objects.create(
        name="stale-test",
        dag_json={"nodes": [{"id": "A", "handler": "input", "dependencies": []}]},
        status=WorkflowStatus.RUNNING,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input",
        status=WorkflowStatus.RUNNING, remaining_deps=0,
    )

    msg_id = "1000000000000-0"
    mock_r = MagicMock()
    mock_r.xpending_range.return_value = [
        {"message_id": msg_id, "times_delivered": _MAX_DELIVERIES,
         "name": "dead-worker", "time_since_delivered": 60_000},
    ]
    mock_r.xrange.return_value = [
        (msg_id, {"execution_id": str(execution.id), "node_id": "A",
                  "handler": "input", "config": "{}"}),
    ]

    mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    _reap_stale_tasks(mock_r, "workflow.tasks", "workers", "reaper")

    # message written to dead_letters stream
    mock_r.xadd.assert_called_once()
    assert mock_r.xadd.call_args[0][0] == "workflow.dead_letters"
    # original message ACKed
    mock_r.xack.assert_called_once_with("workflow.tasks", "workers", msg_id)
    # node marked FAILED
    node = NodeExecution.objects.get(execution=execution, node_id="A")
    assert node.status == WorkflowStatus.FAILED


@pytest.mark.django_db
def test_stale_task_already_trimmed_from_stream_is_just_acked(mocker: MagicMock) -> None:
    """xrange returns nothing (message already trimmed) — must still ACK, no crash."""
    from workflow_engine.worker import _reap_stale_tasks, _MAX_DELIVERIES

    msg_id = "1000000000004-0"
    mock_r = MagicMock()
    mock_r.xpending_range.return_value = [
        {"message_id": msg_id, "times_delivered": _MAX_DELIVERIES,
         "name": "dead-worker", "time_since_delivered": 60_000},
    ]
    mock_r.xrange.return_value = []

    _reap_stale_tasks(mock_r, "workflow.tasks", "workers", "reaper")

    mock_r.xadd.assert_not_called()
    mock_r.xack.assert_called_once_with("workflow.tasks", "workers", msg_id)


def test_reap_stale_tasks_handles_xpending_failure() -> None:
    from workflow_engine.worker import _reap_stale_tasks

    mock_r = MagicMock()
    mock_r.xpending_range.side_effect = Exception("redis down")

    # Should not raise.
    _reap_stale_tasks(mock_r, "workflow.tasks", "workers", "reaper")
    mock_r.xclaim.assert_not_called()


@pytest.mark.django_db
def test_reap_stale_tasks_logs_error_on_reclaimed_task_failure(mocker: MagicMock) -> None:
    from workflow_engine.worker import _reap_stale_tasks

    msg_id = "1000000000005-0"
    mock_r = MagicMock()
    mock_r.xpending_range.return_value = [
        {"message_id": msg_id, "times_delivered": 1,
         "name": "dead-worker", "time_since_delivered": 60_000},
    ]
    mock_r.xclaim.return_value = [
        (msg_id, {
            "execution_id": "00000000-0000-0000-0000-000000000000",
            "node_id": "A", "handler": "input", "config": "{}",
        }),
    ]

    # process_task will raise NodeExecution.DoesNotExist internally, but that's
    # already caught inside process_task itself (logged, returns None) — so
    # simulate a harder failure by patching process_task directly.
    mocker.patch("workflow_engine.worker.process_task", side_effect=Exception("boom"))

    _reap_stale_tasks(mock_r, "workflow.tasks", "workers", "reaper")

    mock_r.xack.assert_called_once_with("workflow.tasks", "workers", msg_id)


@pytest.mark.django_db
def test_process_task_logs_and_returns_when_node_not_found(mocker: MagicMock) -> None:
    from workflow_engine.worker import process_task

    mock_publish = mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    process_task(
        {
            "execution_id": "00000000-0000-0000-0000-000000000000",
            "node_id": "ghost",
            "handler": "input",
            "config": "{}",
        },
        worker_id="w1",
    )

    mock_publish.assert_not_called()


@pytest.mark.django_db
def test_process_task_publishes_failed_when_handler_raises(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.worker import process_task

    execution = WorkflowExecution.objects.create(
        name="test",
        dag_json={"nodes": [{"id": "A", "handler": "input", "dependencies": []}]},
        status=WorkflowStatus.RUNNING,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input",
        status=WorkflowStatus.PENDING, remaining_deps=0,
    )

    mocker.patch(
        "workflow_engine.worker.dispatch_handler", side_effect=Exception("handler exploded")
    )
    mock_publish = mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    process_task(
        {"execution_id": str(execution.id), "node_id": "A", "handler": "input", "config": "{}"},
        worker_id="w1",
    )

    mock_publish.assert_called_once()
    assert mock_publish.call_args[0][2] == "FAILED"


# --------------------------------------------------------------------------
# run_worker_loop — one iteration, then stop
# --------------------------------------------------------------------------

class _StopLoop(BaseException):
    """Escapes the infinite `while True` loop without being swallowed by the
    loop's own `except Exception` handlers."""


@pytest.mark.django_db
def test_run_worker_loop_processes_one_message_then_stops(mocker: MagicMock) -> None:
    from workflow_engine import worker

    mock_r = MagicMock()
    task_msg = {"execution_id": "exec-1", "node_id": "A", "handler": "input", "config": "{}"}
    mock_r.xreadgroup.side_effect = [
        [("workflow.tasks", [("1-0", task_msg)])],
        _StopLoop(),
    ]

    mocker.patch("workflow_engine.worker.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.worker.redis_client.ensure_consumer_groups")
    mock_process = mocker.patch("workflow_engine.worker.process_task")

    with pytest.raises(_StopLoop):
        worker.run_worker_loop("w1")

    mock_process.assert_called_once_with(task_msg, "w1")
    mock_r.xack.assert_called_once_with("workflow.tasks", "workers", "1-0")


@pytest.mark.django_db
def test_run_worker_loop_handles_processing_exception(mocker: MagicMock) -> None:
    from workflow_engine import worker

    mock_r = MagicMock()
    task_msg = {"execution_id": "e", "node_id": "A", "handler": "input", "config": "{}"}
    mock_r.xreadgroup.side_effect = [
        [("workflow.tasks", [("1-0", task_msg)])],
        _StopLoop(),
    ]

    mocker.patch("workflow_engine.worker.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.worker.redis_client.ensure_consumer_groups")
    mocker.patch("workflow_engine.worker.process_task", side_effect=Exception("boom"))

    with pytest.raises(_StopLoop):
        worker.run_worker_loop("w1")

    mock_r.xack.assert_called_once_with("workflow.tasks", "workers", "1-0")


@pytest.mark.django_db
def test_run_worker_loop_outer_exception_sleeps_and_continues(mocker: MagicMock) -> None:
    from workflow_engine import worker

    mock_r = MagicMock()
    mock_r.xreadgroup.side_effect = Exception("connection lost")
    mocker.patch("workflow_engine.worker.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.worker.redis_client.ensure_consumer_groups")
    mock_sleep = mocker.patch("workflow_engine.worker.time.sleep", side_effect=_StopLoop())

    with pytest.raises(_StopLoop):
        worker.run_worker_loop("w1")

    mock_sleep.assert_called_once_with(1)


@pytest.mark.django_db
def test_run_worker_loop_reaps_when_idle_past_interval(mocker: MagicMock) -> None:
    from workflow_engine import worker

    mock_r = MagicMock()
    mock_r.xpending_range.return_value = []
    mock_r.xreadgroup.side_effect = [[], _StopLoop()]

    mocker.patch("workflow_engine.worker.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.worker.redis_client.ensure_consumer_groups")
    mocker.patch("workflow_engine.worker.time.monotonic", side_effect=[0, 100, 100])
    mock_reap = mocker.patch("workflow_engine.worker._reap_stale_tasks")

    with pytest.raises(_StopLoop):
        worker.run_worker_loop("w1")

    mock_reap.assert_called_once()


@pytest.mark.django_db
def test_run_worker_loop_reaps_after_processing_past_interval(mocker: MagicMock) -> None:
    from workflow_engine import worker

    mock_r = MagicMock()
    mock_r.xpending_range.return_value = []
    task_msg = {"execution_id": "exec-1", "node_id": "A", "handler": "input", "config": "{}"}
    mock_r.xreadgroup.side_effect = [
        [("workflow.tasks", [("1-0", task_msg)])],
        _StopLoop(),
    ]

    mocker.patch("workflow_engine.worker.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.worker.redis_client.ensure_consumer_groups")
    mocker.patch("workflow_engine.worker.process_task")
    mocker.patch("workflow_engine.worker.time.monotonic", side_effect=[0, 100, 100])
    mock_reap = mocker.patch("workflow_engine.worker._reap_stale_tasks")

    with pytest.raises(_StopLoop):
        worker.run_worker_loop("w1")

    mock_reap.assert_called_once()


