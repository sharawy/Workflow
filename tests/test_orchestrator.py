import json
import pytest
from unittest.mock import MagicMock

_FAN_IN_DAG = {
    "nodes": [
        {"id": "B", "handler": "llm", "dependencies": []},
        {"id": "C", "handler": "call_external_service", "dependencies": []},
        {"id": "D", "handler": "output", "dependencies": ["B", "C"]},
    ]
}

_LINEAR_DAG = {
    "nodes": [
        {"id": "A", "handler": "input", "dependencies": []},
        {"id": "B", "handler": "llm", "dependencies": ["A"]},
    ]
}


def test_get_children_returns_direct_dependents() -> None:
    from workflow_engine.orchestrator import get_children
    children = get_children("A", _LINEAR_DAG)
    assert children == ["B"]


def test_get_children_leaf_node_returns_empty() -> None:
    from workflow_engine.orchestrator import get_children
    assert get_children("B", _LINEAR_DAG) == []


@pytest.mark.django_db
def test_decrement_and_check_returns_false_when_already_zero() -> None:
    """Guards against over-decrement if two completion events race for the
    same child (remaining_deps__gt=0 in the WHERE clause)."""
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.orchestrator import decrement_and_check

    execution = WorkflowExecution.objects.create(name="race", dag_json=_LINEAR_DAG)
    NodeExecution.objects.create(
        execution=execution, node_id="B", handler="llm",
        status=WorkflowStatus.PENDING, remaining_deps=0,
    )

    assert decrement_and_check(str(execution.id), "B") is False


@pytest.mark.django_db
def test_process_completion_skips_non_running_node(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.orchestrator import process_completion

    execution = WorkflowExecution.objects.create(
        name="test", dag_json=_LINEAR_DAG, status=WorkflowStatus.RUNNING
    )
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input",
        status=WorkflowStatus.COMPLETED, remaining_deps=0,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="B", handler="llm",
        status=WorkflowStatus.PENDING, remaining_deps=1,
    )
    mock_publish = mocker.patch("workflow_engine.orchestrator.redis_client.publish_task")

    # Deliver completion for A which is already COMPLETED (duplicate message)
    process_completion({
        "execution_id": str(execution.id),
        "node_id": "A",
        "status": "COMPLETED",
        "output": json.dumps({"status": "received"}),
    })

    mock_publish.assert_not_called()


@pytest.mark.django_db
def test_fan_in_child_dispatched_only_on_last_parent(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.orchestrator import process_completion

    execution = WorkflowExecution.objects.create(
        name="fan-in", dag_json=_FAN_IN_DAG, status=WorkflowStatus.RUNNING
    )
    NodeExecution.objects.create(
        execution=execution, node_id="B", handler="llm",
        status=WorkflowStatus.RUNNING, remaining_deps=0,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="C", handler="call_external_service",
        status=WorkflowStatus.RUNNING, remaining_deps=0,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="D", handler="output",
        status=WorkflowStatus.PENDING, remaining_deps=2,
    )

    mock_publish = mocker.patch("workflow_engine.orchestrator.redis_client.publish_task")

    # B completes — D.remaining_deps goes 2→1, NOT dispatched
    process_completion({
        "execution_id": str(execution.id),
        "node_id": "B",
        "status": "COMPLETED",
        "output": json.dumps({"result": "b_output"}),
    })
    mock_publish.assert_not_called()

    # C completes — D.remaining_deps goes 1→0, dispatched exactly once
    process_completion({
        "execution_id": str(execution.id),
        "node_id": "C",
        "status": "COMPLETED",
        "output": json.dumps({"result": "c_output"}),
    })
    mock_publish.assert_called_once()
    assert mock_publish.call_args[1]["node_id"] == "D"


@pytest.mark.django_db
def test_workflow_marked_complete_when_all_nodes_done(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.orchestrator import process_completion

    dag = {"nodes": [{"id": "A", "handler": "input", "dependencies": []}]}
    execution = WorkflowExecution.objects.create(
        name="single", dag_json=dag, status=WorkflowStatus.RUNNING
    )
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input",
        status=WorkflowStatus.RUNNING, remaining_deps=0,
    )
    mocker.patch("workflow_engine.orchestrator.redis_client.publish_task")

    process_completion({
        "execution_id": str(execution.id),
        "node_id": "A",
        "status": "COMPLETED",
        "output": json.dumps({"status": "received"}),
    })

    execution.refresh_from_db()
    assert execution.status == WorkflowStatus.COMPLETED


@pytest.mark.django_db
def test_failed_node_marks_workflow_failed(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.orchestrator import process_completion

    dag = {"nodes": [{"id": "A", "handler": "input", "dependencies": []}]}
    execution = WorkflowExecution.objects.create(
        name="fail-test", dag_json=dag, status=WorkflowStatus.RUNNING
    )
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input",
        status=WorkflowStatus.RUNNING, remaining_deps=0,
    )

    process_completion({
        "execution_id": str(execution.id),
        "node_id": "A",
        "status": "FAILED",
        "error": "something broke",
    })

    execution.refresh_from_db()
    assert execution.status == WorkflowStatus.FAILED

# --------------------------------------------------------------------------
# process_completion edge cases
# --------------------------------------------------------------------------

@pytest.mark.django_db
def test_process_completion_missing_node_is_noop(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, WorkflowStatus
    from workflow_engine.orchestrator import process_completion

    execution = WorkflowExecution.objects.create(
        name="test", dag_json={"nodes": []}, status=WorkflowStatus.RUNNING
    )
    mock_publish = mocker.patch("workflow_engine.orchestrator.redis_client.publish_task")

    # node_id doesn't exist on this execution — should log and return, not raise
    process_completion({
        "execution_id": str(execution.id),
        "node_id": "ghost",
        "status": "COMPLETED",
    })

    mock_publish.assert_not_called()


# --------------------------------------------------------------------------
# _reap_stale_completions
# --------------------------------------------------------------------------

@pytest.mark.django_db
def test_reap_stale_completions_reclaims_and_processes(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, NodeExecution, WorkflowStatus
    from workflow_engine.orchestrator import _reap_stale_completions

    execution = WorkflowExecution.objects.create(
        name="stuck", dag_json={"nodes": [{"id": "A", "handler": "input", "dependencies": []}]},
        status=WorkflowStatus.RUNNING,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input",
        status=WorkflowStatus.RUNNING, remaining_deps=0,
    )

    msg_id = "1000000000002-0"
    mock_r = MagicMock()
    mock_r.xpending_range.return_value = [
        {"message_id": msg_id, "times_delivered": 1,
         "name": "dead-orchestrator", "time_since_delivered": 60_000},
    ]
    mock_r.xclaim.return_value = [
        (msg_id, {
            "execution_id": str(execution.id),
            "node_id": "A",
            "status": "COMPLETED",
            "output": json.dumps({"status": "received"}),
        }),
    ]

    _reap_stale_completions(mock_r, "workflow.completions", "orchestrators", "reaper-1")

    node = NodeExecution.objects.get(execution=execution, node_id="A")
    assert node.status == WorkflowStatus.COMPLETED
    mock_r.xack.assert_called_once_with("workflow.completions", "orchestrators", msg_id)


def test_reap_stale_completions_handles_xpending_failure(mocker: MagicMock) -> None:
    from workflow_engine.orchestrator import _reap_stale_completions

    mock_r = MagicMock()
    mock_r.xpending_range.side_effect = Exception("redis down")

    # Should not raise — just log a warning and return.
    _reap_stale_completions(mock_r, "workflow.completions", "orchestrators", "reaper-1")
    mock_r.xclaim.assert_not_called()


@pytest.mark.django_db
def test_reap_stale_completions_logs_error_on_processing_failure(mocker: MagicMock) -> None:
    from workflow_engine.orchestrator import _reap_stale_completions

    msg_id = "1000000000003-0"
    mock_r = MagicMock()
    mock_r.xpending_range.return_value = [
        {"message_id": msg_id, "times_delivered": 1,
         "name": "dead-orchestrator", "time_since_delivered": 60_000},
    ]
    mock_r.xclaim.return_value = [
        (msg_id, {"execution_id": "nonexistent", "node_id": "A", "status": "COMPLETED"}),
    ]

    mocker.patch(
        "workflow_engine.orchestrator.process_completion",
        side_effect=Exception("boom"),
    )

    # Exception inside process_completion must be swallowed, message still ACKed.
    _reap_stale_completions(mock_r, "workflow.completions", "orchestrators", "reaper-1")
    mock_r.xack.assert_called_once_with("workflow.completions", "orchestrators", msg_id)


# --------------------------------------------------------------------------
# run_orchestrator_loop — one iteration, then stop
# --------------------------------------------------------------------------

class _StopLoop(BaseException):
    """Escapes the infinite `while True` loop without being swallowed by the
    loop's own `except Exception` handlers (BaseException is not a subclass
    of Exception)."""


@pytest.mark.django_db
def test_run_orchestrator_loop_processes_one_message_then_stops(mocker: MagicMock) -> None:
    from workflow_engine import orchestrator

    mock_r = MagicMock()
    completion_msg = {"execution_id": "exec-1", "node_id": "A", "status": "COMPLETED"}
    mock_r.xreadgroup.side_effect = [
        [("workflow.completions", [("1-0", completion_msg)])],
        _StopLoop(),
    ]

    mocker.patch("workflow_engine.orchestrator.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.orchestrator.redis_client.ensure_consumer_groups")
    mock_process = mocker.patch("workflow_engine.orchestrator.process_completion")

    with pytest.raises(_StopLoop):
        orchestrator.run_orchestrator_loop()

    mock_process.assert_called_once_with(completion_msg)
    mock_r.xack.assert_called_once_with("workflow.completions", "orchestrators", "1-0")


@pytest.mark.django_db
def test_run_orchestrator_loop_handles_processing_exception(mocker: MagicMock) -> None:
    from workflow_engine import orchestrator

    mock_r = MagicMock()
    completion_msg = {"execution_id": "e", "node_id": "A", "status": "COMPLETED"}
    mock_r.xreadgroup.side_effect = [
        [("workflow.completions", [("1-0", completion_msg)])],
        _StopLoop(),
    ]

    mocker.patch("workflow_engine.orchestrator.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.orchestrator.redis_client.ensure_consumer_groups")
    mocker.patch(
        "workflow_engine.orchestrator.process_completion", side_effect=Exception("boom")
    )

    with pytest.raises(_StopLoop):
        orchestrator.run_orchestrator_loop()

    # Even though processing raised, the message must still be ACKed.
    mock_r.xack.assert_called_once_with("workflow.completions", "orchestrators", "1-0")


@pytest.mark.django_db
def test_run_orchestrator_loop_outer_exception_sleeps_and_continues(mocker: MagicMock) -> None:
    from workflow_engine import orchestrator

    mock_r = MagicMock()
    mock_r.xreadgroup.side_effect = Exception("connection lost")
    mocker.patch("workflow_engine.orchestrator.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.orchestrator.redis_client.ensure_consumer_groups")
    mock_sleep = mocker.patch(
        "workflow_engine.orchestrator.time.sleep", side_effect=_StopLoop()
    )

    with pytest.raises(_StopLoop):
        orchestrator.run_orchestrator_loop()

    mock_sleep.assert_called_once_with(1)


@pytest.mark.django_db
def test_run_orchestrator_loop_reaps_when_idle_past_interval(mocker: MagicMock) -> None:
    """When xreadgroup returns nothing and enough time has passed, the idle
    branch must trigger _reap_stale_completions."""
    from workflow_engine import orchestrator

    mock_r = MagicMock()
    mock_r.xpending_range.return_value = []
    mock_r.xreadgroup.side_effect = [[], _StopLoop()]

    mocker.patch("workflow_engine.orchestrator.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.orchestrator.redis_client.ensure_consumer_groups")
    # Each call returns a strictly increasing value (+100), so any two
    # consecutive time.time() calls always differ by more than _REAP_EVERY —
    # robust regardless of how many extra calls structlog's TimeStamper makes.
    _counter = {"n": 0}

    def _fake_time() -> float:
        _counter["n"] += 1
        return _counter["n"] * 100.0

    mocker.patch("workflow_engine.orchestrator.time.time", side_effect=_fake_time)
    mock_reap = mocker.patch("workflow_engine.orchestrator._reap_stale_completions")

    with pytest.raises(_StopLoop):
        orchestrator.run_orchestrator_loop()

    mock_reap.assert_called_once()


@pytest.mark.django_db
def test_run_orchestrator_loop_reaps_after_processing_past_interval(mocker: MagicMock) -> None:
    """After processing a batch of messages, if enough time has passed since
    the last reap, the post-processing branch must trigger the reaper too."""
    from workflow_engine import orchestrator

    mock_r = MagicMock()
    mock_r.xpending_range.return_value = []
    completion_msg = {"execution_id": "exec-1", "node_id": "A", "status": "COMPLETED"}
    mock_r.xreadgroup.side_effect = [
        [("workflow.completions", [("1-0", completion_msg)])],
        _StopLoop(),
    ]

    mocker.patch("workflow_engine.orchestrator.redis_client.get_redis", return_value=mock_r)
    mocker.patch("workflow_engine.orchestrator.redis_client.ensure_consumer_groups")
    mocker.patch("workflow_engine.orchestrator.process_completion")
    _counter = {"n": 0}

    def _fake_time() -> float:
        _counter["n"] += 1
        return _counter["n"] * 100.0

    mocker.patch("workflow_engine.orchestrator.time.time", side_effect=_fake_time)
    mock_reap = mocker.patch("workflow_engine.orchestrator._reap_stale_completions")

    with pytest.raises(_StopLoop):
        orchestrator.run_orchestrator_loop()

    mock_reap.assert_called_once()


