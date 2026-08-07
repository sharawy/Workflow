import json
from typing import Any
from unittest.mock import MagicMock

import pytest
from rest_framework.test import APIClient

_SIMPLE_DAG = {"nodes": [{"id": "A", "handler": "input", "dependencies": []}]}
_LINEAR_DAG = {
    "nodes": [
        {"id": "A", "handler": "input", "dependencies": []},
        {"id": "B", "handler": "output", "dependencies": ["A"]},
    ]
}
_CYCLE_DAG = {
    "nodes": [
        {"id": "A", "handler": "input", "dependencies": ["B"]},
        {"id": "B", "handler": "output", "dependencies": ["A"]},
    ]
}
_UNKNOWN_DEP_DAG = {
    "nodes": [{"id": "A", "handler": "input", "dependencies": ["ghost"]}]
}


@pytest.mark.django_db
def test_workflow_list_returns_paginated_results() -> None:
    from workflow_engine.models import WorkflowExecution, WorkflowStatus

    for i in range(5):
        WorkflowExecution.objects.create(name=f"wf-{i}", dag_json=_SIMPLE_DAG)

    client = APIClient()
    response = client.get("/workflows?page_size=3")

    assert response.status_code == 200
    assert response.data["count"] == 5
    assert len(response.data["results"]) == 3
    assert response.data["next"] is not None


@pytest.mark.django_db
def test_workflow_list_page_two() -> None:
    from workflow_engine.models import WorkflowExecution

    for i in range(5):
        WorkflowExecution.objects.create(name=f"wf-{i}", dag_json=_SIMPLE_DAG)

    client = APIClient()
    response = client.get("/workflows?page_size=3&page=2")

    assert response.status_code == 200
    assert len(response.data["results"]) == 2
    assert response.data["previous"] is not None
    assert response.data["next"] is None


@pytest.mark.django_db
def test_workflow_list_contains_expected_fields() -> None:
    from workflow_engine.models import WorkflowExecution

    wf = WorkflowExecution.objects.create(name="my-workflow", dag_json=_SIMPLE_DAG)

    client = APIClient()
    response = client.get("/workflows")

    assert response.status_code == 200
    result = next(r for r in response.data["results"] if r["id"] == str(wf.id))
    assert result["name"] == "my-workflow"
    assert result["status"] == "PENDING"
    assert "nodes" not in result  # list view is lightweight — no node details


# --------------------------------------------------------------------------
# WorkflowSubmitView.post
# --------------------------------------------------------------------------

@pytest.mark.django_db
def test_submit_creates_execution_and_node_rows() -> None:
    from workflow_engine.models import NodeExecution, WorkflowExecution

    client = APIClient()
    response = client.post(
        "/workflows", data={"name": "wf", "dag": _LINEAR_DAG}, format="json"
    )

    assert response.status_code == 201
    execution_id = response.data["execution_id"]
    execution = WorkflowExecution.objects.get(id=execution_id)
    assert execution.name == "wf"
    nodes = {n.node_id: n for n in NodeExecution.objects.filter(execution=execution)}
    assert nodes["A"].remaining_deps == 0
    assert nodes["B"].remaining_deps == 1


@pytest.mark.django_db
def test_submit_missing_name_returns_400() -> None:
    client = APIClient()
    response = client.post("/workflows", data={"dag": _SIMPLE_DAG}, format="json")
    assert response.status_code == 400


@pytest.mark.django_db
def test_submit_cyclic_dag_returns_400() -> None:
    client = APIClient()
    response = client.post(
        "/workflows", data={"name": "wf", "dag": _CYCLE_DAG}, format="json"
    )
    assert response.status_code == 400
    assert "error" in response.data


@pytest.mark.django_db
def test_submit_unknown_dependency_returns_400() -> None:
    client = APIClient()
    response = client.post(
        "/workflows", data={"name": "wf", "dag": _UNKNOWN_DEP_DAG}, format="json"
    )
    assert response.status_code == 400


# --------------------------------------------------------------------------
# WorkflowTriggerView.post
# --------------------------------------------------------------------------

@pytest.mark.django_db
def test_trigger_pending_workflow_dispatches_root_nodes(mocker: MagicMock) -> None:
    from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus

    execution = WorkflowExecution.objects.create(name="wf", dag_json=_LINEAR_DAG)
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input", remaining_deps=0
    )
    NodeExecution.objects.create(
        execution=execution, node_id="B", handler="output", remaining_deps=1
    )
    mock_publish = mocker.patch("workflow_engine.views.redis_client.publish_task")

    client = APIClient()
    response = client.post(f"/workflows/trigger/{execution.id}")

    assert response.status_code == 202
    mock_publish.assert_called_once()
    assert mock_publish.call_args[1]["node_id"] == "A"
    execution.refresh_from_db()
    assert execution.status == WorkflowStatus.RUNNING
    assert execution.triggered_at is not None


@pytest.mark.django_db
def test_trigger_non_pending_workflow_returns_400(mocker: MagicMock) -> None:
    from workflow_engine.models import WorkflowExecution, WorkflowStatus

    execution = WorkflowExecution.objects.create(
        name="wf", dag_json=_SIMPLE_DAG, status=WorkflowStatus.RUNNING
    )
    mocker.patch("workflow_engine.views.redis_client.publish_task")

    client = APIClient()
    response = client.post(f"/workflows/trigger/{execution.id}")

    assert response.status_code == 400
    assert "RUNNING" in response.data["error"]


@pytest.mark.django_db
def test_trigger_unknown_execution_returns_404() -> None:
    client = APIClient()
    response = client.post(
        "/workflows/trigger/00000000-0000-0000-0000-000000000000"
    )
    assert response.status_code == 404


# --------------------------------------------------------------------------
# WorkflowStatusView.get
# --------------------------------------------------------------------------

@pytest.mark.django_db
def test_status_returns_execution_with_nodes() -> None:
    from workflow_engine.models import NodeExecution, WorkflowExecution

    execution = WorkflowExecution.objects.create(name="wf", dag_json=_SIMPLE_DAG)
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input", remaining_deps=0
    )

    client = APIClient()
    response = client.get(f"/workflows/{execution.id}")

    assert response.status_code == 200
    assert response.data["id"] == str(execution.id)
    assert len(response.data["nodes"]) == 1
    assert response.data["nodes"][0]["node_id"] == "A"


@pytest.mark.django_db
def test_status_unknown_execution_returns_404() -> None:
    client = APIClient()
    response = client.get("/workflows/00000000-0000-0000-0000-000000000000")
    assert response.status_code == 404


# --------------------------------------------------------------------------
# WorkflowResultsView.get
# --------------------------------------------------------------------------

@pytest.mark.django_db
def test_results_returns_output_of_completed_nodes() -> None:
    from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus

    execution = WorkflowExecution.objects.create(
        name="wf", dag_json=_SIMPLE_DAG, status=WorkflowStatus.COMPLETED
    )
    NodeExecution.objects.create(
        execution=execution,
        node_id="A",
        handler="input",
        status=WorkflowStatus.COMPLETED,
        output_data={"status": "received"},
        remaining_deps=0,
    )

    client = APIClient()
    response = client.get(f"/workflows/{execution.id}/results")

    assert response.status_code == 200
    assert response.data["results"] == {"A": {"status": "received"}}
    assert response.data["status"] == "COMPLETED"


@pytest.mark.django_db
def test_results_unknown_execution_returns_404() -> None:
    client = APIClient()
    response = client.get("/workflows/00000000-0000-0000-0000-000000000000/results")
    assert response.status_code == 404


# --------------------------------------------------------------------------
# WorkflowRetryView.post
# --------------------------------------------------------------------------

@pytest.mark.django_db
def test_retry_failed_node_resets_and_redispatches(mocker: MagicMock) -> None:
    from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus

    execution = WorkflowExecution.objects.create(
        name="wf", dag_json=_LINEAR_DAG, status=WorkflowStatus.FAILED
    )
    NodeExecution.objects.create(
        execution=execution,
        node_id="A",
        handler="input",
        status=WorkflowStatus.COMPLETED,
        remaining_deps=0,
    )
    NodeExecution.objects.create(
        execution=execution,
        node_id="B",
        handler="output",
        status=WorkflowStatus.FAILED,
        error_message="boom",
        remaining_deps=0,
        attempt_count=1,
    )
    mock_publish = mocker.patch("workflow_engine.views.redis_client.publish_task")

    client = APIClient()
    response = client.post(f"/workflows/{execution.id}/retry/B")

    assert response.status_code == 202
    assert set(response.data["nodes_reset"]) == {"B"}
    node_b = NodeExecution.objects.get(execution=execution, node_id="B")
    assert node_b.status == WorkflowStatus.PENDING
    assert node_b.error_message is None
    assert node_b.attempt_count == 2
    mock_publish.assert_called_once()
    execution.refresh_from_db()
    assert execution.status == WorkflowStatus.RUNNING


@pytest.mark.django_db
def test_retry_non_failed_node_returns_400() -> None:
    from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus

    execution = WorkflowExecution.objects.create(name="wf", dag_json=_SIMPLE_DAG)
    NodeExecution.objects.create(
        execution=execution,
        node_id="A",
        handler="input",
        status=WorkflowStatus.COMPLETED,
        remaining_deps=0,
    )

    client = APIClient()
    response = client.post(f"/workflows/{execution.id}/retry/A")
    assert response.status_code == 400


@pytest.mark.django_db
def test_retry_unknown_node_returns_404() -> None:
    from workflow_engine.models import WorkflowExecution

    execution = WorkflowExecution.objects.create(name="wf", dag_json=_SIMPLE_DAG)

    client = APIClient()
    response = client.post(f"/workflows/{execution.id}/retry/ghost")
    assert response.status_code == 404


@pytest.mark.django_db
def test_retry_unknown_execution_returns_404() -> None:
    client = APIClient()
    response = client.post(
        "/workflows/00000000-0000-0000-0000-000000000000/retry/A"
    )
    assert response.status_code == 404


@pytest.mark.django_db
def test_retry_cascades_to_descendants(mocker: MagicMock) -> None:
    """A -> B (FAILED) -> C, D (both COMPLETED downstream of B). Retrying B
    must reset B, C, and D (cascading descendants), not just B."""
    from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus

    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": []},
            {"id": "B", "handler": "output", "dependencies": ["A"]},
            {"id": "C", "handler": "output", "dependencies": ["B"]},
            {"id": "D", "handler": "output", "dependencies": ["C"]},
        ]
    }
    execution = WorkflowExecution.objects.create(
        name="wf", dag_json=dag, status=WorkflowStatus.FAILED
    )
    NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input",
        status=WorkflowStatus.COMPLETED, remaining_deps=0,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="B", handler="output",
        status=WorkflowStatus.FAILED, remaining_deps=0,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="C", handler="output",
        status=WorkflowStatus.COMPLETED, remaining_deps=1,
    )
    NodeExecution.objects.create(
        execution=execution, node_id="D", handler="output",
        status=WorkflowStatus.COMPLETED, remaining_deps=1,
    )
    mocker.patch("workflow_engine.views.redis_client.publish_task")

    client = APIClient()
    response = client.post(f"/workflows/{execution.id}/retry/B")

    assert response.status_code == 202
    assert set(response.data["nodes_reset"]) == {"B", "C", "D"}
    for node_id in ("B", "C", "D"):
        node = NodeExecution.objects.get(execution=execution, node_id=node_id)
        assert node.status == WorkflowStatus.PENDING


# --------------------------------------------------------------------------
# HealthView.get
# --------------------------------------------------------------------------

@pytest.mark.django_db
def test_health_returns_ok_when_all_dependencies_up(mocker: MagicMock) -> None:
    mock_redis = MagicMock()
    mocker.patch("workflow_engine.views.redis_client.get_redis", return_value=mock_redis)

    client = APIClient()
    response = client.get("/health")

    assert response.status_code == 200
    assert response.data == {"status": "ok", "postgres": "ok", "redis": "ok"}


@pytest.mark.django_db
def test_health_returns_503_when_redis_down(mocker: MagicMock) -> None:
    mocker.patch(
        "workflow_engine.views.redis_client.get_redis",
        side_effect=ConnectionError("nope"),
    )

    client = APIClient()
    response = client.get("/health")

    assert response.status_code == 503
    assert response.data["redis"] == "error"
    assert response.data["postgres"] == "ok"


@pytest.mark.django_db
def test_health_returns_503_when_postgres_down(mocker: MagicMock) -> None:
    mocker.patch("workflow_engine.views.redis_client.get_redis", return_value=MagicMock())
    mocker.patch(
        "django.db.connection.ensure_connection",
        side_effect=Exception("db down"),
    )

    client = APIClient()
    response = client.get("/health")

    assert response.status_code == 503
    assert response.data["postgres"] == "error"


