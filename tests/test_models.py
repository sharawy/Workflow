import pytest

from workflow_engine.models import NodeExecution, WorkflowExecution


@pytest.mark.django_db
def test_workflow_execution_str() -> None:
    execution = WorkflowExecution.objects.create(
        name="my-workflow", dag_json={"nodes": []}
    )
    assert str(execution) == "my-workflow [PENDING]"


@pytest.mark.django_db
def test_node_execution_str() -> None:
    execution = WorkflowExecution.objects.create(name="wf", dag_json={"nodes": []})
    node = NodeExecution.objects.create(
        execution=execution, node_id="A", handler="input"
    )
    assert str(node) == "A [PENDING]"

