import pytest
from workflow_engine.dag import validate_dag, DagValidationError, DagNode


def test_valid_linear_dag_returns_nodes() -> None:
    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": []},
            {"id": "B", "handler": "llm", "dependencies": ["A"]},
            {"id": "C", "handler": "output", "dependencies": ["B"]},
        ]
    }
    nodes = validate_dag(dag)
    assert len(nodes) == 3
    assert isinstance(nodes[0], DagNode)


def test_valid_fan_out_fan_in_dag() -> None:
    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": []},
            {"id": "B", "handler": "call_external_service", "dependencies": ["A"]},
            {"id": "C", "handler": "call_external_service", "dependencies": ["A"]},
            {"id": "D", "handler": "output", "dependencies": ["B", "C"]},
        ]
    }
    nodes = validate_dag(dag)
    assert len(nodes) == 4


def test_single_node_dag() -> None:
    dag = {"nodes": [{"id": "A", "handler": "input", "dependencies": []}]}
    nodes = validate_dag(dag)
    assert nodes[0].dependencies == []


def test_cycle_two_nodes_raises() -> None:
    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": ["B"]},
            {"id": "B", "handler": "llm", "dependencies": ["A"]},
        ]
    }
    with pytest.raises(DagValidationError, match="Cycle detected"):
        validate_dag(dag)


def test_cycle_three_nodes_raises() -> None:
    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": []},
            {"id": "B", "handler": "llm", "dependencies": ["A", "C"]},
            {"id": "C", "handler": "llm", "dependencies": ["B"]},
        ]
    }
    with pytest.raises(DagValidationError, match="Cycle detected"):
        validate_dag(dag)


def test_missing_dependency_node_raises() -> None:
    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": []},
            {"id": "B", "handler": "llm", "dependencies": ["GHOST"]},
        ]
    }
    with pytest.raises(DagValidationError, match="unknown dependency 'GHOST'"):
        validate_dag(dag)


def test_no_root_node_raises() -> None:
    # A graph where every node has deps is always cyclic; either error is valid
    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": ["B"]},
            {"id": "B", "handler": "llm", "dependencies": ["A"]},
        ]
    }
    with pytest.raises(DagValidationError):
        validate_dag(dag)


def test_isolated_island_no_root_raises() -> None:
    # A→B→C is fine, but D→E→D is a separate island with a cycle
    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": []},
            {"id": "B", "handler": "llm", "dependencies": ["A"]},
            {"id": "D", "handler": "llm", "dependencies": ["E"]},
            {"id": "E", "handler": "llm", "dependencies": ["D"]},
        ]
    }
    with pytest.raises(DagValidationError, match="Cycle detected"):
        validate_dag(dag)


def test_node_config_preserved() -> None:
    dag = {
        "nodes": [
            {
                "id": "A",
                "handler": "call_external_service",
                "dependencies": [],
                "config": {"url": "http://x.com"},
            },
        ]
    }
    nodes = validate_dag(dag)
    assert nodes[0].config == {"url": "http://x.com"}


def test_empty_dag_raises_no_root_nodes() -> None:
    """No cycle possible with zero nodes, so this hits the 'no root nodes' branch
    directly rather than the cycle-detection short-circuit."""
    with pytest.raises(DagValidationError, match="no root nodes"):
        validate_dag({"nodes": []})


