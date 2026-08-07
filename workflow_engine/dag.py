from dataclasses import dataclass, field
from typing import Any


@dataclass
class DagNode:
    id: str
    handler: str
    dependencies: list[str]
    config: dict[str, Any] = field(default_factory=dict)


class DagValidationError(Exception):
    pass


def validate_dag(dag: dict[str, Any]) -> list[DagNode]:
    """
    Validate DAG structure and return list of DagNode.
    Raises DagValidationError on: unknown deps, no root nodes, cycles.
    """
    nodes_raw: list[dict[str, Any]] = dag.get("nodes", [])
    node_map: dict[str, dict[str, Any]] = {n["id"]: n for n in nodes_raw}

    for node in nodes_raw:
        for dep in node.get("dependencies", []):
            if dep not in node_map:
                raise DagValidationError(
                    f"Node '{node['id']}' references unknown dependency '{dep}'"
                )

    _detect_cycles(node_map)

    roots = [n for n in nodes_raw if not n.get("dependencies")]
    if not roots:
        raise DagValidationError(
            "DAG has no root nodes (every node has at least one dependency)"
        )

    return [
        DagNode(
            id=n["id"],
            handler=n["handler"],
            dependencies=n.get("dependencies", []),
            config=n.get("config", {}),
        )
        for n in nodes_raw
    ]


def _detect_cycles(node_map: dict[str, dict[str, Any]]) -> None:
    visited: set[str] = set()
    in_stack: set[str] = set()

    def dfs(node_id: str) -> None:
        visited.add(node_id)
        in_stack.add(node_id)
        for dep in node_map[node_id].get("dependencies", []):
            if dep not in visited:
                dfs(dep)
            elif dep in in_stack:
                raise DagValidationError(f"Cycle detected involving node '{dep}'")
        in_stack.discard(node_id)

    for node_id in node_map:
        if node_id not in visited:
            dfs(node_id)
