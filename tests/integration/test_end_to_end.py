"""
Full-stack integration scenarios against a live docker-compose stack.

Marked `integration` — excluded from the default `pytest` run (see addopts
in pyproject.toml). Run explicitly with:

    docker compose up -d --build
    poetry run pytest -m integration -v
"""
from typing import Any, Callable

import pytest
import requests

from tests.integration.conftest import ApiClient

pytestmark = pytest.mark.integration


def test_health_check_reports_all_dependencies_ok(api: ApiClient) -> None:
    resp = api.health()
    assert resp.status_code == 200
    body = resp.json()
    assert body == {"status": "ok", "postgres": "ok", "redis": "ok"}


def test_swagger_and_schema_endpoints_are_served(api: ApiClient) -> None:
    docs = requests.get(f"{api.base_url}/api/docs", timeout=10)
    redoc = requests.get(f"{api.base_url}/api/redoc", timeout=10)
    schema = requests.get(f"{api.base_url}/api/schema", timeout=10)

    assert docs.status_code == 200
    assert "swagger" in docs.text.lower()
    assert redoc.status_code == 200
    assert schema.status_code == 200
    assert "openapi" in schema.text.lower()


def test_linear_workflow_runs_end_to_end(
    api: ApiClient, unique_name: Callable[[str], str]
) -> None:
    """input -> output, simplest possible DAG. Verifies submit -> trigger ->
    worker execution -> orchestrator completion -> COMPLETED status."""
    dag: dict[str, Any] = {
        "nodes": [
            {"id": "start", "handler": "input", "dependencies": [], "config": {}},
            {"id": "end", "handler": "output", "dependencies": ["start"], "config": {}},
        ]
    }

    submit_resp = api.submit(unique_name("linear"), dag)
    assert submit_resp.status_code == 201, submit_resp.text
    execution_id = submit_resp.json()["execution_id"]

    trigger_resp = api.trigger(execution_id)
    assert trigger_resp.status_code == 202, trigger_resp.text

    final = api.wait_until_settled(execution_id)
    assert final["status"] == "COMPLETED"

    node_statuses = {n["node_id"]: n["status"] for n in final["nodes"]}
    assert node_statuses == {"start": "COMPLETED", "end": "COMPLETED"}

    results_resp = api.results(execution_id)
    assert results_resp.status_code == 200
    results = results_resp.json()["results"]
    assert results["start"] == {"status": "received"}
    assert results["end"] == {"aggregated": {"start": {"status": "received"}}}


def test_fan_out_fan_in_dag_runs_in_parallel_and_joins(
    api: ApiClient, unique_name: Callable[[str], str]
) -> None:
    """
    start -> branch_a -+
                        +-> join
    start -> branch_b -+
    Verifies the orchestrator correctly tracks remaining_deps and only
    dispatches `join` once BOTH branches complete.
    """
    dag: dict[str, Any] = {
        "nodes": [
            {"id": "start", "handler": "input", "dependencies": [], "config": {}},
            {
                "id": "branch_a",
                "handler": "call_external_service",
                "dependencies": ["start"],
                "config": {"url": "https://example.com/a"},
            },
            {
                "id": "branch_b",
                "handler": "call_external_service",
                "dependencies": ["start"],
                "config": {"url": "https://example.com/b"},
            },
            {
                "id": "join",
                "handler": "output",
                "dependencies": ["branch_a", "branch_b"],
                "config": {},
            },
        ]
    }

    submit_resp = api.submit(unique_name("fanout"), dag)
    assert submit_resp.status_code == 201, submit_resp.text
    execution_id = submit_resp.json()["execution_id"]

    assert api.trigger(execution_id).status_code == 202

    final = api.wait_until_settled(execution_id)
    assert final["status"] == "COMPLETED"

    node_statuses = {n["node_id"]: n["status"] for n in final["nodes"]}
    assert all(s == "COMPLETED" for s in node_statuses.values())

    results = api.results(execution_id).json()["results"]
    assert results["join"]["aggregated"]["branch_a"]["data"]["url"] == "https://example.com/a"
    assert results["join"]["aggregated"]["branch_b"]["data"]["url"] == "https://example.com/b"


def test_template_resolution_passes_data_between_nodes(
    api: ApiClient, unique_name: Callable[[str], str]
) -> None:
    """llm node's prompt template references the output of the `start` node,
    proving templates.py correctly threads data through the DAG at runtime."""
    dag: dict[str, Any] = {
        "nodes": [
            {"id": "start", "handler": "input", "dependencies": [], "config": {}},
            {
                "id": "ask",
                "handler": "llm",
                "dependencies": ["start"],
                "config": {"prompt": "status was {{ start.status }}"},
            },
        ]
    }

    submit_resp = api.submit(unique_name("templated"), dag)
    execution_id = submit_resp.json()["execution_id"]
    api.trigger(execution_id)

    final = api.wait_until_settled(execution_id)
    assert final["status"] == "COMPLETED"

    results = api.results(execution_id).json()["results"]
    assert results["ask"]["response"] == "Mock LLM output for: status was received"


def test_failed_node_can_be_retried(
    api: ApiClient, unique_name: Callable[[str], str]
) -> None:
    """A node with an unknown handler always fails deterministically. Verifies
    the workflow transitions to FAILED, and the retry endpoint resets and
    re-dispatches the node (attempt_count increments, node runs again)."""
    dag: dict[str, Any] = {
        "nodes": [
            {"id": "start", "handler": "input", "dependencies": [], "config": {}},
            {
                "id": "boom",
                "handler": "not_a_real_handler",
                "dependencies": ["start"],
                "config": {},
            },
        ]
    }

    submit_resp = api.submit(unique_name("retry"), dag)
    execution_id = submit_resp.json()["execution_id"]
    api.trigger(execution_id)

    final = api.wait_until_settled(execution_id)
    assert final["status"] == "FAILED"
    boom_node = next(n for n in final["nodes"] if n["node_id"] == "boom")
    assert boom_node["status"] == "FAILED"
    assert boom_node["attempt_count"] == 0

    retry_resp = api.retry(execution_id, "boom")
    assert retry_resp.status_code == 202, retry_resp.text
    assert retry_resp.json()["nodes_reset"] == ["boom"]

    # It fails again (same bad handler), but attempt_count must have incremented,
    # proving the retry path actually re-ran the node rather than being a no-op.
    retried_node = api.wait_until_node_status(execution_id, "boom", ("FAILED",))
    assert retried_node["attempt_count"] == 1

    # Retrying a node that isn't currently FAILED is rejected.
    second_retry = api.retry(execution_id, "start")
    assert second_retry.status_code == 400


def test_submitting_dag_with_cycle_is_rejected(
    api: ApiClient, unique_name: Callable[[str], str]
) -> None:
    dag: dict[str, Any] = {
        "nodes": [
            {"id": "a", "handler": "input", "dependencies": ["b"], "config": {}},
            {"id": "b", "handler": "input", "dependencies": ["a"], "config": {}},
        ]
    }
    resp = api.submit(unique_name("cyclic"), dag)
    assert resp.status_code == 400
    assert "cycle" in resp.json()["error"].lower()


def test_submitting_dag_with_unknown_dependency_is_rejected(
    api: ApiClient, unique_name: Callable[[str], str]
) -> None:
    dag: dict[str, Any] = {
        "nodes": [
            {"id": "a", "handler": "input", "dependencies": ["ghost"], "config": {}},
        ]
    }
    resp = api.submit(unique_name("bad-dep"), dag)
    assert resp.status_code == 400
    assert "unknown dependency" in resp.json()["error"].lower()


def test_triggering_already_running_workflow_is_rejected(
    api: ApiClient, unique_name: Callable[[str], str]
) -> None:
    dag: dict[str, Any] = {
        "nodes": [{"id": "start", "handler": "input", "dependencies": [], "config": {}}]
    }
    execution_id = api.submit(unique_name("double-trigger"), dag).json()["execution_id"]

    assert api.trigger(execution_id).status_code == 202
    second = api.trigger(execution_id)
    assert second.status_code == 400
    assert "expected PENDING" in second.json()["error"]


def test_unknown_execution_returns_404(api: ApiClient) -> None:
    fake_id = "00000000-0000-0000-0000-000000000000"
    assert api.status(fake_id).status_code == 404
    assert api.results(fake_id).status_code == 404
    assert api.trigger(fake_id).status_code == 404
    assert api.retry(fake_id, "whatever").status_code == 404


def test_workflow_list_is_paginated_and_ordered_most_recent_first(
    api: ApiClient, unique_name: Callable[[str], str]
) -> None:
    dag: dict[str, Any] = {
        "nodes": [{"id": "start", "handler": "input", "dependencies": [], "config": {}}]
    }
    name = unique_name("paginated")
    created_ids = [api.submit(name, dag).json()["execution_id"] for _ in range(3)]

    resp = api.list_workflows(page_size=2)
    assert resp.status_code == 200
    body = resp.json()
    assert "results" in body and "count" in body
    assert len(body["results"]) == 2
    # Most recent submission should be first.
    assert body["results"][0]["id"] == created_ids[-1]

