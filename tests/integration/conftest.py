"""
Fixtures shared by the full-stack integration test suite.

These tests do NOT use Django's test client / test database. They talk to a
live stack started with `docker compose up` (api + postgres + redis + worker
+ orchestrator) over real HTTP, exactly like a real client would.

Run them with:

    docker compose up -d --build
    poetry run pytest -m integration -v
    docker compose down
"""
import os
import time
import uuid
from typing import Any, Callable

import pytest
import requests

BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000").rstrip("/")

# Generous timeouts: handlers in workflow_engine/handlers.py sleep 1-2s each,
# so a 5-node DAG can take ~10s to fully settle.
POLL_INTERVAL_S = 0.5
POLL_TIMEOUT_S = 45


class ApiClient:
    """Thin HTTP client wrapper for the Workflow Engine API."""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url

    def submit(self, name: str, dag: dict[str, Any]) -> requests.Response:
        return requests.post(
            f"{self.base_url}/workflows", json={"name": name, "dag": dag}, timeout=10
        )

    def trigger(self, execution_id: str) -> requests.Response:
        return requests.post(
            f"{self.base_url}/workflows/trigger/{execution_id}", timeout=10
        )

    def status(self, execution_id: str) -> requests.Response:
        return requests.get(f"{self.base_url}/workflows/{execution_id}", timeout=10)

    def results(self, execution_id: str) -> requests.Response:
        return requests.get(
            f"{self.base_url}/workflows/{execution_id}/results", timeout=10
        )

    def retry(self, execution_id: str, node_id: str) -> requests.Response:
        return requests.post(
            f"{self.base_url}/workflows/{execution_id}/retry/{node_id}", timeout=10
        )

    def list_workflows(self, **params: Any) -> requests.Response:
        return requests.get(f"{self.base_url}/workflows", params=params, timeout=10)

    def health(self) -> requests.Response:
        return requests.get(f"{self.base_url}/health", timeout=10)

    def wait_until_settled(
        self,
        execution_id: str,
        terminal_statuses: tuple[str, ...] = ("COMPLETED", "FAILED"),
        timeout_s: float = POLL_TIMEOUT_S,
    ) -> dict[str, Any]:
        """Poll GET /workflows/<id> until the execution reaches a terminal status."""
        deadline = time.time() + timeout_s
        last_body: dict[str, Any] = {}
        while time.time() < deadline:
            resp = self.status(execution_id)
            assert resp.status_code == 200, resp.text
            last_body = resp.json()
            if last_body["status"] in terminal_statuses:
                return last_body
            time.sleep(POLL_INTERVAL_S)
        raise TimeoutError(
            f"Execution {execution_id} did not reach {terminal_statuses} "
            f"within {timeout_s}s; last state: {last_body}"
        )

    def wait_until_node_status(
        self,
        execution_id: str,
        node_id: str,
        expected_statuses: tuple[str, ...],
        timeout_s: float = POLL_TIMEOUT_S,
    ) -> dict[str, Any]:
        deadline = time.time() + timeout_s
        last_node: dict[str, Any] = {}
        while time.time() < deadline:
            resp = self.status(execution_id)
            assert resp.status_code == 200, resp.text
            body = resp.json()
            node = next(n for n in body["nodes"] if n["node_id"] == node_id)
            last_node = node
            if node["status"] in expected_statuses:
                return node
            time.sleep(POLL_INTERVAL_S)
        raise TimeoutError(
            f"Node {node_id} of {execution_id} did not reach {expected_statuses} "
            f"within {timeout_s}s; last state: {last_node}"
        )


def _wait_for_stack_ready(client: ApiClient, timeout_s: float = 60) -> None:
    deadline = time.time() + timeout_s
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            resp = client.health()
            if resp.status_code == 200 and resp.json().get("status") == "ok":
                return
        except requests.exceptions.RequestException as exc:
            last_error = exc
        time.sleep(1)
    raise RuntimeError(
        f"Stack at {BASE_URL} never became healthy within {timeout_s}s "
        f"(last error: {last_error}). Did you run `docker compose up -d --build`?"
    )


@pytest.fixture(scope="session")
def api() -> ApiClient:
    client = ApiClient(BASE_URL)
    _wait_for_stack_ready(client)
    return client


@pytest.fixture
def unique_name() -> Callable[[str], str]:
    def _make(prefix: str) -> str:
        return f"{prefix}-{uuid.uuid4().hex[:8]}"

    return _make

