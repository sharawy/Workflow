# Workflow Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a production-grade event-driven DAG workflow orchestration engine using Django + DRF, Redis Streams as broker, and PostgreSQL for state, deployable via a single `docker-compose up`.

**Architecture:** A Django API accepts and validates workflow DAG submissions. An Orchestrator service (Django management command) consumes Redis Streams completion events and dispatches newly-ready nodes atomically. Generic Worker services claim and execute tasks with idempotency guards, publishing results back via Redis Streams.

**Tech Stack:** Python 3.10+, Django 4.2, DRF 3.14, Redis Streams, PostgreSQL 15, structlog, Poetry, Docker + Docker Compose, pytest + pytest-django

## Global Constraints

- Python 3.10+ with full type hints on all functions and methods
- All file paths are absolute Windows paths: `C:\Users\s606276\PycharmProjects\Workflow\`
- Django management commands are the entry points for orchestrator and worker services
- No authentication/authorization — focus on orchestration logic
- Unit tests only — no running infrastructure required (SQLite in-memory for tests)
- structlog JSON logging with `execution_id` + `node_id` bound in every log call
- Poetry for package management; `pyproject.toml` is the single source of dependency truth
- All API endpoints respond synchronously; execution is fully asynchronous

---

## File Map

```
C:\Users\s606276\PycharmProjects\Workflow\
├── manage.py
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── config/
│   ├── __init__.py
│   ├── settings.py
│   ├── test_settings.py
│   └── urls.py
├── workflow_engine/
│   ├── __init__.py
│   ├── apps.py
│   ├── models.py
│   ├── serializers.py
│   ├── views.py
│   ├── urls.py
│   ├── dag.py
│   ├── templates.py        ← {{ }} resolver (NOT Django templates)
│   ├── redis_client.py
│   ├── handlers.py
│   ├── worker.py
│   ├── orchestrator.py
│   └── management/
│       ├── __init__.py
│       └── commands/
│           ├── __init__.py
│           ├── run_orchestrator.py
│           └── run_worker.py
└── tests/
    ├── __init__.py
    ├── conftest.py
    ├── test_dag.py
    ├── test_templates.py
    ├── test_orchestrator.py
    └── test_worker.py
```

---

## Task 1: Project Scaffold

**Files:**
- Create: `pyproject.toml`
- Create: `manage.py`
- Create: `config/__init__.py`
- Create: `config/settings.py`
- Create: `config/test_settings.py`
- Create: `config/urls.py`
- Create: `workflow_engine/__init__.py`
- Create: `workflow_engine/apps.py`
- Create: `tests/__init__.py`
- Create: `tests/conftest.py`
- Create: `.env.example`

**Interfaces:**
- Produces: Django project structure, Poetry env, pytest configured with SQLite test DB

- [ ] **Step 1: Install Poetry and initialise project**

```powershell
cd C:\Users\s606276\PycharmProjects\Workflow
pip install poetry
poetry config virtualenvs.in-project true
poetry init --no-interaction --name workflow-engine --python "^3.10"
```

- [ ] **Step 2: Add all dependencies**

```powershell
poetry add django@"^4.2" djangorestframework@"^3.14" psycopg2-binary@"^2.9" redis@"^5.0" structlog@"^23.3" django-environ@"^0.11"
poetry add --group dev pytest@"^7.4" pytest-django@"^4.7" pytest-mock@"^3.12"
```

- [ ] **Step 3: Create `pyproject.toml` pytest section** (edit the existing file to add):

```toml
[tool.pytest.ini_options]
DJANGO_SETTINGS_MODULE = "config.test_settings"
pythonpath = ["."]
```

- [ ] **Step 4: Create `manage.py`**

```python
#!/usr/bin/env python
import os
import sys


def main() -> None:
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
    from django.core.management import execute_from_command_line
    execute_from_command_line(sys.argv)


if __name__ == "__main__":
    main()
```

- [ ] **Step 5: Create `config/__init__.py`** (empty file)

- [ ] **Step 6: Create `config/settings.py`**

```python
import os
import structlog
from pathlib import Path
import environ

BASE_DIR = Path(__file__).resolve().parent.parent
env = environ.Env()
env_file = BASE_DIR / ".env"
if env_file.exists():
    environ.Env.read_env(env_file)

SECRET_KEY = env("DJANGO_SECRET_KEY", default="dev-secret-key-change-in-production")
DEBUG = env.bool("DEBUG", default=True)
ALLOWED_HOSTS: list[str] = ["*"]

INSTALLED_APPS = [
    "django.contrib.contenttypes",
    "django.contrib.auth",
    "rest_framework",
    "workflow_engine",
]

MIDDLEWARE: list[str] = []

ROOT_URLCONF = "config.urls"

DATABASES = {
    "default": env.db(
        "DATABASE_URL",
        default="postgresql://workflow:workflow@localhost:5432/workflow",
    )
}

DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"

REDIS_URL = env("REDIS_URL", default="redis://localhost:6379/0")

REDIS_STREAMS: dict[str, str] = {
    "TASKS_STREAM": "workflow.tasks",
    "COMPLETIONS_STREAM": "workflow.completions",
    "TASKS_GROUP": "workers",
    "COMPLETIONS_GROUP": "orchestrators",
}

USE_TZ = True

LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "handlers": {
        "console": {"class": "logging.StreamHandler"},
    },
    "root": {"handlers": ["console"], "level": "INFO"},
}

structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer(),
    ],
    logger_factory=structlog.stdlib.LoggerFactory(),
    wrapper_class=structlog.stdlib.BoundLogger,
    cache_logger_on_first_use=True,
)
```

- [ ] **Step 7: Create `config/test_settings.py`**

```python
from config.settings import *  # noqa: F401, F403

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": ":memory:",
    }
}
```

- [ ] **Step 8: Create `config/urls.py`**

```python
from django.urls import path, include

urlpatterns = [
    path("", include("workflow_engine.urls")),
]
```

- [ ] **Step 9: Create `workflow_engine/__init__.py`** (empty)

- [ ] **Step 10: Create `workflow_engine/apps.py`**

```python
from django.apps import AppConfig


class WorkflowEngineConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "workflow_engine"
```

- [ ] **Step 11: Create `tests/__init__.py`** (empty)

- [ ] **Step 12: Create `tests/conftest.py`**

```python
import django
import pytest


@pytest.fixture(autouse=True)
def reset_structlog_context():
    """Clear structlog context between tests."""
    import structlog
    structlog.contextvars.clear_contextvars()
    yield
    structlog.contextvars.clear_contextvars()
```

- [ ] **Step 13: Create `.env.example`**

```
DJANGO_SECRET_KEY=change-me-in-production
DEBUG=true
DATABASE_URL=postgresql://workflow:workflow@postgres:5432/workflow
REDIS_URL=redis://redis:6379/0
```

- [ ] **Step 14: Verify Django setup**

```powershell
poetry run python manage.py check --settings=config.test_settings
```
Expected: `System check identified no issues (0 silenced).`

- [ ] **Step 15: Commit**

```powershell
git init
git add pyproject.toml manage.py config/ workflow_engine/ tests/ .env.example
git commit -m "feat: project scaffold with Django, Poetry, pytest configured"
```

---

## Task 2: Models + Migrations

**Files:**
- Create: `workflow_engine/models.py`
- Generate: `workflow_engine/migrations/0001_initial.py`

**Interfaces:**
- Produces:
  - `WorkflowExecution` model with fields: `id (UUID)`, `name`, `dag_json`, `status`, `created_at`, `triggered_at`, `completed_at`
  - `NodeExecution` model with fields: `id (UUID)`, `execution (FK)`, `node_id`, `handler`, `config`, `status`, `remaining_deps`, `input_data`, `output_data`, `error_message`, `attempt_count`, `started_at`, `completed_at`
  - `WorkflowStatus` TextChoices enum: `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`

- [ ] **Step 1: Create `workflow_engine/models.py`**

```python
import uuid
from django.db import models


class WorkflowStatus(models.TextChoices):
    PENDING = "PENDING", "Pending"
    RUNNING = "RUNNING", "Running"
    COMPLETED = "COMPLETED", "Completed"
    FAILED = "FAILED", "Failed"


class WorkflowExecution(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    name = models.CharField(max_length=255)
    dag_json = models.JSONField()
    status = models.CharField(
        max_length=20,
        choices=WorkflowStatus.choices,
        default=WorkflowStatus.PENDING,
    )
    created_at = models.DateTimeField(auto_now_add=True)
    triggered_at = models.DateTimeField(null=True, blank=True)
    completed_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "workflow_executions"

    def __str__(self) -> str:
        return f"{self.name} [{self.status}]"


class NodeExecution(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    execution = models.ForeignKey(
        WorkflowExecution,
        on_delete=models.CASCADE,
        related_name="nodes",
    )
    node_id = models.CharField(max_length=255)
    handler = models.CharField(max_length=255)
    config = models.JSONField(default=dict)
    status = models.CharField(
        max_length=20,
        choices=WorkflowStatus.choices,
        default=WorkflowStatus.PENDING,
    )
    remaining_deps = models.IntegerField(default=0)
    input_data = models.JSONField(null=True, blank=True)
    output_data = models.JSONField(null=True, blank=True)
    error_message = models.TextField(null=True, blank=True)
    attempt_count = models.IntegerField(default=0)
    started_at = models.DateTimeField(null=True, blank=True)
    completed_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "node_executions"
        unique_together = [("execution", "node_id")]

    def __str__(self) -> str:
        return f"{self.node_id} [{self.status}]"
```

- [ ] **Step 2: Generate and apply migrations**

```powershell
poetry run python manage.py makemigrations workflow_engine
poetry run python manage.py migrate --settings=config.test_settings
```
Expected: `OK` for each migration.

- [ ] **Step 3: Commit**

```powershell
git add workflow_engine/models.py workflow_engine/migrations/
git commit -m "feat: add WorkflowExecution and NodeExecution models"
```

---

## Task 3: DAG Validation + Tests

**Files:**
- Create: `workflow_engine/dag.py`
- Create: `tests/test_dag.py`

**Interfaces:**
- Produces:
  - `DagNode` dataclass: `id: str`, `handler: str`, `dependencies: list[str]`, `config: dict[str, Any]`
  - `DagValidationError(Exception)`
  - `validate_dag(dag: dict[str, Any]) -> list[DagNode]` — raises `DagValidationError` on invalid input

- [ ] **Step 1: Write failing tests first**

Create `tests/test_dag.py`:

```python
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
    # Every node has a dependency — impossible to start
    dag = {
        "nodes": [
            {"id": "A", "handler": "input", "dependencies": ["B"]},
            {"id": "B", "handler": "llm", "dependencies": ["A"]},
        ]
    }
    with pytest.raises(DagValidationError, match="no root nodes"):
        validate_dag(dag)


def test_node_config_preserved() -> None:
    dag = {
        "nodes": [
            {"id": "A", "handler": "call_external_service", "dependencies": [], "config": {"url": "http://x.com"}},
        ]
    }
    nodes = validate_dag(dag)
    assert nodes[0].config == {"url": "http://x.com"}
```

- [ ] **Step 2: Run tests to confirm they fail**

```powershell
poetry run pytest tests/test_dag.py -v
```
Expected: `ImportError` or `ModuleNotFoundError` — `dag` module doesn't exist yet.

- [ ] **Step 3: Create `workflow_engine/dag.py`**

```python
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
    Validate DAG structure and return ordered list of DagNode.
    Raises DagValidationError on: unknown deps, no root, cycles.
    """
    nodes_raw: list[dict[str, Any]] = dag.get("nodes", [])
    node_map: dict[str, dict[str, Any]] = {n["id"]: n for n in nodes_raw}

    for node in nodes_raw:
        for dep in node.get("dependencies", []):
            if dep not in node_map:
                raise DagValidationError(
                    f"Node '{node['id']}' references unknown dependency '{dep}'"
                )

    roots = [n for n in nodes_raw if not n.get("dependencies")]
    if not roots:
        raise DagValidationError(
            "DAG has no root nodes (every node has at least one dependency)"
        )

    _detect_cycles(node_map)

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
```

- [ ] **Step 4: Run tests to confirm they pass**

```powershell
poetry run pytest tests/test_dag.py -v
```
Expected: `8 passed`

- [ ] **Step 5: Commit**

```powershell
git add workflow_engine/dag.py tests/test_dag.py
git commit -m "feat: DAG validation with cycle detection"
```

---

## Task 4: Template Resolution + Tests

**Files:**
- Create: `workflow_engine/templates.py`
- Create: `tests/test_templates.py`

**Interfaces:**
- Produces:
  - `TemplateResolutionError(Exception)`
  - `resolve_templates(config: dict[str, Any], outputs: dict[str, dict[str, Any]]) -> dict[str, Any]`
    - `outputs`: `{node_id: output_data_dict}`
    - Raises `TemplateResolutionError` if a referenced node or key is missing

- [ ] **Step 1: Write failing tests**

Create `tests/test_templates.py`:

```python
import pytest
from workflow_engine.templates import resolve_templates, TemplateResolutionError


def test_simple_string_substitution() -> None:
    config = {"prompt": "{{ node_a.result }}"}
    outputs = {"node_a": {"result": "hello world"}}
    resolved = resolve_templates(config, outputs)
    assert resolved["prompt"] == "hello world"


def test_nested_json_substitution() -> None:
    config = {"nested": {"url": "{{ service.endpoint }}"}}
    outputs = {"service": {"endpoint": "http://example.com"}}
    resolved = resolve_templates(config, outputs)
    assert resolved["nested"]["url"] == "http://example.com"


def test_multiple_templates_in_one_string() -> None:
    config = {"message": "{{ a.name }} and {{ b.name }}"}
    outputs = {"a": {"name": "Alice"}, "b": {"name": "Bob"}}
    resolved = resolve_templates(config, outputs)
    assert resolved["message"] == "Alice and Bob"


def test_no_templates_passes_through_unchanged() -> None:
    config = {"url": "http://static.example.com", "timeout": 30}
    resolved = resolve_templates(config, {})
    assert resolved == config


def test_missing_node_raises_resolution_error() -> None:
    config = {"prompt": "{{ missing_node.key }}"}
    with pytest.raises(TemplateResolutionError, match="unknown node 'missing_node'"):
        resolve_templates(config, {})


def test_missing_key_raises_resolution_error() -> None:
    config = {"prompt": "{{ node_a.missing_key }}"}
    outputs = {"node_a": {"result": "hello"}}
    with pytest.raises(TemplateResolutionError, match="no output key 'missing_key'"):
        resolve_templates(config, outputs)


def test_integer_value_substituted_as_string() -> None:
    config = {"count": "{{ node_a.total }}"}
    outputs = {"node_a": {"total": 42}}
    resolved = resolve_templates(config, outputs)
    assert resolved["count"] == "42"


def test_empty_config_returns_empty() -> None:
    assert resolve_templates({}, {}) == {}
```

- [ ] **Step 2: Run tests to confirm they fail**

```powershell
poetry run pytest tests/test_templates.py -v
```
Expected: `ImportError` — `templates` module doesn't exist yet.

- [ ] **Step 3: Create `workflow_engine/templates.py`**

```python
import json
import re
from typing import Any

_TEMPLATE_RE = re.compile(r"\{\{\s*(\w+)\.(\w+)\s*\}\}")


class TemplateResolutionError(Exception):
    pass


def resolve_templates(
    config: dict[str, Any],
    outputs: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """
    Recursively resolve {{ node_id.output_key }} placeholders in config.
    Hard-fails if the referenced node or key is missing from outputs.
    """
    config_str = json.dumps(config)

    def _replace(match: re.Match) -> str:  # type: ignore[type-arg]
        node_id, output_key = match.group(1), match.group(2)
        if node_id not in outputs:
            raise TemplateResolutionError(
                f"Template references unknown node '{node_id}'"
            )
        node_output = outputs[node_id]
        if output_key not in node_output:
            raise TemplateResolutionError(
                f"Node '{node_id}' has no output key '{output_key}'"
            )
        value = node_output[output_key]
        return str(value) if not isinstance(value, (dict, list)) else json.dumps(value)

    resolved_str = _TEMPLATE_RE.sub(_replace, config_str)
    return json.loads(resolved_str)
```

- [ ] **Step 4: Run tests to confirm they pass**

```powershell
poetry run pytest tests/test_templates.py -v
```
Expected: `8 passed`

- [ ] **Step 5: Commit**

```powershell
git add workflow_engine/templates.py tests/test_templates.py
git commit -m "feat: template resolver for {{ node.key }} syntax"
```

---

## Task 5: Redis Client

**Files:**
- Create: `workflow_engine/redis_client.py`

**Interfaces:**
- Produces:
  - `get_redis() -> redis.Redis` — cached singleton connection
  - `publish_task(execution_id, node_id, handler, config) -> None`
  - `publish_completion(execution_id, node_id, status, output, error) -> None`
  - `ensure_consumer_groups() -> None` — idempotent group creation

- [ ] **Step 1: Create `workflow_engine/redis_client.py`**

```python
import json
from typing import Any

import redis as redis_lib
from django.conf import settings

_client: redis_lib.Redis | None = None  # type: ignore[type-arg]


def get_redis() -> redis_lib.Redis:  # type: ignore[type-arg]
    global _client
    if _client is None:
        _client = redis_lib.from_url(settings.REDIS_URL, decode_responses=True)
    return _client


def publish_task(
    execution_id: str,
    node_id: str,
    handler: str,
    config: dict[str, Any],
) -> None:
    r = get_redis()
    r.xadd(
        settings.REDIS_STREAMS["TASKS_STREAM"],
        {
            "execution_id": execution_id,
            "node_id": node_id,
            "handler": handler,
            "config": json.dumps(config),
        },
    )


def publish_completion(
    execution_id: str,
    node_id: str,
    status: str,
    output: dict[str, Any] | None = None,
    error: str | None = None,
) -> None:
    r = get_redis()
    message: dict[str, str] = {
        "execution_id": execution_id,
        "node_id": node_id,
        "status": status,
    }
    if output is not None:
        message["output"] = json.dumps(output)
    if error is not None:
        message["error"] = error
    r.xadd(settings.REDIS_STREAMS["COMPLETIONS_STREAM"], message)


def ensure_consumer_groups() -> None:
    """Create consumer groups idempotently (BUSYGROUP is not an error)."""
    r = get_redis()
    pairs = [
        (settings.REDIS_STREAMS["TASKS_STREAM"], settings.REDIS_STREAMS["TASKS_GROUP"]),
        (settings.REDIS_STREAMS["COMPLETIONS_STREAM"], settings.REDIS_STREAMS["COMPLETIONS_GROUP"]),
    ]
    for stream, group in pairs:
        try:
            r.xgroup_create(stream, group, id="0", mkstream=True)
        except redis_lib.exceptions.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
```

- [ ] **Step 2: Commit**

```powershell
git add workflow_engine/redis_client.py
git commit -m "feat: Redis Streams client with task/completion publishers"
```

---

## Task 6: Handlers

**Files:**
- Create: `workflow_engine/handlers.py`

**Interfaces:**
- Produces:
  - `dispatch_handler(handler: str, config, resolved_config, parent_outputs) -> dict[str, Any]`
  - Raises `ValueError` for unknown handler names

- [ ] **Step 1: Create `workflow_engine/handlers.py`**

```python
import time
from random import uniform
from typing import Any


def _handle_input(
    config: dict[str, Any],
    resolved_config: dict[str, Any],
    parent_outputs: dict[str, Any],
) -> dict[str, Any]:
    return {"status": "received"}


def _handle_output(
    config: dict[str, Any],
    resolved_config: dict[str, Any],
    parent_outputs: dict[str, Any],
) -> dict[str, Any]:
    return {"aggregated": parent_outputs}


def _handle_call_external_service(
    config: dict[str, Any],
    resolved_config: dict[str, Any],
    parent_outputs: dict[str, Any],
) -> dict[str, Any]:
    time.sleep(uniform(1, 2))
    url = resolved_config.get("url") or config.get("url", "")
    return {"status": 200, "data": {"mock": True, "url": url}}


def _handle_llm(
    config: dict[str, Any],
    resolved_config: dict[str, Any],
    parent_outputs: dict[str, Any],
) -> dict[str, Any]:
    prompt = resolved_config.get("prompt") or config.get("prompt", "")
    time.sleep(uniform(1, 2))
    return {"response": f"Mock LLM output for: {prompt}"}


_HANDLERS = {
    "input": _handle_input,
    "output": _handle_output,
    "call_external_service": _handle_call_external_service,
    "llm": _handle_llm,
}


def dispatch_handler(
    handler: str,
    config: dict[str, Any],
    resolved_config: dict[str, Any],
    parent_outputs: dict[str, Any],
) -> dict[str, Any]:
    fn = _HANDLERS.get(handler)
    if fn is None:
        raise ValueError(f"Unknown handler: '{handler}'")
    return fn(config, resolved_config, parent_outputs)
```

- [ ] **Step 2: Commit**

```powershell
git add workflow_engine/handlers.py
git commit -m "feat: mocked task handlers (input, output, external_service, llm)"
```

---

## Task 7: Worker Logic + Tests

**Files:**
- Create: `workflow_engine/worker.py`
- Create: `tests/test_worker.py`

**Interfaces:**
- Consumes: `NodeExecution` model, `resolve_templates`, `dispatch_handler`, `redis_client.publish_completion`
- Produces:
  - `process_task(message: dict[str, str], worker_id: str) -> None`
  - `run_worker_loop(worker_id: str) -> None`

- [ ] **Step 1: Write failing tests**

Create `tests/test_worker.py`:

```python
import json
import pytest
from unittest.mock import patch, MagicMock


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
        status=WorkflowStatus.RUNNING,  # Already claimed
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
    call_kwargs = mock_publish.call_args[1]
    assert call_kwargs["status"] == "FAILED"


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
    mocker.patch("workflow_engine.worker.redis_client.publish_completion")

    process_task(
        {"execution_id": str(execution.id), "node_id": "A", "handler": "input", "config": "{}"},
        worker_id="w1",
    )

    node = NodeExecution.objects.get(execution=execution, node_id="A")
    assert node.output_data == {"status": "received"}
    assert node.status == WorkflowStatus.COMPLETED
```

- [ ] **Step 2: Run tests to confirm they fail**

```powershell
poetry run pytest tests/test_worker.py -v
```
Expected: `ImportError` — `worker` module doesn't exist yet.

- [ ] **Step 3: Create `workflow_engine/worker.py`**

```python
import json
import time
import uuid
from typing import Any

import structlog
from django.db.models import F
from django.utils import timezone

from workflow_engine import redis_client
from workflow_engine.handlers import dispatch_handler
from workflow_engine.models import NodeExecution, WorkflowStatus
from workflow_engine.templates import TemplateResolutionError, resolve_templates

logger = structlog.get_logger()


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
        NodeExecution.objects.filter(id=node_exec.id).update(
            status=WorkflowStatus.FAILED,
            error_message=str(exc),
            completed_at=timezone.now(),
        )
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
        NodeExecution.objects.filter(id=node_exec.id).update(
            status=WorkflowStatus.FAILED,
            error_message=str(exc),
            completed_at=timezone.now(),
        )
        redis_client.publish_completion(execution_id, node_id, "FAILED", error=str(exc))
        return

    NodeExecution.objects.filter(id=node_exec.id).update(
        status=WorkflowStatus.COMPLETED,
        output_data=result,
        input_data=resolved_config,
        completed_at=timezone.now(),
    )

    duration_ms = int((time.time() - start) * 1000)
    log.info("node_completed", duration_ms=duration_ms)
    redis_client.publish_completion(execution_id, node_id, "COMPLETED", output=result)


def run_worker_loop(worker_id: str) -> None:
    r = redis_client.get_redis()
    redis_client.ensure_consumer_groups()
    tasks_stream = "workflow.tasks"
    tasks_group = "workers"

    logger.info("worker_started", worker_id=worker_id)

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
                continue
            for _stream, messages in results:
                for msg_id, message in messages:
                    try:
                        process_task(message, worker_id)
                    except Exception as exc:
                        logger.error("task_processing_error", error=str(exc), msg_id=msg_id)
                    finally:
                        r.xack(tasks_stream, tasks_group, msg_id)
        except Exception as exc:
            logger.error("worker_loop_error", error=str(exc))
            time.sleep(1)
```

- [ ] **Step 4: Run tests to confirm they pass**

```powershell
poetry run pytest tests/test_worker.py -v
```
Expected: `4 passed`

- [ ] **Step 5: Commit**

```powershell
git add workflow_engine/worker.py tests/test_worker.py
git commit -m "feat: worker logic with idempotency guard and template resolution"
```

---

## Task 8: Orchestrator Logic + Tests

**Files:**
- Create: `workflow_engine/orchestrator.py`
- Create: `tests/test_orchestrator.py`

**Interfaces:**
- Consumes: `NodeExecution`, `WorkflowExecution`, `redis_client.publish_task`
- Produces:
  - `get_children(node_id: str, dag_json: dict) -> list[str]`
  - `decrement_and_check(execution_id: str, node_id: str) -> bool`
  - `process_completion(message: dict[str, str]) -> None`
  - `run_orchestrator_loop() -> None`

- [ ] **Step 1: Write failing tests**

Create `tests/test_orchestrator.py`:

```python
import json
import pytest
from unittest.mock import MagicMock, call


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

    # B completes first — D still has remaining_deps=1, NOT dispatched
    process_completion({
        "execution_id": str(execution.id),
        "node_id": "B",
        "status": "COMPLETED",
        "output": json.dumps({"result": "b_output"}),
    })
    mock_publish.assert_not_called()

    # C completes — D.remaining_deps=0, dispatched exactly once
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
```

- [ ] **Step 2: Run tests to confirm they fail**

```powershell
poetry run pytest tests/test_orchestrator.py -v
```
Expected: `ImportError` — `orchestrator` module doesn't exist yet.

- [ ] **Step 3: Create `workflow_engine/orchestrator.py`**

```python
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
    Returns True if it reached 0 (node is now ready to dispatch).
    Safe under concurrent updates: WHERE remaining_deps > 0 prevents over-decrement.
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

    if node_exec.status != WorkflowStatus.RUNNING:
        log.info("skipping_non_running_completion", current_status=node_exec.status)
        return

    update_fields: dict[str, Any] = {
        "status": WorkflowStatus(status),
        "completed_at": timezone.now(),
    }
    if output is not None:
        update_fields["output_data"] = output
    if error:
        update_fields["error_message"] = error

    NodeExecution.objects.filter(id=node_exec.id).update(**update_fields)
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


def run_orchestrator_loop() -> None:
    orchestrator_id = f"orchestrator-{uuid.uuid4().hex[:8]}"
    r = redis_client.get_redis()
    redis_client.ensure_consumer_groups()
    completions_stream = "workflow.completions"
    completions_group = "orchestrators"

    logger.info("orchestrator_started", orchestrator_id=orchestrator_id)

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
        except Exception as exc:
            logger.error("orchestrator_loop_error", error=str(exc))
            time.sleep(1)
```

- [ ] **Step 4: Run tests to confirm they pass**

```powershell
poetry run pytest tests/test_orchestrator.py -v
```
Expected: `5 passed`

- [ ] **Step 5: Commit**

```powershell
git add workflow_engine/orchestrator.py tests/test_orchestrator.py
git commit -m "feat: orchestrator with atomic fan-in and workflow completion tracking"
```

---

## Task 9: Management Commands

**Files:**
- Create: `workflow_engine/management/__init__.py`
- Create: `workflow_engine/management/commands/__init__.py`
- Create: `workflow_engine/management/commands/run_orchestrator.py`
- Create: `workflow_engine/management/commands/run_worker.py`

**Interfaces:**
- Produces: `python manage.py run_orchestrator` and `python manage.py run_worker` CLI entry points

- [ ] **Step 1: Create management package `__init__.py` files** (both empty)

```powershell
mkdir "C:\Users\s606276\PycharmProjects\Workflow\workflow_engine\management"
mkdir "C:\Users\s606276\PycharmProjects\Workflow\workflow_engine\management\commands"
New-Item "C:\Users\s606276\PycharmProjects\Workflow\workflow_engine\management\__init__.py" -ItemType File
New-Item "C:\Users\s606276\PycharmProjects\Workflow\workflow_engine\management\commands\__init__.py" -ItemType File
```

- [ ] **Step 2: Create `workflow_engine/management/commands/run_orchestrator.py`**

```python
import django.db
from django.core.management.base import BaseCommand

from workflow_engine.orchestrator import run_orchestrator_loop


class Command(BaseCommand):
    help = "Start the workflow orchestrator event loop"

    def handle(self, *args: object, **options: object) -> None:
        django.db.close_old_connections()
        run_orchestrator_loop()
```

- [ ] **Step 3: Create `workflow_engine/management/commands/run_worker.py`**

```python
import uuid

import django.db
from django.core.management.base import BaseCommand

from workflow_engine.worker import run_worker_loop


class Command(BaseCommand):
    help = "Start a workflow task worker"

    def handle(self, *args: object, **options: object) -> None:
        django.db.close_old_connections()
        worker_id = f"worker-{uuid.uuid4().hex[:8]}"
        self.stdout.write(f"Starting worker {worker_id}")
        run_worker_loop(worker_id)
```

- [ ] **Step 4: Verify commands are registered**

```powershell
poetry run python manage.py help run_orchestrator
poetry run python manage.py help run_worker
```
Expected: help text for each command, no errors.

- [ ] **Step 5: Commit**

```powershell
git add workflow_engine/management/
git commit -m "feat: management commands run_orchestrator and run_worker"
```

---

## Task 10: API Views + Serializers

**Files:**
- Create: `workflow_engine/serializers.py`
- Create: `workflow_engine/views.py`
- Create: `workflow_engine/urls.py`

**Interfaces:**
- Consumes: `WorkflowExecution`, `NodeExecution`, `validate_dag`, `redis_client.publish_task`
- Produces: REST endpoints at `/workflows`, `/workflows/<id>/trigger`, `/workflows/<id>`, `/workflows/<id>/results`, `/workflows/<id>/retry/<node_id>`, `/health`

- [ ] **Step 1: Create `workflow_engine/serializers.py`**

```python
from rest_framework import serializers

from workflow_engine.models import NodeExecution, WorkflowExecution


class NodeExecutionSerializer(serializers.ModelSerializer):
    class Meta:
        model = NodeExecution
        fields = [
            "node_id",
            "handler",
            "status",
            "remaining_deps",
            "attempt_count",
            "started_at",
            "completed_at",
            "error_message",
        ]


class WorkflowExecutionSerializer(serializers.ModelSerializer):
    nodes = NodeExecutionSerializer(many=True, read_only=True)

    class Meta:
        model = WorkflowExecution
        fields = ["id", "name", "status", "created_at", "triggered_at", "completed_at", "nodes"]


class WorkflowSubmitSerializer(serializers.Serializer):
    name = serializers.CharField(max_length=255)
    dag = serializers.DictField()
```

- [ ] **Step 2: Create `workflow_engine/views.py`**

```python
from typing import Any

import structlog
from django.db import transaction
from django.db.models import F
from django.utils import timezone
from rest_framework import status
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView

from workflow_engine import redis_client
from workflow_engine.dag import DagValidationError, validate_dag
from workflow_engine.models import NodeExecution, WorkflowExecution, WorkflowStatus
from workflow_engine.serializers import WorkflowExecutionSerializer, WorkflowSubmitSerializer

logger = structlog.get_logger()


class WorkflowSubmitView(APIView):
    def post(self, request: Request) -> Response:
        serializer = WorkflowSubmitSerializer(data=request.data)
        if not serializer.is_valid():
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)

        dag_json: dict[str, Any] = serializer.validated_data["dag"]

        try:
            nodes = validate_dag(dag_json)
        except DagValidationError as exc:
            return Response({"error": str(exc)}, status=status.HTTP_400_BAD_REQUEST)

        with transaction.atomic():
            execution = WorkflowExecution.objects.create(
                name=serializer.validated_data["name"],
                dag_json=dag_json,
            )
            NodeExecution.objects.bulk_create([
                NodeExecution(
                    execution=execution,
                    node_id=node.id,
                    handler=node.handler,
                    config=node.config,
                    remaining_deps=len(node.dependencies),
                )
                for node in nodes
            ])

        logger.info("workflow_submitted", execution_id=str(execution.id))
        return Response({"execution_id": str(execution.id)}, status=status.HTTP_201_CREATED)


class WorkflowTriggerView(APIView):
    def post(self, request: Request, execution_id: str) -> Response:
        try:
            execution = WorkflowExecution.objects.get(id=execution_id)
        except WorkflowExecution.DoesNotExist:
            return Response({"error": "Not found"}, status=status.HTTP_404_NOT_FOUND)

        if execution.status != WorkflowStatus.PENDING:
            return Response(
                {"error": f"Execution is {execution.status}, expected PENDING"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        execution.status = WorkflowStatus.RUNNING
        execution.triggered_at = timezone.now()
        execution.save(update_fields=["status", "triggered_at"])

        root_nodes = NodeExecution.objects.filter(execution=execution, remaining_deps=0)
        for node in root_nodes:
            redis_client.publish_task(
                execution_id=str(execution.id),
                node_id=node.node_id,
                handler=node.handler,
                config=node.config,
            )

        logger.info("workflow_triggered", execution_id=execution_id)
        return Response({"status": "triggered"}, status=status.HTTP_202_ACCEPTED)


class WorkflowStatusView(APIView):
    def get(self, request: Request, execution_id: str) -> Response:
        try:
            execution = WorkflowExecution.objects.prefetch_related("nodes").get(
                id=execution_id
            )
        except WorkflowExecution.DoesNotExist:
            return Response({"error": "Not found"}, status=status.HTTP_404_NOT_FOUND)

        return Response(WorkflowExecutionSerializer(execution).data)


class WorkflowResultsView(APIView):
    def get(self, request: Request, execution_id: str) -> Response:
        try:
            execution = WorkflowExecution.objects.get(id=execution_id)
        except WorkflowExecution.DoesNotExist:
            return Response({"error": "Not found"}, status=status.HTTP_404_NOT_FOUND)

        nodes = NodeExecution.objects.filter(execution=execution).values(
            "node_id", "status", "output_data"
        )
        results = {n["node_id"]: n["output_data"] for n in nodes if n["output_data"] is not None}

        return Response(
            {"execution_id": execution_id, "status": execution.status, "results": results}
        )


class WorkflowRetryView(APIView):
    def post(self, request: Request, execution_id: str, node_id: str) -> Response:
        try:
            execution = WorkflowExecution.objects.get(id=execution_id)
        except WorkflowExecution.DoesNotExist:
            return Response({"error": "Not found"}, status=status.HTTP_404_NOT_FOUND)

        try:
            failed_node = NodeExecution.objects.get(execution=execution, node_id=node_id)
        except NodeExecution.DoesNotExist:
            return Response(
                {"error": f"Node '{node_id}' not found"}, status=status.HTTP_404_NOT_FOUND
            )

        if failed_node.status != WorkflowStatus.FAILED:
            return Response(
                {"error": f"Node '{node_id}' is {failed_node.status}, expected FAILED"},
                status=status.HTTP_400_BAD_REQUEST,
            )

        dag_json = execution.dag_json
        descendants = _get_descendants(node_id, dag_json)
        nodes_to_reset = {node_id} | descendants

        with transaction.atomic():
            for nid in nodes_to_reset:
                node_data = next(n for n in dag_json["nodes"] if n["id"] == nid)
                deps: set[str] = set(node_data.get("dependencies", []))
                # remaining_deps = count of direct deps that are also being reset
                remaining = len(deps & nodes_to_reset)
                NodeExecution.objects.filter(execution=execution, node_id=nid).update(
                    status=WorkflowStatus.PENDING,
                    output_data=None,
                    error_message=None,
                    started_at=None,
                    completed_at=None,
                    remaining_deps=remaining,
                    attempt_count=F("attempt_count") + 1,
                )
            WorkflowExecution.objects.filter(id=execution_id).update(
                status=WorkflowStatus.RUNNING
            )

        redis_client.publish_task(
            execution_id=execution_id,
            node_id=node_id,
            handler=failed_node.handler,
            config=failed_node.config,
        )

        logger.info(
            "workflow_retry_triggered",
            execution_id=execution_id,
            node_id=node_id,
            descendants=list(descendants),
        )
        return Response(
            {"status": "retry_triggered", "nodes_reset": list(nodes_to_reset)},
            status=status.HTTP_202_ACCEPTED,
        )


class HealthView(APIView):
    def get(self, request: Request) -> Response:
        db_status = "ok"
        redis_status = "ok"

        try:
            from django.db import connection
            connection.ensure_connection()
        except Exception:
            db_status = "error"

        try:
            redis_client.get_redis().ping()
        except Exception:
            redis_status = "error"

        overall = "ok" if db_status == "ok" and redis_status == "ok" else "error"
        http_code = (
            status.HTTP_200_OK if overall == "ok" else status.HTTP_503_SERVICE_UNAVAILABLE
        )
        return Response({"status": overall, "postgres": db_status, "redis": redis_status}, status=http_code)


def _get_descendants(node_id: str, dag_json: dict[str, Any]) -> set[str]:
    """Forward DFS to collect all descendants of node_id."""
    children_map: dict[str, list[str]] = {}
    for node in dag_json["nodes"]:
        for dep in node.get("dependencies", []):
            children_map.setdefault(dep, []).append(node["id"])

    result: set[str] = set()
    stack = list(children_map.get(node_id, []))
    while stack:
        child = stack.pop()
        if child not in result:
            result.add(child)
            stack.extend(children_map.get(child, []))
    return result
```

- [ ] **Step 3: Create `workflow_engine/urls.py`**

```python
from django.urls import path

from workflow_engine.views import (
    HealthView,
    WorkflowResultsView,
    WorkflowRetryView,
    WorkflowStatusView,
    WorkflowSubmitView,
    WorkflowTriggerView,
)

urlpatterns = [
    path("workflows", WorkflowSubmitView.as_view(), name="workflow-submit"),
    path("workflows/trigger/<str:execution_id>", WorkflowTriggerView.as_view(), name="workflow-trigger"),
    path("workflows/<str:execution_id>", WorkflowStatusView.as_view(), name="workflow-status"),
    path("workflows/<str:execution_id>/results", WorkflowResultsView.as_view(), name="workflow-results"),
    path("workflows/<str:execution_id>/retry/<str:node_id>", WorkflowRetryView.as_view(), name="workflow-retry"),
    path("health", HealthView.as_view(), name="health"),
]
```

- [ ] **Step 4: Verify Django check passes**

```powershell
poetry run python manage.py check
```
Expected: `System check identified no issues (0 silenced).`

- [ ] **Step 5: Run all tests**

```powershell
poetry run pytest tests/ -v
```
Expected: all tests pass.

- [ ] **Step 6: Commit**

```powershell
git add workflow_engine/serializers.py workflow_engine/views.py workflow_engine/urls.py
git commit -m "feat: REST API endpoints for workflow submit, trigger, status, results, retry"
```

---

## Task 11: Dockerfile + Docker Compose

**Files:**
- Create: `Dockerfile`
- Create: `docker-compose.yml`

**Interfaces:**
- Produces: single `docker-compose up` starts all 5 services with correct ordering

- [ ] **Step 1: Create `Dockerfile`**

```dockerfile
# Stage 1 — build dependencies
FROM python:3.10-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    POETRY_VERSION=1.8.3 \
    POETRY_NO_INTERACTION=1 \
    POETRY_VIRTUALENVS_CREATE=false

RUN pip install --no-cache-dir "poetry==$POETRY_VERSION" poetry-plugin-export

WORKDIR /app
COPY pyproject.toml poetry.lock* ./
RUN poetry export -f requirements.txt --without-hashes --only main -o requirements.txt && \
    pip install --no-cache-dir --prefix=/install -r requirements.txt

# Stage 2 — lean runtime image
FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY --from=builder /install /usr/local
COPY . .

RUN addgroup --system app && adduser --system --ingroup app app
USER app

EXPOSE 8000
```

- [ ] **Step 2: Create `docker-compose.yml`**

```yaml
version: "3.9"

services:
  postgres:
    image: postgres:15-alpine
    environment:
      POSTGRES_USER: workflow
      POSTGRES_PASSWORD: workflow
      POSTGRES_DB: workflow
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U workflow"]
      interval: 5s
      timeout: 5s
      retries: 10

  redis:
    image: redis:7-alpine
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 5s
      retries: 10

  api:
    build: .
    command: >
      sh -c "python manage.py migrate --noinput &&
             python manage.py runserver 0.0.0.0:8000"
    env_file: .env
    ports:
      - "8000:8000"
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    restart: on-failure

  orchestrator:
    build: .
    command: python manage.py run_orchestrator
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    restart: on-failure

  worker:
    build: .
    command: python manage.py run_worker
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    restart: on-failure

volumes:
  postgres_data:
```

- [ ] **Step 3: Create `.env` for local Docker use**

```
DJANGO_SECRET_KEY=local-docker-dev-key
DEBUG=false
DATABASE_URL=postgresql://workflow:workflow@postgres:5432/workflow
REDIS_URL=redis://redis:6379/0
```

- [ ] **Step 4: Build and verify containers start**

```powershell
docker-compose build
docker-compose up -d
docker-compose ps
```
Expected: all 5 services show as `running` or `healthy` within ~30 seconds.

- [ ] **Step 5: Smoke-test health endpoint**

```powershell
curl http://localhost:8000/health
```
Expected: `{"status":"ok","postgres":"ok","redis":"ok"}`

- [ ] **Step 6: Commit**

```powershell
docker-compose down
git add Dockerfile docker-compose.yml .env
git commit -m "feat: multi-stage Dockerfile and docker-compose with all 5 services"
```

---

## Task 12: README + DESIGN.md

**Files:**
- Create: `README.md`
- Create: `DESIGN.md`

- [ ] **Step 1: Create `README.md`**

```markdown
# Workflow Engine

Event-Driven Workflow Orchestration Engine — Django + Redis Streams + PostgreSQL.

## Quick Start

```bash
cp .env.example .env
docker-compose up --build
```

API is available at `http://localhost:8000`.

## Running Tests

```bash
poetry install
poetry run pytest tests/ -v
```

## Scale Workers

```bash
docker-compose up --scale worker=3
```

## Example: Submit and Trigger the Parallel API Fetcher

**1. Submit workflow:**
```bash
curl -X POST http://localhost:8000/workflows \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Parallel API Fetcher",
    "dag": {
      "nodes": [
        {"id": "input", "handler": "input", "dependencies": []},
        {"id": "get_user", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://example.com/users"}},
        {"id": "get_posts", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://example.com/posts"}},
        {"id": "get_comments", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://example.com/comments"}},
        {"id": "output", "handler": "output", "dependencies": ["get_user", "get_posts", "get_comments"]}
      ]
    }
  }'
# Returns: {"execution_id": "<uuid>"}
```

**2. Trigger execution:**
```bash
curl -X POST http://localhost:8000/workflows/trigger/<execution_id>
```

**3. Poll status:**
```bash
curl http://localhost:8000/workflows/<execution_id>
```

**4. Get results:**
```bash
curl http://localhost:8000/workflows/<execution_id>/results
```

**5. Retry a failed node:**
```bash
curl -X POST http://localhost:8000/workflows/<execution_id>/retry/<node_id>
```

## API Reference

| Method | Path | Description |
|---|---|---|
| `POST` | `/workflows` | Submit workflow, returns `execution_id` |
| `POST` | `/workflows/trigger/:id` | Start execution |
| `GET` | `/workflows/:id` | Execution + node status |
| `GET` | `/workflows/:id/results` | Final aggregated outputs |
| `POST` | `/workflows/:id/retry/:node_id` | Retry failed node + descendants |
| `GET` | `/health` | Service health check |

## Architecture

```
Client → Django API → PostgreSQL
                         ↑
              Orchestrator (XREADGROUP completions)
                    ↓             ↑
              Redis Streams    Worker × N
           (tasks / completions)
```
```

- [ ] **Step 2: Create `DESIGN.md`**

```markdown
# Design Decisions

## Approach B: Pure Event-Driven with two Redis Streams

Two streams: `workflow.tasks` (orchestrator→workers) and `workflow.completions` (workers→orchestrator). No polling.

## Fan-in Race Condition

The hardest problem: if B and C complete simultaneously, D must be dispatched exactly once.

**Solution:** PostgreSQL atomic `UPDATE remaining_deps = remaining_deps - 1 WHERE remaining_deps > 0`. Only the UPDATE that decrements to 0 triggers dispatch. No application-level locks, no Redis SETNX. One SQL statement handles it.

## Idempotency

Workers use `UPDATE node_execution SET status='RUNNING' WHERE status='PENDING' RETURNING id`. If nothing is returned, another worker already claimed it — skip. The orchestrator skips completions for nodes not in `RUNNING` state.

## Why Single Orchestrator Instance

The fan-in counter approach works with a single orchestrator consuming serially from the completions stream. Multiple orchestrator instances would need distributed locking on the fan-in counter — adding complexity for no benefit at this scale.

## Targeted Retry

When a node fails, we reset it and all forward descendants (DFS). `remaining_deps` is recalculated as `count of direct deps that are also being reset` — so deps that already completed stay counted as 0. Only the failed node is re-published; its descendants are re-dispatched by the orchestrator as normal when their parents complete.

## Trade-offs

- **Single orchestrator:** simpler, no distributed locks. Bottleneck if completions exceed ~10k/sec — upgrade path: shard by execution_id.
- **No message retry on worker crash:** Redis Streams consumer groups auto-redeliver un-ACKed messages. If worker crashes mid-task, the message is redelivered; the idempotency guard prevents double execution.
- **SQLite for tests:** `select_for_update()` is not fully enforced in SQLite, but unit tests aren't testing concurrency — they test logic. PostgreSQL enforces it in production.
```

- [ ] **Step 3: Commit**

```powershell
git add README.md DESIGN.md
git commit -m "docs: README with quick-start and DESIGN.md with key decisions"
```

---

## Task 13: Full Test Run + Integration Smoke Test

- [ ] **Step 1: Run all unit tests**

```powershell
poetry run pytest tests/ -v --tb=short
```
Expected: all tests pass, zero failures.

- [ ] **Step 2: Start the stack and run the example payload**

```powershell
docker-compose up -d
Start-Sleep -Seconds 10
```

```powershell
$response = Invoke-RestMethod -Method POST -Uri "http://localhost:8000/workflows" `
  -ContentType "application/json" `
  -Body '{
    "name": "Parallel API Fetcher",
    "dag": {
      "nodes": [
        {"id": "input", "handler": "input", "dependencies": []},
        {"id": "get_user", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://example.com/users"}},
        {"id": "get_posts", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://example.com/posts"}},
        {"id": "get_comments", "handler": "call_external_service", "dependencies": ["input"], "config": {"url": "http://example.com/comments"}},
        {"id": "output", "handler": "output", "dependencies": ["get_user", "get_posts", "get_comments"]}
      ]
    }
  }'
$execId = $response.execution_id
Write-Host "Execution ID: $execId"
```

- [ ] **Step 3: Trigger execution**

```powershell
Invoke-RestMethod -Method POST -Uri "http://localhost:8000/workflows/trigger/$execId"
```

- [ ] **Step 4: Poll until COMPLETED (workers sleep 1-2s each)**

```powershell
do {
  Start-Sleep -Seconds 2
  $status = Invoke-RestMethod -Uri "http://localhost:8000/workflows/$execId"
  Write-Host "Status: $($status.status)"
} until ($status.status -in @("COMPLETED", "FAILED"))
```

- [ ] **Step 5: Retrieve results**

```powershell
Invoke-RestMethod -Uri "http://localhost:8000/workflows/$execId/results"
```
Expected: `results` contains `input`, `get_user`, `get_posts`, `get_comments`, `output` with mock data. `output.aggregated` has all three service results.

- [ ] **Step 6: Final commit**

```powershell
docker-compose down
git add .
git commit -m "chore: verified full stack integration with parallel API fetcher workflow"
```
