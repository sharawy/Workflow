import json
from unittest.mock import MagicMock

import pytest
import redis as redis_lib

from workflow_engine import redis_client


@pytest.fixture(autouse=True)
def _reset_client_singleton() -> None:
    """redis_client caches a module-level singleton — reset it between tests."""
    redis_client._client = None
    yield
    redis_client._client = None


def test_get_redis_creates_and_caches_singleton(mocker: MagicMock) -> None:
    mock_instance = MagicMock()
    mock_from_url = mocker.patch(
        "workflow_engine.redis_client.redis_lib.from_url", return_value=mock_instance
    )

    first = redis_client.get_redis()
    second = redis_client.get_redis()

    assert first is second is mock_instance
    mock_from_url.assert_called_once()


def test_publish_task_sends_expected_fields(mocker: MagicMock) -> None:
    mock_redis = MagicMock()
    mocker.patch("workflow_engine.redis_client.get_redis", return_value=mock_redis)

    redis_client.publish_task(
        execution_id="exec-1", node_id="A", handler="input", config={"k": "v"}
    )

    mock_redis.xadd.assert_called_once()
    stream_name, fields = mock_redis.xadd.call_args[0]
    assert stream_name == "workflow.tasks"
    assert fields["execution_id"] == "exec-1"
    assert fields["node_id"] == "A"
    assert fields["handler"] == "input"
    assert json.loads(fields["config"]) == {"k": "v"}


def test_publish_completion_includes_output_when_present(mocker: MagicMock) -> None:
    mock_redis = MagicMock()
    mocker.patch("workflow_engine.redis_client.get_redis", return_value=mock_redis)

    redis_client.publish_completion(
        "exec-1", "A", "COMPLETED", output={"result": 1}
    )

    stream_name, fields = mock_redis.xadd.call_args[0]
    assert stream_name == "workflow.completions"
    assert fields["status"] == "COMPLETED"
    assert json.loads(fields["output"]) == {"result": 1}
    assert "error" not in fields


def test_publish_completion_includes_error_when_present(mocker: MagicMock) -> None:
    mock_redis = MagicMock()
    mocker.patch("workflow_engine.redis_client.get_redis", return_value=mock_redis)

    redis_client.publish_completion("exec-1", "A", "FAILED", error="boom")

    _, fields = mock_redis.xadd.call_args[0]
    assert fields["error"] == "boom"
    assert "output" not in fields


def test_ensure_consumer_groups_creates_groups(mocker: MagicMock) -> None:
    mock_redis = MagicMock()
    mocker.patch("workflow_engine.redis_client.get_redis", return_value=mock_redis)

    redis_client.ensure_consumer_groups()

    assert mock_redis.xgroup_create.call_count == 2


def test_ensure_consumer_groups_ignores_busygroup_error(mocker: MagicMock) -> None:
    mock_redis = MagicMock()
    mock_redis.xgroup_create.side_effect = redis_lib.exceptions.ResponseError(
        "BUSYGROUP Consumer Group name already exists"
    )
    mocker.patch("workflow_engine.redis_client.get_redis", return_value=mock_redis)

    # Should not raise.
    redis_client.ensure_consumer_groups()


def test_ensure_consumer_groups_reraises_other_response_errors(mocker: MagicMock) -> None:
    mock_redis = MagicMock()
    mock_redis.xgroup_create.side_effect = redis_lib.exceptions.ResponseError(
        "WRONGTYPE something else"
    )
    mocker.patch("workflow_engine.redis_client.get_redis", return_value=mock_redis)

    with pytest.raises(redis_lib.exceptions.ResponseError):
        redis_client.ensure_consumer_groups()

