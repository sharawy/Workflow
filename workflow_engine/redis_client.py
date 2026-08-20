import json
from typing import Any

import redis as redis_lib
from redis.backoff import ExponentialBackoff
from redis.retry import Retry
from django.conf import settings

_client: redis_lib.Redis | None = None  # type: ignore[type-arg]

_RETRY = Retry(ExponentialBackoff(cap=10, base=1), retries=6)
_RETRY_ERRORS = [redis_lib.exceptions.ConnectionError, redis_lib.exceptions.TimeoutError]


def get_redis() -> redis_lib.Redis:  # type: ignore[type-arg]
    global _client
    if _client is None:
        _client = redis_lib.from_url(
            settings.REDIS_URL,
            decode_responses=True,
            retry=_RETRY,
            retry_on_error=_RETRY_ERRORS,
            health_check_interval=30,
            socket_keepalive=True,
        )
    return _client


def reset() -> None:
    """Force a fresh connection on the next get_redis() call (e.g. after restart)."""
    global _client
    _client = None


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
    """Create consumer groups idempotently — BUSYGROUP means group already exists."""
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
