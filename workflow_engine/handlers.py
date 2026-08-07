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
