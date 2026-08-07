import pytest
from unittest.mock import MagicMock

from workflow_engine.handlers import dispatch_handler


@pytest.fixture(autouse=True)
def _no_sleep(mocker: MagicMock) -> None:
    """Handlers sleep 1-2s to simulate latency — skip that in unit tests."""
    mocker.patch("workflow_engine.handlers.time.sleep")


def test_input_handler_returns_received() -> None:
    result = dispatch_handler("input", {}, {}, {})
    assert result == {"status": "received"}


def test_output_handler_aggregates_parent_outputs() -> None:
    parent_outputs = {"a": {"x": 1}, "b": {"y": 2}}
    result = dispatch_handler("output", {}, {}, parent_outputs)
    assert result == {"aggregated": parent_outputs}


def test_call_external_service_uses_resolved_url() -> None:
    result = dispatch_handler(
        "call_external_service",
        {"url": "http://original"},
        {"url": "http://resolved"},
        {},
    )
    assert result["status"] == 200
    assert result["data"]["url"] == "http://resolved"


def test_call_external_service_falls_back_to_raw_config_url() -> None:
    result = dispatch_handler(
        "call_external_service",
        {"url": "http://raw"},
        {},
        {},
    )
    assert result["data"]["url"] == "http://raw"


def test_llm_handler_uses_resolved_prompt() -> None:
    result = dispatch_handler(
        "llm", {"prompt": "raw"}, {"prompt": "resolved prompt"}, {}
    )
    assert result["response"] == "Mock LLM output for: resolved prompt"


def test_llm_handler_falls_back_to_raw_config_prompt() -> None:
    result = dispatch_handler("llm", {"prompt": "raw prompt"}, {}, {})
    assert result["response"] == "Mock LLM output for: raw prompt"


def test_unknown_handler_raises_value_error() -> None:
    with pytest.raises(ValueError, match="Unknown handler"):
        dispatch_handler("not_a_real_handler", {}, {}, {})

