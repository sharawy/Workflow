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
