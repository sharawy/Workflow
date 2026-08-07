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
