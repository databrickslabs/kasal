"""Find the JSON payload a crew handed off, inside the agent's narrative.

A crew's output often wraps its tool payload in prose ("Here is the full output:
{...}"). The flow handoff needs that payload whole: a Pipeline Config Generator
result is ``{"proposed_config": ..., "measures_json": ..., "mquery_json": ...}``,
nested three and more levels deep.

The earlier regex (``\\{[^{}]*(?:\\{[^{}]*\\}[^{}]*)*\\}``) tolerated ONE level of
nesting, so on such a payload it matched an INNER object (``{"Fact_OTC": [...]}``)
and the next crew silently received empty defaults instead of the real data.

``handoff_config`` decides what the next crew's ``config_json`` becomes: the
handed-off pipeline config, with any switches the crew's own ``config_json``
already sets (``read_from_source_layer``, ``slicer_parameters`` ...) kept on top.
"""

import json

# Pipeline Config Generator result keys the flow injects into the next crew's UC
# Metric View Generator config, by the same name (only into an empty value).
UCMV_HANDOFF_KEYS = (
    "measures_json",
    "mquery_json",
    "relationships_json",
    "visual_usage_index",
    "implicit_column_measures",
    "report_scope",
)

# Keys that make a dict a pipeline config of its own (join maps, filters,
# resolutions), as opposed to a handful of switches.
PIPELINE_CONFIG_KEYS = (
    "join_key_map",
    "enrichment_joins",
    "filter_sets",
    "measure_resolutions",
)


def handoff_config(existing: object, payload: dict[str, object]) -> str | None:
    """The next crew's ``config_json`` after a pipeline config was handed off.

    - Empty ``existing`` (blank, ``{}``, ``null``): the handed-off config.
    - ``existing`` holds switches only (a JSON object with none of
      ``PIPELINE_CONFIG_KEYS``): the handed-off config with those switches on
      top, so a crew can turn on read mode and still receive the join maps.
    - ``existing`` is a pipeline config of its own, or not a JSON object: None,
      the caller leaves it as it is (a manually provided config is never
      replaced).
    """
    text = existing if isinstance(existing, str) else ""
    if not text or text in ("{}", "null") or len(text) <= 10:
        return json.dumps(payload)
    try:
        own = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(own, dict) or any(k in own for k in PIPELINE_CONFIG_KEYS):
        return None
    return json.dumps({**payload, **own})


def extract_first_json_object(raw: str) -> dict[str, object] | None:
    """The first complete top-level JSON object in ``raw``, or None.

    A balanced-brace scan from the first ``{`` that skips braces inside string
    literals (escape-aware). Returns None when there is no object, when the
    braces never balance, or when the balanced span is not valid JSON.
    """
    if not raw or not isinstance(raw, str):
        return None
    start = raw.find("{")
    if start == -1:
        return None
    depth = 0
    in_string = False
    escape = False
    for i in range(start, len(raw)):
        ch = raw[i]
        if in_string:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                try:
                    parsed = json.loads(raw[start : i + 1])
                except json.JSONDecodeError:
                    return None
                return parsed if isinstance(parsed, dict) else None
    return None


#: The generator's source-layer keys: the deployer creates the views they describe before
#: the metric views that read them. A step between the generator and the deployer (the
#: validator) passes the YAML on but not these.
SOURCE_LAYER_KEYS = ("source_layer_ddl", "source_layer_read_mode")


def wants_ucmv_output(cfg: dict[str, object]) -> bool:
    """Whether a tool's config takes a handed-off ``ucmv_output``: it has none yet and no
    YAML given by hand (``yaml_specs_json``)."""
    manual = cfg.get("yaml_specs_json")
    if manual and manual not in ("{}", None, ""):
        return False
    return not cfg.get("ucmv_output") or cfg["ucmv_output"] in (None, "null", "")


def ucmv_output_payload(
    chosen: dict[str, object], outputs: list[dict[str, object]]
) -> dict[str, object]:
    """``chosen`` (the handed-off output with ``yaml``) with the source layer of the
    generator answer it carries the views of, when it has none itself.

    In config -> generator -> validator -> deployer the deployer is handed the validator's
    answer, which has the YAML but not the source layer, so in read mode the views the
    metric views read would never be created. The layer is taken from another output whose
    ``yaml`` covers every view of ``chosen``; ``chosen`` itself is not changed."""
    if any(chosen.get(key) for key in SOURCE_LAYER_KEYS):
        return chosen
    views = chosen.get("yaml")
    if not isinstance(views, dict) or not views:
        return chosen
    for other in outputs:
        theirs = other.get("yaml") if isinstance(other, dict) else None
        if other is chosen or not isinstance(theirs, dict):
            continue
        if other.get("source_layer_ddl") and set(views) <= set(theirs):
            layer = {k: other[k] for k in SOURCE_LAYER_KEYS if k in other}
            return {**chosen, **layer}
    return chosen


def _is_empty(value: object) -> bool:
    return not value or value in ("null", "{}", "[]")


def keyed_input(cfg: dict[str, object], prev_data: dict[str, object]) -> str | None:
    """The input ``keyed_handoff`` hands ``prev_data`` to, when the tool has it."""
    if "visual_mappings_json" in cfg and (
        "visual_mappings" in prev_data or "visual_mappings_json" in prev_data
    ):
        return "visual_mappings_json"
    if "report_references_json" in cfg and isinstance(prev_data.get("reports"), list):
        return "report_references_json"
    return None


def keyed_handoff(
    cfg: dict[str, object], prev_data: dict[str, object]
) -> tuple[bool, list[str]]:
    """Hand an earlier crew's tool answer to the input of the same name.

    Returns ``(matched, injected)``: ``matched`` when ``prev_data`` is an answer
    of a kind this tool takes (the caller then stops looking at it), ``injected``
    the config keys filled. A key is only filled when it is empty, so a value
    given by hand is never replaced.

    - Visual mappings (``visual_mappings`` / ``visual_mappings_json``, from the
      PBI Visual-UCMV Mapper) -> ``visual_mappings_json`` (Dashboard Creator).
    - Report references (a top-level ``reports`` list, from the Power BI Report
      References Tool) -> ``report_references_json`` (PBI Visual-UCMV Mapper).
      Without this the mapper of the ``dashboard`` flow found no report and
      answered "No report_references_json available".
    """
    target = keyed_input(cfg, prev_data)
    if target is None:
        return False, []
    if not _is_empty(cfg.get(target)):
        return True, []
    raw: object = prev_data
    if target == "visual_mappings_json":
        raw = prev_data.get(target) or prev_data.get("visual_mappings", [])
    cfg[target] = raw if isinstance(raw, str) else json.dumps(raw)
    return True, [target]
