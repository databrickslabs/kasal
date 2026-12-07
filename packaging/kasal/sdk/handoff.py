"""What the config run hands to the generate run, besides the pipeline config.

The Pipeline Config Generator reads the Power BI model once and answers with
the proposed configuration **and** with what it read: the measures with their
DAX, the queries behind the tables, the relationships, where each measure is
drawn, the columns visuals aggregate without a measure, and the report scope.
In a flow the next crew receives all of it. Run as two commands, the generator
used to receive the configuration alone and read the model a second time
through the Power BI API, where many measures come back as a bare column name
instead of their DAX, so fewer of them could be translated.

The config run therefore writes each of these values as a file of its own, and
the ``generate`` run of the settings template reads them with
``${output:config/<file>}``. The option of the UC Metric View Generator each
file feeds has the name of the key.

The key list is a copy of ``UCMV_HANDOFF_KEYS`` (the backend's
``services/flow_builder/modules/handoff_json.py``), because ``kasal.sdk`` must
import without the backend. A test in the backend's suite keeps the two equal.
"""

from __future__ import annotations

import json
from typing import Any, Iterable, Mapping, Sequence

from kasal.sdk.tool_errors import as_json_object

__all__ = [
    "CONFIG_KEY",
    "HANDOFF_FILES",
    "HANDOFF_KEYS",
    "config_answer",
    "handoff_texts",
    "live_config_answer",
]

#: The key that makes an answer the config generator's.
CONFIG_KEY = "proposed_config"
#: Key of the config generator's answer -> the file a run writes it to. The
#: keys, in this order, are the backend's ``UCMV_HANDOFF_KEYS``.
HANDOFF_FILES: dict[str, str] = {
    "measures_json": "measures.json",
    "mquery_json": "mquery.json",
    "relationships_json": "relationships.json",
    "visual_usage_index": "visual_usage_index.json",
    "implicit_column_measures": "implicit_column_measures.json",
    "report_scope": "report_scope.json",
}
HANDOFF_KEYS: tuple[str, ...] = tuple(HANDOFF_FILES)

_MAX_JSON_DEPTH = 6


def config_answer(value: Any, depth: int = 0) -> dict[str, Any] | None:
    """The config generator's answer inside a value, wherever it sits.

    The answer can be nested (a flow's crews, a trace's output), sometimes as
    text; a filled ``proposed_config`` is what identifies it.
    """
    if depth > _MAX_JSON_DEPTH:
        return None
    if isinstance(value, str):
        parsed = as_json_object(value)
        return config_answer(parsed, depth + 1) if parsed is not None else None
    if isinstance(value, Mapping):
        config = value.get(CONFIG_KEY)
        if isinstance(config, Mapping) and config:
            return dict(value)
        children: Iterable[Any] = value.values()
    elif isinstance(value, (list, tuple)):
        children = value
    else:
        return None
    for child in children:
        found = config_answer(child, depth + 1)
        if found is not None:
            return found
    return None


def live_config_answer(
    result: Any, answers: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    """The config generator's answer of a run: in its result, else in the
    newest tool answer its trace holds (a flow's result is its last crew's).
    Empty when the run has none.
    """
    found = config_answer(result)
    for answer in reversed(list(answers)):
        if found is not None:
            break
        found = config_answer(answer)
    return found or {}


def handoff_texts(answer: Mapping[str, Any]) -> dict[str, str]:
    """File name -> content for each hand-off value the answer carries.

    A value is written as the tool gave it: a list or mapping as JSON (an empty
    one included, so that the file exists and the next run reads "nothing"
    rather than failing on a missing file), text as it is. A key the answer
    does not have, or whose value is null, gets no file.
    """
    texts: dict[str, str] = {}
    for key, name in HANDOFF_FILES.items():
        value = answer.get(key)
        if isinstance(value, (Mapping, list, tuple)):
            texts[name] = json.dumps(value, indent=2, ensure_ascii=False, default=str)
        elif isinstance(value, str) and value.strip():
            texts[name] = value
    return texts
