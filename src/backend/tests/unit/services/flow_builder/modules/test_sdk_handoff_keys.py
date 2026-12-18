"""The hand-off keys the pip package knows must be the ones a flow hands over.

A flow injects the Pipeline Config Generator's `UCMV_HANDOFF_KEYS` into the
next crew's UC Metric View Generator. Run as two commands (`kasal run config`,
then `kasal run generate`), the config run writes each of them as a file and
the generate run reads it. `kasal.sdk.handoff.HANDOFF_KEYS` is a copy of the
list, because the pip package's SDK must import without the backend; this test
fails when the copy drifts, so a key a flow gains is not left behind by the
two-command path.
"""

import json
import sys
from pathlib import Path

from src.services.flow_builder.modules.handoff_json import (
    UCMV_HANDOFF_KEYS,
    handoff_config,
)

_PACKAGING = Path(__file__).resolve().parents[7] / "packaging"
if str(_PACKAGING) not in sys.path:
    sys.path.insert(0, str(_PACKAGING))

from kasal.sdk.definitions import TOOL_OPTIONS  # noqa: E402
from kasal.sdk.handoff import HANDOFF_FILES, HANDOFF_KEYS  # noqa: E402
from kasal.sdk.settings import load_settings  # noqa: E402


def test_the_sdk_hands_over_what_a_flow_hands_over() -> None:
    assert HANDOFF_KEYS == UCMV_HANDOFF_KEYS


def test_every_key_is_an_option_of_the_generator_and_has_a_file() -> None:
    options = TOOL_OPTIONS["UC Metric View Generator"]

    assert set(HANDOFF_KEYS) <= options
    assert list(HANDOFF_FILES) == list(HANDOFF_KEYS)


def test_the_scaffold_pipeline_run_turns_read_mode_on_over_the_handoff() -> None:
    """The template's pipeline run gives the generator switches only; the flow keeps
    them on top of the handed-off pipeline config instead of dropping either."""
    template = _PACKAGING / "kasal" / "sdk" / "templates" / "kasal.yml"
    spec = load_settings(template, env={}).runs["pipeline"]
    own = spec.tool_configs["UC Metric View Generator"]["config_json"]
    handed = {"join_key_map": {"dim_cal": "fiscper"}, "measure_resolutions": {}}

    merged = json.loads(handoff_config(own, handed))

    assert merged["join_key_map"] == handed["join_key_map"]
    assert merged["read_from_source_layer"] is True
    assert merged["multi_fact_views"] == "conformed"
