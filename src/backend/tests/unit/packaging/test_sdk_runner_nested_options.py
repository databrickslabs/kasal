"""A tool option written as a nested mapping in ``kasal.yml`` reaches the tool as a mapping.

``what_if_values`` of the UC Metric View Generator is ``{table: number}``. The settings file
writes it as YAML, the tool accepts a mapping or its JSON text
(``tests/unit/services/tools/test_uc_metric_view_generator_tool.py``); the runner must hand over
what the file says, key for key. No backend: the client is the fake of ``test_sdk_runner``.
"""

from pathlib import Path

from kasal.sdk.settings import load_settings

from .test_sdk_runner import FakeClient, crew_json, execute, write_project

GENERATOR = "UC Metric View Generator"
RUNS = (
    "  generate:\n"
    "    definition: crews/generate.json\n"
    "    tool_configs:\n"
    f"      {GENERATOR}:\n"
    "        static_ranks: true\n"
    "        what_if_values:\n"
    '          "% Return Rate": 25\n'
    '          "Uplift[Uplift]": 2.5\n'
)


def test_a_nested_mapping_is_handed_over_as_written(tmp_path: Path) -> None:
    crews = {"crews/generate.json": crew_json("Generate crew", "crew-2", "86")}
    settings = load_settings(write_project(tmp_path, RUNS, **crews), env={})
    client = FakeClient()

    outcomes, _ = execute(settings, ["generate"], client)

    assert [o.ok for o in outcomes] == [True]
    options = client.imported[0].raw["nodes"][1]["data"]["tool_configs"][GENERATOR]
    assert options == {
        "static_ranks": True,
        "what_if_values": {"% Return Rate": 25, "Uplift[Uplift]": 2.5},
    }
