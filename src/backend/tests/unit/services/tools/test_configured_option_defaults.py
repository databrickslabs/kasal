"""An option a tool can be configured with has no default in its argument schema.

``BaseTool.run`` now passes only the arguments the caller set, and
``merge_tool_args`` applies one precedence rule (see
``test_tool_argument_precedence``), so this guard is defence in depth. It was
written when ``run`` passed the result on WITH the schema's defaults filled in,
and a tool that reads
"the argument, else the configured value" then sees the schema's default as an
argument the agent passed, and the value configured on the tool (its settings
in the UI, or ``kasal.yml``) never applies. That is how a Metric View Deployer
set to ``dry_run: true`` deployed for real, and how the switches of the drift
monitor did nothing.

So, for the Power BI and metric view tools: a schema field that the tool also
takes from its configuration defaults to ``None``, and the effective default
lives where the option is read. Which fields those are is decided the way
``test_sdk_tool_options`` decides what a configuration can set.
"""

import inspect
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pydantic_core import PydanticUndefined

from src.seeds.tools import tools_data
from src.services.tools.powerbi_report_references_tool import (
    PowerBIReportReferencesTool,
)
from src.services.tools.tool_factory import ToolFactory

from .test_sdk_tool_options import configuration_keys

#: The Power BI / metric view family, by seeded tool id.
FAMILY = (78, 86, 88, 90, 91, 92, 93, 94, 95, 97, 98, 99, 100, 101)

#: Tools whose configuration is applied OVER the arguments, so that a schema
#: default cannot displace a configured value. Each needs a test below that
#: proves it; without one the tool belongs under the rule.
CONFIGURATION_WINS = {"Power BI Report References Tool"}

TITLES = {row[0]: row[1] for row in tools_data if row[0] in FAMILY}


def test_every_tool_of_the_family_is_seeded():
    assert sorted(TITLES) == sorted(FAMILY)


def defaulted_options(title: str) -> dict[str, object]:
    """Schema fields the tool takes from its configuration that carry a default."""
    tool_class = ToolFactory({})._tool_implementations[title]
    schema = tool_class.model_fields["args_schema"].default
    source = Path(inspect.getsourcefile(tool_class) or "").read_text(encoding="utf-8")
    configurable = configuration_keys(source, set(schema.model_fields))
    return {
        name: field.default
        for name, field in schema.model_fields.items()
        if name in configurable
        and field.default is not None
        and field.default is not PydanticUndefined
    }


@pytest.mark.parametrize(
    "title", sorted(set(TITLES.values()) - CONFIGURATION_WINS), ids=str
)
def test_no_configurable_option_has_a_schema_default(title):
    defaulted = defaulted_options(title)

    assert defaulted == {}, (
        f"{title}: these options can be configured on the tool, and their schema "
        f"default reaches the tool as an argument that beats the configured value: "
        f"{defaulted}. Default the field to None and apply the default where the "
        "option is read (see metric_view_deployer_utils/schema.py)."
    )


def test_the_report_references_tool_applies_its_configuration_over_the_arguments():
    """Why it is exempt: it merges ``{**arguments, **configuration}``, so the
    schema defaults it still carries never displace a configured value."""
    assert defaulted_options("Power BI Report References Tool")  # still has them
    tool = PowerBIReportReferencesTool(
        workspace_id="ws",
        dataset_id="ds",
        access_token="token",
        output_format="json",
        include_visual_details=False,
        group_by="table",
    )
    with (
        patch.object(
            PowerBIReportReferencesTool, "_extract_report_references", MagicMock()
        ) as extract,
        patch.object(PowerBIReportReferencesTool, "_run_sync", return_value="done"),
    ):
        assert tool.run() == "done"

    asked = extract.call_args.kwargs
    assert asked["output_format"] == "json"
    assert asked["include_visual_details"] is False
    assert asked["group_by"] == "table"
