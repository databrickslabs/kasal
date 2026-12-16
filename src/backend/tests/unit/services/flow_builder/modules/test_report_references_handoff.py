"""The Report References answer reaches the mapper of the ``dashboard`` flow.

In References -> Visual Mapper -> Dashboard Creator the mapper reads the report
from ``report_references_json``. The flow handed on visual mappings and UCMV
output but had no branch for the report (top-level ``reports``), so the mapper
answered "No report_references_json available" on every run.
"""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder.modules.handoff_json import keyed_handoff
from tests.unit.helpers.harness_double import patch_build

REFERENCES = {
    "workspace_id": "ws",
    "dataset_id": "ds",
    "reports": [{"report_id": "r1", "pages": [{"name": "p1", "visuals": []}]}],
    "failed_reports": [],
}


def test_the_report_is_handed_to_an_empty_report_references_json():
    cfg = {"report_references_json": None, "ucmv_output": None}
    assert keyed_handoff(cfg, REFERENCES) == (True, ["report_references_json"])
    assert json.loads(cfg["report_references_json"]) == REFERENCES


def test_a_report_given_by_hand_is_kept():
    cfg = {"report_references_json": '{"reports": []}'}
    assert keyed_handoff(cfg, REFERENCES) == (True, [])
    assert cfg["report_references_json"] == '{"reports": []}'


def test_a_tool_without_the_input_is_not_given_it():
    cfg = {"visual_mappings_json": None}
    assert keyed_handoff(cfg, REFERENCES) == (False, [])
    assert "report_references_json" not in cfg


def test_visual_mappings_still_reach_the_dashboard_creator():
    cfg = {"visual_mappings_json": ""}
    mappings = {"visual_mappings": [{"visual": "v1"}]}
    assert keyed_handoff(cfg, mappings) == (True, ["visual_mappings_json"])
    assert json.loads(cfg["visual_mappings_json"]) == [{"visual": "v1"}]
    already = {"visual_mappings_json": '[{"visual": "mine"}]'}
    assert keyed_handoff(already, mappings) == (True, [])


def test_the_mapper_is_seeded_to_receive_it():
    from src.services.tools.pbi_visual_ucmv_mapper_tool import PBIVisualUCMVMapperTool

    tool = PBIVisualUCMVMapperTool()
    assert "report_references_json" in tool._default_config


@pytest.mark.asyncio
async def test_the_listener_hands_the_report_to_the_mapper():
    from src.services.flow_builder.modules.flow_methods import FlowMethodFactory
    from src.services.tools.pbi_visual_ucmv_mapper_tool import PBIVisualUCMVMapperTool

    mapper = PBIVisualUCMVMapperTool(catalog="main", schema_name="s")
    agent = MagicMock()
    agent.role = "Mapper"
    agent.tools = [mapper]
    agent._kasal_memory_disabled = False
    task = MagicMock()
    task.description = "Map the visuals"
    task.expected_output = "Mappings"
    task.agent = agent

    method = FlowMethodFactory.create_listener_method(
        method_name="listener_0",
        listener_tasks=[task],
        method_condition="starting_point_0",
        condition_type="NONE",
        callbacks={"job_id": "j1"},
        group_context=None,
        create_execution_callbacks=MagicMock(return_value=(MagicMock(), MagicMock())),
        crew_name="PBI Visual-UCMV Mapper",
    )
    flow = MagicMock()
    flow.state = {}
    with (
        patch_build("src.services.flow_builder.modules.flow_methods", "crew") as crew,
        patch_build("src.services.flow_builder.modules.flow_methods", "task") as tsk,
        patch("asyncio.wait_for", new_callable=AsyncMock) as wait,
    ):
        crew.return_value = MagicMock()
        tsk.return_value = MagicMock()
        wait.return_value = MagicMock(raw="mapped")
        inner = method.__wrapped__ if hasattr(method, "__wrapped__") else method
        await inner(flow, json.dumps(REFERENCES))

    assert json.loads(mapper._default_config["report_references_json"]) == REFERENCES
