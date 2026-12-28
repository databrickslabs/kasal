"""Fixtures for the DatabricksAppExporter suites (the export conftest above supplies the rendered bundle)."""

import importlib

import pytest

from src.services.export.databricks_app_exporter import DatabricksAppExporter


@pytest.fixture
def exporter():
    return DatabricksAppExporter()


@pytest.fixture
def crew_data():
    return {
        "id": "crew-123",
        "name": "Research Crew",
        "agents": [
            {
                "id": "a1",
                "name": "Researcher",
                "role": "Senior Researcher",
                "goal": "Research {topic} comprehensively",
                "backstory": "Expert researcher.",
                "llm": "databricks-claude-sonnet-4-5",
                "tools": ["SerperDevTool"],
            }
        ],
        "tasks": [
            {
                "id": "t1",
                "name": "Research Task",
                "description": "Research {topic}.",
                "expected_output": "A report on {topic}.",
                "agent_id": "a1",
                "tools": [],
            }
        ],
        "mcp_servers": [
            {
                "name": "genie space",
                "server_url": "https://workspace.example.com/api/2.0/mcp/genie/01ef",
                "server_type": "streamable",
            }
        ],
    }


@pytest.fixture
def llm_factory(app_bundle):
    """``agent_server.llm_factory``, imported from a rendered bundle."""
    return importlib.import_module("agent_server.llm_factory")
