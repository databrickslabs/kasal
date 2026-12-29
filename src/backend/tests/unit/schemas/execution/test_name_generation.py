"""ExecutionNameGenerationRequest and ExecutionNameGenerationResponse."""

import pytest
from pydantic import ValidationError

from src.schemas.execution import (
    ExecutionNameGenerationRequest,
    ExecutionNameGenerationResponse,
)


class TestExecutionNameGenerationRequest:
    """Test cases for ExecutionNameGenerationRequest schema."""

    def test_valid_execution_name_generation_request_minimal(self):
        """Test ExecutionNameGenerationRequest with minimal required fields."""
        request_data = {
            "agents_yaml": {"agent1": {"role": "analyst", "goal": "analyze data"}},
            "tasks_yaml": {"task1": {"description": "process data", "agent": "agent1"}},
        }
        request = ExecutionNameGenerationRequest(**request_data)
        assert request.agents_yaml == {
            "agent1": {"role": "analyst", "goal": "analyze data"}
        }
        assert request.tasks_yaml == {
            "task1": {"description": "process data", "agent": "agent1"}
        }
        assert request.model is None

    def test_valid_execution_name_generation_request_full(self):
        """Test ExecutionNameGenerationRequest with all fields."""
        request_data = {
            "agents_yaml": {
                "data_analyst": {
                    "role": "Senior Data Analyst",
                    "goal": "Analyze and interpret complex datasets",
                    "backstory": "Expert in statistical analysis",
                },
                "report_writer": {
                    "role": "Report Writer",
                    "goal": "Create comprehensive reports",
                    "backstory": "Skilled in technical writing",
                },
            },
            "tasks_yaml": {
                "analysis_task": {
                    "description": "Perform statistical analysis on the dataset",
                    "agent": "data_analyst",
                    "expected_output": "Statistical summary",
                },
                "report_task": {
                    "description": "Write a comprehensive report",
                    "agent": "report_writer",
                    "expected_output": "Final report",
                },
            },
            "model": "databricks-llama-4-maverick",
        }
        request = ExecutionNameGenerationRequest(**request_data)
        assert len(request.agents_yaml) == 2
        assert len(request.tasks_yaml) == 2
        assert request.model == "databricks-llama-4-maverick"
        assert "data_analyst" in request.agents_yaml
        assert "analysis_task" in request.tasks_yaml

    def test_execution_name_generation_request_missing_fields(self):
        """Test ExecutionNameGenerationRequest validation with missing fields."""
        with pytest.raises(ValidationError) as exc_info:
            ExecutionNameGenerationRequest(agents_yaml={"agent1": {}})

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "tasks_yaml" in missing_fields

        with pytest.raises(ValidationError) as exc_info:
            ExecutionNameGenerationRequest(tasks_yaml={"task1": {}})

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "agents_yaml" in missing_fields

    def test_execution_name_generation_request_empty_configs(self):
        """Test ExecutionNameGenerationRequest with empty configurations."""
        request_data = {"agents_yaml": {}, "tasks_yaml": {}}
        request = ExecutionNameGenerationRequest(**request_data)
        assert request.agents_yaml == {}
        assert request.tasks_yaml == {}

    def test_execution_name_generation_request_complex_configs(self):
        """Test ExecutionNameGenerationRequest with complex configurations."""
        request_data = {
            "agents_yaml": {
                "senior_researcher": {
                    "role": "Senior Research Analyst",
                    "goal": "Conduct thorough research on market trends",
                    "backstory": "10+ years of market research experience",
                    "tools": ["web_search", "data_analysis", "report_generator"],
                    "max_iter": 5,
                    "memory": True,
                    "verbose": True,
                }
            },
            "tasks_yaml": {
                "market_research": {
                    "description": "Research current market trends in AI technology",
                    "agent": "senior_researcher",
                    "expected_output": "Comprehensive market analysis report",
                    "tools": ["web_search", "data_analysis"],
                    "async_execution": False,
                    "context": ["previous_research", "industry_reports"],
                }
            },
            "model": "claude-3-sonnet",
        }
        request = ExecutionNameGenerationRequest(**request_data)

        # Verify complex structure preservation
        assert request.agents_yaml["senior_researcher"]["tools"] == [
            "web_search",
            "data_analysis",
            "report_generator",
        ]
        assert request.tasks_yaml["market_research"]["context"] == [
            "previous_research",
            "industry_reports",
        ]
        assert request.model == "claude-3-sonnet"


class TestExecutionNameGenerationResponse:
    """Test cases for ExecutionNameGenerationResponse schema."""

    def test_valid_execution_name_generation_response(self):
        """Test ExecutionNameGenerationResponse with valid data."""
        response_data = {"name": "Data Analysis Pipeline Q4 2023"}
        response = ExecutionNameGenerationResponse(**response_data)
        assert response.name == "Data Analysis Pipeline Q4 2023"

    def test_execution_name_generation_response_missing_name(self):
        """Test ExecutionNameGenerationResponse validation with missing name."""
        with pytest.raises(ValidationError) as exc_info:
            ExecutionNameGenerationResponse()

        errors = exc_info.value.errors()
        missing_fields = [
            error["loc"][0] for error in errors if error["type"] == "missing"
        ]
        assert "name" in missing_fields

    def test_execution_name_generation_response_empty_name(self):
        """Test ExecutionNameGenerationResponse with empty name."""
        response_data = {"name": ""}
        response = ExecutionNameGenerationResponse(**response_data)
        assert response.name == ""

    def test_execution_name_generation_response_various_names(self):
        """Test ExecutionNameGenerationResponse with various name formats."""
        name_formats = [
            "Simple Name",
            "Complex_Name_With_Underscores",
            "Name with Numbers 123",
            "Name-with-dashes",
            "Very Long Name That Describes A Complex Multi-Step Data Processing Pipeline",
            "名前",  # Japanese
            "Nombre con acentos: áéíóú",  # Spanish with accents
            "Name with symbols: @#$%",
        ]

        for name in name_formats:
            response_data = {"name": name}
            response = ExecutionNameGenerationResponse(**response_data)
            assert response.name == name
