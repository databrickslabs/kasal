"""Execution schemas used together."""

from datetime import datetime
from uuid import uuid4

from src.schemas.execution import (
    CrewConfig,
    ExecutionCreateResponse,
    ExecutionNameGenerationRequest,
    ExecutionNameGenerationResponse,
    ExecutionResponse,
    FlowConfig,
)


class TestSchemaIntegration:
    """Integration tests for execution schema interactions."""

    def test_execution_workflow_crew(self):
        """Test complete execution workflow with crew configuration."""
        # Name generation request
        name_request = ExecutionNameGenerationRequest(
            agents_yaml={
                "analyst": {"role": "Data Analyst", "goal": "Analyze sales data"}
            },
            tasks_yaml={
                "analysis": {"description": "Analyze Q4 sales data", "agent": "analyst"}
            },
            model="databricks-llama-4-maverick",
        )

        # Name generation response
        name_response = ExecutionNameGenerationResponse(
            name="Q4 Sales Data Analysis Pipeline"
        )

        # Crew configuration
        crew_config = CrewConfig(
            agents_yaml=name_request.agents_yaml,
            tasks_yaml=name_request.tasks_yaml,
            inputs={"sales_data": "q4_sales.csv", "year": 2023},
            reasoning=True,
            model=name_request.model,
            llm_provider="databricks",
        )

        # Execution creation response
        create_response = ExecutionCreateResponse(
            execution_id="exec_q4_sales_001",
            status="pending",
            run_name=name_response.name,
        )

        # Final execution response
        now = datetime.now()
        crew_id_str = str(uuid4())
        execution_response = ExecutionResponse(
            execution_id=create_response.execution_id,
            status="completed",
            created_at=now,
            result={"analysis_complete": True, "insights": ["insight1", "insight2"]},
            run_name=create_response.run_name,
            crew_id=crew_id_str,
            execution_inputs=crew_config.inputs,
            execution_config={
                "model": crew_config.model,
                "reasoning": crew_config.reasoning,
            },
            started_at=now,
            completed_at=now,
            group_email="analyst@company.com",
        )

        # Verify workflow
        assert name_request.model == crew_config.model
        assert name_response.name == create_response.run_name
        assert create_response.execution_id == execution_response.execution_id
        assert execution_response.crew_id == crew_id_str
        assert execution_response.execution_inputs == {
            "sales_data": "q4_sales.csv",
            "year": 2023,
        }
        assert execution_response.result["analysis_complete"] is True

    def test_execution_workflow_flow(self):
        """Test complete execution workflow with flow configuration."""
        # Flow configuration
        flow_config = FlowConfig(
            name="Customer Analytics Flow",
            listeners=[{"event": "data_received", "trigger": "process_data"}],
            actions=[
                {"type": "load_data", "source": "customer_db"},
                {"type": "analyze", "method": "clustering"},
                {"type": "report", "format": "dashboard"},
            ],
            startingPoints=[{"node": "data_loader"}],
            model="claude-3-sonnet",
            llm_provider="anthropic",
            reasoning=True,
            max_rpm=20,
        )

        # Execution creation
        create_response = ExecutionCreateResponse(
            execution_id="exec_flow_customer_001",
            status="pending",
            run_name="Customer Analytics - Weekly Run",
        )

        # Execution response
        now = datetime.now()
        flow_id_str = str(uuid4())
        execution_response = ExecutionResponse(
            execution_id=create_response.execution_id,
            status="running",
            created_at=now,
            flow_id=flow_id_str,
            execution_config=flow_config.normalize(),
            started_at=now,
            group_email="analytics@company.com",
        )

        # Verify flow workflow
        assert flow_config.execution_type == "flow"
        assert execution_response.flow_id == flow_id_str
        assert execution_response.execution_config["name"] == "Customer Analytics Flow"
        assert execution_response.execution_config["reasoning"] is True
        # The removed planner must not leak back into the persisted flow config.
        assert "planning" not in execution_response.execution_config
        assert execution_response.execution_config["max_rpm"] == 20

    def test_execution_error_scenarios(self):
        """Test execution error scenarios."""
        now = datetime.now()

        # Failed execution
        failed_execution = ExecutionResponse(
            execution_id="exec_failed_001",
            status="failed",
            created_at=now,
            error="Model endpoint unavailable",
            started_at=now,
            completed_at=now,
            result=None,
        )

        # Cancelled execution
        cancelled_execution = ExecutionResponse(
            execution_id="exec_cancelled_001",
            status="cancelled",
            created_at=now,
            error="User cancelled execution",
            started_at=now,
            completed_at=now,
        )

        # Verify error scenarios
        assert failed_execution.status == "failed"
        assert failed_execution.error == "Model endpoint unavailable"
        assert failed_execution.result is None

        assert cancelled_execution.status == "cancelled"
        assert cancelled_execution.error == "User cancelled execution"

    def test_execution_configuration_variations(self):
        """Test various execution configuration scenarios."""
        # Simple crew configuration
        simple_crew = CrewConfig(
            agents_yaml={"worker": {"role": "Worker"}},
            tasks_yaml={"work": {"description": "Do work"}},
            inputs={"data": "simple"},
        )

        # Advanced crew configuration
        advanced_crew = CrewConfig(
            agents_yaml={
                "senior_analyst": {
                    "role": "Senior Data Analyst",
                    "goal": "Provide deep insights",
                    "backstory": "Expert with 10+ years experience",
                },
                "junior_analyst": {
                    "role": "Junior Data Analyst",
                    "goal": "Support analysis tasks",
                    "backstory": "Eager to learn and contribute",
                },
            },
            tasks_yaml={
                "data_collection": {
                    "description": "Collect and validate data",
                    "agent": "junior_analyst",
                    "expected_output": "Clean dataset",
                },
                "advanced_analysis": {
                    "description": "Perform statistical analysis",
                    "agent": "senior_analyst",
                    "expected_output": "Statistical insights",
                    "context": ["data_collection"],
                },
            },
            inputs={
                "raw_data": "sales_data.csv",
                "analysis_period": "2023-Q4",
                "confidence_level": 0.95,
            },
            reasoning=True,
            model="databricks-llama-4-maverick",
            llm_provider="databricks",
            schema_detection_enabled=True,
        )

        # Simple flow configuration
        simple_flow = FlowConfig(name="Simple ETL")

        # Complex flow configuration
        complex_flow = FlowConfig(
            name="Advanced ML Pipeline",
            listeners=[
                {"event": "data_arrival", "action": "validate_schema"},
                {"event": "validation_complete", "action": "start_processing"},
            ],
            actions=[
                {"type": "extract", "config": {"sources": ["db1", "db2"]}},
                {"type": "transform", "config": {"operations": ["clean", "normalize"]}},
                {
                    "type": "feature_engineering",
                    "config": {"methods": ["pca", "scaling"]},
                },
                {"type": "model_training", "config": {"algorithm": "xgboost"}},
                {"type": "model_evaluation", "config": {"metrics": ["accuracy", "f1"]}},
                {"type": "deploy", "config": {"environment": "production"}},
            ],
            startingPoints=[{"node": "data_extractor", "schedule": "daily"}],
            tools=[
                {"name": "pandas", "version": "2.0"},
                {"name": "scikit-learn", "version": "1.3"},
                {"name": "xgboost", "version": "1.7"},
            ],
            model="gpt-4",
            llm_provider="openai",
            reasoning=True,
            reasoning_llm="claude-3-sonnet",
            max_rpm=100,
            output_dir="/ml_pipeline/outputs",
        )

        # Verify configuration variations
        assert simple_crew.execution_type == "crew"
        assert len(simple_crew.agents) == 1

        assert advanced_crew.reasoning is True
        assert len(advanced_crew.agents) == 2
        assert advanced_crew.inputs["confidence_level"] == 0.95

        assert simple_flow.execution_type == "flow"
        assert len(simple_flow.actions) == 0

        assert complex_flow.execution_type == "flow"
        assert len(complex_flow.actions) == 6
        assert len(complex_flow.tools) == 3
        assert complex_flow.max_rpm == 100
        assert complex_flow.reasoning_llm == "claude-3-sonnet"
