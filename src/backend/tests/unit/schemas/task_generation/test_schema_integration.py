"""Task generation schemas used together."""

from src.schemas.task_generation import (
    AdvancedConfig,
    Agent,
    TaskGenerationRequest,
    TaskGenerationResponse,
)


class TestTaskGenerationSchemaIntegration:
    """Integration tests for task generation schema interactions."""

    def test_complete_task_generation_workflow(self):
        """Test complete task generation workflow."""
        # Create agent
        agent = Agent(
            name="data_scientist",
            role="Senior Data Scientist",
            goal="Extract actionable insights from complex datasets",
            backstory="PhD in Statistics with 8 years of experience in data science and machine learning",
        )

        # Create generation request
        request = TaskGenerationRequest(
            text="Generate a comprehensive data analysis task for customer behavior analysis",
            model="gpt-4",
            agent=agent,
            markdown=True,
        )

        # Create advanced configuration
        advanced_config = AdvancedConfig(
            async_execution=True,
            context=["data_preprocessing", "feature_engineering"],
            timeout=900,
            priority=7,
            dependencies=["data_validation"],
            retry_on_fail=True,
            max_retries=3,
            cache_response=True,
            markdown=True,
        )

        # Create generation response
        response = TaskGenerationResponse(
            name="customer_behavior_analysis",
            description="Analyze customer behavior patterns using machine learning techniques to identify key segments and predict churn probability",
            expected_output="Customer behavior analysis report with segmentation results, churn prediction model, and actionable recommendations for customer retention",
            tools=[
                {"name": "pandas", "type": "data_manipulation"},
                {"name": "scikit-learn", "type": "machine_learning"},
                {"name": "seaborn", "type": "visualization"},
                {"name": "plotly", "type": "interactive_viz"},
            ],
            advanced_config=advanced_config,
        )

        # Verify workflow
        assert request.agent.name == "data_scientist"
        assert request.model == "gpt-4"
        assert request.markdown is True
        assert response.name == "customer_behavior_analysis"
        assert len(response.tools) == 4
        assert response.advanced_config.async_execution is True
        assert response.advanced_config.timeout == 900
        assert "data_preprocessing" in response.advanced_config.context

    def test_task_generation_with_dependencies(self):
        """Test task generation with complex dependencies."""
        # Create tasks with dependencies
        setup_config = AdvancedConfig(
            priority=10, dependencies=[], async_execution=False
        )

        processing_config = AdvancedConfig(
            priority=5,
            dependencies=["data_setup", "validation"],
            async_execution=True,
            timeout=1800,
        )

        analysis_config = AdvancedConfig(
            priority=3,
            dependencies=["data_processing", "feature_extraction"],
            async_execution=True,
            timeout=3600,
            human_input=True,
        )

        # Create task responses
        setup_task = TaskGenerationResponse(
            name="data_setup",
            description="Set up data infrastructure and connections",
            expected_output="Configured data pipeline and validated connections",
            advanced_config=setup_config,
        )

        processing_task = TaskGenerationResponse(
            name="data_processing",
            description="Process and clean raw data",
            expected_output="Clean, processed dataset ready for analysis",
            advanced_config=processing_config,
        )

        analysis_task = TaskGenerationResponse(
            name="advanced_analysis",
            description="Perform advanced statistical analysis and modeling",
            expected_output="Comprehensive analysis results with statistical models",
            advanced_config=analysis_config,
        )

        # Verify dependency chain
        assert setup_task.advanced_config.priority == 10  # Highest priority
        assert len(setup_task.advanced_config.dependencies) == 0  # No dependencies

        assert processing_task.advanced_config.priority == 5
        assert "data_setup" in processing_task.advanced_config.dependencies

        assert analysis_task.advanced_config.priority == 3  # Lowest priority
        assert "data_processing" in analysis_task.advanced_config.dependencies
        assert analysis_task.advanced_config.human_input is True

    def test_task_generation_error_handling_scenarios(self):
        """Test task generation error handling scenarios."""
        # Task with strict error handling
        strict_config = AdvancedConfig(
            error_handling="strict", retry_on_fail=False, max_retries=0, timeout=60
        )

        strict_task = TaskGenerationResponse(
            name="critical_validation",
            description="Perform critical data validation with strict error handling",
            expected_output="Validation results with detailed error reporting",
            advanced_config=strict_config,
        )

        # Task with lenient error handling
        lenient_config = AdvancedConfig(
            error_handling="lenient", retry_on_fail=True, max_retries=5, timeout=300
        )

        lenient_task = TaskGenerationResponse(
            name="best_effort_processing",
            description="Process data with best effort approach and error tolerance",
            expected_output="Processed data with error summary and partial results",
            advanced_config=lenient_config,
        )

        # Verify error handling configurations
        assert strict_task.advanced_config.error_handling == "strict"
        assert strict_task.advanced_config.retry_on_fail is False
        assert strict_task.advanced_config.max_retries == 0

        assert lenient_task.advanced_config.error_handling == "lenient"
        assert lenient_task.advanced_config.retry_on_fail is True
        assert lenient_task.advanced_config.max_retries == 5

    def test_task_generation_output_formats(self):
        """Test task generation with various output formats."""
        # JSON output format
        json_config = AdvancedConfig(
            output_json={
                "type": "object",
                "properties": {
                    "summary": {"type": "string"},
                    "metrics": {"type": "object"},
                    "recommendations": {"type": "array"},
                },
                "required": ["summary", "metrics"],
            },
            output_parser="json_validator",
        )

        json_task = TaskGenerationResponse(
            name="structured_analysis",
            description="Generate structured analysis with JSON output",
            expected_output="Analysis results in structured JSON format",
            advanced_config=json_config,
        )

        # File output format
        file_config = AdvancedConfig(
            output_file="/reports/analysis_report.pdf",
            markdown=True,
            output_parser="pdf_generator",
        )

        file_task = TaskGenerationResponse(
            name="report_generation",
            description="Generate comprehensive analysis report",
            expected_output="PDF report with analysis results and visualizations",
            advanced_config=file_config,
        )

        # Verify output configurations
        assert "properties" in json_task.advanced_config.output_json
        assert json_task.advanced_config.output_parser == "json_validator"

        assert file_task.advanced_config.output_file.endswith(".pdf")
        assert file_task.advanced_config.markdown is True
        assert file_task.advanced_config.output_parser == "pdf_generator"
